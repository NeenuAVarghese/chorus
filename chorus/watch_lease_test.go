// These tests cover shared watch leases and saved messages across replicas.
package chorus_test

import (
	"fmt"
	"net/http"
	"net/url"
	"testing"
	"time"

	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/goadesign/chorus/internal/watchhint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goahttp "goa.design/goa/v3/http"
)

// TestWatchReplacementOwnsLease proves an old release and a delayed
// confirmation cannot change the state of a replacement on a different server.
func TestWatchReplacementOwnsLease(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, agent, target = "watch-replacement", "builder", "@builder"
	primary, secondary := c.replicas[0], c.replicas[1]
	leader := c.newAgent(0, swarm, "lead")
	worker := c.newAgent(0, swarm, agent)
	join := map[string]any{"channels": []string{"#work"}}
	leader.call("join", join)
	worker.call("join", join)
	firstAddr, err := url.Parse(primary.httpServer.URL)
	require.NoError(t, err)
	secondAddr, err := url.Parse(secondary.httpServer.URL)
	require.NoError(t, err)
	first := genwatchclient.NewClient(firstAddr.Scheme, firstAddr.Host, primary.httpServer.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
	second := genwatchclient.NewClient(secondAddr.Scheme, secondAddr.Host, secondary.httpServer.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false)

	ctx := t.Context()
	key := "chorus:" + swarm + ":watch:" + agent
	done := make(chan error, 1)
	go func() {
		_, err := first.Collect()(ctx, &genwatch.CollectPayload{Agent: agent, WaitSec: 1, MentionsOnly: true, Limit: 20})
		done <- err
	}()
	var owner string
	require.Eventually(t, func() bool {
		owner, err = c.rdb.HGet(ctx, key, "owner").Result()
		return err == nil && owner != ""
	}, time.Second, 10*time.Millisecond)
	// A pre-upgrade request lost its lease before cleanup and left a reminder claim.
	require.NoError(t, c.rdb.HSet(ctx, key, "until", 1, "claim", "signal:@builder:123:0|old").Err())
	replacement := make(chan error, 1)
	go func() {
		_, err := second.Collect()(ctx, &genwatch.CollectPayload{Agent: agent, WaitSec: 3, MentionsOnly: true, Limit: 20})
		replacement <- err
	}()
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		current, err := c.rdb.HGetAll(ctx, key).Result()
		assert.NoError(t, err)
		assert.NotEmpty(t, current["owner"])
		assert.NotEqual(t, owner, current["owner"])
		assert.NotContains(t, current, "claim")
	}, time.Second, 10*time.Millisecond)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("the old watch did not attempt to release its lease")
	}
	view, _ := getView(t, primary.httpServer.URL, swarm, "", 0, http.StatusOK)
	require.True(t, view.Agents[0].Watching, "the stale close did not release the replacement")
	require.NoError(t, <-replacement)

	// A read before confirmation leaves no outstanding signal. Replaying the
	// old confirmation after a replacement has run cannot leave an unread signal.
	leader.send(target, "First signal.", 0)
	payload := &genwatch.CollectPayload{Agent: agent, WaitSec: 1, MentionsOnly: true, Limit: 20}
	raw, err := first.Collect()(ctx, payload)
	require.NoError(t, err)
	delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	require.NotNil(t, delivery.Confirmation.WatchToken)
	require.Contains(t, worker.call("read", nil), "First signal.")
	confirmation := &genwatch.ConfirmPayload{Agent: agent, Confirmation: delivery.Confirmation}
	_, err = first.Confirm()(ctx, confirmation)
	require.NoError(t, err)
	_, err = second.Collect()(ctx, payload)
	require.NoError(t, err)
	_, err = first.Confirm()(ctx, confirmation)
	require.NoError(t, err)

	c.advanceClock(3 * time.Minute)
	assert.NotContains(t, leader.call("who", nil), "notified, messages unread")
}

// TestReadAndRearmUpdatesReachability proves that an addressed message
// waits for a read without a watch lease, and that rearming refreshes other replicas.
func TestReadAndRearmUpdatesReachability(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, channel, agent = "watch-rearm", "#work", "builder"
	primary, secondary := c.replicas[0], c.replicas[1]
	writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(1, swarm, agent)
	join := map[string]any{"channels": []string{channel}}
	writer.call("join", join)
	order := watchhint.Instruction("chorus watch builder")
	assert.Contains(t, worker.callWithWatchHint("join", join), order)
	assert.Equal(t, "none\n! watch: "+order, worker.callWithWatchHint("read", nil))
	assert.Contains(t, worker.callWithWatchHint("send", map[string]any{"to": channel, "text": "Ready."}), order)

	ctx := t.Context()
	key := "chorus:" + swarm + ":watch:" + agent
	writer.send(channel, "Passive update.", 0)
	postLocalMessage(t, primary.httpServer.URL, swarm, "owner", "human", "@builder", "Start the work.", "")
	leases, err := c.rdb.Exists(ctx, key).Result()
	require.NoError(t, err)
	require.Zero(t, leases, "sending to an agent without a watcher must not create a watch record")
	assert.Contains(t, worker.callWithWatchHint("read", nil), "Start the work.")

	server := secondary.httpServer
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := genwatchclient.NewClient(address.Scheme, address.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
	_, etag := getView(t, primary.httpServer.URL, swarm, "", 0, http.StatusOK)
	viewStarted := make(chan struct{})
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:work", func() { close(viewStarted) })
	viewRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, primary.httpServer.URL+"/swarms/"+swarm+"/view?wait=5", nil)
	require.NoError(t, err)
	viewRequest.Header.Set("If-None-Match", etag)
	viewResponse := make(chan error, 1)
	go func() {
		reply, err := primary.httpServer.Client().Do(viewRequest)
		if err == nil {
			err = reply.Body.Close()
			if err == nil && reply.StatusCode != http.StatusOK {
				err = fmt.Errorf("view returned HTTP %d", reply.StatusCode)
			}
		}
		viewResponse <- err
	}()
	select {
	case <-viewStarted:
	case <-time.After(time.Second):
		t.Fatal("the conditional view did not start")
	}
	pending := make(chan error, 1)
	go func() {
		_, err := client.Collect()(ctx, &genwatch.CollectPayload{Agent: agent, WaitSec: 2, MentionsOnly: true, Limit: 20})
		pending <- err
	}()
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		record, err := c.rdb.HGetAll(ctx, key).Result()
		assert.NoError(t, err)
		assert.NotEmpty(t, record["owner"])
		assert.NotEmpty(t, record["until"])
		assert.Len(t, record, 2)
	}, time.Second, 10*time.Millisecond)
	other, _ := getView(t, primary.httpServer.URL, swarm, "", 0, http.StatusOK)
	require.True(t, other.Agents[0].Watching, "the other replica sees the armed CLI watcher")
	assert.NotContains(t, worker.callWithWatchHint("read", nil), order)
	select {
	case err := <-viewResponse:
		require.NoError(t, err, "watch registration wakes a conditional view on the other replica")
	case <-time.After(time.Second):
		t.Fatal("an armed watch did not refresh the conditional view")
	}
	require.NoError(t, <-pending)
	leases, err = c.rdb.Exists(ctx, key).Result()
	require.NoError(t, err)
	require.Zero(t, leases, "closing a watch releases its lease")
}

// TestReadReturnsSavedWorkWhenWatchStatusFails covers the secondary status
// observation. A watch metadata failure cannot consume a message silently.
func TestReadReturnsSavedWorkWhenWatchStatusFails(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm, agent = "watch-status-error", "worker"
	writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(0, swarm, agent)
	join := map[string]any{"channels": []string{"#work"}}
	writer.call("join", join)
	worker.call("join", join)
	writer.send("@worker", "Keep this message.", 0)
	require.NoError(t, c.rdb.HSet(t.Context(), "chorus:"+swarm+":watch:"+agent, "until", "invalid").Err())
	result := worker.callWithWatchHint("read", nil)
	assert.Contains(t, result, "Keep this message.")
	assert.Contains(t, result, "! watch status unavailable")
}

// TestReadKeepsMessagesWhosePositionFailedToSave fails one target's read
// position save during a read. Whether or not the save reached Redis, every
// message reaches the agent: the failed target's messages arrive with this
// read and repeat only if their position did not move, and the targets after
// it arrive with the next read.
func TestReadKeepsMessagesWhosePositionFailedToSave(t *testing.T) {
	const direct, channel = "Direct message read first.", "Channel message read second."
	for _, tc := range []struct {
		name          string
		fault         func(*testCluster, string)
		key           string
		first, second []string
		notSecond     []string
	}{
		{
			name: "a later save fails", fault: failNextRedisCommand, key: "cur:worker:#work",
			first: []string{direct, channel}, second: []string{channel}, notSecond: []string{direct},
		},
		{
			name: "the first save applies but its reply is lost", fault: loseNextRedisReply, key: "cur:worker:@worker",
			first: []string{direct}, second: []string{channel}, notSecond: []string{direct},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCluster(t, 1, nil)
			const swarm, agent = "partial-read", "worker"
			writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(0, swarm, agent)
			join := map[string]any{"channels": []string{"#work"}}
			writer.call("join", join)
			worker.call("join", join)
			writer.send("@worker", direct, 0)
			writer.send("#work", channel, 0)

			tc.fault(c, tc.key)
			first := worker.call("read", nil)
			for _, text := range tc.first {
				assert.Contains(t, first, text)
			}
			second := worker.call("read", nil)
			for _, text := range tc.second {
				assert.Contains(t, second, text)
			}
			for _, text := range tc.notSecond {
				assert.NotContains(t, second, text, "its position saved with the first read")
			}
		})
	}
}

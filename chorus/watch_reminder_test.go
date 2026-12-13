// These tests exercise the shared reminder across replicas and the CLI HTTP path.
package chorus_test

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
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
	// The old request lost its lease without getting to run its cleanup.
	require.NoError(t, c.rdb.HSet(ctx, key, "until", 1).Err())
	replacement := make(chan error, 1)
	go func() {
		_, err := second.Collect()(ctx, &genwatch.CollectPayload{Agent: agent, WaitSec: 3, MentionsOnly: true, Limit: 20})
		replacement <- err
	}()
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		current, err := c.rdb.HGet(ctx, key, "owner").Result()
		assert.NoError(t, err)
		assert.NotEqual(t, owner, current)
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

	// This message is already saved when the watch starts. Its signal takes
	// the place of the previous missing-watch obligation.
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
	record, err := c.rdb.HGetAll(ctx, key).Result()
	require.NoError(t, err)
	assert.Contains(t, record, target, "a printed signal still owes a rearm after its read")
	_, err = second.Collect()(ctx, payload)
	require.NoError(t, err)
	_, err = first.Confirm()(ctx, confirmation)
	require.NoError(t, err)
	record, err = c.rdb.HGetAll(ctx, key).Result()
	require.NoError(t, err)
	assert.NotContains(t, record, target, "the old confirmation cannot reopen a closed gap")
}

// TestReadAndRearmClosesReminder proves that read alone does not close a gap,
// while a real watch on any replica does. Both posting APIs use the same rule.
func TestReadAndRearmClosesReminder(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, channel, agent = "watch-rearm", "#work", "builder"
	primary, secondary := c.replicas[0], c.replicas[1]
	writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(1, swarm, agent)
	join := map[string]any{"channels": []string{channel}}
	writer.call("join", join)
	order := "After a signal, call read, restart the watch at once, then act. Watch: chorus watch builder -wait 24h"
	assert.Contains(t, worker.callWithWatchHint("join", join), order)
	assert.Equal(t, "none\n! watch: "+order, worker.callWithWatchHint("read", nil))
	assert.Contains(t, worker.callWithWatchHint("send", map[string]any{"to": channel, "text": "Ready."}), order)

	ctx := t.Context()
	state := func() time.Time {
		r, err := primary.svc.WatchReminder(ctx, swarm, agent)
		require.NoError(t, err)
		return r.Due
	}
	writer.send(channel, "Passive update.", 0)
	require.True(t, state().IsZero())
	postLocalMessage(t, primary.httpServer.URL, swarm, "owner", "human", "@builder", "Start the work.", "")
	before := state()
	require.WithinDuration(t, time.Now().Add(30*time.Second), before, time.Second)
	assert.Contains(t, worker.call("read", nil), "Start the work.")
	require.WithinDuration(t, before, state(), 100*time.Millisecond, "read did not satisfy the watch obligation")
	claim, err := secondary.svc.ClaimWatchReminder(ctx, swarm, agent)
	require.NoError(t, err)
	require.Empty(t, claim, "the 30-second deadline has not arrived")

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
	key := "chorus:" + swarm + ":watch:" + agent
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		record, err := c.rdb.HGetAll(ctx, key).Result()
		assert.NoError(t, err)
		assert.NotEmpty(t, record["until"])
		assert.NotContains(t, record, "@builder")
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
	require.True(t, state().IsZero(), "finishing a quiet wait cannot open a reminder gap")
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

// TestWatchReminderClaimExpiresAndClears uses Redis time to put the same
// addressed obligation on either side of its deadline. It models a process
// lost without cleanup by aging its saved lease, then checks leave and rejoin.
func TestWatchReminderClaimExpiresAndClears(t *testing.T) {
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm, channel, agent = "watch-gap", "#work", "builder"
	primary, secondary := c.replicas[0], c.replicas[1]
	writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(1, swarm, agent)
	join := map[string]any{"channels": []string{channel, "#other"}}
	writer.call("join", join)
	worker.call("join", join)
	writer.send(channel, "@builder start.", 0)
	assert.Contains(t, worker.call("read", nil), "start.")
	ctx := t.Context()
	key := "chorus:" + swarm + ":watch:" + agent
	entry, err := c.rdb.HGet(ctx, key, channel).Result()
	require.NoError(t, err)
	_, sequence, ok := strings.Cut(entry, ":")
	require.True(t, ok)
	now, err := c.rdb.Time(ctx).Result()
	require.NoError(t, err)
	// This addressed message arrived during the lease. Its deadline is
	// 30 seconds from the lease's last known end, including after a crash.
	require.NoError(t, c.rdb.HSet(ctx, key, channel, "0:"+sequence, "owner", "dead-watch", "until", now.Add(-29*time.Second).UnixMilli()).Err())
	claim, err := primary.svc.ClaimWatchReminder(ctx, swarm, agent)
	require.NoError(t, err)
	require.Empty(t, claim, "29 seconds after the watch ended")
	now, err = c.rdb.Time(ctx).Result()
	require.NoError(t, err)
	require.NoError(t, c.rdb.HSet(ctx, key, "until", now.Add(-30*time.Second).UnixMilli()).Err())
	claim, err = secondary.svc.ClaimWatchReminder(ctx, swarm, agent)
	require.NoError(t, err)
	require.NotEmpty(t, claim, "30 seconds after the watch ended")
	duplicate, err := primary.svc.ClaimWatchReminder(ctx, swarm, agent)
	require.NoError(t, err)
	require.Empty(t, duplicate, "the other replica cannot submit a second reminder")

	worker.call("leave", map[string]any{"channels": []string{channel}})
	r, err := primary.svc.WatchReminder(ctx, swarm, agent)
	require.NoError(t, err)
	require.Empty(t, r.Claim)
	require.True(t, r.Due.IsZero(), "leaving the addressed channel cancels the reminder")
	worker.call("join", join)
	writer.send("#other", "@builder follow up.", 0)
	require.Contains(t, worker.call("read", nil), "follow up.")
	c.advanceClock(3 * time.Minute)
	r, err = primary.svc.WatchReminder(ctx, swarm, agent)
	require.NoError(t, err)
	require.True(t, r.Due.IsZero(), "the terminal cannot keep a registration alive")
	res := worker.callWithWatchHint("join", join)
	assert.Contains(t, res, fmt.Sprintf("chorus watch %s -wait 24h", agent))
	r, err = primary.svc.WatchReminder(ctx, swarm, agent)
	require.NoError(t, err)
	require.True(t, r.Due.IsZero(), "rejoin leaves the expired gap behind")
}

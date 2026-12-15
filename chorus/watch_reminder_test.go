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

	// A read before confirmation leaves no outstanding signal. Replaying the
	// old confirmation after a replacement has run cannot reopen the debt.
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
	state, err := primary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.True(t, state.Due.IsZero(), "reading before confirmation satisfies the signal")
	_, err = second.Collect()(ctx, payload)
	require.NoError(t, err)
	_, err = first.Confirm()(ctx, confirmation)
	require.NoError(t, err)
	state, err = secondary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.True(t, state.Due.IsZero(), "the old confirmation cannot reopen the signal")
}

// TestReadAndRearmClosesReminder proves that an unreported terminal clears
// a missing-watch reminder by running a real watch on any replica.
func TestReadAndRearmClosesReminder(t *testing.T) {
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
	state := func() time.Time {
		r, err := primary.svc.WatchReminder(ctx, swarm, agent, false)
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
	claim, err := secondary.svc.ClaimWatchReminder(ctx, swarm, agent, false)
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

// TestUnreportedTerminalReminderNeedsUnwatchedPost exercises both kinds of
// publication on the same conversation and the shared claim across replicas.
func TestUnreportedTerminalReminderNeedsUnwatchedPost(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, channel, agent = "unreported-reminder", "#work", "builder"
	primary, secondary := c.replicas[0], c.replicas[1]
	writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(1, swarm, agent)
	join := map[string]any{"channels": []string{channel, "#other"}}
	writer.call("join", join)
	worker.call("join", join)

	ctx := t.Context()
	server := primary.httpServer
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := genwatchclient.NewClient(address.Scheme, address.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
	payload := &genwatch.CollectPayload{Agent: agent, WaitSec: 2, MentionsOnly: true, Limit: 20}
	collected := make(chan error, 1)
	go func() {
		raw, err := client.Collect()(ctx, payload)
		if err == nil {
			delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
			if ok {
				_, err = client.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: agent, Confirmation: delivery.Confirmation})
			} else {
				err = fmt.Errorf("watch returned %T without delivery", raw)
			}
		}
		collected <- err
	}()
	key := "chorus:" + swarm + ":watch:" + agent
	require.Eventually(t, func() bool { return c.rdb.HExists(ctx, key, "owner").Val() }, time.Second, time.Millisecond)
	writer.send(channel, "@builder Arrived with a watch.", 0)
	require.NoError(t, <-collected)

	reported, err := primary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().Add(2*time.Minute), reported.Due, time.Second)
	unreported, err := primary.svc.WatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.True(t, unreported.Due.IsZero(), "a publication while watching cannot schedule input")

	writer.send("#other", "@builder Follow-up after the watch ended.", 0)
	otherField := "unwatched:#other"
	otherEntry, err := c.rdb.HGet(ctx, key, otherField).Result()
	require.NoError(t, err)
	_, otherPublication, ok := strings.Cut(otherEntry, ":")
	require.True(t, ok)
	redisNow, err := c.rdb.Time(ctx).Result()
	require.NoError(t, err)
	due := redisNow.Add(-time.Second)
	require.NoError(t, c.rdb.HSet(ctx, key, otherField,
		fmt.Sprintf("%d:%s", due.UnixMilli(), otherPublication)).Err())
	c.advanceClock(2 * time.Minute)

	// Another channel's post cannot interrupt a terminal that may still be
	// working after the watch printed. The roster still shows the pending read.
	require.Contains(t, writer.call("who", nil), "notified, messages unread")
	unreported, err = primary.svc.WatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.True(t, unreported.Due.IsZero(), "an unread signal blocks the later post's reminder")
	blocked, err := secondary.svc.ClaimWatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	require.Empty(t, blocked, "another replica cannot claim the reminder while the signal is unread")

	read := worker.call("read", nil)
	require.Contains(t, read, "Arrived with a watch.")
	require.Contains(t, read, "Follow-up after the watch ended.")
	unreported, err = secondary.svc.WatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	require.WithinDuration(t, due, unreported.Due, time.Second,
		"reading the signal restores the addressed post's existing reminder")
	worker.call("leave", map[string]any{"channels": []string{"#other"}})

	writer.send(channel, "@builder Arrived with no watch.", 0)
	unreported, err = primary.svc.WatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().Add(30*time.Second), unreported.Due, time.Second)
	claim, err := primary.svc.ClaimWatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.Empty(t, claim, "the new publication gets its own grace period")
	writer.send(channel, "@builder More work without a watch.", 0)
	after, err := primary.svc.WatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.WithinDuration(t, unreported.Due, after.Due, 100*time.Millisecond)

	entry, err := c.rdb.HGet(ctx, key, "unwatched:"+channel).Result()
	require.NoError(t, err)
	post, general, ok := strings.Cut(entry, "|")
	require.True(t, ok)
	_, sequence, ok := strings.Cut(post, ":")
	require.True(t, ok)
	_, generalSequence, ok := strings.Cut(general, ":")
	require.True(t, ok)
	now, err := c.rdb.Time(ctx).Result()
	require.NoError(t, err)
	aged := fmt.Sprintf("%d:%s|%s", now.Add(-time.Second).UnixMilli(), sequence, general)
	require.NoError(t, c.rdb.HSet(ctx, key, "unwatched:"+channel, aged,
		"until", now.Add(-31*time.Second).UnixMilli()).Err())

	// A downgraded daemon can recreate the channel and reuse its sequence
	// while leaving the old unwatched entry. Do this after the replica reads
	// the old record but before it claims the reminder.
	beforeNextRedisCommand(c, "claim", func() {
		require.NoError(t, c.rdb.HSet(ctx, key, channel, "1:"+generalSequence).Err())
	})
	claim, err = primary.svc.ClaimWatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.Empty(t, claim, "the claim must still belong to the original entry")
	unreported, err = secondary.svc.WatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.True(t, unreported.Due.IsZero(), "a reused sequence cannot replace the original entry")

	require.NoError(t, c.rdb.HSet(ctx, key, channel, general).Err())
	claim, err = primary.svc.ClaimWatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	require.NotEmpty(t, claim)
	duplicate, err := secondary.svc.ClaimWatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.Empty(t, duplicate, "both terminal kinds share the same reservation")

	worker.call("leave", map[string]any{"channels": []string{channel}})
	unreported, err = primary.svc.WatchReminder(ctx, swarm, agent, false)
	require.NoError(t, err)
	assert.True(t, unreported.Due.IsZero(), "leaving removes the unwatched publication")
	assert.False(t, c.rdb.HExists(ctx, key, "unwatched:"+channel).Val())
}

// TestReportedTerminalReminderForUnwatchedPost covers an agent whose program
// reports status and that never started a watch. No watch printed a signal
// for its addressed post, so the post itself must schedule the reminder.
func TestReportedTerminalReminderForUnwatchedPost(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, channel, agent = "reported-unwatched", "#work", "builder"
	primary, secondary := c.replicas[0], c.replicas[1]
	writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(1, swarm, agent)
	join := map[string]any{"channels": []string{channel}}
	writer.call("join", join)
	worker.call("join", join)
	ctx := t.Context()

	writer.send(channel, "Unaddressed news.", 0)
	quiet, err := primary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.True(t, quiet.Due.IsZero(), "a post that addresses nobody schedules no reminder")

	writer.send(channel, "@builder Arrived with no watch.", 0)
	reported, err := primary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now().Add(30*time.Second), reported.Due, time.Second,
		"the addressed post gets the grace period before a reminder")
	assert.Zero(t, reported.Unread, "no watch signal is outstanding, so the reminder asks for a watch")
	early, err := primary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.Empty(t, early, "the reminder cannot be claimed during the grace period")

	key := "chorus:" + swarm + ":watch:" + agent
	field := "unwatched:" + channel
	entry, err := c.rdb.HGet(ctx, key, field).Result()
	require.NoError(t, err)
	post, general, ok := strings.Cut(entry, "|")
	require.True(t, ok)
	_, sequence, ok := strings.Cut(post, ":")
	require.True(t, ok)
	now, err := c.rdb.Time(ctx).Result()
	require.NoError(t, err)
	require.NoError(t, c.rdb.HSet(ctx, key, field,
		fmt.Sprintf("%d:%s|%s", now.Add(-time.Second).UnixMilli(), sequence, general)).Err())

	claim, err := secondary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.NotEmpty(t, claim, "a due post gives the idle terminal one reminder")
	duplicate, err := primary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.Empty(t, duplicate, "another replica cannot claim the same reminder")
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

// TestWatchReminderClaimExpiresAndClears advances the clock past a confirmed
// signal's deadline and checks its claim across leave and expiration.
func TestWatchReminderClaimExpiresAndClears(t *testing.T) {
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithOnlineWindow(3 * time.Minute)})
	const swarm, channel, agent = "watch-gap", "#work", "builder"
	primary, secondary := c.replicas[0], c.replicas[1]
	writer, worker := c.newAgent(0, swarm, "lead"), c.newAgent(1, swarm, agent)
	join := map[string]any{"channels": []string{channel, "#other"}}
	writer.call("join", join)
	worker.call("join", join)
	ctx := t.Context()
	server := primary.httpServer
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	watch := genwatchclient.NewClient(
		base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
	)
	signal := func(target string) {
		t.Helper()
		writer.send(target, "@builder new work.", 0)
		raw, err := watch.Collect()(ctx, &genwatch.CollectPayload{
			Agent: agent, From: &target, Limit: 20, MentionsOnly: true,
		})
		require.NoError(t, err)
		delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
		require.True(t, ok)
		_, err = watch.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: agent, Confirmation: delivery.Confirmation})
		require.NoError(t, err)
	}
	signal(channel)
	c.advanceClock(119 * time.Second)
	claim, err := primary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.Empty(t, claim, "119 seconds after signalling")
	c.advanceClock(time.Second)
	claim, err = secondary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.NotEmpty(t, claim, "120 seconds after signalling")
	duplicate, err := primary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.Empty(t, duplicate, "the other replica cannot submit a second reminder")
	// Starting a new watch can signal the same unread message. The first
	// claim still owns that read position after the replacement exits.
	replacementTarget := channel
	_, err = watch.Collect()(ctx, &genwatch.CollectPayload{
		Agent: agent, From: &replacementTarget, WaitSec: 1, Limit: 20, MentionsOnly: true,
	})
	require.NoError(t, err)
	duplicate, err = primary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.Empty(t, duplicate, "starting another watch did not reopen the read")

	worker.call("leave", map[string]any{"channels": []string{channel}})
	r, err := primary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.Empty(t, r.Claim)
	require.True(t, r.Due.IsZero(), "leaving the addressed channel cancels the reminder")
	worker.call("join", join)
	signal("#other")
	c.advanceClock(4 * time.Minute)
	r, err = primary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.True(t, r.Due.IsZero(), "an expired registration cannot receive a reminder")
	res := worker.callWithWatchHint("join", join)
	assert.Contains(t, res, "Run `chorus watch builder` as a background command")
	r, err = primary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	require.True(t, r.Due.IsZero(), "rejoin leaves the expired gap behind")
}

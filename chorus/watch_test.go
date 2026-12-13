// This file tests watch confirmation against the retained message state.
package chorus_test

import (
	"context"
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
	goa "goa.design/goa/v3/pkg"
)

// TestFreshWatchSignalsUnreadAddressedAgain distinguishes a new command from
// another collection in the same command, even when the original
// announcement is saved by a different server.
func TestFreshWatchSignalsUnreadAddressedAgain(t *testing.T) {
	cluster := newTestCluster(t, 2, nil)
	const swarm, channel = "watch-replay", "#work"
	lead, worker := cluster.newAgent(0, swarm, "lead"), cluster.newAgent(1, swarm, "worker")
	channels := map[string]any{"channels": []string{channel, "#other"}}
	lead.call("join", channels)
	worker.call("join", channels)
	lead.send(channel, "Old passive post.", 0)
	lead.send(channel, "@worker saved work.", 0)
	lead.send(channel, "Another old passive post.", 0)
	ctx := t.Context()
	client := func(replica int) *genwatchclient.Client {
		server := cluster.replicas[replica].httpServer
		base, err := url.Parse(server.URL)
		require.NoError(t, err)
		return genwatchclient.NewClient(base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
	}
	first, next := client(0), client(1)
	payload := &genwatch.CollectPayload{Agent: "worker", WaitSec: 1, Limit: 20}
	raw, err := first.Collect()(ctx, payload)
	require.NoError(t, err)
	delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	assert.Equal(t, "#work: 3 new, 1 mentions you. Call read.", delivery.Text)
	_, err = first.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: "worker", Confirmation: delivery.Confirmation})
	require.NoError(t, err)

	raw, err = next.Collect()(ctx, payload)
	require.NoError(t, err)
	_, ok = raw.(*genwatch.CollectResult).Outcome.AsNoMessages()
	require.True(t, ok, "a reconnect or another quiet collection keeps the announced position")
	payload.Fresh = true
	for range 2 {
		raw, err = next.Collect()(ctx, payload)
		require.NoError(t, err)
		replayed, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
		require.True(t, ok, "only a fresh start repeats the addressed signal")
		assert.Equal(t, "#work: 1 new. Call read.", replayed.Text)
		_, err = next.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: "worker", Confirmation: replayed.Confirmation})
		require.NoError(t, err)
		state, err := cluster.replicas[0].svc.WatchReminder(ctx, swarm, "worker", true)
		require.NoError(t, err)
		assert.False(t, state.Due.IsZero(), "the printed replay opened another reminder window")
		state, err = cluster.replicas[0].svc.WatchReminder(ctx, swarm, "worker", false)
		require.NoError(t, err)
		assert.True(t, state.Due.IsZero(), "a printed replay cannot open a gap for an unreported terminal")
	}
	assert.Contains(t, worker.call("read", nil), "saved work.")
	raw, err = next.Collect()(ctx, payload)
	require.NoError(t, err)
	_, ok = raw.(*genwatch.CollectResult).Outcome.AsNoMessages()
	require.True(t, ok, "fresh watches stay quiet after the agent reads the message")

	// A read may leave the reminder owed, but leaving the conversation
	// ends it even if that watch's confirmation arrives after a rejoin.
	lead.send(channel, "@worker later work.", 0)
	raw, err = next.Collect()(ctx, payload)
	require.NoError(t, err)
	late, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	worker.call("leave", map[string]any{"channels": []string{channel}})
	worker.call("join", channels)
	_, err = next.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: "worker", Confirmation: late.Confirmation})
	require.NoError(t, err)
	state, err := cluster.replicas[0].svc.WatchReminder(ctx, swarm, "worker", true)
	require.NoError(t, err)
	assert.True(t, state.Due.IsZero(), "an earlier subscription's confirmation cannot reopen a gap")
}

// TestWatchConfirmation exercises a real server and Redis because stream
// generation and message trimming are storage contracts.
func TestWatchConfirmation(t *testing.T) {
	const allowedOrigin = "http://chorus.example.test"
	cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithStreamMaxLen(2)}, allowedOrigin)
	server := cluster.replicas[0].httpServer
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := genwatchclient.NewClient(
		base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
	)
	ctx := t.Context()
	lead := cluster.newAgent(0, "watch", "lead")
	api := cluster.newAgent(0, "watch", "api")
	channel := "#watch"
	channels := map[string]any{"channels": []string{channel}}
	filter := map[string]any{"from": channel}
	for _, peer := range []*emulatedAgent{lead, api} {
		peer.call("join", channels)
	}

	// Collect signals one summary line and leaves the message unread. The
	// channel can retain newer messages while the signal's last entry is
	// trimmed; confirmation advances only the announced position.
	lead.send(channel, "first", 0)
	delivery, err := client.Collect()(ctx, &genwatch.CollectPayload{Agent: "api", From: &channel, Limit: 2})
	require.NoError(t, err)
	collected, ok := delivery.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	require.Equal(t, "#watch: 1 new. Call read.", collected.Text)
	lead.send(channel, "second", 0)
	lead.send(channel, "third", 0)
	receipt := &genwatch.ConfirmPayload{Agent: "api", Confirmation: collected.Confirmation}
	// An old CLI must not collect or acknowledge a read on the new daemon.
	for _, path := range []string{"/watch/collect", "/watch/confirm"} {
		response, err := server.Client().Post(server.URL+path, "application/json", strings.NewReader("{}"))
		require.NoError(t, err)
		assert.Equal(t, http.StatusNotFound, response.StatusCode, path)
		require.NoError(t, response.Body.Close())
	}
	_, err = client.Confirm()(ctx, receipt)
	require.NoError(t, err)
	view, _ := getView(t, server.URL, "watch", "", 0, http.StatusOK)
	require.Len(t, view.Channels, 1)
	require.Len(t, view.Channels[0].Positions, 2)
	assert.Equal(t, "api", view.Channels[0].Positions[0].Handle)
	assert.Equal(t, 0, view.Channels[0].Positions[0].ReadSeq)

	// The signalled messages are still unread: an ordinary MCP read delivers
	// the retained ones (the first was trimmed at max len 2).
	readOut := api.call("read", filter)
	assert.Contains(t, readOut, "#watch#2 @lead: second")
	assert.Contains(t, readOut, "#watch#3 @lead: third")
	_, err = client.Confirm()(ctx, receipt)
	require.NoError(t, err)
	assert.Equal(t, "none", api.call("read", filter))

	// Recreating the channel returns its sequence to one. An old delivery
	// with the same sequence still belongs to the destroyed stream.
	for _, peer := range []*emulatedAgent{lead, api} {
		peer.call("leave", channels)
	}
	for _, peer := range []*emulatedAgent{lead, api} {
		peer.call("join", channels)
	}
	lead.send(channel, "replacement", 0)
	_, err = client.Confirm()(ctx, receipt)
	require.NoError(t, err)
	assert.Equal(t, "#watch#1 @lead: replacement", api.call("read", filter))

	// Browser requests must meet the same Origin policy as MCP. In particular,
	// a simple cross-origin request can omit Content-Type and skip preflight.
	for _, route := range []struct {
		path   string
		body   string
		status int
	}{
		{"/watch/signal/collect", `{"agent":"api","wait_sec":0,"limit":2,"mentions_only":false}`, http.StatusOK},
		{"/watch/signal/confirm", `{"agent":"api","confirmation":{"swarm":"watch","positions":[{"target":"#watch","after":0,"through":2,"generation":"1"}]}}`, http.StatusNoContent},
	} {
		for _, tc := range []struct {
			name    string
			origins []string
			allowed bool
		}{
			{name: "command-line", allowed: true},
			{name: "allowed browser", origins: []string{allowedOrigin}, allowed: true},
			{name: "foreign browser", origins: []string{"http://foreign.example.test"}},
			{name: "empty Origin", origins: []string{""}},
			{name: "multiple Origins", origins: []string{allowedOrigin, allowedOrigin}},
		} {
			t.Run(route.path+"/"+tc.name, func(t *testing.T) {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+route.path, strings.NewReader(route.body))
				require.NoError(t, err)
				req.Host = "chorus.example.test"
				for _, origin := range tc.origins {
					req.Header.Add("Origin", origin)
				}
				response, err := server.Client().Do(req)
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, response.Body.Close()) })
				want := http.StatusForbidden
				if tc.allowed {
					want = route.status
				}
				assert.Equal(t, want, response.StatusCode)
			})
		}
	}
}

// TestWatchSignalsOnceAndLeavesMessagesUnread proves the watch contract: an
// unconfirmed signal repeats, confirming stops the repeat without marking
// anything read, and a later message signals again.
func TestWatchSignalsOnceAndLeavesMessagesUnread(t *testing.T) {
	cluster := newTestCluster(t, 1, nil)
	server := cluster.replicas[0].httpServer
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := genwatchclient.NewClient(
		base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
	)
	ctx := t.Context()
	const swarm = "watch-signal"
	channel := "#watch"
	lead := cluster.newAgent(0, swarm, "lead")
	api := cluster.newAgent(0, swarm, "api")
	for _, peer := range []*emulatedAgent{lead, api} {
		peer.call("join", map[string]any{"channels": []string{channel}})
	}
	collect := func() (string, *genwatch.WatchConfirmation, bool) {
		result, err := client.Collect()(ctx, &genwatch.CollectPayload{Agent: "api", Limit: 20})
		require.NoError(t, err)
		delivery, ok := result.(*genwatch.CollectResult).Outcome.AsDelivery()
		if !ok {
			return "", nil, false
		}
		return delivery.Text, delivery.Confirmation, true
	}

	lead.send(channel, "@api first", 0)
	lead.send(channel, "second", 0)
	text, confirmation, ok := collect()
	require.True(t, ok)
	assert.Equal(t, "#watch: 2 new, 1 mentions you. Call read.", text)

	// Unconfirmed, the same signal repeats.
	again, _, ok := collect()
	require.True(t, ok)
	assert.Equal(t, text, again)

	// Confirming stops the repeat and leaves both messages unread.
	_, err = client.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: "api", Confirmation: confirmation})
	require.NoError(t, err)
	_, _, ok = collect()
	assert.False(t, ok)

	// The same watcher can rearm while its signal waits for a model turn.
	// A new blocking CLI watch is visible to the dashboard.
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		_, err := client.Collect()(watchCtx, &genwatch.CollectPayload{Agent: "api", WaitSec: 5, Limit: 20})
		if watchCtx.Err() == nil {
			assert.NoError(t, err)
		}
	}()
	require.Eventually(t, func() bool {
		view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
		for _, agent := range view.Agents {
			if agent.Handle == "api" {
				return agent.Watching
			}
		}
		return false
	}, 3*time.Second, 15*time.Millisecond)
	cancel()
	<-waited

	// Another signal counts only the new message even while the first
	// two are still waiting for the same read.
	lead.send(channel, "@api third", 0)
	text, _, ok = collect()
	require.True(t, ok)
	assert.Equal(t, "#watch: 1 new. Call read.", text)

	readOut := api.call("read", map[string]any{"from": channel})
	assert.Contains(t, readOut, "@lead: @api first")
	assert.Contains(t, readOut, "@lead: second")
	assert.Contains(t, readOut, "@lead: @api third")
}

// TestWatchDoesNotSignalJoinBacklog proves the session-start contract: what a
// join already delivered is backlog, and watch signals only newer messages.
func TestWatchDoesNotSignalJoinBacklog(t *testing.T) {
	cluster := newTestCluster(t, 2, nil)
	watchClient := func(replica int) *genwatchclient.Client {
		t.Helper()
		server := cluster.replicas[replica].httpServer
		base, err := url.Parse(server.URL)
		require.NoError(t, err)
		return genwatchclient.NewClient(
			base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
		)
	}
	ctx := t.Context()
	const swarm = "watch-join"
	channel := "#watch"
	lead := cluster.newAgent(0, swarm, "lead")
	api := cluster.newAgent(0, swarm, "api")
	for _, peer := range []*emulatedAgent{lead, api} {
		peer.call("join", map[string]any{"channels": []string{channel}})
	}
	for i := 1; i <= 22; i++ {
		lead.send(channel, fmt.Sprintf("backlog message %02d", i), 0)
	}
	lead.send("@api", "private follow-up", 0)

	// The old session printed and confirmed the signal without reading.
	old := watchClient(0)
	request := &genwatch.CollectPayload{Agent: "api", Limit: 20}
	result, err := old.Collect()(ctx, request)
	require.NoError(t, err)
	delivery, ok := result.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	_, err = old.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: "api", Confirmation: delivery.Confirmation})
	require.NoError(t, err)

	// The new session joins on another daemon. Its preview can show the
	// latest post, but only the bounded unread section counts as delivery.
	api = cluster.newAgent(1, swarm, "api")
	joined := api.call("join", map[string]any{"channels": []string{channel}, "tail": 1})
	preview, unread, found := strings.Cut(joined, "\n--- unread ---\n")
	require.True(t, found)
	assert.Contains(t, preview, "backlog message 22")
	assert.NotContains(t, preview, "backlog message 01")
	assert.Contains(t, unread, "private follow-up")
	assert.Contains(t, unread, "backlog message 01")
	assert.Contains(t, unread, "backlog message 20")
	assert.NotContains(t, unread, "backlog message 21")
	assert.NotContains(t, unread, "backlog message 22")
	assert.Contains(t, unread, "Call read for more unread messages.")

	client := watchClient(1)
	result, err = client.Collect()(ctx, request)
	require.NoError(t, err)
	_, signalled := result.(*genwatch.CollectResult).Outcome.AsDelivery()
	assert.False(t, signalled)
	remaining := api.call("read", map[string]any{})
	assert.Contains(t, remaining, "backlog message 21")
	assert.Contains(t, remaining, "backlog message 22")
	assert.NotContains(t, remaining, "backlog message 20")
	assert.NotContains(t, remaining, "private follow-up")

	lead.send(channel, "after join", 0)
	result, err = client.Collect()(ctx, request)
	require.NoError(t, err)
	delivery, ok = result.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	assert.Equal(t, "#watch: 1 new. Call read.", delivery.Text)
}

// TestSignalledButNotReading proves reachability is judged by behaviour: an
// agent watch signalled over two minutes ago that still has not read shows
// as notified, messages unread in who, on the sender's notice line, and on
// the dashboard, until it reads.
func TestSignalledButNotReading(t *testing.T) {
	cluster := newTestCluster(t, 1, nil)
	server := cluster.replicas[0].httpServer
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := genwatchclient.NewClient(
		base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
	)
	ctx := t.Context()
	const swarm = "watch-signalled"
	channel := "#watch"
	lead := cluster.newAgent(0, swarm, "lead")
	api := cluster.newAgent(0, swarm, "api")
	for _, peer := range []*emulatedAgent{lead, api} {
		peer.call("join", map[string]any{"channels": []string{channel}})
	}
	signal := func(text string) {
		t.Helper()
		lead.send(channel, text, 0)
		result, err := client.Collect()(ctx, &genwatch.CollectPayload{Agent: "api", Limit: 20})
		require.NoError(t, err)
		delivery, ok := result.(*genwatch.CollectResult).Outcome.AsDelivery()
		require.True(t, ok)
		_, err = client.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: "api", Confirmation: delivery.Confirmation})
		require.NoError(t, err)
	}
	signal("@api ping")

	assert.NotContains(t, lead.call("who", map[string]any{}), "notified, messages unread")

	cluster.advanceClock(90 * time.Second)
	signal("@api another ping")
	cluster.advanceClock(time.Minute)
	assert.Contains(t, lead.call("who", map[string]any{}), "@api")
	assert.Contains(t, lead.call("who", map[string]any{}), "notified, messages unread")
	view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
	apiViewed := false
	for _, agent := range view.Agents {
		if agent.Handle == "api" {
			apiViewed = true
			require.NotNil(t, agent.WakeProblem)
			assert.Equal(t, "signalled_not_reading", *agent.WakeProblem)
		}
		if agent.Handle == "lead" {
			require.NotNil(t, agent.WakeProblem)
			assert.Equal(t, "no_wake_route", *agent.WakeProblem)
		}
	}
	assert.True(t, apiViewed)
	assert.Contains(t, lead.call("send", map[string]any{"to": channel, "text": "@api again"}),
		"! notified, messages unread: @api")

	api.call("read", map[string]any{"from": channel})
	assert.NotContains(t, lead.call("who", map[string]any{}), "notified, messages unread")
}

// TestWatchConfirmationRequiresDeliveredPositions checks bounds and membership
// with a real delivery so the stream generation cannot mask a missing guard.
func TestWatchConfirmationRequiresDeliveredPositions(t *testing.T) {
	cluster := newTestCluster(t, 1, nil)
	server := cluster.replicas[0].httpServer
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := genwatchclient.NewClient(
		base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
	)
	ctx := t.Context()
	const swarm = "watch-bounds"
	channel := "#watch"
	lead := cluster.newAgent(0, swarm, "lead")
	api := cluster.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{channel}})
	api.call("join", map[string]any{"channels": []string{channel, "#other"}})
	lead.send(channel, "first", 0)
	lead.send(channel, "second", 0)
	req := &genwatch.CollectPayload{Agent: "api", From: &channel, Limit: 2}
	const stateKey = "map:chorus:" + swarm + ":state:content"
	// Simulate a publisher with a second event in the stream that has not
	// committed its head yet. Only the first event may leave the daemon.
	require.NoError(t, cluster.rdb.HSet(ctx, stateKey, "head:#watch", "1").Err())
	require.NoError(t, cluster.rdb.HIncrBy(ctx, stateKey, "=rev", 1).Err())
	raw, err := client.Collect()(ctx, req)
	require.NoError(t, err)
	delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	require.Len(t, delivery.Confirmation.Positions, 1)
	assert.Equal(t, "#watch: 1 new. Call read.", delivery.Text)
	assert.Equal(t, 1, delivery.Confirmation.Positions[0].Through)

	require.NoError(t, cluster.rdb.HSet(ctx, stateKey, "head:#watch", "2").Err())
	require.NoError(t, cluster.rdb.HIncrBy(ctx, stateKey, "=rev", 1).Err())
	confirm := client.Confirm()
	for _, tc := range []struct {
		name    string
		swarm   string
		target  string
		after   int
		through int
		refused bool
	}{
		{name: "advances announced past the delivered position", swarm: swarm, target: channel, after: 1, through: 2},
		{name: "passes the published head", swarm: swarm, target: channel, through: 3},
		{name: "backs up the announced position", swarm: swarm, target: channel, after: 1, through: 1, refused: true},
		{name: "another swarm", swarm: "elsewhere", target: channel, through: 1, refused: true},
		{name: "another agent's inbox", swarm: swarm, target: "@lead", through: 1, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := confirm(ctx, &genwatch.ConfirmPayload{
				Agent: "api",
				Confirmation: &genwatch.WatchConfirmation{
					Swarm: tc.swarm,
					Positions: []*genwatch.WatchPosition{{
						Target: tc.target, After: tc.after, Through: tc.through,
						Generation: delivery.Confirmation.Positions[0].Generation,
					}},
				},
			})
			if tc.refused {
				var rejected *goa.ServiceError
				require.ErrorAs(t, err, &rejected)
				assert.Equal(t, "invalid_caller", rejected.Name)
			} else {
				require.NoError(t, err)
			}
		})
	}
	assert.Equal(t, "#watch#1 @lead: first\n#watch#2 @lead: second", api.call("read", map[string]any{"from": channel}))

	api.call("leave", map[string]any{"channels": []string{channel}})
	_, err = confirm(ctx, &genwatch.ConfirmPayload{Agent: "api", Confirmation: delivery.Confirmation})
	require.NoError(t, err)
	subscribedCursor, err := cluster.rdb.HExists(ctx, stateKey, "cur:api:#watch").Result()
	require.NoError(t, err)
	assert.False(t, subscribedCursor, "confirming after leave cannot recreate a removed read position")
	announced, err := cluster.rdb.HExists(ctx, stateKey, "ann:api:#watch").Result()
	require.NoError(t, err)
	assert.False(t, announced, "confirming after leave cannot recreate a removed announced position")
}

// This file exercises terminal claims from Chorus's HTTP entry points.
package chorus_test

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	genchorus "github.com/goadesign/chorus/gen/chorus"
	genviewclient "github.com/goadesign/chorus/gen/http/view/client"
	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genview "github.com/goadesign/chorus/gen/view"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goahttp "goa.design/goa/v3/http"
	goa "goa.design/goa/v3/pkg"
)

// terminalInventory returns stable terminal records and applies the same
// partial label writes as Herdr. The test server and the test share it.
type terminalInventory struct {
	// mu serializes label writes and snapshots across HTTP handlers.
	mu sync.Mutex
	// records owns label maps; writes replace them so earlier snapshots stay valid.
	records map[string]hcdriver.Terminal
	// unavailable models a stopped Herdr core while the Chorus server stays up.
	unavailable bool
}

// presenceTerminals observes the same records used by the real watch handler.
// It captures any reminder the driver would have submitted.
type presenceTerminals struct {
	*terminalInventory
	pastes chan string
	lists  atomic.Int64
}

// pausedTerminalLookup holds a claimed read after it resolved its registration.
type pausedTerminalLookup struct {
	*terminalInventory
	started chan struct{}
	resume  chan struct{}
}

// pausedRegistrationRefresh can hold a driver's refresh before it reaches
// the real service and updates the agent's saved registration.
type pausedRegistrationRefresh struct {
	*chorus.Service
	// started reports that the driver reached the refresh call.
	started chan<- struct{}
	// resume releases the held refresh and all subsequent calls.
	resume <-chan struct{}
}

// RefreshTerminalRegistration forwards the driver's refresh after the test
// releases its hold. Cancelling the driver also unblocks a paused call.
func (f pausedRegistrationRefresh) RefreshTerminalRegistration(
	ctx context.Context, swarm, handle string, observed hcdriver.Terminal,
) error {
	select {
	case f.started <- struct{}{}:
	default:
	}
	select {
	case <-f.resume:
		return f.Service.RefreshTerminalRegistration(ctx, swarm, handle, observed)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestIdleTerminalReadsSignalAfterWatchEnds leaves a printed signal unread
// and verifies Chorus only types the reminder once no watch is running.
func TestIdleTerminalReadsSignalAfterWatchEnds(t *testing.T) {
	const swarm, agent = "idle-signal", "builder"
	ctx := t.Context()
	term := testAgentTerminal("t1", 73)
	term.Status = &hcdriver.Status{State: "idle"}
	hc := &presenceTerminals{
		terminalInventory: &terminalInventory{records: map[string]hcdriver.Terminal{term.Address: term}},
		pastes:            make(chan string, 2),
	}
	bindings := hcdriver.NewBindings(hc, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	primary, secondary := c.replicas[0], c.replicas[1]
	server := primary.httpServer
	server.Client().Transport = claimedTerminalTransport{
		RoundTripper: server.Client().Transport,
		address:      term.Address,
	}
	worker, writer := c.newAgent(0, swarm, agent), c.newAgent(1, swarm, "lead")
	join := map[string]any{"channels": []string{"#work", "#other"}}
	worker.call("join", join)
	writer.call("join", join)
	writer.send("#work", "@builder Start the work.", 0)

	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	watch := genwatchclient.NewClient(
		base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
	)
	raw, err := watch.Collect()(ctx, &genwatch.CollectPayload{
		Agent: agent, MentionsOnly: true, Limit: 20, WaitSec: 1,
	})
	require.NoError(t, err)
	delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	_, err = watch.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: agent, Confirmation: delivery.Confirmation})
	require.NoError(t, err)

	// A new watch on another channel owns the live lease, while the first
	// signal still points to a message in #work that the client has not read.
	watchCtx, stopWatch := context.WithCancel(ctx)
	watchDone := make(chan error, 1)
	other := "#other"
	go func() {
		defer close(watchDone)
		_, err := watch.Collect()(watchCtx, &genwatch.CollectPayload{
			Agent: agent, From: &other, MentionsOnly: true, Limit: 20, WaitSec: 10,
		})
		watchDone <- err
	}()
	t.Cleanup(func() { stopWatch(); <-watchDone })
	key := "chorus:" + swarm + ":watch:" + agent
	require.Eventually(t, func() bool {
		until, err := c.rdb.HGet(ctx, key, "until").Int64()
		return err == nil && until > time.Now().UnixMilli()
	}, time.Second, 10*time.Millisecond)
	c.advanceClock(119 * time.Second)
	claim, err := secondary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.Empty(t, claim, "the unread signal is inside the two-minute window")
	c.advanceClock(time.Second)
	claim, err = secondary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.Empty(t, claim, "an active watch prevents claiming an old unread signal")
	state, err := secondary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.True(t, state.Due.IsZero() || state.Due.After(time.Now()), "an active watch cannot be due for a reminder")

	driverCtx, stopDriver := context.WithCancel(ctx)
	driverDone := make(chan struct{})
	go func() {
		defer close(driverDone)
		hcdriver.Run(driverCtx, hc, primary.svc, bindings, 5*time.Minute)
	}()
	t.Cleanup(func() { stopDriver(); <-driverDone })
	require.Eventually(t, func() bool { return hc.lists.Load() >= 2 }, time.Second, 10*time.Millisecond)
	assert.Empty(t, hc.pastes, "Herdr received no input during the running watch")
	stopWatch()
	<-watchDone
	select {
	case prompt := <-hc.pastes:
		assert.Contains(t, prompt, "[Chorus] 1 new message: call read")
	case <-time.After(2 * time.Second):
		t.Fatal("the idle terminal did not receive a reminder for its unread signal")
	}
	claim, err = secondary.svc.ClaimWatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.Empty(t, claim, "the other server cannot claim the same unread signal")
	assert.Contains(t, worker.call("read", nil), "Start the work.")
	state, err = secondary.svc.WatchReminder(ctx, swarm, agent, true)
	require.NoError(t, err)
	assert.True(t, state.Due.IsZero(), "reading satisfies the reminder")
}

// unverifiedProcessIdentity models a system that can check a PID but cannot
// verify its process start time.
func unverifiedProcessIdentity(int) string { return "" }

// TestWatchBoundChildKeepsItsRegistration uses an unreported agent whose
// terminal root is a shell. Only the bound child's lifetime keeps it present.
func TestWatchBoundChildKeepsItsRegistration(t *testing.T) {
	const swarm, channel, agent = "terminal-presence", "#work", "api"
	const onlineWindow = 2 * time.Second
	term := testAgentTerminal("t1", 73)
	shellPID := 5
	term.PID = &shellPID
	hc := &presenceTerminals{
		terminalInventory: &terminalInventory{records: map[string]hcdriver.Terminal{term.Address: term}},
		pastes:            make(chan string, 2),
	}
	var live atomic.Bool
	live.Store(true)
	bindings := hcdriver.NewBindings(hc, "zsh", func(pid int) bool {
		return pid == shellPID || (pid == 73 && live.Load())
	}, func(pid int) string {
		if pid == 73 && live.Load() {
			return "agent-start"
		}
		return ""
	})
	c := newTestCluster(t, 1, []chorus.Option{
		chorus.WithTerminalBindings(bindings), chorus.WithOnlineWindow(onlineWindow),
	})
	server := c.replicas[0].httpServer
	worker := c.newAgent(0, swarm, agent)
	writer := c.newAgent(0, swarm, "lead")
	join := map[string]any{"channels": []string{channel}}
	worker.call("join", join)
	writer.call("join", join)
	writer.send(channel, "@api saved work.", 0)

	ctx := t.Context()
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	httpClient := *server.Client()
	httpClient.Transport = claimedTerminalTransport{RoundTripper: httpClient.Transport, address: term.Address}
	watcher := genwatchclient.NewClient(base.Scheme, base.Host, &httpClient, goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
	raw, err := watcher.Collect()(ctx, &genwatch.CollectPayload{Agent: agent, WaitSec: 1, MentionsOnly: true, Limit: 20})
	require.NoError(t, err)
	delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	_, err = watcher.Confirm()(ctx, &genwatch.ConfirmPayload{Agent: agent, Confirmation: delivery.Confirmation})
	require.NoError(t, err)
	current, found, err := hc.Terminal(ctx, term.Address)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "73", current.Labels["chorus.bound"])
	require.Equal(t, "73:agent-start", current.Labels["chorus.process-start"])
	require.Nil(t, current.Status)

	initialSeen := c.currentTime().Unix()
	c.advanceClock(time.Second)
	started, resume := make(chan struct{}, 1), make(chan struct{})
	service := c.replicas[0].svc
	refresh := pausedRegistrationRefresh{Service: service, started: started, resume: resume}
	driverCtx, cancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		hcdriver.Run(driverCtx, hc, refresh, bindings, onlineWindow)
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
	// Hold the first refresh before it can save, even though both the
	// subscription and the refresh have already listed the terminal.
	select {
	case <-started:
	case <-time.After(4 * time.Second):
		t.Fatal("the driver did not start refreshing the child's registration")
	}
	firstView, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
	require.NotEmpty(t, firstView.Agents)
	require.Equal(t, initialSeen, firstView.Agents[0].LastSeen)
	close(resume)

	viewClient := genviewclient.NewClient(
		base.Scheme, base.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false, nil, nil,
	)
	// Observe the saved timestamp before advancing the test clock again.
	for _, advance := range []time.Duration{0, time.Second, time.Second} {
		c.advanceClock(advance)
		wantSeen := c.currentTime().Unix()
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			readCtx, stopReading := context.WithTimeout(ctx, time.Second)
			defer stopReading()
			result, err := viewClient.View()(readCtx, &genview.ViewPayload{Swarm: swarm})
			if !assert.NoError(check, err) {
				return
			}
			view := result.(*genview.SwarmView)
			if assert.NotEmpty(check, view.Agents) {
				assert.Equal(check, agent, view.Agents[0].Handle, "the running child is missing from the roster")
				assert.Equal(check, wantSeen, view.Agents[0].LastSeenUnix)
				assert.False(check, view.Agents[0].WatchingOnThisServer, "the registration check does not start a watch")
			}
		}, 4*time.Second, 10*time.Millisecond)
	}
	cancel()
	<-stopped
	assert.Empty(t, hc.pastes, "the closed watch already signalled the addressed publication")

	// Try refreshing at the service boundary when the bound child exits and
	// when it comes back too late. The driver can skip these attempts.
	lastSeen := c.currentTime().Unix()
	live.Store(false)
	c.advanceClock(time.Second)
	require.NoError(t, service.RefreshTerminalRegistration(ctx, swarm, agent, current))
	view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
	require.NotEmpty(t, view.Agents)
	require.Equal(t, agent, view.Agents[0].Handle, "a recent registration still has time left")
	assert.Equal(t, lastSeen, view.Agents[0].LastSeen)

	c.advanceClock(2 * time.Second)
	live.Store(true)
	require.NoError(t, service.RefreshTerminalRegistration(ctx, swarm, agent, current))
	view, _ = getView(t, server.URL, swarm, "", 0, http.StatusOK)
	assert.True(t, slices.ContainsFunc(view.Departed, func(member viewDeparted) bool {
		return member.Handle == agent && member.Gone == "expired"
	}), "an expired registration stays expired even when the process can be verified again")
}

// TestAssignedTerminalCanReplaceItsWatch proves a restarted assigned
// terminal receives the reply using the original handle and read position.
func TestAssignedTerminalCanReplaceItsWatch(t *testing.T) {
	const swarm = "assigned-work"
	old := testAgentTerminal("t1", 11)
	old.Labels = map[string]string{
		"chorus.swarm": swarm, "chorus.handle": "api", hcdriver.AssignedIdentityLabel: "true",
	}
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{"t1": old}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	server := cluster.replicas[0].httpServer
	client := server.Client()
	underlying := client.Transport
	api := cluster.newAgent(0, swarm, "api")
	peer := cluster.newAgent(0, swarm, "peer")
	join := map[string]any{"channels": []string{"#work"}}
	peer.call("join", join)
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t1"}
	assert.Contains(t, api.callWithWatchHint("join", join), "Run `chorus watch api` as a background command")
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	collect := func(address string) goa.Endpoint {
		local := &http.Client{Transport: claimedTerminalTransport{RoundTripper: underlying, address: address}}
		return genwatchclient.NewClient(base.Scheme, base.Host, local, goahttp.RequestEncoder, goahttp.ResponseDecoder, false).Collect()
	}
	oldRead := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		_, err := collect("t1")(ctx, &genwatch.CollectPayload{Agent: "api", WaitSec: 4, Limit: 1, MentionsOnly: true})
		oldRead <- err
	}()
	require.Eventually(t, func() bool {
		view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
		for _, agent := range view.Agents {
			if agent.Handle == "api" {
				return agent.Watching
			}
		}
		return false
	}, time.Second, 10*time.Millisecond)

	replacement := testAgentTerminal("t2", 22)
	replacement.Labels = maps.Clone(old.Labels)
	inventory.mu.Lock()
	inventory.records["t2"] = replacement
	inventory.mu.Unlock()
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t2"}
	api.callExpectingError("join", join)
	cluster.newAgent(0, swarm, "api-2").callExpectingError("join", join)
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t1"}
	api.send("#work", "The original can still work", 0)
	assert.Equal(t, "none", api.call("read", map[string]any{}))

	inventory.mu.Lock()
	delete(inventory.records, "t1")
	inventory.mu.Unlock()
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t2"}
	assert.Contains(t, api.call("join", join), "joined #work")
	_, err = collect("t1")(ctx, &genwatch.CollectPayload{Agent: "api", WaitSec: 4, Limit: 1, MentionsOnly: true})
	require.ErrorContains(t, err, "belongs to terminal t2")
	newRead := make(chan error, 1)
	newDelivery := make(chan string, 1)
	go func() {
		result, err := collect("t2")(ctx, &genwatch.CollectPayload{Agent: "api", WaitSec: 4, Limit: 1, MentionsOnly: true})
		if err == nil {
			if delivery, ok := result.(*genwatch.CollectResult).Outcome.AsDelivery(); ok {
				newDelivery <- delivery.Text
			}
		}
		newRead <- err
	}()
	select {
	case err := <-oldRead:
		require.ErrorContains(t, err, "the assigned watch terminal ended")
	case <-time.After(time.Second):
		t.Fatal("ended terminal's watch still held the slot")
	}
	client.Transport = underlying
	peer.send("@api", "Reply for the replacement", 0)
	select {
	case err := <-newRead:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("replacement did not receive the reply")
	}
	select {
	case message := <-newDelivery:
		assert.Contains(t, message, "@api: 1 new. Call read.")
		assert.Contains(t, api.call("read", map[string]any{}), "Reply for the replacement")
	default:
		t.Fatal("replacement read returned without the reply")
	}
}

// TestAssignedTerminalTakesOverUnverifiedWait covers reconnection after
// Chorus loses its watch state, and a send whose message was already saved.
func TestAssignedTerminalTakesOverUnverifiedWait(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sending       bool
		committedRead bool
	}{
		{name: "read"},
		{name: "send", sending: true},
		{name: "read with a committed cursor", committedRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const swarm = "replacement-watch"
			terminal := testAgentTerminal("t2", 22)
			terminal.Labels = map[string]string{
				"chorus.swarm": swarm, "chorus.handle": "api", hcdriver.AssignedIdentityLabel: "true",
			}
			inventory := &terminalInventory{}
			bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
			cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithTerminalBindings(bindings)})
			replica := cluster.replicas[0]
			cluster.newAgent(0, swarm, "api").call("join", map[string]any{"channels": []string{"#work"}})
			joinedAt := cluster.currentTime().Unix()
			cluster.advanceClock(20 * time.Second)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			type readMarker struct{}
			oldCtx := context.WithValue(ctx, readMarker{}, true)
			type outcome struct {
				text *genchorus.TextResult
				err  error
			}
			previous := make(chan outcome, 1)
			go func() {
				var got outcome
				if tc.sending {
					got.text, got.err = replica.svc.Send(oldCtx, &genchorus.SendPayload{
						Agent: "api", To: "#work", Text: "Already published", WaitSec: 3,
					})
				} else {
					got.text, got.err = replica.svc.Read(oldCtx, &genchorus.ReadPayload{Agent: "api", WaitSec: 3})
				}
				previous <- got
			}()
			server := replica.httpServer
			require.Eventually(t, func() bool {
				view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
				return view.Agents[0].LastSeen > joinedAt &&
					(!tc.sending || len(view.Channels[0].Messages) == 1)
			}, time.Second, 10*time.Millisecond, "the old request holds the slot before the terminal is assigned")
			var oldWait context.Context
			cursorSaved := make(chan struct{})
			finishRead := make(chan struct{})
			finish := sync.OnceFunc(func() { close(finishRead) })
			defer finish()
			if tc.committedRead {
				match := func(ctx context.Context) bool { return ctx.Value(readMarker{}) == true }
				selected := make(chan context.Context, 1)
				cluster.rdb.AddHook(&redisFault{
					arg: "pulse:stream:chorus:" + swarm + ":dm:api:lifecycle", match: match,
					after: func(ctx context.Context) { selected <- ctx },
				})
				cluster.rdb.AddHook(&redisFault{
					arg: "cur:api:@api", match: match,
					after: func(context.Context) {
						close(cursorSaved)
						select {
						case <-finishRead:
						case <-ctx.Done():
						}
					},
				})
				postLocalMessage(t, server.URL, swarm, "you", "human", "@api", "Selected before takeover", "")
				select {
				case oldWait = <-selected:
				case <-ctx.Done():
					t.Fatal("the waiting read did not select the message")
				}
				select {
				case <-cursorSaved:
				case <-ctx.Done():
					t.Fatal("the selected message's cursor was not saved")
				}
			}
			inventory.mu.Lock()
			inventory.records = map[string]hcdriver.Terminal{"t2": terminal}
			inventory.mu.Unlock()
			base, err := url.Parse(server.URL)
			require.NoError(t, err)
			client := server.Client()
			client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: "t2"}
			collect := genwatchclient.NewClient(
				base.Scheme, base.Host, client, goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
			).Collect()
			first := make(chan error, 1)
			delivered := make(chan string, 1)
			go func() {
				result, err := collect(ctx, &genwatch.CollectPayload{Agent: "api", WaitSec: 3, Limit: 1, MentionsOnly: true})
				if err == nil {
					if delivery, ok := result.(*genwatch.CollectResult).Outcome.AsDelivery(); ok {
						delivered <- delivery.Text
					}
				}
				first <- err
			}()
			if tc.committedRead {
				select {
				case <-oldWait.Done():
					finish()
				case <-ctx.Done():
					t.Fatal("the replacement did not end the old wait")
				}
			}
			select {
			case got := <-previous:
				if tc.sending || tc.committedRead {
					require.NoError(t, got.err)
					require.NotNil(t, got.text)
					require.Len(t, got.text.Content, 1)
					text, ok := got.text.Content[0].Content.AsText()
					require.True(t, ok)
					if tc.sending {
						assert.Contains(t, text.Text, "sent #work#1")
					} else {
						assert.Contains(t, text.Text, "Selected before takeover")
					}
				} else {
					require.ErrorContains(t, got.err, "another watch took over")
				}
			case <-time.After(time.Second):
				t.Fatal("the unverified request kept the slot")
			}
			postLocalMessage(t, server.URL, swarm, "you", "human", "@api", "Only the replacement should read this", "")
			select {
			case err := <-first:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("the replacement did not receive its reply")
			}
			select {
			case text := <-delivered:
				assert.Contains(t, text, "@api: 1 new. Call read.")
				assert.NotContains(t, text, "Selected before takeover")
			default:
				t.Fatal("the replacement returned with no delivery")
			}
		})
	}
}

// TestInheritedTerminalIDKeepsWorking covers programs launched outside Herdr
// from a parent whose environment still contains a removed terminal address.
func TestInheritedTerminalIDKeepsWorking(t *testing.T) {
	for _, core := range []struct {
		name        string
		unavailable bool
	}{
		{name: "core running"},
		{name: "core stopped", unavailable: true},
	} {
		t.Run(core.name, func(t *testing.T) {
			const swarm = "inherited-terminal"
			inventory := &terminalInventory{unavailable: core.unavailable}
			bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
			cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithTerminalBindings(bindings)})
			server := cluster.replicas[0].httpServer
			peer := cluster.newAgent(0, swarm, "peer")
			api := cluster.newAgent(0, swarm, "api")
			join := map[string]any{"channels": []string{"#work"}}
			peer.call("join", join)

			client := server.Client()
			underlying := client.Transport
			client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t1"}
			require.Contains(t, api.call("join", join), "joined #work")
			require.Contains(t, api.call("send", map[string]any{
				"to": "#work", "text": "The editor is ready",
			}), "sent #work")
			require.Equal(t, "none", api.call("read", map[string]any{}))
			base, err := url.Parse(server.URL)
			require.NoError(t, err)
			collect := genwatchclient.NewClient(
				base.Scheme, base.Host, client, goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
			).Collect()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			read := make(chan error, 1)
			deliveries := make(chan string, 1)
			go func() {
				raw, err := collect(ctx, &genwatch.CollectPayload{Agent: "api", WaitSec: 2, Limit: 1, MentionsOnly: true})
				if err == nil {
					if delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery(); ok {
						deliveries <- delivery.Text
					}
				}
				read <- err
			}()
			require.Eventually(t, func() bool {
				view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
				for _, agent := range view.Agents {
					if agent.Handle == "api" {
						return agent.Watching
					}
				}
				return false
			}, time.Second, 10*time.Millisecond, "the inherited address can start a blocking watch")
			// The peer publishes on a second HTTP client without an inherited
			// claim. The running watch's transport stays immutable.
			postLocalMessage(t, server.URL, swarm, "you", "human", "@api", "Reply for the editor", "")
			select {
			case err := <-read:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("the editor did not receive a direct reply")
			}
			select {
			case text := <-deliveries:
				assert.Contains(t, text, "@api: 1 new. Call read.")
			default:
				t.Fatal("the editor received no delivery")
			}
		})
	}
}

// TestWatchChecksItsTerminalWhenHerdrReturns covers a watch that started
// during an outage, before Chorus could recognize the terminal's assignment.
func TestWatchChecksItsTerminalWhenHerdrReturns(t *testing.T) {
	const swarm = "recover-terminal"
	terminal := testAgentTerminal("t1", 11)
	terminal.Labels = map[string]string{
		"chorus.swarm": swarm, "chorus.handle": "owner", hcdriver.AssignedIdentityLabel: "true",
	}
	inventory := &terminalInventory{
		unavailable: true, records: map[string]hcdriver.Terminal{"t1": terminal},
	}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	cluster := newTestCluster(t, 1, []chorus.Option{
		chorus.WithTerminalBindings(bindings), chorus.WithOnlineWindow(2 * time.Second),
	})
	server := cluster.replicas[0].httpServer
	cluster.newAgent(0, swarm, "api").call("join", map[string]any{"channels": []string{"#work"}})
	client := server.Client()
	client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: "t1"}
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	collect := genwatchclient.NewClient(
		base.Scheme, base.Host, client, goahttp.RequestEncoder, goahttp.ResponseDecoder, false,
	).Collect()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	read := make(chan error, 1)
	go func() {
		_, err := collect(ctx, &genwatch.CollectPayload{Agent: "api", WaitSec: 3, Limit: 1, MentionsOnly: true})
		read <- err
	}()
	require.Eventually(t, func() bool {
		view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
		return len(view.Agents) == 1 && view.Agents[0].Watching
	}, time.Second, 10*time.Millisecond, "an unavailable terminal can start a watch")
	inventory.mu.Lock()
	inventory.unavailable = false
	inventory.mu.Unlock()
	select {
	case err := <-read:
		require.ErrorContains(t, err, "the main agent must use @owner")
	case <-ctx.Done():
		t.Fatal("the wrong handle kept its watch after Herdr returned")
	}
}

// TestTerminalClaimsFollowMCPMembership verifies the daemon owns the terminal
// from join through the final leave and refuses the same handle in another pane.
func TestTerminalClaimsFollowMCPMembership(t *testing.T) {
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{
		"t1": testAgentTerminal("t1", 11),
		"t2": testAgentTerminal("t2", 22),
	}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	server := cluster.replicas[0].httpServer
	client := server.Client()
	underlying := client.Transport
	selectTerminal := func(address string) {
		client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: address}
	}
	labels := func(address string) map[string]string {
		term, found, err := inventory.Terminal(t.Context(), address)
		require.NoError(t, err)
		require.True(t, found)
		return term.Labels
	}
	const swarm = "terminal-claims"
	api := cluster.newAgent(0, swarm, "api")
	join := map[string]any{"channels": []string{"#work", "#other"}}
	selectTerminal("t1")
	result := api.callWithWatchHint("join", join)
	assert.Contains(t, result, "joined #work")
	assert.Contains(t, result, "Run `chorus watch api` as a background command")
	assert.Equal(t, map[string]string{"chorus.swarm": swarm, "chorus.handle": "api", "chorus.bound": "11"}, labels("t1"))
	send := map[string]any{"to": "#work", "text": "ready"}
	assert.Contains(t, api.call("send", send), "Run `chorus watch api` as a background command")

	// The shared watch fact stays available when Herdr cannot read the terminal.
	inventory.mu.Lock()
	inventory.unavailable = true
	inventory.mu.Unlock()
	duringOutage := api.call("send", send)
	assert.Contains(t, duringOutage, "sent #work#2")
	assert.Contains(t, duringOutage, "Run `chorus watch api` as a background command")
	inventory.mu.Lock()
	inventory.unavailable = false
	inventory.mu.Unlock()

	// An attached client can have an inherited address that Herdr no longer
	// recognizes. It must not get wake instructions for the owner in t1.
	selectTerminal("t9")
	assert.Contains(t, api.callWithWatchHint("join", join), "Run `chorus watch api` as a background command")
	assert.Contains(t, api.call("send", send), "Run `chorus watch api` as a background command")
	assert.Equal(t, "api", labels("t1")["chorus.handle"])

	selectTerminal("t2")
	api.callExpectingError("join", join)
	status, body := collectForTerminal(t, server.URL, client)
	assert.Equal(t, http.StatusConflict, status)
	assert.Contains(t, body, "api is already bound to terminal t1")
	assert.Empty(t, labels("t2"))
	api.callExpectingError("leave", map[string]any{"channels": []string{"#work", "#other"}})
	assert.Equal(t, "api", labels("t1")["chorus.handle"], "the refused pane cannot clear the owner's labels")
	api.callExpectingError("join", join)

	selectTerminal("t1")
	assert.Equal(t, "left #other", api.call("leave", map[string]any{"channels": []string{"#other"}}))
	assert.Equal(t, "api", labels("t1")["chorus.handle"])
	assert.Equal(t, "left #work", api.call("leave", map[string]any{"channels": []string{"#work"}}))
	assert.Empty(t, labels("t1"))

	// A participant that first joined over plain HTTP can identify its terminal
	// on any subsequent tool call or on its first CLI watch.
	for _, operation := range []string{"who", "send", "read", "watch"} {
		t.Run(operation, func(t *testing.T) {
			client.Transport = underlying
			api.call("join", map[string]any{"channels": []string{"#work"}})
			require.Empty(t, labels("t1"))
			selectTerminal("t1")
			switch operation {
			case "send":
				api.call("send", map[string]any{"to": "#work", "text": "ready"})
			case "watch":
				status, body := collectForTerminal(t, server.URL, client)
				assert.Equal(t, http.StatusOK, status)
				assert.Contains(t, body, "none")
			default:
				api.call(operation, map[string]any{})
			}
			assert.Equal(t, "api", labels("t1")["chorus.handle"])
			api.call("leave", map[string]any{"channels": []string{"#work"}})
		})
	}
}

// TestEitherLiveMatchingTerminalCanLeave covers an idle launcher pane whose
// handle was claimed by another pane before the launcher pane started an agent.
func TestEitherLiveMatchingTerminalCanLeave(t *testing.T) {
	for _, leaving := range []string{"t1", "t2"} {
		t.Run(leaving, func(t *testing.T) {
			const swarm = "launcher-overlap"
			launcher := testAgentTerminal("t1", 11)
			launcher.Foreground = &hcdriver.Foreground{PID: 11, Argv: []string{"zsh"}}
			launcher.Labels = map[string]string{"chorus.swarm": swarm, "chorus.handle": "api"}
			inventory := &terminalInventory{records: map[string]hcdriver.Terminal{
				"t1": launcher, "t2": testAgentTerminal("t2", 22),
			}}
			bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
			cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithTerminalBindings(bindings)})
			api := cluster.newAgent(0, swarm, "api")
			client := cluster.replicas[0].httpServer.Client()
			underlying := client.Transport
			channels := map[string]any{"channels": []string{"#work"}}
			client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t2"}
			require.Contains(t, api.call("join", channels), "joined #work")
			client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t1"}
			api.callExpectingError("leave", channels)
			inventory.mu.Lock()
			launcher.Foreground = &hcdriver.Foreground{PID: 12, Argv: []string{"agent"}}
			inventory.records["t1"] = launcher
			inventory.mu.Unlock()
			require.Contains(t, api.call("join", channels), "joined #work")

			client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: leaving}
			assert.Equal(t, "left #work", api.call("leave", channels))
			managed, _, err := inventory.Terminal(t.Context(), "t2")
			require.NoError(t, err)
			assert.Empty(t, managed.Labels)
			launcherAfter, _, err := inventory.Terminal(t.Context(), "t1")
			require.NoError(t, err)
			assert.Equal(t, launcher.Labels, launcherAfter.Labels)
		})
	}
}

// TestTerminalRebindsAfterItsAgentChangesSwarm follows one running terminal
// whose agent expires, registers without a claim, then watches in another swarm.
func TestTerminalRebindsAfterItsAgentChangesSwarm(t *testing.T) {
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{
		"t1": testAgentTerminal("t1", 11), "t2": testAgentTerminal("t2", 22),
	}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	cluster := newTestCluster(t, 1, []chorus.Option{
		chorus.WithTerminalBindings(bindings), chorus.WithOnlineWindow(2 * time.Minute),
	})
	client := cluster.replicas[0].httpServer.Client()
	underlying := client.Transport
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t1"}
	channels := map[string]any{"channels": []string{"#work"}}
	cluster.newAgent(0, "first", "api").call("join", channels)
	inventory.mu.Lock()
	bound := inventory.records["t1"]
	bound.Foreground = nil
	inventory.records["t1"] = bound
	inventory.mu.Unlock()
	cluster.advanceClock(3 * time.Minute)
	api := cluster.newAgent(0, "second", "api")
	client.Transport = underlying
	api.call("join", channels)
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t1"}
	status, body := collectForTerminal(t, cluster.replicas[0].httpServer.URL, client)
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, "none")
	term, _, err := inventory.Terminal(t.Context(), "t1")
	require.NoError(t, err)
	assert.Equal(t, "second", term.Labels["chorus.swarm"])
	assert.Equal(t, "11", term.Labels["chorus.bound"])
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t2"}
	api.callExpectingError("join", channels)
}

// TestTerminalClaimDoesNotOutliveConcurrentLeave pauses a claiming read at
// Herdr and starts a leave on another replica. The leave cannot clear the
// registration while that read might still put labels on the terminal.
func TestTerminalClaimDoesNotOutliveConcurrentLeave(t *testing.T) {
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{"t1": testAgentTerminal("t1", 11)}}
	lookup := &pausedTerminalLookup{terminalInventory: inventory, started: make(chan struct{}), resume: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(lookup.resume) })
	defer resume()
	bindings := hcdriver.NewBindings(lookup, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	cluster := newTestCluster(t, 2, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	api, other := cluster.newAgent(0, "leave-during-bind", "api"), cluster.newAgent(1, "leave-during-bind", "api")
	channels := map[string]any{"channels": []string{"#work"}}
	api.call("join", channels)
	client := cluster.replicas[0].httpServer.Client()
	client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: "t1"}
	read, left := make(chan string, 1), make(chan string, 1)
	go func() { read <- api.call("read", map[string]any{}) }()
	select {
	case <-lookup.started:
	case <-time.After(3 * time.Second):
		t.Fatal("the claiming read did not reach Herdr")
	}

	const holders = "semaphore:chorus:participant:api:holders"
	count, err := cluster.rdb.ZCard(t.Context(), holders).Result()
	require.NoError(t, err)
	assert.EqualValues(t, 1, count, "the read holds the registration while Herdr has not answered")
	waiting := make(chan struct{})
	beforeNextRedisCommand(cluster, holders, func() { close(waiting) })
	go func() { left <- other.call("leave", channels) }()
	select {
	case <-waiting:
	case <-time.After(3 * time.Second):
		t.Fatal("the leave did not attempt to take the same lease")
	}
	resume()
	select {
	case out := <-read:
		assert.Equal(t, "none", out)
	case <-time.After(3 * time.Second):
		t.Fatal("the read did not finish after Herdr answered")
	}
	select {
	case out := <-left:
		assert.Equal(t, "left #work", out)
	case <-time.After(3 * time.Second):
		t.Fatal("the leave did not finish after the claiming read")
	}
	term, _, err := inventory.Terminal(t.Context(), "t1")
	require.NoError(t, err)
	assert.Empty(t, term.Labels)
}

// TestRecoveredFinalLeaveReleasesTerminal interrupts the last-channel leave
// after unsubscribing. The periodic check records it as left and removes the
// Herdr labels even though the terminal never retries the request.
func TestRecoveredFinalLeaveReleasesTerminal(t *testing.T) {
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{"t1": testAgentTerminal("t1", 11)}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	replica := cluster.replicas[0]
	client := replica.httpServer.Client()
	underlying := client.Transport
	lead := cluster.newAgent(0, "recover-terminal-leave", "lead")
	api := cluster.newAgent(0, "recover-terminal-leave", "api")
	channels := map[string]any{"channels": []string{"#work"}}
	lead.call("join", channels)
	lead.call("send", map[string]any{"to": "#work", "text": "Goal: finish the review", "pin": true})
	client.Transport = claimedTerminalTransport{RoundTripper: underlying, address: "t1"}
	api.call("join", channels)

	failNextRedisCommand(cluster, "mention:lead:#work")
	api.callExpectingError("leave", channels)
	before, _, err := inventory.Terminal(t.Context(), "t1")
	require.NoError(t, err)
	require.Equal(t, "api", before.Labels["chorus.handle"], "the final departure is not saved yet")

	replica.svc.CheckDepartures(t.Context())
	client.Transport = underlying
	assert.Equal(t, "#work#2 ! api left #work", lead.call("read", map[string]any{"mentions_only": true}))
	api.callExpectingError("read", map[string]any{})
	after, _, err := inventory.Terminal(t.Context(), "t1")
	require.NoError(t, err)
	assert.Empty(t, after.Labels)
}

// TestBlockingWatchKeepsTerminalOwners exercises a foreground CLI watch in
// both ordinary and launcher-assigned terminals. The CLI never takes the
// coding program's labels as its own.
func TestBlockingWatchKeepsTerminalOwners(t *testing.T) {
	for _, assigned := range []bool{false, true} {
		name := "ordinary"
		if assigned {
			name = "assigned"
		}
		t.Run(name, func(t *testing.T) {
			const swarm = "terminal-watch"
			term := testAgentTerminal("t1", 11)
			if assigned {
				term.Labels = map[string]string{
					"chorus.swarm": swarm, "chorus.handle": "api", hcdriver.AssignedIdentityLabel: "true",
				}
			}
			inventory := &terminalInventory{records: map[string]hcdriver.Terminal{"t1": term}}
			bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
			cluster := newTestCluster(t, 1, []chorus.Option{chorus.WithTerminalBindings(bindings)})
			server := cluster.replicas[0].httpServer
			client := server.Client()
			client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: "t1"}
			owner := cluster.newAgent(0, swarm, "api")
			owner.call("join", map[string]any{"channels": []string{"#work"}})
			before, found, err := inventory.Terminal(t.Context(), "t1")
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, "api", before.Labels["chorus.handle"])
			own := before
			own.Foreground = &hcdriver.Foreground{PID: 22, Argv: []string{"chorus", "watch", "api"}}
			inventory.mu.Lock()
			inventory.records["t1"] = own
			inventory.mu.Unlock()
			base, err := url.Parse(server.URL)
			require.NoError(t, err)
			watch := genwatchclient.NewClient(base.Scheme, base.Host, client, goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			delivered := make(chan error, 1)
			go func() {
				result, err := watch.Collect()(ctx, &genwatch.CollectPayload{Agent: "api", WaitSec: 2, Limit: 20, MentionsOnly: true})
				if err == nil {
					_, ok := result.(*genwatch.CollectResult).Outcome.AsDelivery()
					if !ok {
						err = errors.New("watch received no signal")
					}
				}
				delivered <- err
			}()
			require.Eventually(t, func() bool {
				doc, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
				return len(doc.Agents) == 1 && doc.Agents[0].Watching
			}, time.Second, 10*time.Millisecond)
			postLocalMessage(t, server.URL, swarm, "writer", "human", "@api", "Verify the watch.", "")
			require.NoError(t, <-delivered)
			after, found, err := inventory.Terminal(t.Context(), "t1")
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, before.Labels, after.Labels, "watch kept the original program's labels")
		})
	}
}

// collectForTerminal invokes the same route as the CLI through the supplied
// client so tests can attach the claiming terminal to the collection request.
func collectForTerminal(t *testing.T, base string, client *http.Client) (int, string) {
	t.Helper()
	response, err := client.Post(base+"/watch/signal/collect", "application/json",
		strings.NewReader(`{"agent":"api","wait_sec":0,"limit":20,"mentions_only":true}`))
	require.NoError(t, err)
	defer func() { assert.NoError(t, response.Body.Close()) }()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(body)
}

// testAgentTerminal represents a local terminal whose agent is in the foreground.
func testAgentTerminal(address string, pid int) hcdriver.Terminal {
	return hcdriver.Terminal{
		Address:    address,
		State:      "live",
		PID:        &pid,
		Foreground: &hcdriver.Foreground{PID: pid, Argv: []string{"agent"}},
	}
}

// Terminal loads the named terminal record.
func (f *terminalInventory) Terminal(_ context.Context, address string) (hcdriver.Terminal, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unavailable {
		return hcdriver.Terminal{}, false, errors.New("Herdr core stopped")
	}
	terminal, found := f.records[address]
	return terminal, found, nil
}

// Terminals loads all terminal records, which are live in this fixture.
func (f *terminalInventory) Terminals(context.Context, bool) ([]hcdriver.Terminal, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	terminals := make([]hcdriver.Terminal, 0, len(f.records))
	for _, terminal := range f.records {
		terminals = append(terminals, terminal)
	}
	return terminals, nil
}

// SetLabels replaces only the named labels and leaves previous observations
// immutable for the caller.
func (f *terminalInventory) SetLabels(_ context.Context, address string, updates map[string]string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	terminal := f.records[address]
	terminal.Labels = make(map[string]string, len(terminal.Labels)+len(updates))
	maps.Copy(terminal.Labels, f.records[address].Labels)
	for key, value := range updates {
		if value == "" {
			delete(terminal.Labels, key)
		} else {
			terminal.Labels[key] = value
		}
	}
	f.records[address] = terminal
	return nil
}

// Terminal resumes its lookup when the test releases the paused request.
func (f *pausedTerminalLookup) Terminal(ctx context.Context, address string) (hcdriver.Terminal, bool, error) {
	close(f.started)
	select {
	case <-f.resume:
		return f.terminalInventory.Terminal(ctx, address)
	case <-ctx.Done():
		return hcdriver.Terminal{}, false, ctx.Err()
	}
}

// Subscribe publishes the initial Herdr snapshot and waits for shutdown.
func (f *presenceTerminals) Subscribe(ctx context.Context, emit func(hcdriver.Update)) error {
	terms, err := f.Terminals(ctx, false)
	if err != nil {
		return err
	}
	emit(hcdriver.Update{Snapshot: true, Terminals: terms})
	<-ctx.Done()
	return ctx.Err()
}

// Send records the requested terminal input.
func (f *presenceTerminals) Send(ctx context.Context, _, _, text string) error {
	select {
	case f.pastes <- text:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Terminals counts inventory reads from the subscription and later scans.
func (f *presenceTerminals) Terminals(ctx context.Context, finished bool) ([]hcdriver.Terminal, error) {
	f.lists.Add(1)
	return f.terminalInventory.Terminals(ctx, finished)
}

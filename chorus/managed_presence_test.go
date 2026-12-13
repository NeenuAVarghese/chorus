// These tests exercise managed presence through a fresh server and its
// existing Redis state, as when a Chorus daemon restarts.
package chorus_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"goa.design/pulse/rmap"
)

// managedPresenceInventory lets the test count observations and interrupt an
// observation without changing the labels that survive a restart.
type managedPresenceInventory struct {
	*terminalInventory
	bindings    *hcdriver.Bindings
	lists       atomic.Int32
	unavailable atomic.Bool
}

// TestManagedPresenceSurvivesSweepBeforeDriver opens the saved swarm on a
// fresh service after the online window. Either kind of sweep must preserve
// both live panes before the driver has refreshed either one.
func TestManagedPresenceSurvivesSweepBeforeDriver(t *testing.T) {
	for _, first := range []string{"periodic check", "who"} {
		t.Run(first, func(t *testing.T) {
			const swarm = "restore-work"
			inventory := newManagedPresenceInventory()
			c := managedPresenceCluster(t, inventory, fakeProcessIdentity)
			work := map[string]any{"channels": []string{"#work"}}
			api := c.newAgent(0, swarm, "api")
			db := c.newAgent(0, swarm, "db")
			lead := c.newAgent(0, swarm, "lead")
			joinManagedTerminal(t, c, api, "t1", "API reviewer")
			joinManagedTerminal(t, c, db, "t2", "Database reviewer")
			lead.call("join", work)
			lead.call("send", map[string]any{"to": "#work", "text": "Goal: verify the release", "pin": true})
			api.call("read", map[string]any{})
			lead.send("#work", "@api please check the cursor", 0)
			lead.call("read", map[string]any{})
			const otherSwarm = "other-restart-work"
			if first == "periodic check" {
				joinManagedTerminal(t, c, c.newAgent(0, otherSwarm, "ci"), "t3", "CI reviewer")
			}
			c.advanceClock(90 * time.Second)
			lead.call("who", map[string]any{})
			c.advanceClock(60 * time.Second)

			fresh := c.replicas[1]
			base := fresh.httpServer.URL
			view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
			require.Len(t, view.Agents, 1, "the unopened swarm has not yet had a refresh")
			inventory.lists.Store(0)
			if first == "who" {
				newLead := c.newAgent(1, swarm, "lead")
				assert.Contains(t, newLead.call("who", map[string]any{}), "@api (API reviewer)")
			} else {
				getView(t, base, otherSwarm, "", 0, http.StatusOK)
				fresh.svc.CheckDepartures(t.Context())
				other, _ := getView(t, base, otherSwarm, "", 0, http.StatusOK)
				require.Len(t, other.Agents, 1)
				assert.Equal(t, "ci", other.Agents[0].Handle)
			}
			assert.EqualValues(t, 1, inventory.lists.Load(), "all expired handles use the same terminal list")
			view, _ = getView(t, base, swarm, "", 0, http.StatusOK)
			require.Len(t, view.Agents, 3)
			assert.Empty(t, view.Departed)
			assert.Len(t, view.Channels[0].Messages, 2, "no departure line is added")
			for _, agent := range view.Agents {
				if agent.Handle == "api" {
					assert.Equal(t, []string{"#work"}, agent.Channels)
					require.NotNil(t, agent.Role)
					assert.Equal(t, "API reviewer", *agent.Role)
					assert.Equal(t, c.currentTime().Unix(), agent.LastSeen)
					assert.Equal(t, 1, agent.UnreadMentions)
				}
			}
			leadWake, err := fresh.svc.AgentWakePositions(t.Context(), swarm, "lead")
			require.NoError(t, err)
			assert.Empty(t, leadWake, "recovery did not wake the pin author about an expiry")
			apiWake, err := fresh.svc.AgentWakePositions(t.Context(), swarm, "api")
			require.NoError(t, err)
			assert.Equal(t, map[string]hcdriver.WakePosition{"#work": {Read: 1, Addressed: 2}}, apiWake,
				"the original unread mention still wakes the agent")
			newAPI := c.newAgent(1, swarm, "api")
			assert.Equal(t, "#work#2 @lead: @api please check the cursor", newAPI.call("read", map[string]any{}))
		})
	}
}

// TestManagedPresenceRestoresAnAnnouncedExpiry verifies recovery after a
// failed Herdr observation, without erasing or repeating the departure.
func TestManagedPresenceRestoresAnAnnouncedExpiry(t *testing.T) {
	const swarm = "restore-after-outage"
	inventory := newManagedPresenceInventory()
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.Background())) })
	c := managedPresenceCluster(t, inventory, fakeProcessIdentity, chorus.WithTestTracer(provider.Tracer("test")))
	api := c.newAgent(0, swarm, "api")
	lead := c.newAgent(0, swarm, "lead")
	joinManagedTerminal(t, c, api, "t1", "Reviewer")
	lead.call("join", map[string]any{"channels": []string{"#work"}})
	lead.call("send", map[string]any{"to": "#work", "text": "Goal: inspect the branch", "pin": true})
	api.call("read", map[string]any{})
	c.advanceClock(90 * time.Second)
	lead.call("who", map[string]any{})
	c.advanceClock(60 * time.Second)
	fresh := c.replicas[1]
	base := fresh.httpServer.URL
	getView(t, base, swarm, "", 0, http.StatusOK)
	inventory.unavailable.Store(true)
	fresh.svc.CheckDepartures(t.Context())
	view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Departed, 1)
	assert.Equal(t, "api", view.Departed[0].Handle)
	assert.Len(t, view.Channels[0].Messages, 2)

	inventory.unavailable.Store(false)
	require.NoError(t, fresh.svc.TouchManagedAgent(t.Context(), swarm, "api", inventory.bindings.ManagedTerminalCheck()))
	next := c.newAgent(1, swarm, "api")
	assert.Contains(t, next.call("read", map[string]any{}), "#work#2 ! api expired")
	assert.Equal(t, "none", next.call("read", map[string]any{}))
	view, _ = getView(t, base, swarm, "", 0, http.StatusOK)
	assert.Empty(t, view.Departed)
	assert.Len(t, view.Channels[0].Messages, 2, "the existing expiry line stays visible once")
	var operations []string
	for _, span := range spans.Ended() {
		switch span.Name() {
		case "chorus.check_departures", "chorus.hc.restore_presence":
			operations = append(operations, span.Name())
			assert.Equal(t, codes.Unset, span.Status().Code, "both operations completed despite the Herdr outage")
			var events []string
			for _, event := range span.Events() {
				events = append(events, event.Name)
				switch event.Name {
				case "managed terminal presence not restored":
					assert.Contains(t, event.Attributes, attribute.String("chorus.reason", "terminal process could not be verified"))
				case "managed terminal presence restored":
					assert.Contains(t, event.Attributes, attribute.String("chorus.reason", "original terminal process verified"))
				}
			}
			if span.Name() == "chorus.check_departures" {
				assert.Contains(t, events, "exception", "the failed Herdr observation is recorded")
				assert.Contains(t, events, "managed terminal presence not restored")
			} else {
				assert.Contains(t, events, "managed terminal presence restored")
			}
		}
	}
	assert.Equal(t, []string{"chorus.check_departures", "chorus.hc.restore_presence"}, operations)
}

// TestManagedPresenceFinishesAnInterruptedLeave checks both a partial leave
// and a final leave after Redis saved the unsubscribe but interrupted notice.
func TestManagedPresenceFinishesAnInterruptedLeave(t *testing.T) {
	for _, final := range []bool{false, true} {
		t.Run(fmt.Sprintf("final=%t", final), func(t *testing.T) {
			const swarm = "finish-interrupted-leave"
			inventory := newManagedPresenceInventory()
			c := managedPresenceCluster(t, inventory, fakeProcessIdentity)
			api, lead := c.newAgent(0, swarm, "api"), c.newAgent(0, swarm, "lead")
			joinManagedTerminal(t, c, api, "t1", "Reviewer")
			if !final {
				api.call("join", map[string]any{"channels": []string{"#other"}})
			}
			joinManagedTerminal(t, c, lead, "t2", "Lead")
			lead.call("join", map[string]any{"channels": []string{"#other"}})
			lead.call("send", map[string]any{"to": "#work", "text": "Review the release", "pin": true})
			lead.call("send", map[string]any{"to": "#other", "text": "Review the notes", "pin": true})
			failNextRedisCommand(c, "mention:lead:#work")
			api.callExpectingError("leave", map[string]any{"channels": []string{"#work"}})
			c.advanceClock(10 * time.Minute)
			fresh := c.replicas[1]
			base := fresh.httpServer.URL
			getView(t, base, swarm, "", 0, http.StatusOK)
			if final {
				require.NoError(t, fresh.svc.TouchManagedAgent(t.Context(), swarm, "api", inventory.bindings.ManagedTerminalCheck()))
				before, _ := getView(t, base, swarm, "", 0, http.StatusOK)
				for _, agent := range before.Agents {
					assert.NotEqual(t, "api", agent.Handle, "a final leave must finish before the pane can become present")
				}
			}
			fresh.svc.CheckDepartures(t.Context())
			view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
			wakes, err := fresh.svc.AgentWakePositions(t.Context(), swarm, "lead")
			require.NoError(t, err)
			assert.Len(t, wakes, 1)
			assert.Equal(t, 2, wakes["#work"].Addressed)
			for _, ch := range view.Channels {
				if ch.Name == "#other" {
					assert.Len(t, ch.Messages, 1, "no expiry in the channel api did not leave")
				}
			}
			if final {
				require.Len(t, view.Departed, 1)
				assert.Equal(t, "api", view.Departed[0].Handle)
				assert.Equal(t, "left", view.Departed[0].Gone)
				return
			}
			assert.Empty(t, view.Departed)
			require.Len(t, view.Agents, 2)
			for _, agent := range view.Agents {
				if agent.Handle == "api" {
					assert.Equal(t, []string{"#other"}, agent.Channels)
				}
			}
		})
	}
}

// TestManagedPresenceWaitsForAnInterruptedExpiry ensures the driver doesn't
// restore a pane before the sweep finishes publishing an owed expiry notice.
func TestManagedPresenceWaitsForAnInterruptedExpiry(t *testing.T) {
	const swarm = "interrupted-expiry"
	inventory := newManagedPresenceInventory()
	c := managedPresenceCluster(t, inventory, fakeProcessIdentity)
	api, lead := c.newAgent(0, swarm, "api"), c.newAgent(0, swarm, "lead")
	joinManagedTerminal(t, c, api, "t1", "Reviewer")
	lead.call("join", map[string]any{"channels": []string{"#work"}})
	lead.call("send", map[string]any{"to": "#work", "text": "Review the release", "pin": true})
	c.advanceClock(90 * time.Second)
	lead.call("who", map[string]any{})
	c.advanceClock(60 * time.Second)
	fresh := c.replicas[1]
	base := fresh.httpServer.URL
	getView(t, base, swarm, "", 0, http.StatusOK)
	inventory.unavailable.Store(true)
	failNextRedisCommand(c, "mention:lead:#work")
	fresh.svc.CheckDepartures(t.Context())
	inventory.unavailable.Store(false)
	require.NoError(t, fresh.svc.TouchManagedAgent(t.Context(), swarm, "api", inventory.bindings.ManagedTerminalCheck()))
	view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Departed, 1, "the pending expiry is still recorded")
	assert.Equal(t, "api", view.Departed[0].Handle)

	fresh.svc.CheckDepartures(t.Context())
	wakes, err := fresh.svc.AgentWakePositions(t.Context(), swarm, "lead")
	require.NoError(t, err)
	assert.Len(t, wakes, 1)
	assert.Equal(t, 2, wakes["#work"].Addressed, "the interrupted notice still wakes the lead")
	require.NoError(t, fresh.svc.TouchManagedAgent(t.Context(), swarm, "api", inventory.bindings.ManagedTerminalCheck()))
	view, _ = getView(t, base, swarm, "", 0, http.StatusOK)
	assert.Empty(t, view.Departed)
	assert.Len(t, view.Channels[0].Messages, 2)
}

// TestManagedPresenceRefusesUnverifiedTerminals starts from a real claim and
// varies the terminal facts that Chorus sees after its restart.
func TestManagedPresenceRefusesUnverifiedTerminals(t *testing.T) {
	for _, missing := range []string{"ended", "idle", "launcher", "PID only", "reused PID", "duplicate", "past retention"} {
		t.Run(missing, func(t *testing.T) {
			const swarm = "unverified-presence"
			inventory := newManagedPresenceInventory()
			var reused atomic.Bool
			c := managedPresenceCluster(t, inventory, func(pid int) string {
				if reused.Load() && pid == 11 {
					return "the replacement process"
				}
				return fakeProcessIdentity(pid)
			}, chorus.WithSwarmTTL(3*time.Minute))
			api := c.newAgent(0, swarm, "api")
			lead := c.newAgent(0, swarm, "lead")
			joinManagedTerminal(t, c, api, "t1", "Reviewer")
			lead.call("join", map[string]any{"channels": []string{"#work"}})
			c.advanceClock(90 * time.Second)
			lead.call("who", map[string]any{})
			c.advanceClock(60 * time.Second)
			if missing == "past retention" {
				c.advanceClock(45 * time.Second)
			}
			inventory.mu.Lock()
			term := inventory.records["t1"]
			switch missing {
			case "ended":
				term.State, term.PID = "finished", nil
			case "idle":
				term.Foreground = &hcdriver.Foreground{PID: 11, Argv: []string{"zsh"}}
			case "launcher":
				delete(term.Labels, "chorus.bound")
				delete(term.Labels, "chorus.process-start")
			case "PID only":
				delete(term.Labels, "chorus.process-start")
			case "reused PID":
				reused.Store(true)
			case "duplicate":
				other := inventory.records["t2"]
				other.Labels = map[string]string{
					"chorus.swarm": swarm, "chorus.handle": "api", "chorus.bound": "22",
					"chorus.process-start": "22:" + fakeProcessIdentity(22),
				}
				inventory.records["t2"] = other
			}
			inventory.records["t1"] = term
			inventory.mu.Unlock()
			fresh := c.replicas[1]
			base := fresh.httpServer.URL
			getView(t, base, swarm, "", 0, http.StatusOK)
			fresh.svc.CheckDepartures(t.Context())
			require.NoError(t, fresh.svc.TouchManagedAgent(t.Context(), swarm, "api", inventory.bindings.ManagedTerminalCheck()))
			view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
			require.Len(t, view.Departed, 1)
			assert.Equal(t, "api", view.Departed[0].Handle)
			assert.Equal(t, "expired", view.Departed[0].Gone)
		})
	}
}

// TestManagedPresenceDoesNotReclaimReleasedHandle leaves the original pane
// labeled while the handle is intentionally left or registered elsewhere.
func TestManagedPresenceDoesNotReclaimReleasedHandle(t *testing.T) {
	for _, outcome := range []string{"left", "moved"} {
		t.Run(outcome, func(t *testing.T) {
			const swarm = "original-work"
			inventory := newManagedPresenceInventory()
			c := managedPresenceCluster(t, inventory, fakeProcessIdentity)
			api, lead := c.newAgent(0, swarm, "api"), c.newAgent(0, swarm, "lead")
			work := map[string]any{"channels": []string{"#work"}}
			joinManagedTerminal(t, c, api, "t1", "Reviewer")
			lead.call("join", work)
			if outcome == "left" {
				term, _, err := inventory.Terminal(t.Context(), "t1")
				require.NoError(t, err)
				assert.Equal(t, "left #work", api.call("leave", work))
				// A Herdr failure can leave the previous labels visible after the
				// user's leave commits. They cannot create a registration.
				require.NoError(t, inventory.SetLabels(t.Context(), "t1", term.Labels))
			}
			c.advanceClock(90 * time.Second)
			lead.call("who", map[string]any{})
			c.advanceClock(60 * time.Second)
			fresh := c.replicas[1]
			if outcome == "moved" {
				other := c.newAgent(1, "replacement-work", "api")
				other.call("join", work)
			}
			base := fresh.httpServer.URL
			getView(t, base, swarm, "", 0, http.StatusOK)
			fresh.svc.CheckDepartures(t.Context())
			require.NoError(t, fresh.svc.TouchManagedAgent(t.Context(), swarm, "api", inventory.bindings.ManagedTerminalCheck()))
			view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
			require.Len(t, view.Departed, 1)
			assert.Equal(t, "api", view.Departed[0].Handle)
			if outcome == "moved" {
				replacement, _ := getView(t, base, "replacement-work", "", 0, http.StatusOK)
				require.Len(t, replacement.Agents, 1)
				assert.Equal(t, "api", replacement.Agents[0].Handle)
				assert.Equal(t, "expired", view.Departed[0].Gone)
			} else {
				assert.Equal(t, "left", view.Departed[0].Gone)
			}
		})
	}
}

// TestManagedPresenceLeavesLocalPostersExpired sends a real local HTTP
// message, then associates the sender's name with an otherwise valid pane.
func TestManagedPresenceLeavesLocalPostersExpired(t *testing.T) {
	for _, kind := range []string{"human", "service"} {
		t.Run(kind, func(t *testing.T) {
			const swarm = "local-poster-expires"
			inventory := newManagedPresenceInventory()
			c := managedPresenceCluster(t, inventory, fakeProcessIdentity)
			lead := c.newAgent(0, swarm, "lead")
			lead.call("join", map[string]any{"channels": []string{"#work"}})
			postLocalMessage(t, c.replicas[0].httpServer.URL, swarm, "poster", kind, "#work", "Release notes", "")
			require.NoError(t, inventory.SetLabels(t.Context(), "t1", map[string]string{
				"chorus.swarm": swarm, "chorus.handle": "poster", "chorus.bound": "11",
				"chorus.process-start": "11:" + fakeProcessIdentity(11),
			}))
			c.advanceClock(90 * time.Second)
			lead.call("who", map[string]any{})
			c.advanceClock(60 * time.Second)
			fresh := c.replicas[1]
			base := fresh.httpServer.URL
			getView(t, base, swarm, "", 0, http.StatusOK)
			fresh.svc.CheckDepartures(t.Context())
			require.NoError(t, fresh.svc.TouchManagedAgent(t.Context(), swarm, "poster", inventory.bindings.ManagedTerminalCheck()))
			view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
			require.Len(t, view.Agents, 1)
			assert.Equal(t, "lead", view.Agents[0].Handle)
			assert.Len(t, view.Channels[0].Messages, 1, "expiry remains quiet for a local HTTP sender")
		})
	}
}

// TestManagedPresenceDoesNotOverwriteANewerRefresh updates the saved
// presence through a second Redis connection as the recovery commits.
func TestManagedPresenceDoesNotOverwriteANewerRefresh(t *testing.T) {
	const swarm = "restore-race"
	inventory := newManagedPresenceInventory()
	c := managedPresenceCluster(t, inventory, fakeProcessIdentity)
	joinManagedTerminal(t, c, c.newAgent(0, swarm, "api"), "t1", "Reviewer")
	c.advanceClock(3 * time.Minute)
	fresh := c.replicas[1]
	base := fresh.httpServer.URL
	getView(t, base, swarm, "", 0, http.StatusOK)
	saved, err := rmap.Join(t.Context(), "chorus:"+swarm+":state", c.rdb)
	require.NoError(t, err)
	t.Cleanup(saved.Close)
	latest := c.currentTime().Add(15 * time.Second).Unix()
	var interveningErr error
	beforeNextRedisCommand(c, "agent:api", func() {
		_, interveningErr = saved.SetAndWait(t.Context(), "agent:api", fmt.Sprintf(`{"ts":%d}`, latest))
	})
	fresh.svc.CheckDepartures(t.Context())
	require.NoError(t, interveningErr)
	view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Agents, 1)
	assert.Equal(t, latest, view.Agents[0].LastSeen)
	assert.Empty(t, view.Channels[0].Messages)
}

// newManagedPresenceInventory starts with local programs that have not
// made a Chorus claim yet.
func newManagedPresenceInventory() *managedPresenceInventory {
	return &managedPresenceInventory{terminalInventory: &terminalInventory{records: map[string]hcdriver.Terminal{
		"t1": testAgentTerminal("t1", 11),
		"t2": testAgentTerminal("t2", 22),
		"t3": testAgentTerminal("t3", 33),
	}}}
}

// managedPresenceCluster constructs the second replica before it opens a
// swarm, over the same store the first replica will populate.
func managedPresenceCluster(
	t *testing.T, inventory *managedPresenceInventory, identity func(int) string,
	opts ...chorus.Option,
) *testCluster {
	t.Helper()
	inventory.bindings = hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, identity)
	return newTestCluster(t, 2, append([]chorus.Option{
		chorus.WithTerminalBindings(inventory.bindings), chorus.WithOnlineWindow(2 * time.Minute),
	}, opts...))
}

// joinManagedTerminal records a normal local binding before the simulated outage.
func joinManagedTerminal(t *testing.T, c *testCluster, a *emulatedAgent, address, role string) {
	t.Helper()
	client := c.replicas[0].httpServer.Client()
	transport := client.Transport
	client.Transport = claimedTerminalTransport{RoundTripper: transport, address: address}
	defer func() { client.Transport = transport }()
	require.Contains(t, a.call("join", map[string]any{"channels": []string{"#work"}, "role": role}), "joined #work")
}

// fakeProcessIdentity returns a stable start identity for a fixture PID.
func fakeProcessIdentity(pid int) string { return fmt.Sprintf("process-%d-start", pid) }

// Terminals counts a read and can fail without returning a partial inventory.
func (f *managedPresenceInventory) Terminals(ctx context.Context, all bool) ([]hcdriver.Terminal, error) {
	f.lists.Add(1)
	if f.unavailable.Load() {
		return nil, errors.New("Herdr unavailable")
	}
	return f.terminalInventory.Terminals(ctx, all)
}

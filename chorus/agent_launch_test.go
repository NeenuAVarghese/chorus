// This file checks that the dashboard opens only a subscribed local team's chooser.
package chorus_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	genview "github.com/goadesign/chorus/gen/view"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// launchDesktop records the chooser request without starting a process.
type launchDesktop struct {
	opened  []chorus.HerdrTeam
	channel chorus.ChannelLifetime
	swarm   string
}

func (d *launchDesktop) Teams(_ context.Context, terms []hcdriver.Terminal) ([]chorus.HerdrTeam, error) {
	teams := make([]chorus.HerdrTeam, 0, len(terms))
	for _, term := range terms {
		teams = append(teams, chorus.HerdrTeam{
			Space: "local", Name: "Payments", Tab: "team-tab", Folder: "/work/payments",
			Terminal: term.Address, Member: term.Labels["chorus.handle"],
			Process: term.Labels["chorus.process-start"],
		})
	}
	return teams, nil
}

func (d *launchDesktop) OpenChooser(
	_ context.Context, team chorus.HerdrTeam, swarm string, channel chorus.ChannelLifetime,
) error {
	d.opened = append(d.opened, team)
	d.swarm, d.channel = swarm, channel
	return nil
}

// TestAgentChooserRequiresTheCurrentLocalChannel uses a real dashboard request,
// real Chorus subscriptions, and a stand-in for the Herdr terminal and app.
func TestAgentChooserRequiresTheCurrentLocalChannel(t *testing.T) {
	const swarm = "payments"
	desk := &launchDesktop{}
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{"t1": testAgentTerminal("t1", 11)}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, func(int) string {
		return strings.Repeat("a", 64)
	})
	c := newTestCluster(t, 2, []chorus.Option{
		chorus.WithTerminalBindings(bindings), chorus.WithAgentLauncher(desk),
	})
	server := c.replicas[0].httpServer
	client := server.Client()
	client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: "t1"}
	anchor := c.newAgent(0, swarm, "builder")
	anchor.call("join", map[string]any{"channels": []string{"#reports", "#stay"}})
	peer := c.newAgent(1, swarm, "reviewer")
	peer.call("join", map[string]any{"channels": []string{"#reports", "#spec"}})

	getTeams := func(channel string) genview.HerdrTeamsResult {
		t.Helper()
		resp, err := client.Get(server.URL + "/swarms/payments/channels/" + channel + "/herdr-teams")
		require.NoError(t, err)
		defer func() { assert.NoError(t, resp.Body.Close()) }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var result genview.HerdrTeamsResult
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		return result
	}
	open := func(channel, generation, selection, origin string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
			server.URL+"/swarms/payments/channels/"+channel+"/agent-chooser",
			strings.NewReader(`{"team":"`+selection+`","generation":"`+generation+`"}`),
		)
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer func() { assert.NoError(t, resp.Body.Close()) }()
		return resp.StatusCode
	}
	reports := getTeams("reports")
	require.Len(t, reports.Teams, 1)
	require.NotEmpty(t, reports.Generation, "a channel without posts has a lifetime")
	id := reports.Teams[0].ID
	spec := getTeams("spec")
	assert.Empty(t, spec.Teams)
	assert.Equal(t, http.StatusForbidden, open("reports", reports.Generation, id, "https://elsewhere.example"))
	assert.Equal(t, http.StatusConflict, open("spec", spec.Generation, id, ""))
	require.Equal(t, http.StatusNoContent, open("reports", reports.Generation, id, ""))
	require.Len(t, desk.opened, 1)
	assert.Equal(t, chorus.ChannelLifetime{Name: "#reports", Generation: reports.Generation}, desk.channel)
	assert.Equal(t, swarm, desk.swarm)
	assert.Equal(t, "t1", desk.opened[0].Terminal)
	view, _ := getView(t, server.URL, swarm, "", 0, http.StatusOK)
	require.NotNil(t, view.AgentLaunchAvailable)
	assert.True(t, *view.AgentLaunchAvailable)
	assert.Len(t, view.Agents, 2, "an opened chooser does not register a participant")

	anchor.call("leave", map[string]any{"channels": []string{"#reports"}})
	assert.Equal(t, http.StatusConflict, open("reports", reports.Generation, id, ""))
	assert.Empty(t, getTeams("reports").Teams)

	peer.call("leave", map[string]any{"channels": []string{"#reports"}})
	assert.Equal(t, http.StatusNotFound, open("reports", reports.Generation, id, ""))
	anchor.call("join", map[string]any{"channels": []string{"#reports"}})
	assert.Equal(t, http.StatusConflict, open("reports", reports.Generation, id, ""))
	stale, err := client.Get(server.URL + "/swarms/payments/channels/reports/herdr-teams?generation=" + reports.Generation)
	require.NoError(t, err)
	assert.Equal(t, http.StatusConflict, stale.StatusCode, "an already-open native chooser must detect the replacement")
	assert.NoError(t, stale.Body.Close())
	replacement := getTeams("reports")
	require.Len(t, replacement.Teams, 1)
	assert.Equal(t, id, replacement.Teams[0].ID, "the same checkout must not stand in for the old channel")
	assert.NotEqual(t, reports.Generation, replacement.Generation)
	assert.Equal(t, http.StatusConflict, open("reports", reports.Generation, id, ""))
	assert.Len(t, desk.opened, 1)
}

// TestLaunchedAgentJoinsTheConfirmedChannel checks the subscription through
// MCP and the dashboard, with only the terminal inventory simulated.
func TestLaunchedAgentJoinsTheConfirmedChannel(t *testing.T) {
	const swarm, handle, address = "billing", "reviewer", "t3"
	var replaced atomic.Bool
	terminal := testAgentTerminal(address, 17)
	terminal.Labels = map[string]string{
		"chorus.swarm": swarm, "chorus.handle": handle, hcdriver.AssignedIdentityLabel: "true",
	}
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{address: terminal}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, func(int) string {
		if replaced.Load() {
			return strings.Repeat("b", 64)
		}
		return strings.Repeat("a", 64)
	})
	c := newTestCluster(t, 2, []chorus.Option{
		chorus.WithTerminalBindings(bindings), chorus.WithAgentLauncher(&launchDesktop{}),
	})
	server := c.replicas[0].httpServer
	reopened := c.replicas[1].httpServer
	client := server.Client()
	transport := client.Transport
	client.Transport = claimedTerminalTransport{RoundTripper: transport, address: ""}
	guide := c.newAgent(0, swarm, "guide")
	assert.Contains(t, guide.call("join", map[string]any{"channels": []string{"#reports"}}),
		"joined #reports", "the empty configured header must allow an ordinary join outside Herdr")
	channelURL := server.URL + "/swarms/billing/channels/"
	generation := func(channel string) string {
		t.Helper()
		resp, err := http.DefaultClient.Get(channelURL + channel + "/herdr-teams")
		require.NoError(t, err)
		defer func() { assert.NoError(t, resp.Body.Close()) }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var result genview.HerdrTeamsResult
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.NotEmpty(t, result.Generation)
		return result.Generation
	}
	prepare := func(agent, terminal, channel, generation string, want int) {
		t.Helper()
		body := strings.NewReader(`{"agent":"` + agent + `","generation":"` + generation + `"}`)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, channelURL+channel+"/prepare-agent-join", body)
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(chorus.TerminalHeader, terminal)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { assert.NoError(t, resp.Body.Close()) }()
		bodyBytes, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, want, resp.StatusCode, string(bodyBytes))
	}
	reports := generation("reports")
	prepare(handle, address, "reports", reports, http.StatusNoContent)
	prepare(handle, address, "reports", reports, http.StatusNoContent)

	peer := c.newAgent(0, swarm, handle)
	other := c.newAgent(1, swarm, handle)
	client.Transport = claimedTerminalTransport{RoundTripper: transport, address: address}
	defaultJoin := map[string]any{"channels": []string{"#billing"}, "topic": "client default"}
	peer.callExpectingError("who", nil)
	other.callExpectingError("join", defaultJoin)

	// A cold replica sees the same invisible preparation during a Core outage.
	inventory.mu.Lock()
	inventory.unavailable = true
	inventory.mu.Unlock()
	peer.callExpectingError("join", defaultJoin)
	view, _ := getView(t, reopened.URL, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Agents, 1)
	require.Len(t, view.Channels, 1)
	inventory.mu.Lock()
	inventory.unavailable = false
	inventory.mu.Unlock()

	// The same terminal ID and PID are insufficient when the process changed.
	replaced.Store(true)
	peer.callExpectingError("join", defaultJoin)
	replaced.Store(false)

	// A failed subscription write leaves the chooser's first channel in place.
	failNextRedisCommand(c, "sub:"+handle)
	peer.callExpectingError("join", defaultJoin)
	view, _ = getView(t, reopened.URL, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Agents, 1, "the failed first join must not publish a roster entry")

	// Race the real join with a caller that knows the handle without claiming
	// the assigned terminal. The registration remains owned after it joins.
	unrelatedDone := make(chan struct{})
	go func() {
		defer close(unrelatedDone)
		other.callExpectingError("join", map[string]any{"channels": []string{"#unrelated"}})
	}()
	reply := peer.call("join", defaultJoin)
	select {
	case <-unrelatedDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the unrelated join did not return")
	}
	assert.Contains(t, reply, "joined #reports")
	assert.NotContains(t, reply, "#billing")
	assert.NotContains(t, reply, "client default")
	view, _ = getView(t, reopened.URL, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Agents, 2)
	require.Equal(t, handle, view.Agents[1].Handle)
	assert.Equal(t, []string{"#reports"}, view.Agents[1].Channels)

	assert.Contains(t, peer.call("join", defaultJoin), "joined #billing")
	view, _ = getView(t, server.URL, swarm, "", 0, http.StatusOK)
	assert.ElementsMatch(t, []string{"#reports", "#billing"}, view.Agents[1].Channels)

	// Closing and recreating an empty channel must neither redirect the
	// prepared launch nor accept a delayed Prepare from its original chooser.
	guide = c.newAgent(1, swarm, "guide")
	abandoned := testAgentTerminal("t4", 18)
	abandoned.Labels = map[string]string{
		"chorus.swarm": swarm, "chorus.handle": "abandoned", hcdriver.AssignedIdentityLabel: "true",
	}
	inventory.mu.Lock()
	inventory.records["t4"] = abandoned
	inventory.mu.Unlock()
	guide.call("join", map[string]any{"channels": []string{"#closed"}})
	closed := generation("closed")
	prepare("abandoned", "t4", "closed", closed, http.StatusNoContent)
	guide.call("leave", map[string]any{"channels": []string{"#closed"}})
	client.Transport = claimedTerminalTransport{RoundTripper: transport, address: "t4"}
	abandonedAgent := c.newAgent(0, swarm, "abandoned")
	abandonedAgent.callExpectingError("join", defaultJoin)
	view, _ = getView(t, reopened.URL, swarm, "", 0, http.StatusOK)
	assert.Len(t, view.Channels, 2, "a delayed join must not reopen the removed channel")
	assert.Len(t, view.Agents, 2, "a refused first join must not list the new agent")
	guide.call("join", map[string]any{"channels": []string{"#closed"}})
	prepare("abandoned", "t4", "closed", closed, http.StatusConflict)
	current := generation("closed")
	require.NotEqual(t, closed, current)
	abandonedAgent.callExpectingError("join", defaultJoin)
	view, _ = getView(t, reopened.URL, swarm, "", 0, http.StatusOK)
	assert.Len(t, view.Agents, 2)

	// The departure sweep removes the invisible preparation once its terminal is gone.
	inventory.mu.Lock()
	delete(inventory.records, "t4")
	inventory.mu.Unlock()
	c.advanceClock(6 * time.Minute)
	c.replicas[0].svc.CheckDepartures(t.Context())
	saved, err := c.rdb.HExists(t.Context(), "map:chorus:billing:state:content", "agent:abandoned").Result()
	require.NoError(t, err)
	assert.False(t, saved)
}

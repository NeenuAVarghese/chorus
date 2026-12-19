// This file checks which local Codex thread may use an existing Chorus handle.
package chorus_test

import (
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	genmcpchorus "github.com/goadesign/chorus/gen/mcp_chorus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
)

const (
	// codexRoot and codexChild identify two independent executing threads.
	codexRoot  = "bed7065f-093f-426a-9811-af2b642cc3bb"
	codexChild = "2335ce12-188e-43ef-8edb-d284d67b4ed6"
)

// TestCodexOriginAllowsPlainRejoin checks that a new conversation can take over
// an ordinary registration without losing unread messages or its subscriptions.
func TestCodexOriginAllowsPlainRejoin(t *testing.T) {
	const swarm, handle = "codex-origin", "api"
	c := newTestCluster(t, 2, nil)
	api := c.newAgent(0, swarm, handle)
	plain := c.newAgent(1, swarm, handle)
	peer := c.newAgent(1, swarm, "lead")
	peer.call("who", nil)
	join := map[string]any{"channels": []string{"#work"}}
	// Codex 0.179 can use the legacy protocol. Its Join must bind the same
	// origin that the modern client checks on subsequent calls.
	legacy := postRawJSONRPC(t, api.replica.httpServer.URL+"/mcp", "", "2025-11-25", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name": "join", "arguments": api.withIdentity("join", join),
			"_meta": map[string]string{"threadId": codexRoot},
		},
	})
	defer legacy.Body.Close()
	var joined struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	require.NoError(t, json.NewDecoder(legacy.Body).Decode(&joined))
	require.False(t, joined.Result.IsError)
	require.Len(t, joined.Result.Content, 1)
	assert.Contains(t, joined.Result.Content[0].Text, "joined #work")
	plain.call("who", nil)
	plain.call("join", join)
	peer.send("@api", "Unread before switching threads", 0)
	codexCall(t, api, codexChild, "read", nil, true)
	// Reopening after a crash can first call Who while the handle is dormant.
	c.advanceClock(6 * time.Minute)
	who := codexCall(t, api, codexChild, "who", nil, false)
	assert.Contains(t, who, "#work [sub")
	for _, op := range []struct {
		name string
		args map[string]any
	}{
		{"send", map[string]any{"to": "@lead", "text": "A different thread tried to send"}},
		{"read", nil},
		{"leave", join},
	} {
		refusal := codexCall(t, api, codexRoot, op.name, op.args, true)
		assert.Contains(t, refusal, "call Chorus join from this Codex conversation")
	}
	assert.Equal(t, "none", peer.call("read", nil))
	read := codexCall(t, api, codexChild, "read", nil, false)
	assert.Contains(t, read, "Unread before switching threads")
	peer.send("@api", "Unread before joining from the other thread", 0)
	joinedAgain := codexCall(t, api, codexRoot, "join", join, false)
	assert.Contains(t, joinedAgain, "Unread before joining from the other thread")
	codexCall(t, api, codexChild, "read", nil, true)
	codexCall(t, api, codexRoot, "leave", join, false)
	plain.call("join", join)
	peer.send("@api", "For the ordinary replacement", 0)
	codexCall(t, api, codexRoot, "read", nil, true)
	assert.Contains(t, plain.call("read", nil), "For the ordinary replacement")
	plain.call("leave", join)
	codexCall(t, api, codexChild, "join", join, false)
	peer.send("@api", "For the new Codex thread", 0)
	assert.Contains(t, codexCall(t, api, codexChild, "read", nil, false), "For the new Codex thread")
}

// TestCodexOriginRejectsEarlierPlainReadAfterSwitchBack verifies that an old
// read cannot save its selected positions when a new registration has since
// returned to the same thread.
func TestCodexOriginRejectsEarlierPlainReadAfterSwitchBack(t *testing.T) {
	const swarm, handle = "codex-origin-switch-back", "api"
	c := newTestCluster(t, 2, nil)
	api := c.newAgent(0, swarm, handle)
	peer := c.newAgent(1, swarm, "lead")
	peer.call("who", nil)
	codexCall(t, api, codexRoot, "join", map[string]any{"channels": []string{"#work"}}, false)
	peer.send("@api", "Unread across both switches", 0)
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:api:lifecycle", func() {
		codexCall(t, api, codexChild, "who", nil, false)
		codexCall(t, api, codexRoot, "who", nil, false)
	})
	codexCall(t, api, codexRoot, "read", nil, true)
	read := codexCall(t, api, codexRoot, "read", nil, false)
	assert.Contains(t, read, "Unread across both switches")
}

// TestNativeCodexOriginRejectsEarlierReadAfterRejoin starts from a saved
// native registration, then cuts over while an admitted read is selecting.
// Neither that read nor a fresh cue from the old thread consumes new messages.
func TestNativeCodexOriginRejectsEarlierReadAfterRejoin(t *testing.T) {
	const swarm, handle = "codex-origin-rejoin", "api"
	c := newTestCluster(t, 2, nil)
	api := c.newAgent(0, swarm, handle)
	peer := c.newAgent(1, swarm, "lead")
	peer.call("who", nil)
	join := map[string]any{"channels": []string{"#work"}}
	codexCall(t, api, codexRoot, "join", join, false)
	saveNativeOrigin(t, c, swarm, handle, codexRoot, "", "")
	c.replicas[0].httpServer.Close()
	require.NoError(t, c.replicas[0].svc.Close())
	api = c.newAgent(1, swarm, handle)
	codexCall(t, api, "", "read", nil, true)
	codexCall(t, api, codexChild, "who", nil, true)
	codexCall(t, api, codexChild, "join", join, true)
	peer.send("@api", "Unread before the handoff", 0)
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:api:lifecycle", func() {
		codexCall(t, api, codexRoot, "leave", join, false)
		api.call("join", join)
		peer.send("@api", "Unread after the handoff", 0)
	})
	codexCall(t, api, codexRoot, "read", nil, true)
	codexCall(t, api, codexRoot, "read", nil, true)
	read := api.call("read", nil)
	assert.Contains(t, read, "Unread after the handoff")
}

// TestNativeCodexOriginAllowsReclaimAfterManagedProgramStops verifies that
// a different running terminal can reclaim without a Codex thread once the
// terminal that owned native wake stops, while its old thread cannot read.
func TestNativeCodexOriginAllowsReclaimAfterManagedProgramStops(t *testing.T) {
	const swarm, handle = "codex-origin-reclaim", "api"
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{
		"t1": testAgentTerminal("t1", 11),
		"t2": testAgentTerminal("t2", 22),
	}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, strconv.Itoa)
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	for i, address := range []string{"t1", "t2"} {
		client := c.replicas[i].httpServer.Client()
		client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: address}
	}
	api := c.newAgent(0, swarm, handle)
	replacement := c.newAgent(1, swarm, handle)
	join := map[string]any{"channels": []string{"#work"}}
	codexCall(t, api, codexRoot, "join", join, false)
	codexCall(t, replacement, codexChild, "join", join, true)
	codexCall(t, api, codexChild, "who", nil, false)
	owner, matched, err := bindings.OwnerIdentity(t.Context(), "t1", swarm, handle)
	require.NoError(t, err)
	require.True(t, matched)
	require.NotEmpty(t, owner)
	saveNativeOrigin(t, c, swarm, handle, codexChild, "t1", owner)
	codexCall(t, replacement, "", "join", join, true)

	inventory.mu.Lock()
	delete(inventory.records, "t1")
	inventory.mu.Unlock()
	replacement.call("join", join)
	assert.Equal(t, "none", replacement.call("read", nil))
	codexCall(t, api, codexChild, "read", nil, true)
}

// codexCall sends the same tools/call metadata as the stock Codex client and
// uses the generated HTTP transport, with no thread fields in the arguments.
func codexCall(t *testing.T, a *emulatedAgent, thread, name string, args map[string]any, refused bool) string {
	t.Helper()
	input, err := json.Marshal(a.withIdentity(name, args))
	require.NoError(t, err)
	var meta json.RawMessage
	if thread != "" {
		meta, err = json.Marshal(map[string]string{"threadId": thread})
		require.NoError(t, err)
	}
	result, err := a.replica.mcpClient.ToolsCall()(t.Context(), &genmcpchorus.ToolsCallPayload{
		Name: name, Arguments: input, Meta: meta,
	})
	require.NoError(t, err)
	complete, ok := result.(*genmcpchorus.ToolsCallResult).Outcome.AsComplete()
	require.True(t, ok)
	require.Len(t, complete.Content, 1)
	require.NotNil(t, complete.Content[0].Text)
	text := *complete.Content[0].Text
	if refused {
		assert.Contains(t, text, "registration")
		assert.True(t, complete.IsError != nil && *complete.IsError, text)
	} else {
		assert.False(t, complete.IsError != nil && *complete.IsError, text)
	}
	return text
}

// saveNativeOrigin supplies the retained registration left by a native watch.
// ClaimWake integration exercises how that watch creates the same state.
func saveNativeOrigin(t *testing.T, c *testCluster, swarm, handle, thread, terminal, owner string) {
	t.Helper()
	state, err := rmap.Join(t.Context(), "chorus:"+swarm+":state", c.rdb)
	require.NoError(t, err)
	defer state.Close()
	raw, _ := state.Get("agent:" + handle)
	var record map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(raw), &record))
	origin, err := json.Marshal(map[string]any{
		"thread_id": thread, "native_wake": true, "terminal": terminal, "owner": owner,
	})
	require.NoError(t, err)
	record["origin"] = origin
	saved, err := json.Marshal(record)
	require.NoError(t, err)
	_, err = state.SetAndWait(t.Context(), "agent:"+handle, string(saved))
	require.NoError(t, err)
}

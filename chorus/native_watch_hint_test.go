// This file verifies the watch commands in Chorus MCP tool results.
package chorus_test

import (
	"context"
	"strings"
	"testing"
	"time"

	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/goadesign/chorus/internal/watchhint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNativeWatchHint follows the registered Codex thread from its first
// plain result through an offer, a plain wait, and a new registration.
func TestNativeWatchHint(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, worker, channel = "native-wake-hint", "worker", "#work"
	const native = "`chorus watch -codex worker`"
	const plain = "`chorus watch worker`"
	lead := c.newAgent(0, swarm, "lead")
	agent := c.newAgent(1, swarm, worker)
	join := map[string]any{"channels": []string{channel}}
	lead.call("join", join)
	joined := codexCall(t, agent, codexRoot, "join", join, false)
	assert.Contains(t, joined, plain)
	assert.Contains(t, joined, "While on team duty, work on ready tasks or wait on that watch.")
	assert.NotContains(t, joined, "turn")
	assert.NotContains(t, joined, native)

	client := nativeWatchClient(t, c.replicas[0].httpServer)
	lead.send("@"+worker, "Read this after the cue.", 0)
	result, err := client.ClaimWake()(t.Context(), &genwatch.ClaimWakePayload{
		Agent: worker, ThreadID: codexRoot, WaitSec: 1,
	})
	require.NoError(t, err)
	require.True(t, result.(*genwatch.ClaimWakeResult).Granted)

	read := codexCall(t, agent, codexRoot, "read", nil, false)
	assert.Contains(t, read, "Read this after the cue.")
	assert.Equal(t, 1, strings.Count(read, native))
	assert.Contains(t, read, "For the opted-in Codex idle handoff")
	assert.Contains(t, read, "While on team duty, work on ready tasks or wait on that watch.")
	assert.Contains(t, read, plain)
	assert.NotContains(t, read, "turn")
	assert.Contains(t, codexCall(t, agent, codexRoot, "join", join, false), native)
	sent := codexCall(t, agent, codexRoot, "send", map[string]any{
		"to": channel, "text": "I read the task.",
	}, false)
	assert.Contains(t, sent, native)
	assert.NotContains(t, codexCall(t, agent, codexChild, "read", nil, true), native)
	assert.NotContains(t, codexCall(t, agent, "", "read", nil, true), native)

	// An active plain wait owns the slot, even for an opted-in thread.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waited := make(chan error, 1)
	go func() {
		_, err := client.Collect()(ctx, &genwatch.CollectPayload{
			Agent: worker, WaitSec: 20, Limit: 20, MentionsOnly: true, Fresh: true,
		})
		waited <- err
	}()
	key := "chorus:" + swarm + ":watch:" + worker
	require.Eventually(t, func() bool {
		return c.rdb.Exists(t.Context(), key).Val() == 1
	}, time.Second, 10*time.Millisecond)
	active := codexCall(t, agent, codexRoot, "read", nil, false)
	assert.Equal(t, "none\n! watch: "+watchhint.KeepWatching, active,
		"a read under an active plain wait ends with the keep-current-watcher reminder, never the idle opt-in")
	cancel()
	<-waited
	require.Eventually(t, func() bool {
		return c.rdb.Exists(t.Context(), key).Val() == 0
	}, time.Second, 10*time.Millisecond)
	assert.Contains(t, codexCall(t, agent, codexRoot, "read", nil, false), native)

	// Releasing the handle ends the opt-in even if the same thread joins again.
	assert.NotContains(t, codexCall(t, agent, codexRoot, "leave", join, false), native)
	rejoined := codexCall(t, agent, codexRoot, "join", join, false)
	assert.Contains(t, rejoined, plain)
	assert.NotContains(t, rejoined, native)
}

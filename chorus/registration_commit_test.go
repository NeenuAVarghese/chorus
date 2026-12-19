// This file checks that an in-flight MCP request belongs to the registration
// that admitted it when the request saves unread positions or sends a message.
package chorus_test

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
)

// TestPlainRequestCannotActAfterCodexHandoff pauses an ordinary request before
// its shared write, then lets the same handle opt in from a new conversation.
func TestPlainRequestCannotActAfterCodexHandoff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tool     string
		legacy   bool
		noUnread bool
	}{
		{name: "legacy read", tool: "read", legacy: true},
		{name: "plain read", tool: "read"},
		{name: "join backlog", tool: "join"},
		{name: "send with unread", tool: "send"},
		{name: "send with no unread", tool: "send", noUnread: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const swarm, worker = "registration-handoff", "worker"
			const pending = "Pending work for the worker."
			c := newTestCluster(t, 2, nil)
			lead := c.newAgent(1, swarm, "lead")
			plain := c.newAgent(0, swarm, worker)
			replacement := c.newAgent(1, swarm, worker)
			join := map[string]any{"channels": []string{"#work"}}
			lead.call("join", join)
			plain.call("join", join)
			if tc.legacy {
				state, err := rmap.Join(t.Context(), "chorus:"+swarm+":state", c.rdb)
				require.NoError(t, err)
				defer state.Close()
				raw, _ := state.Get("agent:" + worker)
				var record map[string]json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(raw), &record))
				delete(record, "origin")
				delete(record, "registration_id")
				encoded, err := json.Marshal(record)
				require.NoError(t, err)
				_, err = state.SetAndWait(t.Context(), "agent:"+worker, string(encoded))
				require.NoError(t, err)
			}
			pauseAt := "pulse:stream:chorus:" + swarm + ":dm:" + worker + ":lifecycle"
			if tc.noUnread {
				// Send has no positions to commit. Pause at its presence
				// refresh to change the owner before it reaches publication.
				c.advanceClock(2 * time.Minute)
				pauseAt = "agent:" + worker
			} else {
				lead.send("@"+worker, pending, 0)
			}
			beforeNextRedisCommand(c, pauseAt, func() {
				codexCall(t, replacement, codexRoot, "who", nil, false)
				client := nativeWatchClient(t, c.replicas[1].httpServer)
				claim, err := client.ClaimWake()(t.Context(), &genwatch.ClaimWakePayload{
					Agent: worker, ThreadID: codexRoot, WaitSec: 1,
				})
				require.NoError(t, err)
				assert.Equal(t, !tc.noUnread && tc.tool != "join", claim.(*genwatch.ClaimWakeResult).Granted)
			})

			var args map[string]any
			switch tc.tool {
			case "join":
				args = join
			case "send":
				args = map[string]any{"to": "@lead", "text": "An outbound note."}
			}
			result := codexCall(t, plain, "", tc.tool, args, tc.tool != "join")
			assert.NotContains(t, result, pending)
			assert.Contains(t, result, "reading unavailable")
			leadResult := lead.call("read", nil)
			assert.NotContains(t, leadResult, "An outbound note.")

			if tc.noUnread {
				lead.send("@"+worker, pending, 0)
			}
			assert.Contains(t, codexCall(t, replacement, codexRoot, "read", nil, false), pending)
			assert.NotContains(t, codexCall(t, replacement, codexRoot, "read", nil, false), pending)
		})
	}
}

// TestPublishedSendRetainsReceiptAcrossCodexHandoff checks that a confirmed
// Send keeps its receipt when only the later reply read changes owners.
func TestPublishedSendRetainsReceiptAcrossCodexHandoff(t *testing.T) {
	const swarm, worker = "send-receipt-handoff", "worker"
	c := newTestCluster(t, 2, nil)
	lead := c.newAgent(1, swarm, "lead")
	plain := c.newAgent(0, swarm, worker)
	replacement := c.newAgent(1, swarm, worker)
	join := map[string]any{"channels": []string{"#work"}}
	lead.call("join", join)
	plain.call("join", join)

	done := make(chan string, 1)
	go func() {
		done <- plain.call("send", map[string]any{
			"to": "@lead", "text": "The original outbound message.", "wait_sec": 10,
		})
	}()
	assert.Contains(t, lead.call("read", map[string]any{"wait_sec": 3}), "The original outbound message.")
	const pending = "The reply belongs to the new conversation."
	codexCall(t, replacement, codexRoot, "who", nil, false)
	client := nativeWatchClient(t, c.replicas[1].httpServer)
	claim, err := client.ClaimWake()(t.Context(), &genwatch.ClaimWakePayload{
		Agent: worker, ThreadID: codexRoot, WaitSec: 1,
	})
	require.NoError(t, err)
	assert.False(t, claim.(*genwatch.ClaimWakeResult).Granted)
	lead.send("@"+worker, pending, 0)
	select {
	case out := <-done:
		assert.Contains(t, out, "sent @lead#1")
		assert.Contains(t, out, "reading unavailable")
		assert.NotContains(t, out, pending)
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return its receipt after the registration changed")
	}
	assert.Contains(t, codexCall(t, replacement, codexRoot, "read", nil, false), pending)
}

// TestCrossedSendsAndChannelLeaveComplete holds both sends in publication,
// while each owns its sender registration and the other sender's inbox.
func TestCrossedSendsAndChannelLeaveComplete(t *testing.T) {
	const swarm = "crossed-sends"
	c := newTestCluster(t, 2, nil)
	alice := c.newAgent(0, swarm, "alice")
	bob := c.newAgent(1, swarm, "bob")
	join := map[string]any{"channels": []string{"#work", "#other"}}
	alice.call("join", join)
	bob.call("join", join)
	alice.send("@bob", "Alice asks Bob.", 0)
	bob.send("@alice", "Bob asks Alice.", 0)

	publishing := make(chan string, 2)
	continuePublish := make(chan struct{})
	release := sync.OnceFunc(func() { close(continuePublish) })
	defer release()
	for _, target := range []string{"@alice", "@bob"} {
		beforeNextRedisCommand(c, "head:"+target, func() {
			publishing <- target
			<-continuePublish
		})
	}
	aliceSent, bobSent := make(chan string, 1), make(chan string, 1)
	go func() {
		aliceSent <- alice.call("send", map[string]any{"to": "@bob", "text": "Alice replies.", "reply_to": 1})
	}()
	go func() {
		bobSent <- bob.call("send", map[string]any{"to": "@alice", "text": "Bob replies.", "reply_to": 1})
	}()
	seen := make(map[string]bool)
	for range 2 {
		select {
		case target := <-publishing:
			seen[target] = true
		case <-time.After(5 * time.Second):
			t.Fatal("both inboxes must reach publication without acquiring the recipient registration")
		}
	}
	assert.Len(t, seen, 2)

	left := make(chan string, 1)
	go func() { left <- alice.call("leave", map[string]any{"channels": []string{"#work"}}) }()
	require.Eventually(t, func() bool {
		return c.rdb.ZCard(t.Context(), "semaphore:chorus:participant:alice:waiters").Val() == 1
	}, 3*time.Second, 10*time.Millisecond, "Leave waits for the sender's registration lease")
	release()
	for _, receipt := range []struct {
		from <-chan string
		want string
	}{{aliceSent, "sent @bob#2"}, {bobSent, "sent @alice#2"}, {left, "left #work"}} {
		select {
		case out := <-receipt.from:
			assert.Contains(t, out, receipt.want)
		case <-time.After(5 * time.Second):
			t.Fatalf("operation did not finish: %s", receipt.want)
		}
	}
}

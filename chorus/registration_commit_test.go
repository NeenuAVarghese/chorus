// This file checks that an in-flight MCP request belongs to the registration
// that admitted it when the request saves unread positions or sends a message.
package chorus_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
)

// TestRejectedSendPreservesUnread verifies that a failed publication leaves
// pending messages for the next read, without displaying the unsent post.
func TestRejectedSendPreservesUnread(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	lead := c.newAgent(0, "send-refused", "lead")
	worker := c.newAgent(0, "send-refused", "worker")
	join := map[string]any{"channels": []string{"#work"}}
	lead.call("join", join)
	worker.call("join", join)
	lead.send("#work", "Pending work", 0)

	failNextRedisCommand(c, "seq:#work")
	worker.callExpectingError("send", map[string]any{"to": "#work", "text": "Unsent update"})
	assert.Equal(t, "#work#1 @lead: Pending work", worker.call("read", nil))
	assert.Equal(t, "none", worker.call("read", nil))
	assert.Equal(t, "none", lead.call("read", nil))
}

// TestConcurrentReadAndSendShareDelivery verifies that a same-registration
// read and send can both finish, whether Read or Send saves the inbox first.
func TestConcurrentReadAndSendShareDelivery(t *testing.T) {
	for _, name := range []string{"read first", "send first"} {
		t.Run(name, func(t *testing.T) {
			const swarm = "read-and-send"
			c := newTestCluster(t, 2, nil)
			lead := c.newAgent(1, swarm, "lead")
			worker := c.newAgent(0, swarm, "worker")
			reader := c.newAgent(1, swarm, "worker")
			join := map[string]any{"channels": []string{"#work"}}
			lead.call("join", join)
			worker.call("join", join)
			const first, second = "First pending message", "Second pending message"
			lead.send("#work", first, 0)
			lead.send("#work", second, 0)

			args := map[string]any{"to": "@lead", "text": "Worker update"}
			var read, send string
			if name == "read first" {
				c.advanceClock(2 * time.Minute)
				readDone := make(chan string, 1)
				beforeNextRedisCommand(c, "agent:worker", func() {
					readDone <- reader.call("read", map[string]any{"limit": 1})
				})
				send = worker.call("send", args)
				select {
				case read = <-readDone:
				case <-time.After(3 * time.Second):
					t.Fatal("Read did not finish before Send selected unread messages")
				}
				assert.Contains(t, read, first)
				assert.Contains(t, send, second)
			} else {
				selected := make(chan struct{})
				proceed := make(chan struct{})
				release := sync.OnceFunc(func() { close(proceed) })
				defer release()
				c.rdb.AddHook(&redisFault{
					arg: "pulse:stream:chorus:" + swarm + ":chan:work:lifecycle",
					after: func(context.Context) {
						close(selected)
						<-proceed
					},
				})
				sendDone, readDone := make(chan string, 1), make(chan string, 1)
				go func() { sendDone <- worker.call("send", args) }()
				select {
				case <-selected:
				case <-time.After(3 * time.Second):
					t.Fatal("Send did not reach unread selection")
				}
				go func() { readDone <- reader.call("read", map[string]any{"wait_sec": 1}) }()
				require.Eventually(t, func() bool {
					return c.rdb.ZCard(t.Context(), "semaphore:chorus:participant:worker:waiters").Val() == 1
				}, 3*time.Second, 10*time.Millisecond, "Read waits while Send owns the selected messages")
				release()
				for _, result := range []struct {
					from <-chan string
					into *string
				}{{sendDone, &send}, {readDone, &read}} {
					select {
					case *result.into = <-result.from:
					case <-time.After(3 * time.Second):
						t.Fatal("Read and Send did not both finish")
					}
				}
				assert.Contains(t, send, first)
				assert.Contains(t, send, second)
				assert.Equal(t, "none", read)
			}

			assert.Contains(t, send, "sent @lead#1")
			assert.NotContains(t, send, "reading unavailable")
			for _, msg := range []string{first, second} {
				assert.Equal(t, 1, strings.Count(read+"\n"+send, msg))
			}
			assert.Equal(t, "@worker->me#1 (#work): Worker update", lead.call("read", nil))
			assert.Equal(t, "none", reader.call("read", nil))
			assert.Equal(t, "none", lead.call("read", nil))
		})
	}
}

// TestSendRefusesAfterLeavingDestination verifies the destination check when
// a sender leaves after admission but still owns its registration and inbox.
func TestSendRefusesAfterLeavingDestination(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	lead := c.newAgent(1, "send-left-channel", "lead")
	worker := c.newAgent(0, "send-left-channel", "worker")
	other := c.newAgent(1, "send-left-channel", "worker")
	join := map[string]any{"channels": []string{"#work", "#stay"}}
	lead.call("join", join)
	worker.call("join", join)
	lead.send("@worker", "Keep this unread", 0)

	c.advanceClock(2 * time.Minute)
	beforeNextRedisCommand(c, "agent:worker", func() {
		other.call("leave", map[string]any{"channels": []string{"#work"}})
	})
	worker.callExpectingError("send", map[string]any{"to": "#work", "text": "Refused outbound"})
	assert.NotContains(t, lead.call("read", nil), "Refused outbound")
	assert.Equal(t, "@lead->me#1: Keep this unread", other.call("read", nil))
	assert.Equal(t, "none", other.call("read", nil))
}

// TestSendKeepsReceiptOnUncertainReadPosition checks that a cursor write
// failure returns the messages already selected and stops the follow-up drain
// before it can put the same line in the response twice.
func TestSendKeepsReceiptOnUncertainReadPosition(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	lead := c.newAgent(0, "send-cursor-failure", "lead")
	worker := c.newAgent(0, "send-cursor-failure", "worker")
	join := map[string]any{"channels": []string{"#work"}}
	lead.call("join", join)
	worker.call("join", join)
	lead.send("#work", "Pending during send", 0)

	failNextRedisCommand(c, "cur:worker:#work")
	out := worker.call("send", map[string]any{"to": "#work", "text": "Worker update"})
	assert.Contains(t, out, "sent #work#2")
	assert.Contains(t, out, "reading unavailable. Call read to retry.")
	assert.Equal(t, 1, strings.Count(out, "Pending during send"), out)
	assert.Equal(t, "#work#2 @worker: Worker update", lead.call("read", nil))
	assert.Equal(t, "#work#1 @lead: Pending during send", worker.call("read", nil))
	assert.Equal(t, "none", worker.call("read", nil))
}

// TestSendReturnsFullUnreadBatch checks the send result on a subscribed
// channel, including the oldest message at the retention boundary and the
// sender's own post at the end of the batch.
func TestSendReturnsFullUnreadBatch(t *testing.T) {
	for _, retain := range []int{20, 21} {
		t.Run(fmt.Sprint(retain), func(t *testing.T) {
			c := newTestCluster(t, 1, []chorus.Option{chorus.WithStreamMaxLen(retain)})
			lead := c.newAgent(0, "send-full-batch", "lead")
			worker := c.newAgent(0, "send-full-batch", "worker")
			join := map[string]any{"channels": []string{"#work"}}
			lead.call("join", join)
			worker.call("join", join)
			for i := 1; i <= 20; i++ {
				lead.send("#work", fmt.Sprintf("Note %d", i), 0)
			}

			sent := worker.send("#work", "@all Worker update", 0)
			assert.Equal(t, 21, sent.seq)
			require.Len(t, sent.unread, 20)
			for i, msg := range sent.unread {
				assert.Equal(t, i+1, msg.seq)
				assert.Equal(t, "lead", msg.sender)
			}
			assert.Equal(t, "none", worker.call("read", nil))
			assert.Equal(t, "#work#21 @worker: @all Worker update", lead.call("read", nil))
		})
	}
}

// TestCompletedToolKeepsReceiptAfterReadFailure verifies that a snapshot
// failure leaves pending work unread and reports the operation that completed.
func TestCompletedToolKeepsReceiptAfterReadFailure(t *testing.T) {
	for _, tool := range []string{"join", "send"} {
		t.Run(tool, func(t *testing.T) {
			const swarm = "snapshot-failed"
			c := newTestCluster(t, 1, nil)
			lead := c.newAgent(0, swarm, "lead")
			worker := c.newAgent(0, swarm, "worker")
			lead.call("who", nil)
			worker.call("who", nil)
			lead.send("@worker", "Pending work", 0)
			failNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:worker:lifecycle")

			var out string
			switch tool {
			case "join":
				out = worker.call("join", map[string]any{"channels": []string{"#work"}})
				assert.Contains(t, out, "joined #work")
			case "send":
				out = worker.call("send", map[string]any{"to": "@lead", "text": "Worker update"})
				assert.Contains(t, out, "sent @lead#1")
				assert.Equal(t, "@worker->me#1: Worker update", lead.call("read", nil))
			}
			assert.Contains(t, out, "reading unavailable. Call read to retry.")
			assert.NotContains(t, out, "Pending work")
			assert.Equal(t, "@lead->me#1: Pending work", worker.call("read", nil))
			assert.Equal(t, "none", worker.call("read", nil))
		})
	}
}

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
			if !tc.noUnread {
				lead.send("@"+worker, pending, 0)
			}
			if tc.tool == "send" {
				// Pause at the presence refresh to change the owner before
				// publication, whether or not the sender has unread work.
				c.advanceClock(2 * time.Minute)
				pauseAt = "agent:" + worker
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
		from  <-chan string
		want  string
		read  *emulatedAgent
		inbox []string
	}{
		{aliceSent, "sent @bob#2", alice, []string{"Bob asks Alice.", "Bob replies."}},
		{bobSent, "sent @alice#2", bob, []string{"Alice replies."}},
		{from: left, want: "left #work"},
	} {
		select {
		case out := <-receipt.from:
			assert.Contains(t, out, receipt.want)
			if receipt.read != nil {
				delivered := out + "\n" + receipt.read.call("read", nil)
				for _, message := range receipt.inbox {
					assert.Equal(t, 1, strings.Count(delivered, message), delivered)
				}
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("operation did not finish: %s", receipt.want)
		}
	}
}

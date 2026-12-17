// This file exercises read ownership across Chorus terminal registrations.
package chorus_test

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
)

// TestClaimedReadKeepsReplacementMessagesUnread pauses selection after entry
// verification. Both a new owner with stale labels and a same-process rejoin
// have a new registration. The earlier request cannot save their positions.
func TestClaimedReadKeepsReplacementMessagesUnread(t *testing.T) {
	for _, sameProcess := range []bool{false, true} {
		name := "unclaimed replacement after failed release"
		if sameProcess {
			name = "same process rejoin"
		}
		t.Run(name, func(t *testing.T) {
			const swarm = "read-replacement"
			c, inventory, claimant, peer := terminalReadCluster(t, swarm)
			api := c.newAgent(1, swarm, "api")
			if sameProcess {
				client := c.replicas[1].httpServer.Client()
				client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: "t1"}
			} else {
				inventory.failRelease = true
			}
			replace := func() {
				api.call("leave", map[string]any{"channels": []string{"#work"}})
				api.call("who", map[string]any{})
				peer.send("@api", "Waiting after the handoff", 0)
			}
			const stream = "pulse:stream:chorus:" + swarm + ":dm:api:lifecycle"
			if sameProcess {
				peer.send("@api", "Waiting before the handoff", 0)
				beforeNextRedisCommand(c, stream, replace)
				claimant.callExpectingError("read", map[string]any{})
			} else {
				startedAt := c.currentTime().Unix()
				c.advanceClock(30 * time.Second)
				finished := make(chan struct{})
				go func() {
					defer close(finished)
					claimant.callExpectingError("read", map[string]any{"wait_sec": 8})
				}()
				require.Eventually(t, func() bool {
					view, _ := getView(t, c.replicas[0].httpServer.URL, swarm, "", 0, http.StatusOK)
					for _, agent := range view.Agents {
						if agent.Handle == "api" {
							return agent.LastSeen > startedAt
						}
					}
					return false
				}, 3*time.Second, 10*time.Millisecond, "the read verified its original registration")
				// Install the pause after the producer has stored its message
				// and just before the head update wakes the waiting reader.
				beforeNextRedisCommand(c, "head:@api", func() {
					beforeNextRedisCommand(c, stream, replace)
				})
				peer.send("@api", "Waiting before the handoff", 0)
				select {
				case <-finished:
				case <-time.After(9 * time.Second):
					t.Fatal("the old read did not return")
				}
			}
			out := api.call("read", map[string]any{})
			assert.Contains(t, out, "Waiting before the handoff")
			assert.Contains(t, out, "Waiting after the handoff")
		})
	}
}

// TestClaimedReadChecksCurrentSubscription removes just the requested channel
// while the same program stays registered and subscribed to another channel.
func TestClaimedReadChecksCurrentSubscription(t *testing.T) {
	const swarm = "read-unsubscribed"
	c, _, claimant, peer := terminalReadCluster(t, swarm)
	claimant.call("join", map[string]any{"channels": []string{"#stay"}})
	peer.call("join", map[string]any{"channels": []string{"#work"}})
	peer.send("#work", "Unread in the removed channel", 0)
	api := c.newAgent(1, swarm, "api")
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:work:lifecycle", func() {
		api.call("leave", map[string]any{"channels": []string{"#work"}})
	})
	claimant.callExpectingError("read", map[string]any{"from": "#work"})
	assert.Contains(t, claimant.call("who", map[string]any{}), "#stay [sub")
}

// TestClaimedReadDiscardsSelectionAfterRejoin keeps the registration and the
// channel stream alive while a fresh subscription starts at the current head.
func TestClaimedReadDiscardsSelectionAfterRejoin(t *testing.T) {
	const swarm = "read-after-channel-rejoin"
	c, _, claimant, peer := terminalReadCluster(t, swarm)
	claimant.call("join", map[string]any{"channels": []string{"#stay"}})
	peer.call("join", map[string]any{"channels": []string{"#work"}})
	peer.send("#work", "Unread before leaving", 0)
	api := c.newAgent(1, swarm, "api")

	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:work:lifecycle", func() {
		api.call("leave", map[string]any{"channels": []string{"#work"}})
		joined := api.call("join", map[string]any{"channels": []string{"#work"}, "tail": 0})
		assert.NotContains(t, joined, "Unread before leaving")
	})
	claimant.callExpectingError("read", map[string]any{"from": "#work"})
	peer.send("#work", "Unread after rejoining", 0)
	read := claimant.call("read", map[string]any{"from": "#work"})
	assert.Contains(t, read, "Unread after rejoining")
	assert.NotContains(t, read, "Unread before leaving")
}

// TestClaimedReadChecksPositionAfterOrdinaryRead pauses a claimed request
// while an ordinary read consumes just its first message. The earlier
// selection cannot redeliver that message or consume the remainder.
func TestClaimedReadChecksPositionAfterOrdinaryRead(t *testing.T) {
	for _, tool := range []string{"read", "join", "send"} {
		t.Run(tool, func(t *testing.T) {
			const swarm = "read-position-changed"
			c, _, claimant, peer := terminalReadCluster(t, swarm)
			api := c.newAgent(1, swarm, "api")
			raceRead := func() {
				peer.send("@api", "Read by the other request", 0)
				peer.send("@api", "Unread after the other request", 0)
				beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:api:lifecycle", func() {
					ordinary := api.call("read", map[string]any{"limit": 1})
					assert.Contains(t, ordinary, "Read by the other request")
					assert.NotContains(t, ordinary, "Unread after the other request")
				})
			}
			var receipt string
			switch tool {
			case "read":
				raceRead()
				claimant.callExpectingError("read", map[string]any{})
			case "join":
				raceRead()
				receipt = claimant.call("join", map[string]any{"channels": []string{"#joined"}})
				assert.Contains(t, receipt, "joined #joined")
			case "send":
				beforeNextRedisCommand(c, "head:#work", raceRead)
				receipt = claimant.call("send", map[string]any{"to": "#work", "text": "Send once"})
				assert.Contains(t, receipt, "sent #work#1")
			}
			if tool != "read" {
				assert.Contains(t, receipt, "reading unavailable. Call read to retry.")
				assert.NotContains(t, receipt, "Read by the other request")
				assert.NotContains(t, receipt, "Unread after the other request")
			}
			read := claimant.call("read", map[string]any{})
			assert.Contains(t, read, "Unread after the other request")
			assert.NotContains(t, read, "Read by the other request")
		})
	}
}

// TestClaimedJoinKeepsItsReceiptWhenReadingIsUnavailable verifies that a
// successful subscription is reported even if Herdr cannot verify the later
// unread delivery. An ordinary read still receives the waiting message.
func TestClaimedJoinKeepsItsReceiptWhenReadingIsUnavailable(t *testing.T) {
	const swarm = "join-reading-unavailable"
	c, inventory, claimant, peer := terminalReadCluster(t, swarm)
	peer.send("@api", "Waiting for the join", 0)
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:api:lifecycle", func() {
		inventory.mu.Lock()
		defer inventory.mu.Unlock()
		inventory.unavailable = true
	})
	out := claimant.call("join", map[string]any{"channels": []string{"#joined"}})
	assert.Contains(t, out, "joined #joined")
	assert.Contains(t, out, "reading unavailable")
	assert.Contains(t, out, "Call read to retry")
	assert.NotContains(t, out, "Waiting for the join")
	assert.Contains(t, c.newAgent(1, swarm, "api").call("read", map[string]any{}), "Waiting for the join")
}

// TestClaimedJoinReportsTheCurrentReader verifies that a terminal replaced
// after its accepted join keeps the join receipt without an instruction to
// issue a new read as the old session.
func TestClaimedJoinReportsTheCurrentReader(t *testing.T) {
	const swarm = "join-replaced-reader"
	c, inventory, claimant, peer := terminalReadCluster(t, swarm)
	api := c.newAgent(1, swarm, "api")
	peer.send("@api", "Unread at replacement", 0)
	inventory.failRelease = true
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:api:lifecycle", func() {
		api.call("leave", map[string]any{"channels": []string{"#work", "#joined"}})
		api.call("who", map[string]any{})
	})
	out := claimant.call("join", map[string]any{"channels": []string{"#joined"}})
	assert.Contains(t, out, "joined #joined")
	assert.Contains(t, out, "Read from the session currently registered")
	assert.NotContains(t, out, "Call read to retry")
	assert.NotContains(t, out, "Unread at replacement")
	assert.Contains(t, api.call("read", map[string]any{}), "Unread at replacement")
}

// TestClaimedSendKeepsItsReceiptAndEarlierUnread verifies a failed check at
// the second drain, after publication. The first drain's saved delivery stays
// in the response, and the refused batch stays unread.
func TestClaimedSendKeepsItsReceiptAndEarlierUnread(t *testing.T) {
	const swarm = "send-reading-unavailable"
	c, inventory, claimant, peer := terminalReadCluster(t, swarm)
	peer.send("@api", "Read before sending", 0)
	beforeNextRedisCommand(c, "head:#work", func() {
		peer.send("@api", "Read after sending", 0)
		inventory.mu.Lock()
		defer inventory.mu.Unlock()
		inventory.unavailable = true
	})
	out := claimant.call("send", map[string]any{"to": "#work", "text": "Send once"})
	assert.Contains(t, out, "sent #work#1")
	assert.Contains(t, out, "reading unavailable")
	assert.Contains(t, out, "Read before sending")
	assert.NotContains(t, out, "Read after sending")
	view, _ := getView(t, c.replicas[0].httpServer.URL, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Channels, 1)
	require.Len(t, view.Channels[0].Positions, 1)
	assert.Zero(t, view.Channels[0].Positions[0].ReadSeq, "the refused drain did not advance the sender position")
	remaining := c.newAgent(1, swarm, "api").call("read", map[string]any{})
	assert.Contains(t, remaining, "Read after sending")
	assert.NotContains(t, remaining, "Read before sending")
}

// TestClaimedReadUsesOneRegistrationIdentity verifies that an existing
// registration gains a proof on its first verified read. Activity, dormancy
// and repeat registration preserve it. An older writer dropping it after
// verification cannot cause a cursor to move without proof.
func TestClaimedReadUsesOneRegistrationIdentity(t *testing.T) {
	const swarm = "legacy-terminal-read"
	c, _, claimant, peer := terminalReadCluster(t, swarm)
	state, err := rmap.Join(t.Context(), "chorus:"+swarm+":state", c.rdb)
	require.NoError(t, err)
	defer state.Close()
	legacy := func() {
		encoded, err := json.Marshal(map[string]int64{"ts": c.currentTime().Unix()})
		require.NoError(t, err)
		_, err = state.SetAndWait(t.Context(), "agent:api", string(encoded))
		require.NoError(t, err)
	}
	registrationID := func() string {
		raw, err := c.rdb.HGet(t.Context(), "map:chorus:"+swarm+":state:content", "agent:api").Result()
		require.NoError(t, err)
		var record struct {
			ID string `json:"registration_id"`
		}
		require.NoError(t, json.Unmarshal([]byte(raw), &record))
		return record.ID
	}
	legacy()
	assert.Equal(t, "none", claimant.call("read", map[string]any{}))
	id := registrationID()
	require.NotEmpty(t, id)
	c.advanceClock(6 * time.Minute)
	c.replicas[0].svc.CheckDepartures(t.Context())
	claimant.call("read", map[string]any{})
	claimant.call("who", map[string]any{})
	claimant.call("join", map[string]any{"channels": []string{"#work"}})
	assert.Equal(t, id, registrationID())

	peer.send("@api", "Still waiting for an authorized read", 0)
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:api:lifecycle", legacy)
	claimant.callExpectingError("read", map[string]any{})
	assert.Empty(t, registrationID(), "a stale request cannot repair a missing ID at commit")
	assert.Contains(t, claimant.call("read", map[string]any{}), "Still waiting for an authorized read")
	assert.NotEqual(t, id, registrationID())
}

// terminalReadCluster starts two servers using the same stored registrations.
// Only the first server's client presents the verified Herdr terminal.
func terminalReadCluster(t *testing.T, swarm string) (*testCluster, *terminalInventory, *emulatedAgent, *emulatedAgent) {
	t.Helper()
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{"t1": testAgentTerminal("t1", 11)}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, strconv.Itoa)
	cluster := newTestCluster(t, 2, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	client := cluster.replicas[0].httpServer.Client()
	client.Transport = claimedTerminalTransport{RoundTripper: client.Transport, address: "t1"}
	claimant := cluster.newAgent(0, swarm, "api")
	claimant.call("join", map[string]any{"channels": []string{"#work"}})
	peer := cluster.newAgent(1, swarm, "lead")
	peer.call("who", map[string]any{})
	return cluster, inventory, claimant, peer
}

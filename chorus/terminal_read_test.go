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
			peer.send("@api", "Waiting before the handoff", 0)
			beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":dm:api:lifecycle", func() {
				api.call("leave", map[string]any{"channels": []string{"#work"}})
				api.call("who", map[string]any{})
				peer.send("@api", "Waiting after the handoff", 0)
			})
			claimant.callExpectingError("read", map[string]any{})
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
	assert.NotContains(t, out, "Waiting for the join")
	assert.Contains(t, c.newAgent(1, swarm, "api").call("read", map[string]any{}), "Waiting for the join")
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

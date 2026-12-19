// This file verifies native watch grants through the HTTP endpoints and Redis.
package chorus_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goahttp "goa.design/goa/v3/http"
	goa "goa.design/goa/v3/pkg"
)

// TestNativeWakeOfferDoesNotRead proves that one cue can lead to an ordinary
// read across a burst, and that a second replica cannot re-offer the same work.
func TestNativeWakeOfferDoesNotRead(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, worker, channel = "native-wake-offer", "worker", "#work"
	lead := c.newAgent(0, swarm, "lead")
	agent := c.newAgent(0, swarm, worker)
	join := map[string]any{"channels": []string{channel}}
	lead.call("join", join)
	codexCall(t, agent, codexRoot, "join", join, false)
	first := nativeWatchClient(t, c.replicas[0].httpServer)
	second := nativeWatchClient(t, c.replicas[1].httpServer)
	payload := &genwatch.ClaimWakePayload{Agent: worker, ThreadID: codexRoot, WaitSec: 1}

	lead.send(channel, "Passive project news.", 0)
	result, err := first.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	assert.False(t, result.(*genwatch.ClaimWakeResult).Granted)

	lead.send("@"+worker, "One direct task.", 0)
	lead.send(channel, "@worker one channel task.", 0)
	result, err = first.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	require.True(t, result.(*genwatch.ClaimWakeResult).Granted)
	contents := codexCall(t, agent, codexRoot, "read", nil, false)
	assert.Contains(t, contents, "One direct task.")
	assert.Contains(t, contents, "one channel task.")
	empty, _, _ := strings.Cut(codexCall(t, agent, codexRoot, "read", nil, false), "\n! watch:")
	assert.Equal(t, "none", empty)

	result, err = second.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	assert.False(t, result.(*genwatch.ClaimWakeResult).Granted)

	lead.send(channel, "@worker another task after rearm.", 0)
	payload.From = new(channel)
	result, err = second.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	require.True(t, result.(*genwatch.ClaimWakeResult).Granted)
	result, err = first.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	assert.False(t, result.(*genwatch.ClaimWakeResult).Granted)

	// An offered cue has no notification time. A text watcher can print a
	// fresh notice for that same position and record a real print time.
	c.advanceClock(3 * time.Minute)
	assert.NotContains(t, lead.call("who", nil), "notified, messages unread")
	raw, err := first.Collect()(t.Context(), &genwatch.CollectPayload{
		Agent: worker, From: new(channel), WaitSec: 1, Limit: 20, MentionsOnly: true, Fresh: true,
	})
	require.NoError(t, err)
	delivery, ok := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	require.True(t, ok)
	_, err = first.Confirm()(t.Context(), &genwatch.ConfirmPayload{Agent: worker, Confirmation: delivery.Confirmation})
	require.NoError(t, err)
	c.advanceClock(3 * time.Minute)
	assert.Contains(t, lead.call("who", nil), "notified, messages unread")
	assert.Contains(t, codexCall(t, agent, codexRoot, "read", nil, false), "another task after rearm.")
}

// TestNativeWakeLostOfferReply leaves one durable offer even when the caller
// cannot tell whether its grant was saved. Another replica must not re-offer
// that message, and Read still gets it.
func TestNativeWakeLostOfferReply(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, worker = "native-wake-unknown", "worker"
	lead := c.newAgent(0, swarm, "lead")
	agent := c.newAgent(1, swarm, worker)
	join := map[string]any{"channels": []string{"#work"}}
	lead.call("join", join)
	codexCall(t, agent, codexRoot, "join", join, false)
	first := nativeWatchClient(t, c.replicas[0].httpServer)
	payload := &genwatch.ClaimWakePayload{Agent: worker, ThreadID: codexRoot, WaitSec: 1}

	lead.send("@"+worker, "Retained despite the lost reply.", 0)
	loseNextRedisReply(c, "ann:"+worker+":@"+worker)
	_, err := first.ClaimWake()(t.Context(), payload)
	require.Error(t, err)

	// Start a new service after the lost reply, with no in-memory watch state.
	reopened, err := chorus.New(c.rdb, chorus.WithClock(c.currentTime))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reopened.Close()) })
	server := httptest.NewServer(chorus.NewHTTPHandler(reopened))
	t.Cleanup(server.Close)
	second := nativeWatchClient(t, server)
	result, err := second.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	assert.False(t, result.(*genwatch.ClaimWakeResult).Granted)
	assert.Contains(t, codexCall(t, agent, codexRoot, "read", nil, false), "Retained despite the lost reply.")
}

// TestNativeWakeRejectsStaleSelection interrupts the gap between selecting
// unread work and claiming it. A racing read or a lost lease cannot grant.
func TestNativeWakeRejectsStaleSelection(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, worker = "native-wake-stale", "worker"
	lead := c.newAgent(0, swarm, "lead")
	agent := c.newAgent(1, swarm, worker)
	join := map[string]any{"channels": []string{"#work"}}
	lead.call("join", join)
	codexCall(t, agent, codexRoot, "join", join, false)
	client := nativeWatchClient(t, c.replicas[0].httpServer)
	payload := &genwatch.ClaimWakePayload{Agent: worker, ThreadID: codexRoot, WaitSec: 1}
	const inbox = "pulse:stream:chorus:" + swarm + ":dm:" + worker + ":lifecycle"

	lead.send("@"+worker, "The racing read gets this.", 0)
	beforeNextRedisCommand(c, inbox, func() {
		assert.Contains(t, codexCall(t, agent, codexRoot, "read", nil, false), "The racing read gets this.")
	})
	result, err := client.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	assert.False(t, result.(*genwatch.ClaimWakeResult).Granted)

	lead.send("@"+worker, "The lost watch leaves this unread.", 0)
	beforeNextRedisCommand(c, inbox, func() {
		err := c.rdb.Del(t.Context(), "chorus:"+swarm+":watch:"+worker).Err()
		assert.NoError(t, err)
	})
	_, err = client.ClaimWake()(t.Context(), payload)
	var lost *goa.ServiceError
	require.ErrorAs(t, err, &lost)
	assert.Equal(t, "watch_lease_lost", lost.Name)
	assert.Contains(t, codexCall(t, agent, codexRoot, "read", nil, false), "The lost watch leaves this unread.")
}

// TestNativeWakeRequiresLocalPeer checks the TCP peer before looking up an
// owned registration. A Host header alone does not make a request local.
func TestNativeWakeRequiresLocalPeer(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	handler := chorus.NewHTTPHandler(c.replicas[0].svc)
	body := `{"agent":"worker","thread_id":"` + codexRoot + `","wait_sec":1}`
	req := httptest.NewRequest(http.MethodPost, "http://localhost"+genwatchclient.ClaimWakeWatchPath(), strings.NewReader(body))
	req.RemoteAddr = "192.0.2.1:9876"
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	assert.Equal(t, http.StatusForbidden, response.Code)
}

// TestNativeWakeVerifiesThreadBeforeBinding proves that a mismatched local
// watch cannot claim a terminal, while the registered thread can use it.
func TestNativeWakeVerifiesThreadBeforeBinding(t *testing.T) {
	const swarm, worker = "native-wake-terminal", "worker"
	inventory := &terminalInventory{records: map[string]hcdriver.Terminal{"t1": testAgentTerminal("t1", 11)}}
	bindings := hcdriver.NewBindings(inventory, "zsh", func(int) bool { return true }, strconv.Itoa)
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithTerminalBindings(bindings)})
	lead := c.newAgent(0, swarm, "lead")
	agent := c.newAgent(0, swarm, worker)
	join := map[string]any{"channels": []string{"#work"}}
	lead.call("join", join)
	codexCall(t, agent, codexRoot, "join", join, false)

	server := c.replicas[1].httpServer
	httpClient := server.Client()
	httpClient.Transport = claimedTerminalTransport{RoundTripper: httpClient.Transport, address: "t1"}
	client := nativeWatchClient(t, server)
	payload := &genwatch.ClaimWakePayload{Agent: worker, ThreadID: codexChild, WaitSec: 1}
	_, err := client.ClaimWake()(t.Context(), payload)
	var refused *goa.ServiceError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "invalid_caller", refused.Name)
	_, matched, err := bindings.OwnerIdentity(t.Context(), "t1", swarm, worker)
	require.NoError(t, err)
	assert.False(t, matched)

	lead.send("@"+worker, "For the registered thread.", 0)
	payload.ThreadID = codexRoot
	result, err := client.ClaimWake()(t.Context(), payload)
	require.NoError(t, err)
	require.True(t, result.(*genwatch.ClaimWakeResult).Granted)
	bound := c.newAgent(1, swarm, worker)
	assert.Contains(t, codexCall(t, bound, codexRoot, "read", nil, false), "For the registered thread.")
}

// nativeWatchClient uses the watch endpoint on a replica of the test service.
func nativeWatchClient(t *testing.T, server *httptest.Server) *genwatchclient.Client {
	t.Helper()
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	return genwatchclient.NewClient(address.Scheme, address.Host, server.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
}

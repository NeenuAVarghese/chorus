package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/goadesign/chorus/chorus"
	genwatchsrv "github.com/goadesign/chorus/gen/http/watch/server"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTerminalClaimStaysOnLoopback verifies that the client's transport adds
// a claim at the local hop and does not forward it to a redirect destination.
func TestTerminalClaimStaysOnLoopback(t *testing.T) {
	t.Setenv("HC_TERMINAL_ID", "t17b")
	const remote = "http://remote.example.test/mcp"
	claims := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		claims <- req.Header.Get(chorus.TerminalHeader)
		if req.URL.Path == "/redirect" {
			http.Redirect(w, req, remote, http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	// Both hostnames reach our fixture. The request URL still identifies each
	// hop exactly as it would without the test's network shortcut.
	dialer := &net.Dialer{}
	route := &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, network, server.Listener.Addr().String())
	}}
	defer route.CloseIdleConnections()
	client := &http.Client{Transport: terminalClaimTransport{route}}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/redirect", nil)
	require.NoError(t, err)
	response, err := client.Do(req)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	assert.NoError(t, response.Body.Close())
	assert.Equal(t, http.StatusNoContent, response.StatusCode)
	assert.Equal(t, "t17b", <-claims)
	assert.Empty(t, <-claims)
	assert.Empty(t, req.Header.Get(chorus.TerminalHeader))
}

// TestWatchForwardsTerminalClaim uses the real watch command and observes its
// request in the position of the daemon.
func TestWatchForwardsTerminalClaim(t *testing.T) {
	t.Setenv("HC_TERMINAL_ID", "t17b")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.Equal(t, "/watch/signal/collect", req.URL.Path)
		assert.Equal(t, "t17b", req.Header.Get(chorus.TerminalHeader))
		w.Header().Set("Content-Type", "application/json")
		result := &genwatch.CollectResult{Outcome: genwatch.NewOutcomeNoMessages("none")}
		assert.NoError(t, json.NewEncoder(w).Encode(genwatchsrv.NewCollectResponseBody(result)))
	}))
	defer server.Close()
	require.NoError(t, runWatch([]string{"api", "-addr", server.Listener.Addr().String(), "-wait", "0s"}, io.Discard))
}

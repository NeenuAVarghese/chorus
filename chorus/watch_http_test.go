// This file tests the HTTP request boundary of a long-running watch.
package chorus_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/stretchr/testify/require"
)

// watchBodyRead reports when the HTTP server reads bytes from a watch body.
type watchBodyRead struct {
	io.ReadCloser
	read chan<- struct{}
}

// Read reports the first body bytes without altering the HTTP reader's result.
func (r watchBodyRead) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		select {
		case r.read <- struct{}{}:
		default:
		}
	}
	return n, err
}

// TestChunkedWatchDisconnectReleasesLease sends the complete JSON object
// before the last HTTP chunk. The server can detect the client's disconnect
// as soon as the watch starts, even with this request framing.
func TestChunkedWatchDisconnectReleasesLease(t *testing.T) {
	const swarm, agent = "watch-chunks", "builder"
	ctx := t.Context()
	cluster := newTestCluster(t, 1, nil)
	worker := cluster.newAgent(0, swarm, agent)
	worker.call("join", map[string]any{"channels": []string{"#work"}})

	read := make(chan struct{}, 1)
	handler := chorus.NewHTTPHandler(cluster.replicas[0].svc)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = watchBodyRead{ReadCloser: r.Body, read: read}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	dial := net.Dialer{Timeout: time.Second}
	connection, err := dial.DialContext(ctx, "tcp", address.Host)
	require.NoError(t, err)
	t.Cleanup(func() { connection.Close() })
	require.NoError(t, connection.SetWriteDeadline(time.Now().Add(2*time.Second)))
	request := genwatchclient.NewCollectRequestBody(&genwatch.CollectPayload{Agent: agent, WaitSec: 4, Limit: 20})
	body, err := json.Marshal(request)
	require.NoError(t, err)
	_, err = fmt.Fprintf(connection, "POST %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\n"+
		"Transfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n", genwatchclient.CollectWatchPath(), address.Host, len(body), body)
	require.NoError(t, err)
	select {
	case <-read:
	case <-time.After(time.Second):
		t.Fatal("the server did not read the watch payload")
	}
	_, err = io.WriteString(connection, "0\r\n\r\n")
	require.NoError(t, err)

	key := "chorus:" + swarm + ":watch:" + agent
	var expires int64
	require.Eventually(t, func() bool {
		until, err := cluster.rdb.HGet(ctx, key, "until").Int64()
		if err == nil && until > time.Now().UnixMilli() {
			expires = until
			return true
		}
		return false
	}, time.Second, 10*time.Millisecond, "the watch must acquire a lease")
	require.NoError(t, connection.Close())
	require.Eventually(t, func() bool {
		until, err := cluster.rdb.HGet(ctx, key, "until").Int64()
		return err == nil && until < expires
	}, time.Second, 10*time.Millisecond, "closing the client must release the lease before the watch times out")
}

// TestWatchRejectsExcessTrailingData checks the limit on bytes left in the
// request after Goa decodes one watch payload.
func TestWatchRejectsExcessTrailingData(t *testing.T) {
	const swarm, agent = "watch-body-limit", "builder"
	cluster := newTestCluster(t, 1, nil)
	worker := cluster.newAgent(0, swarm, agent)
	worker.call("join", map[string]any{"channels": []string{"#work"}})
	server := cluster.replicas[0].httpServer
	request := genwatchclient.NewCollectRequestBody(&genwatch.CollectPayload{Agent: agent, Limit: 20})
	body, err := json.Marshal(request)
	require.NoError(t, err)
	// Leave more than 256 KiB even after the JSON decoder's first read.
	padded := string(body) + strings.Repeat(" ", 264<<10)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		server.URL+genwatchclient.CollectWatchPath(), strings.NewReader(padded))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, response.Body.Close()) })
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
}

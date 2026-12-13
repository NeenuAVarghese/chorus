// This file exercises the dashboard route against Redis and a framed Herdr fixture.
package chorus_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	genchorus "github.com/goadesign/chorus/gen/chorus"
)

// observationLabels exposes a live terminal whose reported foreground can
// change between requests. The test uses this same record for both protocols.
type observationLabels struct {
	// foreground is the PID reported by the test terminal.
	foreground atomic.Int64
	// updates carries live Herdr inventory changes to the test driver.
	updates chan hcdriver.Update
	// listings counts inventory RPCs independent of the event subscription.
	listings atomic.Int64
}

// observationMode selects what the fixture expects after its first paint.
type observationMode int32

const (
	observationOwnerChange observationMode = iota
	observationExcessCredit
	observationDeparture
)

// TestObserveTerminal exercises the real Goa HTTP and WebSocket route with
// Redis presence and a fake framed Herdr connection. No Herdr process is needed.
func TestObserveTerminal(t *testing.T) {
	cluster := newTestCluster(t, 0, nil)
	labels := &observationLabels{}
	labels.foreground.Store(73)
	bindings := hcdriver.NewBindings(labels, "sh", func(pid int) bool { return pid == 73 }, func(pid int) string {
		if pid == 73 {
			return "start-73"
		}
		return ""
	})
	opened := make(chan struct{}, 8)
	var mode atomic.Int32
	svc, err := chorus.New(cluster.rdb, chorus.WithTerminalBindings(bindings),
		chorus.WithTerminalObservation(func(_ context.Context) (io.ReadWriteCloser, error) {
			conn, core := net.Pipe()
			_ = core.SetDeadline(time.Now().Add(5 * time.Second))
			opened <- struct{}{}
			go serveObservation(t, core, labels.record(), observationMode(mode.Load()))
			return conn, nil
		}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })
	_, err = svc.Join(t.Context(), &genchorus.JoinPayload{
		Swarm: "work", Agent: "builder", Model: "test-model", Channels: []string{"#team"},
	})
	require.NoError(t, err)
	srv := httptest.NewUnstartedServer(nil)
	origin := "http://" + srv.Listener.Addr().String()
	handler := chorus.NewHTTPHandler(svc, origin, "http://localhost:1")
	srv.Config.Handler = handler
	srv.Start()
	t.Cleanup(srv.Close)
	path := "/swarms/work/agents/builder/terminal"

	for _, tc := range []struct {
		name, peer, origin string
		local              net.IP
	}{
		{name: "configured but foreign origin", peer: "127.0.0.1:12345", origin: "http://localhost:1", local: net.IPv4(127, 0, 0, 1)},
		{name: "missing origin", peer: "127.0.0.1:12345", local: net.IPv4(127, 0, 0, 1)},
		{name: "remote peer", peer: "192.0.2.1:12345", origin: origin, local: net.IPv4(127, 0, 0, 1)},
		{name: "non-loopback destination", peer: "127.0.0.1:12345", origin: origin, local: net.IPv4(192, 0, 2, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.WithValue(t.Context(), http.LocalAddrContextKey, &net.TCPAddr{IP: tc.local})
			req := httptest.NewRequestWithContext(ctx, "GET", origin+path, nil)
			req.RemoteAddr = tc.peer
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)
			require.Equal(t, http.StatusForbidden, resp.Code)
			require.Empty(t, opened)
		})
	}

	originHeader := http.Header{"Origin": {origin}}
	dial := func(path string) (*websocket.Conn, *http.Response, error) {
		return websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(origin, "http")+path, originHeader)
	}
	_, refused, err := dial("/swarms/work/agents/unknown/terminal")
	require.ErrorIs(t, err, websocket.ErrBadHandshake)
	require.Equal(t, http.StatusNotFound, refused.StatusCode)
	require.NoError(t, refused.Body.Close())
	require.Empty(t, opened)

	// A stale swarm snapshot can still show the participant after its shared
	// registration index points elsewhere. That snapshot cannot authorize attach.
	require.NoError(t, cluster.rdb.HSet(t.Context(), "chorus:agents", "builder", "elsewhere").Err())
	_, refused, err = dial(path)
	require.ErrorIs(t, err, websocket.ErrBadHandshake)
	require.Equal(t, http.StatusNotFound, refused.StatusCode)
	require.NoError(t, refused.Body.Close())
	require.Empty(t, opened)
	require.NoError(t, cluster.rdb.HSet(t.Context(), "chorus:agents", "builder", "work").Err())

	labels.foreground.Store(74)
	_, refused, err = dial(path)
	require.ErrorIs(t, err, websocket.ErrBadHandshake)
	require.Equal(t, http.StatusNotFound, refused.StatusCode)
	require.NoError(t, refused.Body.Close())
	require.Len(t, opened, 1, "stale binding was checked against Herdr")

	labels.foreground.Store(73)
	for _, test := range []struct {
		name string
		mode observationMode
	}{
		{name: "streams through owner change", mode: observationOwnerChange},
		{name: "refuses excess credit", mode: observationExcessCredit},
		{name: "closes when participant leaves", mode: observationDeparture},
	} {
		t.Run(test.name, func(t *testing.T) {
			mode.Store(int32(test.mode))
			conn, response, err := dial(path)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			require.Equal(t, "private, no-store", response.Header.Get("Cache-Control"))
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
			_, size, err := conn.ReadMessage()
			require.NoError(t, err)
			require.JSONEq(t, `{"event":{"kind":"size","value":{"cols":90,"rows":30}}}`, string(size))
			_, output, err := conn.ReadMessage()
			require.NoError(t, err)
			require.JSONEq(t, `{"event":{"kind":"output","value":"dGVzdA=="}}`, string(output))

			credit := 4
			want := websocket.CloseNormalClosure
			if test.mode == observationExcessCredit {
				credit++
				want = websocket.CloseAbnormalClosure
			}
			require.NoError(t, conn.WriteJSON(map[string]int{"bytes": credit}))
			if test.mode == observationDeparture {
				_, err := svc.Leave(t.Context(), &genchorus.LeavePayload{Agent: "builder", Channels: []string{"#team"}})
				require.NoError(t, err)
			}
			_, _, err = conn.ReadMessage()
			require.True(t, websocket.IsCloseError(err, want), "%v", err)
		})
	}
}

// TestTerminalAvailabilityWakesView changes Herdr's terminal records. The
// existing HTTP long poll must exit without a swarm message or timer.
func TestTerminalAvailabilityWakesView(t *testing.T) {
	cluster := newTestCluster(t, 0, nil)
	labels := &observationLabels{updates: make(chan hcdriver.Update, 2)}
	labels.foreground.Store(73)
	var armProbe atomic.Bool
	buildStarted := make(chan struct{}, 1)
	bindings := hcdriver.NewBindings(labels, "sh", func(pid int) bool { return pid == 73 }, func(pid int) string {
		if armProbe.Load() {
			select {
			case buildStarted <- struct{}{}:
			default:
			}
		}
		if pid == 73 {
			return "start-73"
		}
		return ""
	})
	svc, err := chorus.New(cluster.rdb, chorus.WithTerminalBindings(bindings),
		chorus.WithTerminalObservation(func(context.Context) (io.ReadWriteCloser, error) {
			return nil, io.ErrClosedPipe
		}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })
	_, err = svc.Join(t.Context(), &genchorus.JoinPayload{
		Swarm: "work", Agent: "builder", Model: "test-model", Channels: []string{"#team"},
	})
	require.NoError(t, err)
	handler := chorus.NewHTTPHandler(svc)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	view, _ := getView(t, srv.URL, "work", "", 0, http.StatusOK)
	require.False(t, view.Agents[0].TerminalAvailable, "no driver is running")

	ctx, cancel := context.WithCancel(t.Context())
	driverDone := make(chan struct{})
	go func() {
		defer close(driverDone)
		hcdriver.Run(ctx, labels, svc, bindings, 5*time.Minute)
	}()
	t.Cleanup(func() {
		cancel()
		<-driverDone
	})
	labels.updates <- hcdriver.Update{Snapshot: true, Terminals: []hcdriver.Terminal{labels.record()}}
	require.Eventually(t, func() bool { return bindings.ObservableHandles("work")["builder"] }, 2*time.Second, 2*time.Millisecond)
	view, etag := getView(t, srv.URL, "work", "", 0, http.StatusOK)
	require.True(t, view.Agents[0].TerminalAvailable)
	initialListings := labels.listings.Load()

	for _, fixture := range []struct {
		name string
		peer string
		dest net.IP
	}{
		{name: "remote peer", peer: "192.0.2.1:1234", dest: net.IPv4(127, 0, 0, 1)},
		{name: "remote destination", peer: "127.0.0.1:1234", dest: net.IPv4(192, 0, 2, 1)},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			reqCtx := context.WithValue(t.Context(), http.LocalAddrContextKey, &net.TCPAddr{IP: fixture.dest})
			req := httptest.NewRequestWithContext(reqCtx, http.MethodGet, srv.URL+"/swarms/work/view", nil)
			req.RemoteAddr = fixture.peer
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)
			require.Equal(t, http.StatusOK, resp.Code)
			var remoteView viewDoc
			require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &remoteView))
			require.Len(t, remoteView.Agents, 1)
			require.False(t, remoteView.Agents[0].TerminalAvailable)
		})
	}

	for _, scenario := range []struct {
		name   string
		change func(*hcdriver.Terminal)
	}{
		{name: "foreground changed", change: func(term *hcdriver.Terminal) { term.Foreground.PID = 74 }},
		{name: "terminal finished", change: func(term *hcdriver.Terminal) { term.State, term.PID = "finished", nil }},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			// Restore a verified terminal before running the next transition.
			if !bindings.ObservableHandles("work")["builder"] {
				labels.updates <- hcdriver.Update{Snapshot: true, Terminals: []hcdriver.Terminal{labels.record()}}
				require.Eventually(t, func() bool { return bindings.ObservableHandles("work")["builder"] }, 2*time.Second, 2*time.Millisecond)
				view, etag = getView(t, srv.URL, "work", "", 0, http.StatusOK)
				require.True(t, view.Agents[0].TerminalAvailable)
				initialListings = labels.listings.Load()
			}
			pollCtx, stopPoll := context.WithTimeout(t.Context(), 3*time.Second)
			defer stopPoll()
			req, err := http.NewRequestWithContext(pollCtx, http.MethodGet, srv.URL+"/swarms/work/view?wait=20", nil)
			require.NoError(t, err)
			req.Header.Set("If-None-Match", etag)
			armProbe.Store(true)
			type pollResult struct {
				resp *http.Response
				err  error
			}
			reply := make(chan pollResult, 1)
			go func() {
				resp, err := srv.Client().Do(req)
				reply <- pollResult{resp, err}
			}()
			select {
			case <-buildStarted:
			case <-pollCtx.Done():
				t.Fatal("dashboard did not start building the waiting view")
			}
			armProbe.Store(false)
			term := labels.record()
			scenario.change(&term)
			labels.updates <- hcdriver.Update{Terminals: []hcdriver.Terminal{term}}
			got := <-reply
			require.NoError(t, got.err, "waiting view must wake on the terminal update")
			defer got.resp.Body.Close()
			require.Equal(t, http.StatusOK, got.resp.StatusCode)
			require.NotEqual(t, etag, got.resp.Header.Get("ETag"))
			require.NoError(t, json.NewDecoder(got.resp.Body).Decode(&view))
			require.False(t, view.Agents[0].TerminalAvailable)
			require.Equal(t, initialListings, labels.listings.Load(), "view rebuilds must reuse the existing inventory")
		})
	}
}

// Terminals supplies Herdr's inventory to registration recovery.
func (c *observationLabels) Terminals(context.Context, bool) ([]hcdriver.Terminal, error) {
	c.listings.Add(1)
	return []hcdriver.Terminal{c.record()}, nil
}

// Terminal supplies the same record to the driver's label cleanup.
func (c *observationLabels) Terminal(_ context.Context, address string) (hcdriver.Terminal, bool, error) {
	term := c.record()
	return term, address == term.Address, nil
}

// SetLabels accepts label cleanup. The framed fixture never emits this change,
// allowing the route test to prove that leaving the swarm also closes the pane.
func (*observationLabels) SetLabels(context.Context, string, map[string]string) error {
	return nil
}

// Subscribe feeds the driver's live inventory without a background Herdr process.
func (c *observationLabels) Subscribe(ctx context.Context, emit func(hcdriver.Update)) error {
	for {
		select {
		case update := <-c.updates:
			emit(update)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Send is unused because the test sends no messages to the participant.
func (*observationLabels) Send(context.Context, string, string, string) error {
	return nil
}

// record describes one bound participant in both the inventory and framed API.
func (c *observationLabels) record() hcdriver.Terminal {
	pid := 5
	return hcdriver.Terminal{
		Address: "t1", State: "live", PID: &pid,
		Labels: map[string]string{
			"chorus.swarm": "work", "chorus.handle": "builder",
			"chorus.bound": "73", "chorus.process-start": "73:start-73",
		},
		Foreground: &hcdriver.Foreground{PID: int(c.foreground.Load()), Argv: []string{"agent"}},
	}
}

// serveObservation handles the Herdr requests in their wire order. It ends the
// normal stream with a foreground change, independently of browser polling.
func serveObservation(t *testing.T, core net.Conn, term hcdriver.Terminal, mode observationMode) {
	defer core.Close()
	reader := bufio.NewReader(core)
	line, err := reader.ReadBytes('\n')
	if !assert.NoError(t, err) {
		return
	}
	assert.JSONEq(t, `{"jsonrpc":"2.0","id":1,"method":"hello","params":{"framed":true}}`, string(line))
	if _, err := io.WriteString(core, `{"jsonrpc":"2.0","id":1,"result":{"framed":true}}`+"\n"); !assert.NoError(t, err) {
		return
	}
	channel, kind, data, err := readTestHerdrFrame(reader)
	if !assert.NoError(t, err) {
		return
	}
	assert.Equal(t, uint32(0), channel)
	assert.Zero(t, kind)
	assert.JSONEq(t, `{"jsonrpc":"2.0","id":2,"method":"events.subscribe","params":{"labels":{"chorus.swarm":"work","chorus.handle":"builder"}}}`, string(data))
	sub, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 2, "result": map[string]any{"channel": 5, "seq": 9, "terminals": []hcdriver.Terminal{term}},
	})
	if !assert.NoError(t, err) || !assert.NoError(t, writeTestHerdrFrame(core, 0, 0, sub)) {
		return
	}
	channel, kind, data, err = readTestHerdrFrame(reader)
	if term.Foreground.PID != 73 {
		assert.ErrorIs(t, err, io.EOF)
		return
	}
	if !assert.NoError(t, err) {
		return
	}
	assert.Equal(t, uint32(0), channel)
	assert.Zero(t, kind)
	assert.JSONEq(t, `{"jsonrpc":"2.0","id":3,"method":"terminal.attach","params":{"terminal":"t1","observe":true,"history":200,"resize_notifications":true,"cols":80,"rows":24}}`, string(data))
	type attachTerminal struct {
		hcdriver.Terminal
		Cols int `json:"cols"`
		Rows int `json:"rows"`
	}
	attach, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 3, "result": map[string]any{"channel": 6, "terminal": attachTerminal{term, 90, 30}},
	})
	if !assert.NoError(t, err) ||
		!assert.NoError(t, writeTestHerdrFrame(core, 0, 0, attach)) ||
		!assert.NoError(t, writeTestHerdrFrame(core, 6, 0, []byte("test"))) {
		return
	}
	channel, kind, data, err = readTestHerdrFrame(reader)
	if mode == observationExcessCredit {
		assert.ErrorIs(t, err, io.EOF, "excess credit must not reach the terminal")
		return
	}
	if !assert.NoError(t, err) {
		return
	}
	assert.Equal(t, uint32(6), channel)
	assert.Equal(t, byte(1), kind)
	assert.Equal(t, []byte{4, 0, 0, 0}, data)
	if mode == observationDeparture {
		_, _, _, err := readTestHerdrFrame(reader)
		assert.ErrorIs(t, err, io.EOF, "leaving the swarm must detach from Herdr")
		return
	}
	event := `{"jsonrpc":"2.0","method":"event","params":{"type":"foreground","terminal":"t1","seq":10,"data":{"pid":74}}}` + "\n"
	assert.NoError(t, writeTestHerdrFrame(core, 5, 0, []byte(event)))
}

// readTestHerdrFrame decodes the frames sent by Chorus in the fixture.
func readTestHerdrFrame(r io.Reader) (uint32, byte, []byte, error) {
	var header [9]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, 0, nil, err
	}
	body := make([]byte, binary.LittleEndian.Uint32(header[5:]))
	_, err := io.ReadFull(r, body)
	return binary.LittleEndian.Uint32(header[:]), header[4], body, err
}

// writeTestHerdrFrame sends one genuine wire frame with the requested body.
func writeTestHerdrFrame(w io.Writer, channel uint32, kind byte, body []byte) error {
	packet := make([]byte, 9+len(body))
	binary.LittleEndian.PutUint32(packet, channel)
	packet[4] = kind
	binary.LittleEndian.PutUint32(packet[5:], uint32(len(body)))
	copy(packet[9:], body)
	_, err := w.Write(packet)
	return err
}

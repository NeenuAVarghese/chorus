// This file tests how the watch command answers a wait that Chorus ended
// because the wait's lease lapsed, as it does after the computer sleeps.
package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	genwatchserver "github.com/goadesign/chorus/gen/http/watch/server"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/goadesign/chorus/internal/watchhint"
	"github.com/stretchr/testify/assert"
	goahttp "goa.design/goa/v3/http"
	goa "goa.design/goa/v3/pkg"
)

// watchReply is what the test server does with one collect request.
type watchReply struct {
	// hold is how long the server keeps the wait open before it answers.
	hold time.Duration
	// answer writes the collect response, or drops the connection.
	answer func(http.ResponseWriter, *http.Request)
}

// TestRunWatchStartsANewWaitAfterALostLease drives the watch command against a
// server that ends waits with a lost lease, as Chorus does each time the
// computer wakes after sleeping past the lease, possibly several times in a
// row. A lost lease is the server's answer, so the command starts a new wait
// until a delivery, the end of -wait, a takeover, or a server that stays
// unreachable for the reconnect window ends it.
func TestRunWatchStartsANewWaitAfterALostLease(t *testing.T) {
	t.Setenv("HC_TERMINAL_ID", "")
	defaultWindow := watchReconnectWindow
	watchReconnectWindow = 400 * time.Millisecond
	t.Cleanup(func() { watchReconnectWindow = defaultWindow })

	const signal = "#team: 1 new. Call read."
	encodeError := genwatchserver.EncodeCollectError(goahttp.ResponseEncoder, nil)
	encodeResult := genwatchserver.EncodeCollectResponse(goahttp.ResponseEncoder)
	lostLease := func(w http.ResponseWriter, r *http.Request) {
		lost := genwatch.MakeWatchLeaseLost(errors.New("the watch lost its lease"))
		assert.NoError(t, encodeError(r.Context(), w, lost))
	}
	takeover := func(w http.ResponseWriter, r *http.Request) {
		replaced := genwatch.MakeInvalidCaller(errors.New("another watch took over for this agent"))
		assert.NoError(t, encodeError(r.Context(), w, replaced))
	}
	delivery := func(w http.ResponseWriter, r *http.Request) {
		result := &genwatch.CollectResult{Outcome: genwatch.NewOutcomeDelivery(&genwatch.OutcomeBranchDelivery{
			Text: signal,
			Confirmation: &genwatch.WatchConfirmation{
				Swarm:     "default",
				Positions: []*genwatch.WatchPosition{{Target: "#team", After: 0, Through: 1, Generation: "1"}},
			},
		})}
		assert.NoError(t, encodeResult(r.Context(), w, result))
	}
	drop := func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if assert.NoError(t, err) {
			assert.NoError(t, conn.Close())
		}
	}
	lapse := func(hold time.Duration) watchReply { return watchReply{hold: hold, answer: lostLease} }

	cases := []struct {
		name string
		wait time.Duration
		// replies answers each collect in order; the last one repeats.
		replies []watchReply
		// wantSignal expects the delivery before the rearm line.
		wantSignal bool
		// wantErr names the error the command returns; empty means none.
		wantErr string
		// minCollects is the fewest collect requests the command must send.
		minCollects int32
		// minElapsed is the shortest time the command may take.
		minElapsed time.Duration
	}{
		{
			name:        "one lost lease, then a delivery",
			wait:        24 * time.Hour,
			replies:     []watchReply{lapse(0), {answer: delivery}},
			wantSignal:  true,
			minCollects: 2,
		},
		{
			name: "lost leases for longer than the reconnect window, then a delivery",
			wait: 24 * time.Hour,
			replies: []watchReply{
				lapse(150 * time.Millisecond), lapse(150 * time.Millisecond),
				lapse(150 * time.Millisecond), lapse(150 * time.Millisecond),
				lapse(150 * time.Millisecond), {answer: delivery},
			},
			wantSignal:  true,
			minCollects: 6,
		},
		{
			name: "a disconnect before lost leases does not count against the window after them",
			wait: 24 * time.Hour,
			replies: []watchReply{
				{answer: drop},
				lapse(150 * time.Millisecond), lapse(150 * time.Millisecond),
				lapse(150 * time.Millisecond), lapse(150 * time.Millisecond),
				{answer: drop}, {answer: delivery},
			},
			wantSignal:  true,
			minCollects: 7,
		},
		{
			name:        "-wait ends while leases keep lapsing",
			wait:        300 * time.Millisecond,
			replies:     []watchReply{lapse(50 * time.Millisecond)},
			minCollects: 2,
			minElapsed:  300 * time.Millisecond,
		},
		{
			name:        "a takeover after a lost lease ends the command",
			wait:        24 * time.Hour,
			replies:     []watchReply{lapse(0), {answer: takeover}},
			wantErr:     "invalid_caller",
			minCollects: 2,
		},
		{
			name:        "a server unreachable after a lost lease ends the command after the reconnect window",
			wait:        24 * time.Hour,
			replies:     []watchReply{lapse(0), {answer: drop}},
			wantErr:     "request_error",
			minCollects: 3,
			minElapsed:  watchReconnectWindow,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var collects atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
					return
				}
				if r.URL.Path == "/watch/signal/confirm" {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				reply := tc.replies[min(int(collects.Add(1)), len(tc.replies))-1]
				select {
				case <-time.After(reply.hold):
					reply.answer(w, r)
				case <-r.Context().Done():
				}
			}))
			t.Cleanup(server.Close)
			host := server.Listener.Addr().String()

			var output bytes.Buffer
			done := make(chan error, 1)
			started := time.Now()
			go func() {
				done <- runWatch([]string{"api", "-addr", host, "-wait", tc.wait.String()}, &output)
			}()
			var err error
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the watch command did not end")
			}
			elapsed := time.Since(started)

			assert.Equal(t, tc.wantErr, watchErrorName(err), "returned error: %v", err)
			want := ""
			if tc.wantErr == "" {
				want = "! watch: " + watchhint.Instruction(formatWatchRearmCommand("api", "", host, tc.wait, 20, true)) + "\n"
				if tc.wantSignal {
					want = signal + "\n" + want
				}
			}
			assert.Equal(t, want, output.String())
			assert.GreaterOrEqual(t, collects.Load(), tc.minCollects)
			assert.GreaterOrEqual(t, elapsed, tc.minElapsed)
		})
	}
}

// watchErrorName returns the name of the service or transport error err
// carries, or an empty name when err is nil.
func watchErrorName(err error) string {
	if err == nil {
		return ""
	}
	var serviceErr *goa.ServiceError
	if errors.As(err, &serviceErr) {
		return serviceErr.Name
	}
	var clientErr *goahttp.ClientError
	if errors.As(err, &clientErr) {
		return clientErr.Name
	}
	return err.Error()
}

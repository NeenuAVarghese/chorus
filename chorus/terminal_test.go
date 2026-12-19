package chorus

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/goadesign/chorus/chorus/hcdriver"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

type (
	// terminalFailureTracer observes the label-operation spans of a service.
	terminalFailureTracer struct {
		trace.Tracer
		recorded map[string]*terminalFailureSpan
	}

	// terminalFailureSpan records the outcome of one Herdr exchange.
	terminalFailureSpan struct {
		trace.Span
		err  error
		code codes.Code
	}

	// failedTerminalClient returns an outage instead of a label lookup.
	failedTerminalClient struct {
		hcdriver.LabelClient
		err error
	}
)

// TestTerminalBrowserEndings distinguishes expected browser disconnects from
// a failed server operation so a closed pane does not produce an error span.
func TestTerminalBrowserEndings(t *testing.T) {
	outage := errors.New("failed to encode terminal output")
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{name: "normal close", err: &websocket.CloseError{Code: websocket.CloseNormalClosure}, want: errTerminalClientEnded},
		{name: "closed tab", err: &websocket.CloseError{Code: websocket.CloseAbnormalClosure}, want: errTerminalClientEnded},
		{name: "browser stopped reading", err: &net.OpError{Op: "write", Err: net.ErrClosed}, want: errTerminalClientEnded},
		{name: "incomplete browser read", err: io.ErrUnexpectedEOF, want: errTerminalClientEnded},
		{name: "server failure", err: outage, want: outage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.ErrorIs(t, terminalBrowserError(tc.err), tc.want)
		})
	}
}

// TestTerminalRequestAcceptsOnlyLoopback verifies the watch and MCP routes
// only accept a single local terminal address from a loopback peer.
func TestTerminalRequestAcceptsOnlyLoopback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		peer    string
		headers []string
		want    string
	}{
		{name: "local", peer: "127.0.0.1:41000", headers: []string{"t9"}, want: "t9"},
		{name: "IPv6 local", peer: "[::1]:41000", headers: []string{"t9"}, want: "t9"},
		{name: "multi-character address", peer: "127.0.0.1:41000", headers: []string{"t17b"}, want: "t17b"},
		{name: "remote peer", peer: "192.0.2.1:41000", headers: []string{"t9"}},
		{name: "ambiguous claim", peer: "127.0.0.1:41000", headers: []string{"t9", "t8"}},
		{name: "unexpanded variable", peer: "127.0.0.1:41000", headers: []string{"${HC_TERMINAL_ID}"}},
		{name: "outside Herdr", peer: "127.0.0.1:41000", headers: []string{""}},
		{name: "remote terminal", peer: "127.0.0.1:41000", headers: []string{"remote/t1"}},
		{name: "terminal name", peer: "127.0.0.1:41000", headers: []string{"draft"}},
		{name: "oversize", peer: "127.0.0.1:41000", headers: []string{"t10000000"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := terminalRequest(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				assert.Equal(t, tc.want, requestTerminal(req.Context()))
			}))
			req := httptest.NewRequest(http.MethodPost, "http://localhost/mcp", nil)
			req.RemoteAddr = tc.peer
			for _, value := range tc.headers {
				req.Header.Add(TerminalHeader, value)
			}
			handler.ServeHTTP(httptest.NewRecorder(), req)
		})
	}
}

// TestTerminalFailuresAreTraced verifies the bind, leave check and release
// attempts record actual Herdr errors on separate spans while calls proceed.
func TestTerminalFailuresAreTraced(t *testing.T) {
	outage := errors.New("test Herdr outage")
	tracer := &terminalFailureTracer{
		Tracer:   noop.NewTracerProvider().Tracer("test"),
		recorded: make(map[string]*terminalFailureSpan),
	}
	svc := &Service{
		tracer:           tracer,
		terminalBindings: hcdriver.NewBindings(failedTerminalClient{err: outage}, "zsh", func(int) bool { return true }, func(int) string { return "" }),
	}
	ctx := context.WithValue(t.Context(), terminalContextKey{}, "t1")
	claim, err := svc.bindTerminal(ctx, "work", "api")
	require.NoError(t, err)
	assert.True(t, claim.unavailable)
	assert.Nil(t, claim.assigned)
	require.NoError(t, svc.checkTerminalLeave(ctx, "work", "api"))
	svc.releaseTerminal(ctx, "work", "api")
	for _, name := range []string{"chorus.hc.bind", "chorus.hc.check_leave", "chorus.hc.release_binding"} {
		span := tracer.recorded[name]
		require.NotNil(t, span, name)
		assert.ErrorIs(t, span.err, outage, name)
		assert.Equal(t, codes.Error, span.code, name)
	}
}

// Start observes an operation without installing a process-wide tracer.
func (t *terminalFailureTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := t.Tracer.Start(ctx, name, opts...)
	recorded := &terminalFailureSpan{Span: span}
	t.recorded[name] = recorded
	return trace.ContextWithSpan(ctx, recorded), recorded
}

// RecordError retains the exchange error reported by the service.
func (s *terminalFailureSpan) RecordError(err error, _ ...trace.EventOption) { s.err = err }

// SetStatus retains the outcome assigned by the service.
func (s *terminalFailureSpan) SetStatus(code codes.Code, _ string) { s.code = code }

// Terminal reports the simulated failure of a single record lookup.
func (f failedTerminalClient) Terminal(context.Context, string) (hcdriver.Terminal, bool, error) {
	return hcdriver.Terminal{}, false, f.err
}

// Terminals reports the simulated failure of a terminal list lookup.
func (f failedTerminalClient) Terminals(context.Context, bool) ([]hcdriver.Terminal, error) {
	return nil, f.err
}

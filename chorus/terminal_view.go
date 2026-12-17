// This file serves the dashboard's read-only Herdr terminal stream.
package chorus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	goa "goa.design/goa/v3/pkg"
	"goa.design/pulse/rmap"

	"github.com/goadesign/chorus/chorus/hcdriver"
	genview "github.com/goadesign/chorus/gen/view"
)

type (
	// terminalUpgrader applies connection limits to the generated Goa route.
	terminalUpgrader struct{}

	// terminalSocketKey carries the connection opened by the upgrader so the
	// service can bound writes and close it on every exit.
	terminalSocketKey struct{}

	// terminalSocket holds the connection for exactly one request. The handler
	// and its upgrader set and read it on the same goroutine.
	terminalSocket struct{ conn *websocket.Conn }
)

const (
	// terminalSetupTimeout bounds opening the framed Herdr connection.
	terminalSetupTimeout = 5 * time.Second
	// terminalWriteTimeout bounds a write to a stalled browser.
	terminalWriteTimeout = 10 * time.Second
	// terminalCreditMessageLimit bounds the JSON object containing one integer.
	terminalCreditMessageLimit = 128
)

// errTerminalClientEnded stops the upstream observer when the browser closes
// the pane or sends a malformed or excessive byte acknowledgement.
var errTerminalClientEnded = errors.New("terminal viewer ended")

// WithTerminalObservation enables the participant terminal action and supplies
// its local Herdr connection opener. Use it only for loopback listeners and
// supply WithTerminalBindings for that same Herdr instance. The dashboard
// shows the action while hcdriver.Run supplies live records to those Bindings.
func WithTerminalObservation(open func(context.Context) (io.ReadWriteCloser, error)) Option {
	return func(s *Service) { s.terminalObservation = open }
}

// ObserveTerminal attaches only after verifying the participant and current
// foreground owner. The browser can acknowledge output bytes only. The Herdr
// and browser connections are closed when either end stops or the owner changes.
func (v *viewService) ObserveTerminal(
	ctx context.Context, p *genview.ObserveTerminalPayload, stream genview.ObserveTerminalServerStream,
) (result error) {
	ctx, span := v.svc.tracer.Start(ctx, "chorus.view.observe_terminal", trace.WithAttributes(
		attribute.String("chorus.swarm", p.Swarm),
		attribute.String("chorus.agent", p.Handle),
	))
	defer func() {
		var unavailable *goa.ServiceError
		switch {
		case errors.As(result, &unavailable) && unavailable.Name == "terminal_unavailable":
			span.End()
		case errors.Is(result, errTerminalClientEnded):
			span.End()
		default:
			finishSpan(span, result)
		}
	}()

	if v.svc.terminalObservation == nil {
		return genview.MakeTerminalUnavailable(hcdriver.ErrTerminalUnavailable)
	}
	socket, ok := ctx.Value(terminalSocketKey{}).(*terminalSocket)
	if !ok {
		return errors.New("terminal route lacks its WebSocket request middleware")
	}
	bound, err := agentBinding(ctx, v.svc.rdb, p.Handle)
	if err != nil {
		return err
	}
	if bound != p.Swarm {
		return genview.MakeTerminalUnavailable(hcdriver.ErrTerminalUnavailable)
	}
	sw, err := v.svc.swarm(ctx, p.Swarm)
	if err != nil {
		return err
	}
	changes := sw.state.Subscribe()
	defer sw.state.Unsubscribe(changes)
	ownerPresent := func() bool {
		member, _ := sw.handleState(sw.clock(), p.Handle, map[string]string{p.Handle: bound})
		return member.agent && member.present
	}
	if !ownerPresent() {
		return genview.MakeTerminalUnavailable(hcdriver.ErrTerminalUnavailable)
	}

	// The request's lifetime owns the connection. The setup timer separately
	// bounds hello, subscribe and attach without timing out a successful view.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := time.AfterFunc(terminalSetupTimeout, func() { cancel(context.DeadlineExceeded) })
	defer timer.Stop()
	conn, err := v.svc.terminalObservation(ctx)
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return fmt.Errorf("connect to Herdr terminal: %w", err)
	}
	// Cancellation closes the upstream connection and unblocks frame reads.
	// The handler waits for the close to finish before ending its span.
	closedConnection := make(chan error, 1)
	context.AfterFunc(ctx, func() { closedConnection <- conn.Close() })
	defer func() {
		cancel(nil)
		if err := <-closedConnection; err != nil {
			result = errors.Join(result, fmt.Errorf("close Herdr terminal: %w", err))
		}
	}()
	observation, size, err := v.svc.terminalBindings.Observe(conn, p.Swarm, p.Handle)
	timer.Stop()
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if errors.Is(err, hcdriver.ErrTerminalUnavailable) || !ownerPresent() {
		return genview.MakeTerminalUnavailable(hcdriver.ErrTerminalUnavailable)
	}
	if err != nil {
		return err
	}

	// The first frame upgrades the connection. Close it directly even when
	// the generated close frame cannot be written to a disconnected browser.
	defer func() {
		if socket.conn == nil {
			return
		}
		if err := terminalBrowserError(socket.conn.Close()); err != nil && !errors.Is(err, errTerminalClientEnded) {
			result = errors.Join(result, fmt.Errorf("close terminal browser connection: %w", err))
		}
	}()
	if err := sendTerminalPaint(socket, stream, size); err != nil {
		return err
	}
	var outstanding atomic.Uint32
	go receiveTerminalCredit(ctx, cancel, stream, observation, &outstanding)
	go waitForTerminalDeparture(ctx, cancel, changes, ownerPresent)
	for {
		paint, err := observation.Next()
		cause := context.Cause(ctx)
		if err == io.EOF || errors.Is(cause, hcdriver.ErrTerminalUnavailable) {
			return terminalBrowserError(stream.Close())
		}
		if cause != nil {
			if errors.Is(cause, errTerminalClientEnded) || errors.Is(cause, context.Canceled) {
				return nil
			}
			return cause
		}
		if err != nil {
			return err
		}
		outstanding.Add(uint32(len(paint.Output)))
		if err := sendTerminalPaint(socket, stream, paint); err != nil {
			return err
		}
	}
}

// Upgrade supplies the no-store header to the WebSocket handshake and bounds
// client messages before the generated transport decodes them.
func (terminalUpgrader) Upgrade(
	w http.ResponseWriter, r *http.Request, header http.Header,
) (*websocket.Conn, error) {
	socket, ok := r.Context().Value(terminalSocketKey{}).(*terminalSocket)
	if !ok {
		return nil, errors.New("terminal route lacks its WebSocket request middleware")
	}
	header = header.Clone()
	if header == nil {
		header = make(http.Header)
	}
	header.Set("Cache-Control", "private, no-store")
	upgrader := websocket.Upgrader{HandshakeTimeout: terminalWriteTimeout}
	conn, err := upgrader.Upgrade(w, r, header)
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(terminalCreditMessageLimit)
	if err := conn.SetWriteDeadline(time.Now().Add(terminalWriteTimeout)); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	socket.conn = conn
	return conn, nil
}

// dashboardErrorHandler sends HTTP errors until the WebSocket takes over.
// The observation span records failures once the connection is upgraded.
func dashboardErrorHandler(ctx context.Context, w http.ResponseWriter, err error) {
	if socket, ok := ctx.Value(terminalSocketKey{}).(*terminalSocket); ok && socket.conn != nil {
		return
	}
	defaultErrorHandler(ctx, w, err)
}

// terminalObservationRequest requires an actual same-origin browser request
// arriving at a loopback socket. The caller also applies the TCP peer check.
func terminalObservationRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		origins := r.Header.Values("Origin")
		origin, err := url.Parse(r.Header.Get("Origin"))
		if len(origins) != 1 || err != nil || origin.Scheme != scheme ||
			!strings.EqualFold(origin.Host, r.Host) || origin.User != nil ||
			origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" ||
			!localTerminalRequest(r.Context()) {
			http.Error(w, "forbidden: terminal requires a same-origin loopback request", http.StatusForbidden)
			return
		}
		if !websocket.IsWebSocketUpgrade(r) {
			http.Error(w, "terminal requires a WebSocket connection", http.StatusBadRequest)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), terminalSocketKey{}, &terminalSocket{})))
	})
}

// localTerminalRequest verifies the actual local HTTP socket. Forwarded host
// and address headers cannot enable the terminal action.
func localTerminalRequest(ctx context.Context) bool {
	addr, ok := ctx.Value(http.LocalAddrContextKey).(*net.TCPAddr)
	return ok && addr.IP.IsLoopback()
}

// terminalActions limits availability and its notifications to local views
// on a server that serves terminal connections.
func (v *viewService) terminalActions(ctx context.Context) bool {
	local, _ := ctx.Value(localTerminalViewKey{}).(bool)
	return local && v.svc.terminalObservation != nil
}

// sendTerminalPaint sends one size or output event to the browser.
func sendTerminalPaint(
	socket *terminalSocket, stream genview.ObserveTerminalServerStream, paint hcdriver.TerminalPaint,
) error {
	if socket.conn != nil {
		if err := socket.conn.SetWriteDeadline(time.Now().Add(terminalWriteTimeout)); err != nil {
			return err
		}
	}
	if paint.Output != nil {
		return terminalBrowserError(stream.Send(&genview.TerminalEvent{Event: genview.NewEventOutput(paint.Output)}))
	}
	size := &genview.TerminalSize{Cols: uint32(paint.Cols), Rows: uint32(paint.Rows)}
	return terminalBrowserError(stream.Send(&genview.TerminalEvent{Event: genview.NewEventSize(size)}))
}

// terminalBrowserError identifies client transport endings without suppressing
// errors from the Herdr connection.
func terminalBrowserError(err error) error {
	var socketError *net.OpError
	var handshakeError websocket.HandshakeError
	var closed *websocket.CloseError
	if errors.As(err, &socketError) || errors.As(err, &handshakeError) ||
		errors.As(err, &closed) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return errTerminalClientEnded
	}
	return err
}

// receiveTerminalCredit confirms that every credit byte came from earlier
// output. The browser cannot increase Herdr's initial flow-control window.
func receiveTerminalCredit(
	ctx context.Context, cancel context.CancelCauseFunc, stream genview.ObserveTerminalServerStream,
	observation *hcdriver.Observation, outstanding *atomic.Uint32,
) {
	for ctx.Err() == nil {
		credit, err := stream.Recv()
		if err != nil {
			// Recv only reads the browser's credit messages. A disconnected
			// reader and an invalid acknowledgement both end this viewer.
			cancel(errTerminalClientEnded)
			return
		}
		// Only this goroutine subtracts credit. The sender adds bytes before
		// they can arrive in the browser.
		if credit.Bytes > outstanding.Load() {
			cancel(errTerminalClientEnded)
			return
		}
		outstanding.Add(-credit.Bytes)
		if err := observation.Credit(credit.Bytes); err != nil {
			cancel(err)
			return
		}
	}
}

// waitForTerminalDeparture stops the viewer when the swarm reports that its
// participant left or expired, independently of Herdr's terminal events.
func waitForTerminalDeparture(
	ctx context.Context, cancel context.CancelCauseFunc, changes <-chan rmap.EventKind, present func() bool,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-changes:
			if !ok || !present() {
				cancel(hcdriver.ErrTerminalUnavailable)
				return
			}
		}
	}
}

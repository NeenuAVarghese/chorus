// Package chorus implements the Chorus multi-agent coordination service backed
// by Pulse replicated maps, bounded Redis streams, and leased semaphores.
//
// This file owns the Service lifecycle, the five Goa-AI MCP tool implementations
// (Who, Join, Leave, Send, Read), OpenTelemetry tracing, and HTTP handler
// assembly.
package chorus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/goadesign/chorus/chorus/hcdriver"
	genchorus "github.com/goadesign/chorus/gen/chorus"
	genviewsrv "github.com/goadesign/chorus/gen/http/view/server"
	genwatchsrv "github.com/goadesign/chorus/gen/http/watch/server"
	genmcpchorussrv "github.com/goadesign/chorus/gen/jsonrpc/mcp_chorus/server"
	genmcpchorus "github.com/goadesign/chorus/gen/mcp_chorus"
	genview "github.com/goadesign/chorus/gen/view"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/goadesign/chorus/internal/watchhint"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	goahttp "goa.design/goa/v3/http"
	"goa.design/pulse/rmap"
)

type (
	// Service implements genchorus.Service, coordinating multiple agents across
	// isolated swarms using Pulse replicated maps, streams, and semaphores.
	Service struct {
		// rdb is the shared Redis client backing all Pulse primitives.
		rdb *redis.Client
		// swarmTTL is the sliding TTL applied to swarm replicated maps and streams.
		swarmTTL time.Duration
		// streamMaxLen is the maximum number of messages retained per stream.
		streamMaxLen int
		// onlineWindow is the inactivity duration after which an idle agent is no longer reachable.
		onlineWindow time.Duration
		// clock returns the current time; injectable for deterministic tests.
		clock func() time.Time
		// tracer records OpenTelemetry spans for Chorus tool invocations.
		tracer trace.Tracer
		// terminalBindings is present only when the running daemon owns Herdr labels.
		terminalBindings *hcdriver.Bindings
		// terminalObservation opens a dedicated connection for each browser pane.
		terminalObservation func(context.Context) (io.ReadWriteCloser, error)
		// agentLauncher opens an explicit local chooser for a verified channel team.
		agentLauncher AgentLauncher
		// mu guards swarms and closed.
		mu sync.Mutex
		// swarms holds active per-swarm replicated map handles keyed by swarm name.
		swarms map[string]*swarmHandle
		// closed reports whether Close has been called.
		closed bool
	}

	// Option configures a Service instance at construction time.
	Option func(*Service)
)

const (
	// defaultSwarmTTL is the default sliding TTL for swarm state and streams.
	defaultSwarmTTL = 24 * time.Hour
	// defaultStreamMaxLen is the default maximum retained messages per channel or DM stream.
	defaultStreamMaxLen = 500
	// defaultOnlineWindow is the default inactivity window after which an
	// agent is no longer reachable and becomes dormant.
	defaultOnlineWindow = 5 * time.Minute
	// healthPingTimeout bounds the Redis ping executed during GET /healthz probes.
	healthPingTimeout = 500 * time.Millisecond
	// instrumentationName is the OpenTelemetry tracer name for Chorus.
	instrumentationName = "goa.design/chorus"
	// agentSwarmHashKey is the Redis hash key mapping active agent handles to
	// their bound swarm names across cluster replicas.
	agentSwarmHashKey = "chorus:agents"
)

var (
	// ErrServerStopping marks HTTP request cancellation caused by daemon
	// shutdown. HTTP hosts use it as the cancellation cause of their base context.
	ErrServerStopping = errors.New("Chorus is shutting down")

	// errPinRequiresChannel is returned when a caller sets pin=true on a direct
	// message target ("@agent") instead of a channel ("#channel").
	errPinRequiresChannel = errors.New("invalid arguments: pin is only valid for #channel targets")
	// errChannelRequiresDirectMessage refuses channel on a channel post,
	// which already belongs to its channel.
	errChannelRequiresDirectMessage = errors.New("invalid arguments: channel is only valid for @agent targets")
	// errInvalidCallerState marks caller precondition errors (unregistered agent
	// handle, unjoined channel target, or duplicate concurrent watch) so spans
	// are not marked with codes.Error.
	errInvalidCallerState = errors.New("invalid caller state")
)

// New constructs a Chorus Service backed by rdb. Callers should invoke Close
// when shutting down to release active Pulse replicated map subscriptions.
func New(rdb *redis.Client, opts ...Option) (*Service, error) {
	if rdb == nil {
		return nil, errors.New("chorus: redis client is required")
	}
	svc := &Service{
		rdb:          rdb,
		swarmTTL:     defaultSwarmTTL,
		streamMaxLen: defaultStreamMaxLen,
		onlineWindow: defaultOnlineWindow,
		clock:        time.Now,
		tracer:       otel.Tracer(instrumentationName),
		swarms:       make(map[string]*swarmHandle),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(svc)
		}
	}
	if svc.swarmTTL <= 0 {
		return nil, errors.New("chorus: swarm TTL must be positive")
	}
	if svc.streamMaxLen <= 0 {
		return nil, errors.New("chorus: stream max length must be positive")
	}
	if svc.onlineWindow <= 0 {
		return nil, errors.New("chorus: online window must be positive")
	}
	if svc.clock == nil {
		return nil, errors.New("chorus: clock function must not be nil")
	}
	if svc.terminalObservation != nil && svc.terminalBindings == nil {
		return nil, errors.New("chorus: terminal observation requires Herdr bindings")
	}
	return svc, nil
}

// WithSwarmTTL configures the sliding expiration for swarm state and message
// streams. Dashboard acknowledgements are part of the swarm state.
func WithSwarmTTL(ttl time.Duration) Option {
	return func(s *Service) {
		s.swarmTTL = ttl
	}
}

// WithStreamMaxLen configures the maximum number of messages retained in each
// channel or direct-message stream.
func WithStreamMaxLen(maxLen int) Option {
	return func(s *Service) {
		s.streamMaxLen = maxLen
	}
}

// WithOnlineWindow configures how long an agent remains reachable after its
// last call, watcher heartbeat, or verified terminal presence check. After
// that an agent becomes dormant but stays registered and subscribed.
func WithOnlineWindow(window time.Duration) Option {
	return func(s *Service) {
		s.onlineWindow = window
	}
}

// WithClock overrides the time source used for agent liveness timestamps.
func WithClock(clock func() time.Time) Option {
	return func(s *Service) {
		s.clock = clock
	}
}

// NewHTTPHandler mounts the generated Goa-AI MCP 2026-07-28 JSON-RPC server for
// svc at POST /mcp, the command-line watch service, the embedded dashboard and
// its local message API, and the GET /healthz probe. Callers serving the
// dashboard must include its own origin (for example http://localhost:9440) in
// origins. The dashboard API requires a loopback Host. Posting messages and
// viewing or acknowledging a person's unseen counts require a loopback peer.
func NewHTTPHandler(svc *Service, origins ...string) http.Handler {
	chorusEndpoints := genchorus.NewEndpoints(svc)
	mcpAdapter := genmcpchorus.NewMCPAdapter(chorusEndpoints, nil)
	mcpEndpoints := genmcpchorus.NewEndpoints(mcpAdapter)
	mcpEndpoints.ToolsCall = withMCPOrigin(mcpEndpoints.ToolsCall)
	mux := goahttp.NewMuxer()
	srv := genmcpchorussrv.New(
		mcpEndpoints,
		mux,
		goahttp.RequestDecoder,
		goahttp.ResponseEncoder,
		defaultErrorHandler,
		origins...,
	)
	srv.Use(terminalRequest)
	genmcpchorussrv.Mount(mux, srv)
	watchSrv := genwatchsrv.New(
		genwatch.NewEndpoints(&watchService{svc: svc}),
		mux,
		watchRequestDecoder,
		goahttp.ResponseEncoder,
		defaultErrorHandler,
		nil,
	)
	watchSrv.Collect = terminalRequest(watchSrv.Collect)
	watchSrv.ClaimWake = localDashboardPeer(terminalRequest(watchSrv.ClaimWake))
	watchSrv.Use(watchOriginPolicy(origins))
	genwatchsrv.Mount(mux, watchSrv)
	viewSrv := genviewsrv.New(
		genview.NewEndpoints(&viewService{svc: svc}),
		mux,
		goahttp.RequestDecoder,
		goahttp.ResponseEncoder,
		dashboardErrorHandler,
		nil,
		terminalUpgrader{},
		nil,
	)
	viewSrv.Use(LocalOnly(origins...))
	viewSrv.Use(uiBuildStamp)
	viewSrv.View = localDashboardView(viewSrv.View)
	viewSrv.HerdrTeams = localAgentLauncher(viewSrv.HerdrTeams)
	viewSrv.OpenAgentChooser = localAgentLauncher(viewSrv.OpenAgentChooser)
	viewSrv.PrepareAgentJoin = localAgentLauncher(terminalRequest(viewSrv.PrepareAgentJoin))
	viewSrv.PostMessage = localDashboardPeer(viewSrv.PostMessage)
	viewSrv.Seen = localDashboardPeer(viewSrv.Seen)
	viewSrv.Forget = localDashboardPeer(viewSrv.Forget)
	viewSrv.ObserveTerminal = localDashboardPeer(terminalObservationRequest(viewSrv.ObserveTerminal))
	genviewsrv.Mount(mux, viewSrv)
	mountUI(mux)
	mux.Handle(http.MethodGet, "/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Chorus-Version", genchorus.APIVersion)
		if err := svc.Ping(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "redis unreachable: %v\n", err)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

// Close stops all active Pulse replicated map subscriptions owned by s.
func (s *Service) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	handles := make([]*swarmHandle, 0, len(s.swarms))
	for _, h := range s.swarms {
		handles = append(handles, h)
	}
	clear(s.swarms)
	s.mu.Unlock()

	for _, h := range handles {
		h.close()
	}
	return nil
}

// Ping verifies connectivity to the backing Redis instance with a short bounded
// timeout, returning an error if the service is closed or Redis is unreachable.
func (s *Service) Ping(ctx context.Context) error {
	if s == nil || s.rdb == nil {
		return errors.New("chorus: service or redis client is nil")
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("chorus: service is closed")
	}
	s.mu.Unlock()

	pingCtx, cancel := context.WithTimeout(ctx, healthPingTimeout)
	defer cancel()
	return s.rdb.Ping(pingCtx).Err()
}

// Who lists all participants, channels, subscriptions, and unread counts in the
// caller's swarm from the local in-memory Pulse replicated map.
func (s *Service) Who(ctx context.Context, p *genchorus.WhoPayload) (res *genchorus.TextResult, err error) {
	ctx, span := startToolSpan(ctx, s.tracer, "who", p.Swarm, p.Agent)
	defer func() {
		finishSpan(span, err)
	}()

	sw, err := s.registerMCPAgent(ctx, p.Agent, p.Swarm, p.Model, p.Role, nil)
	if err != nil {
		return nil, err
	}
	directory, err := sw.directory(ctx, p.Agent)
	if err != nil {
		return nil, err
	}
	return textResult(directory), nil
}

// Join creates or subscribes the calling agent to one or more channels,
// returning a compact summary and the most recent tail messages.
func (s *Service) Join(ctx context.Context, p *genchorus.JoinPayload) (res *genchorus.TextResult, err error) {
	ctx, span := startToolSpan(ctx, s.tracer, "join", p.Swarm, p.Agent)
	defer func() {
		finishSpan(span, err)
	}()

	topic := ""
	if p.Topic != nil {
		topic = *p.Topic
	}
	// The subscriptions are written under the same registration lease as the
	// registration itself; see registerParticipant. The terminal claim this
	// join verified is recorded under that lease too, so its backlog is
	// committed only while that claim still holds.
	var out string
	var guard commitGuard
	subscribe := func(ctx context.Context, sw *swarmHandle, claim terminalClaim) (err error) {
		if out, err = sw.joinChannels(ctx, p.Agent, p.Channels, topic, p.Tail, claim.initialChannel); err != nil {
			return err
		}
		guard = s.verifiedClaimGuard(ctx, sw, p.Agent, claim)
		return nil
	}
	sw, err := s.registerMCPAgent(ctx, p.Agent, p.Swarm, p.Model, p.Role, subscribe)
	if err != nil {
		return nil, err
	}
	// Drain only after registration and subscriptions have succeeded. The
	// ordinary read path owns the limit and the positions it delivers. The
	// join has already subscribed, so a claim that stops holding leaves its
	// answer and says that reading is unavailable.
	backlog, err := sw.drainUnread(ctx, guard)(ctx, p.Agent, "", defaultReadLimit, false)
	if err != nil {
		out += "\n" + readingUnavailableLine(ctx, err)
	}
	return sw.withWatchHint(ctx, p.Agent, formatJoinOutput(out, backlog), ""), nil
}

// Leave unsubscribes the calling agent from one or more channels and removes
// their server-side read watermarks.
func (s *Service) Leave(ctx context.Context, p *genchorus.LeavePayload) (res *genchorus.TextResult, err error) {
	ctx, span := startToolSpan(ctx, s.tracer, "leave", "", p.Agent)
	defer func() {
		finishSpan(span, err)
	}()

	// Leave holds the handle's registration lease from the first check to the
	// last write, as a join of the same handle does. Without it a join could
	// register and subscribe between leaving the last channel and recording
	// the departure, and would then be recorded as left and lose its binding.
	ctx, release, err := acquireHandleLease(ctx, s.rdb, p.Agent)
	if err != nil {
		return nil, err
	}
	defer release()
	sw, err := s.resolveMCPAgentSwarm(ctx, p.Agent)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("chorus.swarm", sw.name))
	raw, _ := sw.state.Get(agentMapKey(p.Agent))
	record, _ := parseAgentRecord(raw)
	if err := s.checkRegistrationOrigin(ctx, sw, p.Agent, record.Origin); err != nil {
		return nil, err
	}
	if err := s.checkTerminalLeave(ctx, sw.name, p.Agent); err != nil {
		return nil, err
	}
	out, err := sw.leaveChannels(ctx, p.Agent, p.Channels)
	if err != nil {
		return nil, err
	}
	return textResult(out), nil
}

// Send publishes a message to a channel ("#channel") or direct recipient
// ("@agent"), optionally pinning it as the channel's collaboration manifest,
// piggybacks any unread messages waiting for the caller, and optionally blocks
// up to WaitSec seconds waiting for a reply.
func (s *Service) Send(ctx context.Context, p *genchorus.SendPayload) (res *genchorus.TextResult, err error) {
	ctx, span := startToolSpan(ctx, s.tracer, "send", "", p.Agent)
	span.SetAttributes(attribute.String("chorus.to", p.To))
	defer func() {
		finishSpan(span, err)
	}()

	if p.Pin && !strings.HasPrefix(p.To, "#") {
		return nil, errPinRequiresChannel
	}
	channel := ""
	if p.Channel != nil {
		if strings.HasPrefix(p.To, "#") {
			return nil, errChannelRequiresDirectMessage
		}
		channel = *p.Channel
	}

	caller, err := s.resolveTerminalReader(ctx, p.Agent, p.WaitSec > 0)
	if err != nil {
		return nil, err
	}
	sw := caller.swarm
	span.SetAttributes(attribute.String("chorus.swarm", sw.name))
	replyTo := 0
	if p.ReplyTo != nil {
		replyTo = *p.ReplyTo
	}
	out, err := sw.publish(
		ctx, p.Agent, p.To, p.Text, replyTo, p.Pin, channel, p.WaitSec, caller.watch, caller.commit, caller.advanceOwnSend,
	)
	if err != nil {
		return nil, err
	}
	return sw.withWatchHint(ctx, p.Agent, out, ""), nil
}

// Read drains unread messages across the caller's direct messages and
// subscribed channels, optionally blocking up to WaitSec seconds when no
// matching unread messages are immediately available. The result ends with
// one watch reminder even when no messages are unread.
func (s *Service) Read(ctx context.Context, p *genchorus.ReadPayload) (res *genchorus.TextResult, err error) {
	ctx, span := startToolSpan(ctx, s.tracer, "read", "", p.Agent)
	defer func() {
		finishSpan(span, err)
	}()

	caller, err := s.resolveTerminalReader(ctx, p.Agent, p.WaitSec > 0)
	if err != nil {
		return nil, err
	}
	sw := caller.swarm
	span.SetAttributes(attribute.String("chorus.swarm", sw.name))
	from := ""
	if p.From != nil {
		from = *p.From
	}
	out, err := sw.readUnread(ctx, p.Agent, from, p.WaitSec, p.Limit, p.MentionsOnly, caller.watch, caller.commit)
	if err != nil {
		return nil, err
	}
	return sw.withWatchHint(ctx, p.Agent, out, watchhint.KeepWatching), nil
}

// CheckDepartures runs one departure check in every swarm this server has
// open. It marks agents that stopped being reachable as dormant and tells
// their channels. It also finishes announcements and leaves that an earlier
// failure left unfinished, forgets the handles last seen longer ago than the
// swarm TTL, and forgets agents whose handle is bound to another swarm (the
// work of swarmHandle.sweep).
//
// The server's composition root calls it on a timer, so a member that drops
// out is announced even while nobody calls join or who, which run the same
// check for their own swarm. Several servers may call it at the same time: a
// departure is settled under the departed handle's registration lease. One
// Redis call reads every binding for the whole pass; a swarm with nothing to
// settle costs nothing more and produces no span. A failure
// is recorded on the span of the swarm it happened in; the next call starts
// again from the stored state, so there is nothing for the caller to handle.
func (s *Service) CheckDepartures(ctx context.Context) {
	now := s.clock()
	// One read of every binding serves the whole pass.
	bindings, bindingsErr := s.rdb.HGetAll(ctx, agentSwarmHashKey).Result()
	for _, sw := range s.openSwarms() {
		var superseded []string
		if bindingsErr == nil {
			superseded = sw.supersededHandles(bindings)
		}
		expired, leaving, forgotten := sw.departuresDue(now)
		if bindingsErr == nil && len(superseded)+len(expired)+len(leaving)+len(forgotten) == 0 {
			continue
		}
		spanCtx, span := s.tracer.Start(
			ctx, "chorus.check_departures", trace.WithAttributes(attribute.String("chorus.swarm", sw.name)),
		)
		err := sw.forgetSupersededHandles(spanCtx, superseded)
		if bindingsErr != nil {
			err = fmt.Errorf("read swarm bindings: %w", bindingsErr)
		}
		finishSpan(span, errors.Join(err, sw.settleDepartures(spanCtx, now, expired, leaving, forgotten)))
	}
}

// defaultErrorHandler writes uncaught transport-level errors as HTTP 500 responses.
func defaultErrorHandler(_ context.Context, w http.ResponseWriter, err error) {
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

// startToolSpan starts an OpenTelemetry span annotated with the swarm, agent,
// and tool name.
func startToolSpan(
	ctx context.Context,
	tracer trace.Tracer,
	tool string,
	swarm string,
	agent string,
) (context.Context, trace.Span) {
	return tracer.Start(
		ctx,
		"chorus."+tool,
		trace.WithAttributes(
			attribute.String("chorus.swarm", swarm),
			attribute.String("chorus.agent", agent),
			attribute.String("chorus.tool", tool),
		),
	)
}

// finishSpan records err on span if non-nil and not a context cancellation or
// caller input validation error, ending the span.
func finishSpan(span trace.Span, err error) {
	if err != nil &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, errPinRequiresChannel) &&
		!errors.Is(err, errInvalidCallerState) {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// swarm returns the active swarmHandle for name, joining its Pulse replicated
// map on first access.
func (s *Service) swarm(ctx context.Context, name string) (*swarmHandle, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("chorus: service is closed")
	}
	if h, ok := s.swarms[name]; ok {
		s.mu.Unlock()
		return h, nil
	}
	s.mu.Unlock()

	created, err := openSwarm(
		ctx, s.rdb, name, s.swarmTTL, s.streamMaxLen, s.onlineWindow, s.clock, s.releaseTerminal,
		s.verifyBoundProcess, s.ownerIdentity,
	)
	if err != nil {
		return nil, fmt.Errorf("open swarm %q: %w", name, err)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		created.close()
		return nil, errors.New("chorus: service is closed")
	}
	if existing, ok := s.swarms[name]; ok {
		s.mu.Unlock()
		created.close()
		return existing, nil
	}
	s.swarms[name] = created
	s.mu.Unlock()
	return created, nil
}

// openSwarms returns a snapshot of all currently open swarmHandles on s.
func (s *Service) openSwarms() []*swarmHandle {
	s.mu.Lock()
	defer s.mu.Unlock()
	handles := make([]*swarmHandle, 0, len(s.swarms))
	for _, h := range s.swarms {
		handles = append(handles, h)
	}
	return handles
}

// swarmHasRegisteredAgent reports whether any of agents is registered in
// swarm name according to the swarm's latest committed state (see
// parseRegisteredRecord). A swarm this server already has open is synced
// first; any other swarm's state is read through a temporary replicated map
// that is closed before returning, so a lookup never makes the server keep a
// swarm open.
func (s *Service) swarmHasRegisteredAgent(ctx context.Context, name string, agents []string) (bool, error) {
	s.mu.Lock()
	sw := s.swarms[name]
	s.mu.Unlock()
	if sw != nil {
		if err := sw.state.Sync(ctx); err != nil {
			return false, fmt.Errorf("sync swarm %q state map: %w", name, err)
		}
		return slices.ContainsFunc(agents, sw.isRegistered), nil
	}
	state, err := rmap.Join(ctx, swarmStateMapName(name), s.rdb)
	if err != nil {
		return false, fmt.Errorf("read swarm %q state map: %w", name, err)
	}
	defer state.Close()
	now := s.clock()
	return slices.ContainsFunc(agents, func(agent string) bool {
		raw, ok := state.Get(agentMapKey(agent))
		if !ok {
			return false
		}
		model, _ := state.Get(modelMapKey(agent))
		_, registered := parseRegisteredRecord(now, s.onlineWindow, raw, model, false, false)
		return registered
	}), nil
}

// checkAgentSwarmAvailable verifies that agent is not registered in a
// different swarm and returns the swarmHandle for swarmName. A dormant agent
// is still registered (see parseRegisteredRecord), so its handle moves to
// another swarm only after it leaves or the swarm forgets it: a stale client
// of the earlier session can then never find its calls answered by another
// swarm while the earlier registration is kept.
func (s *Service) checkAgentSwarmAvailable(
	ctx context.Context, agent, swarmName, boundSwarm string,
) (*swarmHandle, error) {
	if boundSwarm != "" && boundSwarm != swarmName {
		other, err := s.swarm(ctx, boundSwarm)
		if err != nil {
			return nil, err
		}
		if err := other.state.Sync(ctx); err != nil {
			return nil, fmt.Errorf("sync swarm %q for %q: %w", boundSwarm, agent, err)
		}
		raw, _ := other.state.Get(agentMapKey(agent))
		record, _ := parseAgentRecord(raw)
		if record.InitialChannel != nil || other.isRegistered(agent) {
			return nil, fmt.Errorf(
				"%w: agent %q is already registered in swarm %q; choose a distinct handle or leave %q first",
				errHandleInUse, agent, other.name, other.name,
			)
		}
	}
	return s.swarm(ctx, swarmName)
}

// recordAgentSwarm records the participant's binding before making its profile
// live in the swarm.
func (s *Service) recordAgentSwarm(ctx context.Context, agent, swarmName string) error {
	pipe := s.rdb.Pipeline()
	pipe.HSet(ctx, agentSwarmHashKey, agent, swarmName)
	pipe.Expire(ctx, agentSwarmHashKey, s.swarmTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("bind agent %q to swarm %q: %w", agent, swarmName, err)
	}
	return nil
}

// resolveAgentSwarm returns the swarmHandle in which agent is registered,
// reachable or dormant, or an errInvalidCallerState error when agent is
// unknown, left, or was forgotten. A dormant caller is accepted: the call
// itself resumes it (see swarmHandle.touchAgent).
func (s *Service) resolveAgentSwarm(ctx context.Context, agent string) (*swarmHandle, error) {
	bound, err := agentBinding(ctx, s.rdb, agent)
	if err != nil {
		return nil, err
	}
	if bound != "" {
		sw, err := s.swarm(ctx, bound)
		if err != nil {
			return nil, err
		}
		if err := sw.state.Sync(ctx); err != nil {
			return nil, fmt.Errorf("sync participant %q: %w", agent, err)
		}
		current, err := agentBinding(ctx, s.rdb, agent)
		if err != nil {
			return nil, err
		}
		if current == bound && sw.isRegistered(agent) {
			return sw, nil
		}
		if registered := sw.registeredHandles(); len(registered) > 0 {
			return nil, fmt.Errorf(
				"%w: unknown or departed agent %q in swarm %q (registered: %s); call join first",
				errInvalidCallerState, agent, sw.name, formatHandleList(registered),
			)
		}
		return nil, fmt.Errorf(
			"%w: unknown or departed agent %q in swarm %q; call join first",
			errInvalidCallerState, agent, sw.name,
		)
	}

	open := s.openSwarms()
	if len(open) == 1 {
		if registered := open[0].registeredHandles(); len(registered) > 0 {
			return nil, fmt.Errorf(
				"%w: unknown agent %q in swarm %q (registered: %s); call join first or use your joined handle",
				errInvalidCallerState, agent, open[0].name, formatHandleList(registered),
			)
		}
	}
	return nil, fmt.Errorf(
		"%w: unknown agent %q; call join or who first",
		errInvalidCallerState, agent,
	)
}

// agentBinding reads the shared swarm index. An unbound handle is expected.
func agentBinding(ctx context.Context, rdb *redis.Client, handle string) (string, error) {
	bound, err := rdb.HGet(ctx, agentSwarmHashKey, handle).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return "", fmt.Errorf("read swarm binding for %q: %w", handle, err)
	}
	return bound, nil
}

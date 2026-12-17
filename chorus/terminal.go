// This file applies local Herdr claims to the participant they accompany.
package chorus

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/goadesign/chorus/chorus/hcdriver"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// terminalContextKey stores the terminal address accepted by the HTTP server.
type terminalContextKey struct{}

// terminalClaim records what Herdr verified for the terminal making the call.
type terminalClaim struct {
	// assigned identifies the launcher's exact process when one was assigned.
	assigned *hcdriver.AssignedTerminal
	// unavailable leaves a blocking watch eligible to verify its owner later.
	unavailable bool
}

// resolvedTerminalAgent pairs a live registration with what Chorus verified
// for this request. A handle may have a labeled terminal while this request
// comes from a different session.
type resolvedTerminalAgent struct {
	swarm *swarmHandle
	// watch identifies a blocking caller whose terminal this request can verify.
	watch *watchProgram
}

// watchProgram holds the local terminal identity for one blocking request.
// When Herdr is temporarily unreachable, the wait can discover its owner later.
type watchProgram struct {
	// bound is the exact assigned program and is concurrently read by replacements.
	bound atomic.Pointer[hcdriver.AssignedTerminal]
	// retry is used only by the waiting request while a claim is unverified.
	retry func(context.Context) (*hcdriver.AssignedTerminal, bool, error)
}

// TerminalHeader identifies the claiming terminal on a loopback HTTP request.
const TerminalHeader = "Chorus-Terminal"

// localTerminalAddress matches the IDs Herdr puts in HC_TERMINAL_ID. Its
// address encoder maps a positive uint32 to t, a digit from 1 to 9, and up
// to six digits from its 30-symbol alphabet.
var localTerminalAddress = regexp.MustCompile(`^t[1-9][0-9bcdfghjkmnpqrstvwxyz]{0,6}$`)

// WithTerminalBindings enables Herdr label management on the running daemon.
// Services without a driver leave terminal labels under their current owner.
func WithTerminalBindings(bindings *hcdriver.Bindings) Option {
	return func(s *Service) {
		s.terminalBindings = bindings
	}
}

// terminalRequest passes through all callers and accepts a terminal claim
// only from the local machine.
func terminalRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		values := req.Header.Values(TerminalHeader)
		if len(values) == 1 && localTerminalAddress.MatchString(values[0]) {
			peer, _, err := net.SplitHostPort(req.RemoteAddr)
			if err == nil && net.ParseIP(peer).IsLoopback() {
				req = req.WithContext(context.WithValue(req.Context(), terminalContextKey{}, values[0]))
			}
		}
		next.ServeHTTP(w, req)
	})
}

// requestTerminal reads the accepted claim. An absent address needs no bind.
func requestTerminal(ctx context.Context) string {
	address, _ := ctx.Value(terminalContextKey{}).(string)
	return address
}

// bindTerminal asks Herdr to verify and, when allowed, label the calling
// terminal. The caller holds the participant lease while Herdr applies labels.
func (s *Service) bindTerminal(
	ctx context.Context, swarm, handle string,
) (terminalClaim, error) {
	address := requestTerminal(ctx)
	if s.terminalBindings == nil || address == "" {
		return terminalClaim{}, nil
	}
	ctx, span := s.tracer.Start(ctx, "chorus.hc.bind")
	owner, _, err := s.terminalBindings.Claim(ctx, address, swarm, handle)
	if refusal := finishTerminalClaim(span, err); refusal != nil {
		return terminalClaim{}, refusal
	}
	return terminalClaim{assigned: owner, unavailable: err != nil}, nil
}

// checkTerminalLeave protects the live terminal's subscription from another
// terminal using the same handle. The caller holds the handle lease.
func (s *Service) checkTerminalLeave(ctx context.Context, swarm, handle string) error {
	address := requestTerminal(ctx)
	if s.terminalBindings == nil || address == "" {
		return nil
	}
	ctx, span := s.tracer.Start(ctx, "chorus.hc.check_leave")
	return finishTerminalClaim(span, s.terminalBindings.CheckLeave(ctx, address, swarm, handle))
}

// resolveTerminalAgent uses the ordinary lookup for unclaimed requests. A
// terminal claim holds the handle lease through validation and binding, so a
// reader cannot put labels back after the participant has left.
func (s *Service) resolveTerminalAgent(
	ctx context.Context, handle string, blocking bool,
) (resolvedTerminalAgent, error) {
	if s.terminalBindings == nil || requestTerminal(ctx) == "" {
		sw, err := s.resolveMCPAgentSwarm(ctx, handle)
		return resolvedTerminalAgent{swarm: sw}, err
	}
	ctx, release, err := acquireHandleLease(ctx, s.rdb, handle)
	if err != nil {
		return resolvedTerminalAgent{}, err
	}
	defer release()
	sw, err := s.resolveMCPAgentSwarm(ctx, handle)
	if errors.Is(err, errInvalidCallerState) {
		// Right after the computer wakes, a running agent's request can
		// arrive before the departure check keeps its registration.
		kept, keepErr := s.keepRunOutRegistration(ctx, handle)
		if keepErr != nil {
			return resolvedTerminalAgent{}, keepErr
		}
		if kept {
			sw, err = s.resolveMCPAgentSwarm(ctx, handle)
		}
	}
	if err != nil {
		return resolvedTerminalAgent{}, err
	}
	claim, err := s.bindTerminal(ctx, sw.name, handle)
	if err != nil {
		return resolvedTerminalAgent{}, err
	}
	caller := resolvedTerminalAgent{swarm: sw}
	if !blocking || claim.assigned == nil && !claim.unavailable {
		return caller, nil
	}
	caller.watch = &watchProgram{}
	if claim.assigned != nil {
		caller.watch.bound.Store(claim.assigned)
	} else {
		caller.watch.retry = func(ctx context.Context) (*hcdriver.AssignedTerminal, bool, error) {
			return s.retryWatchProgram(ctx, sw, handle)
		}
	}
	return caller, nil
}

// keepRunOutRegistration gives a refused request from a terminal the answer
// the departure check would give, and reports whether it refreshed handle's
// registration: a registration that ran out by the clock, has no recorded
// departure, and belongs to the requesting terminal is kept while Herdr
// verifies the process Chorus bound to that terminal (see keepRunningTerminal).
// The caller holds the handle's registration lease, and caller resolution has
// just synchronized the swarm. When Herdr cannot answer, nothing is refreshed
// and the request keeps its refusal.
func (s *Service) keepRunOutRegistration(ctx context.Context, handle string) (bool, error) {
	bound, err := agentBinding(ctx, s.rdb, handle)
	if err != nil || bound == "" {
		return false, err
	}
	sw, err := s.swarm(ctx, bound)
	if err != nil {
		return false, err
	}
	return sw.keepRunningTerminal(ctx, handle, s.clock(), s.verifyCallingTerminal)
}

// retryWatchProgram checks Herdr again on the presence heartbeat. It cannot
// bind a terminal for a registration that left or moved to another swarm.
func (s *Service) retryWatchProgram(
	ctx context.Context, swarm *swarmHandle, handle string,
) (*hcdriver.AssignedTerminal, bool, error) {
	ctx, release, err := acquireHandleLease(ctx, s.rdb, handle)
	if err != nil {
		return nil, false, err
	}
	defer release()
	current, err := s.resolveMCPAgentSwarm(ctx, handle)
	if err != nil {
		return nil, false, err
	}
	if current.name != swarm.name {
		return nil, false, errWatchProgramEnded
	}
	claim, err := s.bindTerminal(ctx, swarm.name, handle)
	return claim.assigned, claim.unavailable, err
}

// RefreshTerminalRegistration extends the registration of an agent that has
// not been recorded as departed after verifying the process Chorus bound. A
// registration that ran out while its host slept is extended too, because the
// sleep stopped the agent and Chorus alike. A terminal cannot create, move, or
// recover a recorded expiry or leave, or open a missing watch.
func (s *Service) RefreshTerminalRegistration(
	ctx context.Context, swarm, handle string, observed hcdriver.Terminal,
) error {
	ctx, release, err := acquireHandleLease(ctx, s.rdb, handle)
	if err != nil {
		return err
	}
	defer release()
	bound, err := agentBinding(ctx, s.rdb, handle)
	if err != nil || bound != swarm {
		return err
	}
	sw, err := s.swarm(ctx, swarm)
	if err != nil {
		return err
	}
	if err := sw.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync terminal registration for %q: %w", handle, err)
	}
	if !sw.terminalMayKeep(handle) {
		return nil
	}
	verified, err := s.terminalBindings.VerifyPresence(ctx, swarm, handle, observed)
	if err != nil || !verified {
		return err
	}
	return sw.touchAgent(ctx, handle, s.clock(), false)
}

// verifyBoundProcess asks Herdr whether the process Chorus bound to handle's
// labeled terminal still runs. A daemon that does not own Herdr labels
// verifies nothing. Herdr failures are recorded on the span and returned.
func (s *Service) verifyBoundProcess(ctx context.Context, swarm, handle string) (bool, error) {
	if s.terminalBindings == nil {
		return false, nil
	}
	ctx, span := s.tracer.Start(ctx, "chorus.hc.verify_bound_process")
	verified, err := s.terminalBindings.VerifyBoundProcess(ctx, swarm, handle)
	finishSpan(span, err)
	return verified, err
}

// verifyCallingTerminal asks Herdr whether the request's terminal is the one
// labeled for handle and whether the process Chorus bound to it still runs.
// Herdr failures are recorded on the span and returned.
func (s *Service) verifyCallingTerminal(ctx context.Context, swarm, handle string) (bool, error) {
	ctx, span := s.tracer.Start(ctx, "chorus.hc.verify_calling_terminal")
	verified, err := s.terminalBindings.VerifyCallingTerminal(ctx, requestTerminal(ctx), swarm, handle)
	finishSpan(span, err)
	return verified, err
}

// releaseTerminal cleans up daemon-made bindings after a final departure is
// saved. The caller still holds the handle lease, so a rejoin has to wait for
// the cleanup attempt. A Herdr failure cannot undo the departure.
func (s *Service) releaseTerminal(ctx context.Context, swarm, handle string) {
	if s.terminalBindings == nil {
		return
	}
	ctx, span := s.tracer.Start(ctx, "chorus.hc.release_binding")
	finishSpan(span, s.terminalBindings.Release(ctx, swarm, handle))
}

// finishTerminalClaim reports confirmed invalid claims to the caller and
// records Herdr failures on the operation span.
func finishTerminalClaim(span trace.Span, err error) error {
	if errors.Is(err, hcdriver.ErrHandleBound) || errors.Is(err, hcdriver.ErrAssignedIdentity) {
		span.End()
		return fmt.Errorf("%w: %w", errInvalidCallerState, err)
	}
	finishSpan(span, err)
	return nil
}

// keepRunningTerminal refreshes handle's registration, which ran out by the
// clock, while verify confirms through Herdr that the process Chorus bound to
// the handle's terminal still runs. A host that sleeps stops its agents and
// this server together, so the time it slept is no evidence that a program
// left. The departure check passes the swarm's verifyTerminal before it
// records an expiry; caller resolution passes a check that also requires the
// request's own terminal. The caller holds the handle's registration lease
// with synchronized state. When Herdr cannot answer, nothing is kept, so an
// unreachable Herdr never keeps a program that ended registered.
func (s *swarmHandle) keepRunningTerminal(
	ctx context.Context, handle string, now time.Time,
	verify func(ctx context.Context, swarm, handle string) (bool, error),
) (bool, error) {
	if !s.terminalMayKeep(handle) {
		return false, nil
	}
	if verified, err := verify(ctx, s.name, handle); err != nil || !verified {
		return false, nil
	}
	trace.SpanFromContext(ctx).AddEvent("registration kept", trace.WithAttributes(
		attribute.String("chorus.agent", handle),
		attribute.String("chorus.reason", "the bound terminal process still runs"),
	))
	return true, s.touchAgent(ctx, handle, now, false)
}

// terminalMayKeep reports whether a verified terminal may extend handle's
// registration: an agent's registration that has not been recorded as
// departed and is not finishing its final leave. People and local services
// are registered only while they post. The caller holds the handle's lease
// with synchronized state.
func (s *swarmHandle) terminalMayKeep(handle string) bool {
	model, ok := s.state.Get(modelMapKey(handle))
	if !ok || isHTTPParticipant(model) {
		return false
	}
	raw, _ := s.state.Get(agentMapKey(handle))
	if rec, valid := parseAgentRecord(raw); !valid || rec.Gone != "" {
		return false
	}
	// A failed leave can remove the last subscription before recording
	// the departure. Leave owns that transition.
	if subs, _ := s.state.GetValues(subMapKey(handle)); len(subs) == 0 {
		for _, key := range s.state.Keys() {
			if strings.HasPrefix(key, prefixLeaving+handle+":") {
				return false
			}
		}
	}
	return true
}

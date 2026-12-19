// This file applies local Herdr claims to the participant they accompany.
package chorus

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"slices"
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
	// labeled reports that Herdr verified the request's terminal as the
	// running owner of the labels for the request's swarm and handle.
	labeled bool
	// initialChannel is the saved choice for a verified pending launch.
	initialChannel *ChannelLifetime
}

// resolvedTerminalAgent pairs a live registration with what Chorus verified
// for this request. A handle may have a labeled terminal while this request
// comes from a different session.
type resolvedTerminalAgent struct {
	swarm *swarmHandle
	// watch identifies a blocking caller whose terminal this request can verify.
	watch *watchProgram
	// commit saves the request's read positions only while the registration
	// and any terminal or thread restrictions still hold. Watch requests do
	// not save read positions.
	commit commitGuard
	// advanceOwnSend preserves the caught-up cursor shortcut for a plain
	// sender. Sends with a verified origin save positions through their drain.
	advanceOwnSend bool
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

// errReadRegistrationChanged tells a caller to recover unread messages from
// the session now registered for the handle.
var errReadRegistrationChanged = errors.New("the original registration ended or changed")

// WithTerminalBindings enables Herdr label management on the running daemon.
// Services without a driver leave terminal labels under their current owner.
func WithTerminalBindings(bindings *hcdriver.Bindings) Option {
	return func(s *Service) {
		s.terminalBindings = bindings
	}
}

// terminalRequest identifies a loopback caller and accepts its local terminal
// address when one is supplied.
func terminalRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		peer, _, err := net.SplitHostPort(req.RemoteAddr)
		if err != nil || !net.ParseIP(peer).IsLoopback() {
			next.ServeHTTP(w, req)
			return
		}
		ctx := context.WithValue(req.Context(), localPeerContextKey{}, true)
		values := req.Header.Values(TerminalHeader)
		if len(values) == 1 && localTerminalAddress.MatchString(values[0]) {
			ctx = context.WithValue(ctx, terminalContextKey{}, values[0])
		}
		next.ServeHTTP(w, req.WithContext(ctx))
	})
}

// requestTerminal reads the accepted claim. An absent address needs no bind.
func requestTerminal(ctx context.Context) string {
	address, _ := ctx.Value(terminalContextKey{}).(string)
	return address
}

// bindTerminal asks Herdr to verify and, when allowed, label the calling
// terminal for a registration join or who accepted (see Bindings.Claim). The
// caller holds the participant lease while Herdr applies labels.
func (s *Service) bindTerminal(
	ctx context.Context, swarm, handle string,
) (terminalClaim, error) {
	return s.claimTerminal(ctx, swarm, handle, s.terminalBindings.Claim)
}

// bindCallingTerminal is bindTerminal for any other call, which is refused
// when the calling terminal's program registered handle in another swarm
// (see Bindings.ClaimCall).
func (s *Service) bindCallingTerminal(
	ctx context.Context, swarm, handle string,
) (terminalClaim, error) {
	return s.claimTerminal(ctx, swarm, handle, s.terminalBindings.ClaimCall)
}

// claimTerminal runs claim, Bindings.Claim or Bindings.ClaimCall, for the
// request's terminal and turns its refusals into caller errors.
func (s *Service) claimTerminal(
	ctx context.Context, swarm, handle string,
	claim func(ctx context.Context, address, swarm, handle string) (*hcdriver.AssignedTerminal, bool, error),
) (terminalClaim, error) {
	address := requestTerminal(ctx)
	if s.terminalBindings == nil || address == "" {
		return terminalClaim{}, nil
	}
	ctx, span := s.tracer.Start(ctx, "chorus.hc.bind")
	owner, labeled, err := claim(ctx, address, swarm, handle)
	if refusal := finishTerminalClaim(span, err); refusal != nil {
		return terminalClaim{}, refusal
	}
	return terminalClaim{assigned: owner, unavailable: err != nil, labeled: labeled && err == nil}, nil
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
	return s.resolveTerminalCaller(ctx, handle, blocking, nil)
}

// resolveTerminalReader captures the registration and any terminal proof for
// Read and Send. Ordinary readers can still refresh presence without waiting
// for the registration lease. Watch collection only announces messages.
func (s *Service) resolveTerminalReader(
	ctx context.Context, handle string, blocking bool,
) (resolvedTerminalAgent, error) {
	return s.resolveTerminalCaller(ctx, handle, blocking, s.verifiedClaimGuard)
}

// resolveTerminalCaller resolves the registration and obtains the terminal
// claim. A caller that saves read positions captures its commit proof before
// the lease is released.
func (s *Service) resolveTerminalCaller(
	ctx context.Context, handle string, blocking bool,
	capture func(context.Context, *swarmHandle, string, terminalClaim) commitGuard,
) (resolvedTerminalAgent, error) {
	if (s.terminalBindings == nil || requestTerminal(ctx) == "") &&
		(capture == nil || requestCodexThread(ctx) == "") {
		sw, err := s.resolveMCPAgentSwarm(ctx, handle)
		if err != nil || capture == nil {
			return resolvedTerminalAgent{swarm: sw}, err
		}
		// Let an ordinary reader resume presence while expiry is deciding
		// whether it won the conditional write. Hold the lease at commit,
		// when the registration may already belong to a different caller.
		raw, _ := sw.state.Get(agentMapKey(handle))
		record, valid := parseAgentRecord(raw)
		if !valid || record.ended() {
			return resolvedTerminalAgent{}, terminalRegistrationEnded(sw.name, handle)
		}
		if !record.Origin.correlatesCodex() {
			return resolvedTerminalAgent{
				swarm:          sw,
				commit:         s.claimedCommit(sw, "", handle, "", record.RegistrationID),
				advanceOwnSend: true,
			}, nil
		}
	}
	ctx, release, err := acquireHandleLease(ctx, s.rdb, handle)
	if err != nil {
		return resolvedTerminalAgent{}, err
	}
	defer release()
	sw, err := s.resolveMCPAgentSwarm(ctx, handle)
	if err != nil {
		return resolvedTerminalAgent{}, err
	}
	var origin *registrationOrigin
	if capture != nil {
		raw, _ := sw.state.Get(agentMapKey(handle))
		record, _ := parseAgentRecord(raw)
		origin = record.Origin
		if err := s.checkRegistrationOrigin(ctx, sw, handle, origin); err != nil {
			return resolvedTerminalAgent{}, err
		}
	}
	claim, err := s.bindCallingTerminal(ctx, sw.name, handle)
	if err != nil {
		return resolvedTerminalAgent{}, err
	}
	caller := resolvedTerminalAgent{swarm: sw}
	if capture != nil {
		caller.commit = capture(ctx, sw, handle, claim)
		caller.advanceOwnSend = !claim.labeled && requestCodexThread(ctx) == "" && !origin.correlatesCodex()
	}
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
	claim, err := s.bindCallingTerminal(ctx, swarm.name, handle)
	return claim.assigned, claim.unavailable, err
}

// RefreshTerminalRegistration keeps an agent that has not left reachable
// after verifying the process Chorus bound. A dormant agent resumes, because
// a running program is reachable; this includes one whose host slept,
// because the sleep stopped the agent and Chorus alike. A terminal cannot
// create, move, or undo a leave, or open a missing watch.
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

// verifiedClaimGuard captures the existing registration and verified terminal
// program before releasing the lease. An older registration can have an
// empty identity. A replacement always receives a new identity.
// The caller holds handle's registration lease.
func (s *Service) verifiedClaimGuard(
	ctx context.Context, sw *swarmHandle, handle string, claim terminalClaim,
) commitGuard {
	address, owner := requestTerminal(ctx), ""
	raw, _ := sw.state.Get(agentMapKey(handle))
	record, valid := parseAgentRecord(raw)
	if !valid || record.ended() {
		return unavailableReadCommit(terminalRegistrationEnded(sw.name, handle))
	}
	if claim.labeled {
		if origin := record.Origin; origin != nil && origin.NativeWake && origin.Terminal == address {
			owner = origin.Owner
		} else {
			var matched bool
			var err error
			owner, matched, err = s.ownerIdentity(ctx, address, sw.name, handle)
			if err != nil {
				return unavailableReadCommit(fmt.Errorf("%w: %w", errClaimUnverified, err))
			}
			if !matched {
				return unavailableReadCommit(terminalRegistrationEnded(sw.name, handle))
			}
		}
	}
	id := record.RegistrationID
	if id == "" && (claim.labeled || requestCodexThread(ctx) != "" || record.Origin.correlatesCodex()) {
		var err error
		id, err = sw.registrationIdentity(ctx, handle)
		if err != nil {
			return unavailableReadCommit(err)
		}
	}
	return s.claimedCommit(sw, address, handle, owner, id)
}

// unavailableReadCommit reports a failed registration check without saving
// read positions or exposing the selected messages.
func unavailableReadCommit(err error) commitGuard {
	return func(context.Context, []cursorUpdate, func(context.Context) error) error {
		return fmt.Errorf("%w: %w", errReadNotDelivered, err)
	}
}

// claimedCommit guards cursor saves and publication for the registration that
// admitted the request. It holds the same lease as join and leave from the
// current ownership check through the write. Selection and waits do not
// need this lease.
func (s *Service) claimedCommit(
	sw *swarmHandle, address, handle, owner, id string,
) commitGuard {
	return func(ctx context.Context, positions []cursorUpdate, commit func(context.Context) error) error {
		ctx, release, err := acquireHandleLease(ctx, s.rdb, handle)
		if err != nil {
			return fmt.Errorf("%w: %w", errReadNotDelivered, err)
		}
		defer release()
		bound, err := agentBinding(ctx, s.rdb, handle)
		if err != nil {
			return fmt.Errorf("%w: %w", errReadNotDelivered, err)
		}
		if bound != sw.name {
			return terminalRegistrationEnded(sw.name, handle)
		}
		if err := sw.state.Sync(ctx); err != nil {
			return fmt.Errorf("%w: sync before committing read positions: %w", errReadNotDelivered, err)
		}
		raw, _ := sw.state.Get(agentMapKey(handle))
		model, _ := sw.state.Get(modelMapKey(handle))
		record, valid := parseAgentRecord(raw)
		if !valid || record.ended() || record.RegistrationID != id || isHTTPParticipant(model) {
			return terminalRegistrationEnded(sw.name, handle)
		}
		origin := record.Origin
		if err := origin.checkThread(ctx, handle); err != nil {
			return fmt.Errorf("%w: %w", errReadNotDelivered, err)
		}
		native := origin != nil && origin.NativeWake
		terminalOwner := owner
		if native && origin.Terminal != "" {
			if address != origin.Terminal || owner != "" && owner != origin.Owner {
				return terminalRegistrationEnded(sw.name, handle)
			}
			terminalOwner = origin.Owner
		}
		if terminalOwner != "" {
			current, err := s.managedOriginOwner(ctx, sw, handle, address)
			if err != nil {
				return fmt.Errorf("%w: %w: %w", errReadNotDelivered, errClaimUnverified, err)
			}
			if current != terminalOwner {
				return terminalRegistrationEnded(sw.name, handle)
			}
		}
		if len(positions) > 0 {
			if err := sw.verifyReadTargets(ctx, handle, positions); err != nil {
				return fmt.Errorf("%w: %w", errReadNotDelivered, err)
			}
		}
		return commit(ctx)
	}
}

// terminalRegistrationEnded refuses the old request without directing it to
// read messages from a replacement registration.
func terminalRegistrationEnded(swarm, handle string) error {
	return fmt.Errorf("%w: %w: %w for %q in swarm %q",
		errReadNotDelivered, errInvalidCallerState, errReadRegistrationChanged, handle, swarm)
}

// verifyReadTargets checks that every selected stream and starting read
// position still belongs to the current subscription or inbox. The caller
// holds the handle lease, so a join or leave cannot change the subscription
// while these positions are checked and saved.
func (s *swarmHandle) verifyReadTargets(ctx context.Context, handle string, positions []cursorUpdate) error {
	subs, _ := s.state.GetValues(subMapKey(handle))
	for _, position := range positions {
		if strings.HasPrefix(position.target, "#") && !slices.Contains(subs, position.target) {
			return fmt.Errorf("%w: %q is no longer subscribed to %s", errInvalidCallerState, handle, position.target)
		}
		generation, _, err := s.replayTargetPosition(ctx, position.target, "0-0")
		if err != nil {
			return err
		}
		if generation != position.generation {
			return fmt.Errorf("%w: %s changed while selecting its unread messages", errInvalidCallerState, position.target)
		}
		read, _ := s.state.Get(cursorMapKey(handle, position.target))
		if parseSeq(read) != position.after {
			return fmt.Errorf("%w: %w for %s. Call read again", errInvalidCallerState, errReadPositionChanged, position.target)
		}
	}
	return nil
}

// ownerIdentity asks Herdr which program owns the labels for swarm and handle
// in the terminal at address. Herdr failures are recorded on the span and
// returned.
func (s *Service) ownerIdentity(ctx context.Context, address, swarm, handle string) (string, bool, error) {
	if s.terminalBindings == nil {
		return "", false, errTerminalBindingsUnavailable
	}
	ctx, span := s.tracer.Start(ctx, "chorus.hc.owner_identity")
	owner, matched, err := s.terminalBindings.OwnerIdentity(ctx, address, swarm, handle)
	finishSpan(span, err)
	return owner, matched, err
}

// errTerminalBindingsUnavailable distinguishes a replica that cannot examine
// the running Herdr program from one that confirmed it ended.
var errTerminalBindingsUnavailable = errors.New("Herdr terminal bindings are unavailable")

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
	if errors.Is(err, hcdriver.ErrHandleBound) || errors.Is(err, hcdriver.ErrAssignedIdentity) ||
		errors.Is(err, hcdriver.ErrSwarmChanged) {
		span.End()
		return fmt.Errorf("%w: %w", errInvalidCallerState, err)
	}
	finishSpan(span, err)
	return nil
}

// keepRunningTerminal refreshes handle's registration, whose last call is
// older than the online window, while the swarm's verifyTerminal confirms
// through Herdr that the process Chorus bound to the handle's terminal still
// runs, so the handle stays reachable. A host that sleeps stops its agents
// and this server together, so the time it slept is no evidence that a
// program stopped. The departure check calls it before it marks a handle
// unreachable, holding the handle's registration lease with synchronized
// state. When Herdr cannot answer, nothing is kept, so an unreachable Herdr
// never keeps a program that ended reachable.
func (s *swarmHandle) keepRunningTerminal(ctx context.Context, handle string, now time.Time) (bool, error) {
	if !s.terminalMayKeep(handle) {
		return false, nil
	}
	if verified, err := s.verifyTerminal(ctx, s.name, handle); err != nil || !verified {
		return false, nil
	}
	trace.SpanFromContext(ctx).AddEvent("registration kept", trace.WithAttributes(
		attribute.String("chorus.agent", handle),
		attribute.String("chorus.reason", "the bound terminal process still runs"),
	))
	return true, s.touchAgent(ctx, handle, now, false)
}

// terminalMayKeep reports whether a verified terminal may keep handle
// reachable: an agent that has not left and is not finishing its final
// leave. A dormant agent may be kept, which resumes it. People and local
// services are registered only while they post. The caller holds the
// handle's lease with synchronized state.
func (s *swarmHandle) terminalMayKeep(handle string) bool {
	model, ok := s.state.Get(modelMapKey(handle))
	if !ok || isHTTPParticipant(model) {
		return false
	}
	raw, _ := s.state.Get(agentMapKey(handle))
	if rec, valid := parseAgentRecord(raw); !valid || rec.ended() {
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

// This file claims live handles and prevents callers from crossing between
// agent, person, and local service identities.
package chorus

import (
	"context"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

// serviceModel identifies a local service in profiles and saved messages.
const serviceModel = "service"

var (
	// errHandleInUse marks a registration that conflicts with a live participant.
	errHandleInUse = fmt.Errorf("%w: handle in use", errInvalidCallerState)
	// deleteBinding removes a handle only while it belongs to the swarm that
	// is removing its profile. Expiration and reassignment can overlap.
	deleteBinding = redis.NewScript(`if redis.call('HGET', KEYS[1], ARGV[1]) == ARGV[2] then
		return redis.call('HDEL', KEYS[1], ARGV[1])
	end
	return 0`)
)

// unbindParticipant clears a registration left behind in the named swarm.
func unbindParticipant(ctx context.Context, rdb *redis.Client, handle, swarm string) error {
	if err := deleteBinding.Run(ctx, rdb, []string{agentSwarmHashKey}, handle, swarm).Err(); err != nil {
		return fmt.Errorf("unbind %q from swarm %q: %w", handle, swarm, err)
	}
	return nil
}

// acquireHandleLease gives a caller exclusive use of handle's registration
// across server replicas while it registers the handle, records that its
// registration ran out, or forgets it. Use the returned context for the work
// and defer release as soon as acquisition succeeds (see acquireLease). A
// caller may take a channel or inbox lease while holding this one, never the
// other way round, and never a second handle lease.
func acquireHandleLease(ctx context.Context, rdb *redis.Client, handle string) (context.Context, func(), error) {
	return acquireLease(ctx, rdb, "chorus:participant:"+handle)
}

// participantKind groups opaque MCP model identifiers into the agent kind.
func participantKind(model string) string {
	model = strings.TrimSpace(model)
	switch {
	case strings.EqualFold(model, humanModel):
		return humanModel
	case strings.EqualFold(model, serviceModel):
		return serviceModel
	default:
		return "agent"
	}
}

// isHTTPParticipant reports whether a name is reserved for local HTTP senders.
func isHTTPParticipant(model string) bool {
	return participantKind(model) != "agent"
}

// registerMCPAgent prevents the two HTTP participant kinds from being declared
// through MCP and then registers agent; see registerParticipant for enter.
func (s *Service) registerMCPAgent(
	ctx context.Context, agent, swarm, model string, role *string,
	enter func(context.Context, *swarmHandle, terminalClaim) error,
) (*swarmHandle, error) {
	if isHTTPParticipant(model) {
		return nil, fmt.Errorf("%w: model %q is reserved for HTTP message senders", errInvalidCallerState, model)
	}
	return s.registerParticipant(ctx, agent, swarm, model, role, enter)
}

// registerParticipant registers handle in swarm and then brings the swarm's
// records in line with who is still registered (see swarmHandle.sweep).
//
// The registration runs under the handle's registration lease, which
// serializes claims for one handle across server replicas. enter, when not
// nil, runs after registration under the same lease. Join passes its channel
// subscriptions here.
// A leave of the same handle holds that lease
// too, so it runs entirely before or entirely after: it can never record as
// left a handle that has just registered and is about to subscribe. For the
// same reason the registration finishes, still under the lease, any earlier
// leave of the handle that stopped partway (see swarmHandle.supersedeLeaves):
// otherwise a later periodic check would finish that leave and record the
// newly registered handle as left. The sweep runs after the lease is released,
// because it takes the lease of each other handle it settles and no caller may
// hold two.
func (s *Service) registerParticipant(
	ctx context.Context, handle, swarm, model string, role *string,
	enter func(context.Context, *swarmHandle, terminalClaim) error,
) (*swarmHandle, error) {
	leaseCtx, release, err := acquireHandleLease(ctx, s.rdb, handle)
	if err != nil {
		return nil, err
	}
	sw, claim, err := s.claimParticipant(leaseCtx, handle, swarm, model, role, enter != nil)
	if err == nil {
		// A request made for an earlier registration of this handle never
		// reaches the session that registered now. It ends before a join
		// reads the channel, so the join shows the request with its end.
		err = sw.endDepartures(leaseCtx, handle, "another session registered "+handle)
	}
	if err == nil && enter != nil {
		err = enter(leaseCtx, sw, claim)
	}
	if err == nil {
		err = sw.supersedeLeaves(leaseCtx, handle, s.clock())
	}
	release()
	if err != nil {
		return nil, err
	}
	if err := sw.sweep(ctx, s.clock()); err != nil {
		return nil, err
	}
	return sw, nil
}

// claimParticipant gives handle a live registration in swarm. An active handle
// retains its swarm and participant kind; a returning agent may still update
// its model and role. The stored model also owns provenance for messages later
// sent by the participant. A dormant agent is still registered and keeps its
// subscriptions and read positions; its join refreshes the registration. A
// handle that left, or a person or local service that stopped posting, gets a
// fresh registration. The caller holds the handle's registration lease.
func (s *Service) claimParticipant(
	ctx context.Context, handle, swarm, model string, role *string, joining bool,
) (*swarmHandle, terminalClaim, error) {
	bound, err := agentBinding(ctx, s.rdb, handle)
	if err != nil {
		return nil, terminalClaim{}, err
	}
	sw, err := s.checkAgentSwarmAvailable(ctx, handle, swarm, bound)
	if err != nil {
		return nil, terminalClaim{}, err
	}
	if err := sw.state.Sync(ctx); err != nil {
		return nil, terminalClaim{}, fmt.Errorf("sync registration for %q: %w", handle, err)
	}
	// A deletion of an earlier registration that stopped partway is finished
	// before the handle registers again, so nothing it was deleting survives
	// into the new registration.
	raw, _ := sw.state.Get(agentMapKey(handle))
	record, _ := parseAgentRecord(raw)
	if record.Forgetting {
		if err := sw.dropRegistration(ctx, handle, raw); err != nil {
			return nil, terminalClaim{}, err
		}
		bound = ""
		record.InitialChannel = nil
	}
	if record.InitialChannel != nil && !joining {
		return nil, terminalClaim{}, fmt.Errorf("%w: the agent prepared for %s must call join first",
			errInvalidCallerState, record.InitialChannel.Name)
	}
	current, _ := sw.state.Get(modelMapKey(handle))
	registered := bound == swarm && sw.isRegistered(handle)
	if registered && participantKind(current) != participantKind(model) {
		return nil, terminalClaim{}, fmt.Errorf("%w: %q belongs to a different participant kind in swarm %q", errHandleInUse, handle, swarm)
	}
	// Resolve the calling conversation before it can update the profile and
	// subscriptions. Replacements get a new registration without dropping
	// the same kind of participant's membership or read positions.
	if !isHTTPParticipant(model) {
		reclaim, err := s.prepareRegistrationOrigin(ctx, sw, handle, &record, registered)
		if err != nil {
			return nil, terminalClaim{}, err
		}
		registered = registered && !reclaim
	}
	// Check the terminal's claim before changing the participant's profile.
	claim, err := s.bindTerminal(ctx, sw.name, handle)
	if err != nil {
		return nil, terminalClaim{}, err
	}
	claim.initialChannel = record.InitialChannel
	s.rememberOriginTerminal(ctx, sw, handle, record.Origin, claim)
	if !registered {
		if _, err := sw.changeWatch(ctx, handle, "forget"); err != nil {
			return nil, terminalClaim{}, err
		}
		record.RegistrationID = ""
		if isHTTPParticipant(model) {
			record.Origin = nil
		}
	}
	now := s.clock()
	// A repeat post from the same local sender only refreshes presence.
	if registered && isHTTPParticipant(model) && current == model && role == nil {
		return sw, claim, sw.touchAgent(ctx, handle, now, false)
	}
	// A handle that returns as a different kind of participant (an agent
	// taking a name a person last posted under, or the reverse) starts with
	// none of the subscriptions and read positions kept for the earlier one.
	if !registered && current != "" && participantKind(current) != participantKind(model) {
		if err := sw.dropMembership(ctx, handle); err != nil {
			return nil, terminalClaim{}, err
		}
	}
	var roleText string
	if role != nil {
		roleText = *role
	}
	if err := s.recordAgentSwarm(ctx, handle, swarm); err != nil {
		return nil, terminalClaim{}, err
	}
	if err := sw.declareProfile(ctx, handle, roleText, model); err != nil {
		return nil, terminalClaim{}, err
	}
	if err := sw.registerPresence(ctx, handle, record, now); err != nil {
		return nil, terminalClaim{}, err
	}
	return sw, claim, nil
}

// resolveMCPAgentSwarm checks the live profile of the handle given to send,
// read, or leave. People and services use the local HTTP interface.
func (s *Service) resolveMCPAgentSwarm(ctx context.Context, handle string) (*swarmHandle, error) {
	sw, err := s.resolveAgentSwarm(ctx, handle)
	if err != nil {
		return nil, err
	}
	model, _ := sw.state.Get(modelMapKey(handle))
	if isHTTPParticipant(model) {
		return nil, fmt.Errorf("%w: %q uses the local HTTP interface", errInvalidCallerState, handle)
	}
	return sw, nil
}

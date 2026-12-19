// This file carries the local Codex thread that made an MCP call to Chorus's
// registration, without making the thread a model-supplied tool argument.
package chorus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	genmcpchorus "github.com/goadesign/chorus/gen/mcp_chorus"
	"github.com/google/uuid"
	goa "goa.design/goa/v3/pkg"
)

type (
	// localPeerContextKey records the immediate loopback peer checked by HTTP middleware.
	localPeerContextKey struct{}
	// codexThreadContextKey records the originating thread of the current MCP call.
	codexThreadContextKey struct{}
	// registrationOrigin is set on a registration created by the MCP service.
	// The origin checks outlive an individual watch, which might leave a cue
	// queued in the originating Codex thread.
	registrationOrigin struct {
		// ThreadID is empty for a registration created without local Codex metadata.
		ThreadID string `json:"thread_id,omitempty"`
		// NativeWake is set only by an explicit watch from this thread.
		NativeWake bool `json:"native_wake,omitempty"`
		// AssignedLaunch requires the owner and terminal verified by the native
		// Add agent launcher on calls for this registration.
		AssignedLaunch bool `json:"assigned_launch,omitempty"`
		// Terminal is the Herdr address supplied when this thread joined or opted in.
		Terminal string `json:"terminal,omitempty"`
		// Owner is the program identity verified for Terminal when available.
		Owner string `json:"owner,omitempty"`
	}
)

// errOriginChanged identifies a request that does not belong to the registered thread.
var errOriginChanged = errors.New("this Chorus registration belongs to a different thread or terminal")

// withMCPOrigin reads Codex's request metadata before the generated adapter
// decodes the tool arguments. A thread ID correlates local requests and
// never grants caller authority by itself.
func withMCPOrigin(next goa.Endpoint) goa.Endpoint {
	return func(ctx context.Context, request any) (any, error) {
		if localPeer(ctx) {
			var meta struct {
				ThreadID string `json:"threadId"`
			}
			if err := json.Unmarshal(request.(*genmcpchorus.ToolsCallPayload).Meta, &meta); err == nil &&
				canonicalThreadID(meta.ThreadID) {
				ctx = context.WithValue(ctx, codexThreadContextKey{}, meta.ThreadID)
			}
		}
		return next(ctx, request)
	}
}

// localPeer reports whether the HTTP adapter verified a loopback TCP peer.
func localPeer(ctx context.Context) bool {
	local, _ := ctx.Value(localPeerContextKey{}).(bool)
	return local
}

// requestCodexThread gives the exact local thread that made the current MCP call.
func requestCodexThread(ctx context.Context) string {
	threadID, _ := ctx.Value(codexThreadContextKey{}).(string)
	return threadID
}

// canonicalThreadID accepts only the lowercase UUID form emitted by Codex.
func canonicalThreadID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

// originRefused leaves the current registration unchanged and names a safe
// recovery without exposing either thread ID.
func originRefused(handle string) error {
	return fmt.Errorf("%w: %w for %q; resume the owning Codex conversation or join with a different Chorus handle",
		errInvalidCallerState, errOriginChanged, handle)
}

// originJoinRequired tells a conversation how to take over a plain
// registration before it tries to read, send or leave again.
func originJoinRequired(handle string) error {
	return fmt.Errorf("%w: %w for %q; call Chorus join from this Codex conversation before retrying",
		errInvalidCallerState, errOriginChanged, handle)
}

// correlatesCodex reports that a plain request can race native activation or
// is already subject to a native registration's stricter read contract.
func (o *registrationOrigin) correlatesCodex() bool {
	return o != nil && (o.ThreadID != "" || o.NativeWake)
}

// checkThread accepts absent metadata for an ordinary registration. A local
// Codex thread must match its recorded origin, including after a new Join by
// a non-Codex client. Old records lack an origin until their next registration.
func (o *registrationOrigin) checkThread(ctx context.Context, handle string) error {
	if o == nil {
		return nil
	}
	thread := requestCodexThread(ctx)
	if o.NativeWake {
		if thread == "" || thread != o.ThreadID {
			return originRefused(handle)
		}
	} else if thread != "" && thread != o.ThreadID {
		return originJoinRequired(handle)
	}
	return nil
}

// prepareRegistrationOrigin allows Join or Who to take over a plain
// registration from another Codex thread. A live managed owner still requires
// the same terminal. A native owner can be replaced only after its verified
// process stops or it releases the handle. The caller holds the registration
// lease before binding Herdr and gives a replacement a fresh registration ID.
func (s *Service) prepareRegistrationOrigin(
	ctx context.Context, sw *swarmHandle, handle string, record *agentRecord, registered bool,
) (bool, error) {
	thread := requestCodexThread(ctx)
	if record.Origin != nil && record.Origin.AssignedLaunch && (registered || record.InitialChannel != nil) {
		if err := s.checkLaunchedTerminal(ctx, sw.name, handle, record.Origin); err != nil {
			return false, err
		}
		if !registered {
			record.Origin.ThreadID = thread
		}
		return false, record.Origin.checkThread(ctx, handle)
	}
	if !registered || record.Origin == nil {
		record.Origin = &registrationOrigin{ThreadID: thread}
		return false, nil
	}
	origin := record.Origin
	changesThread := thread != "" && thread != origin.ThreadID
	if origin.Owner != "" && localPeer(ctx) {
		owner, err := s.managedOriginOwner(ctx, sw, handle, origin.Terminal)
		if err != nil {
			return false, err
		}
		if owner != origin.Owner {
			record.Origin = &registrationOrigin{ThreadID: thread}
			return true, nil
		}
		if (origin.NativeWake || changesThread) && requestTerminal(ctx) != origin.Terminal {
			return false, originRefused(handle)
		}
		if origin.NativeWake {
			return false, origin.checkThread(ctx, handle)
		}
	}
	if !origin.NativeWake && changesThread {
		record.Origin = &registrationOrigin{ThreadID: thread}
		return true, nil
	}
	return false, s.checkRegistrationOrigin(ctx, sw, handle, origin)
}

// rememberOriginTerminal keeps the thread's initial terminal so native wake
// cannot later treat a missing managed claim as a manual launch. An ordinary
// registration still succeeds if Herdr cannot verify the program yet.
func (s *Service) rememberOriginTerminal(
	ctx context.Context, sw *swarmHandle, handle string, origin *registrationOrigin, claim terminalClaim,
) {
	address := requestTerminal(ctx)
	if origin == nil || origin.ThreadID == "" || origin.ThreadID != requestCodexThread(ctx) ||
		origin.NativeWake || origin.Owner != "" || address == "" ||
		origin.Terminal != "" && origin.Terminal != address {
		return
	}
	origin.Terminal = address
	if claim.labeled {
		owner, matched, err := s.ownerIdentity(ctx, address, sw.name, handle)
		if err == nil && matched {
			origin.Owner = owner
		}
	}
}

// checkRegistrationOrigin verifies the thread and, for a managed native
// registration, the terminal program that enabled its watch.
func (s *Service) checkRegistrationOrigin(
	ctx context.Context, sw *swarmHandle, handle string, origin *registrationOrigin,
) error {
	if err := origin.checkThread(ctx, handle); err != nil {
		return err
	}
	if origin != nil && origin.AssignedLaunch {
		return s.checkLaunchedTerminal(ctx, sw.name, handle, origin)
	}
	if origin == nil || !origin.NativeWake {
		return nil
	}
	return s.checkNativeTerminal(ctx, sw, handle, origin)
}

// checkNativeTerminal rejects a watch or tool call when its managed program
// no longer owns the same terminal. A manual local registration has no Herdr
// program to check.
func (s *Service) checkNativeTerminal(
	ctx context.Context, sw *swarmHandle, handle string, origin *registrationOrigin,
) error {
	if origin.Terminal == "" {
		return nil
	}
	if requestTerminal(ctx) != origin.Terminal {
		return originRefused(handle)
	}
	owner, err := s.managedOriginOwner(ctx, sw, handle, origin.Terminal)
	if err != nil {
		return err
	}
	if owner != origin.Owner {
		return originRefused(handle)
	}
	return nil
}

// managedOriginOwner distinguishes a stopped terminal from one Chorus cannot
// verify. Only a definitive ownership change permits automatic reclaim.
func (s *Service) managedOriginOwner(ctx context.Context, sw *swarmHandle, handle, address string) (string, error) {
	if s.terminalBindings == nil {
		return "", fmt.Errorf("%w: cannot verify the managed Chorus terminal", errInvalidCallerState)
	}
	owner, _, err := s.ownerIdentity(ctx, address, sw.name, handle)
	if err != nil {
		return "", fmt.Errorf("%w: verify the managed Chorus terminal: %w", errInvalidCallerState, err)
	}
	return owner, nil
}

// enableNativeOrigin opts a local Codex registration into native wake. The
// matching thread comes from an earlier Join or Who and cannot be created or
// changed by the watch. The caller holds the registration lease.
func (s *Service) enableNativeOrigin(ctx context.Context, sw *swarmHandle, handle, threadID string) (string, error) {
	for {
		record, raw, err := nativeOriginRecord(ctx, sw, handle, threadID)
		if err != nil {
			return "", err
		}
		if record.Origin.NativeWake {
			if err := s.checkNativeTerminal(ctx, sw, handle, record.Origin); err != nil {
				return "", err
			}
			return record.RegistrationID, nil
		}
		origin := *record.Origin
		origin.NativeWake = true
		address := requestTerminal(ctx)
		if origin.Terminal != "" && origin.Terminal != address {
			return "", originRefused(handle)
		}
		if address != "" {
			if s.terminalBindings == nil {
				return "", originRefused(handle)
			}
			if _, err := s.bindCallingTerminal(ctx, sw.name, handle); err != nil {
				return "", err
			}
			owner, err := s.managedOriginOwner(ctx, sw, handle, address)
			if err != nil {
				return "", err
			}
			if owner == "" || origin.Owner != "" && origin.Owner != owner {
				return "", originRefused(handle)
			}
			origin.Terminal, origin.Owner = address, owner
		}
		record.Origin = &origin
		_, _, updated, err := sw.updatePresence(ctx, handle, raw, record)
		if err != nil {
			return "", err
		}
		if updated {
			return record.RegistrationID, nil
		}
	}
}

// verifyNativeOrigin checks the opted-in registration before granting a wake.
// The caller holds the registration lease and compares the ID to the one
// captured when its wait began.
func (s *Service) verifyNativeOrigin(ctx context.Context, sw *swarmHandle, handle, threadID string) (string, error) {
	record, _, err := nativeOriginRecord(ctx, sw, handle, threadID)
	if err != nil {
		return "", err
	}
	if !record.Origin.NativeWake {
		return "", originRefused(handle)
	}
	if err := s.checkNativeTerminal(ctx, sw, handle, record.Origin); err != nil {
		return "", err
	}
	return record.RegistrationID, nil
}

// nativeOriginRecord selects the exact local registration eligible to opt in
// or receive a native grant. It never establishes a thread binding.
func nativeOriginRecord(ctx context.Context, sw *swarmHandle, handle, threadID string) (agentRecord, string, error) {
	if !localPeer(ctx) || !canonicalThreadID(threadID) {
		return agentRecord{}, "", originRefused(handle)
	}
	bound, err := agentBinding(ctx, sw.rdb, handle)
	if err != nil {
		return agentRecord{}, "", err
	}
	if bound != sw.name {
		return agentRecord{}, "", originRefused(handle)
	}
	if err := sw.state.Sync(ctx); err != nil {
		return agentRecord{}, "", err
	}
	raw, _ := sw.state.Get(agentMapKey(handle))
	record, valid := parseAgentRecord(raw)
	if !valid || record.ended() || record.RegistrationID == "" || record.Origin == nil {
		return agentRecord{}, "", originJoinRequired(handle)
	}
	if record.Origin.ThreadID != threadID {
		if record.Origin.NativeWake {
			return agentRecord{}, "", originRefused(handle)
		}
		return agentRecord{}, "", originJoinRequired(handle)
	}
	return record, raw, nil
}

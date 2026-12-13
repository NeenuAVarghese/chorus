// This file supplies message and presence state to the terminal wake driver.
package chorus

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/goadesign/chorus/chorus/hcdriver"
)

// TouchAgent refreshes a registered agent's presence while its terminal is
// running. It ignores expired, missing, moved, and local HTTP registrations.
func (s *Service) TouchAgent(ctx context.Context, swarm, handle string) error {
	return s.TouchManagedAgent(ctx, swarm, handle, nil)
}

// TouchManagedAgent refreshes a running terminal's registration. If the
// registration expired, the driver can prove the original process is still
// running using the check it shares within this pass. It returns storage
// failures. A terminal cannot create a registration or move it between swarms.
func (s *Service) TouchManagedAgent(
	ctx context.Context, swarm, handle string, check hcdriver.TerminalPresenceCheck,
) error {
	bound, err := agentBinding(ctx, s.rdb, handle)
	if err != nil {
		return err
	}
	if bound != swarm {
		return nil
	}
	sw, err := s.swarm(ctx, swarm)
	if err != nil {
		return err
	}
	if err := sw.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync agent presence for %q: %w", handle, err)
	}
	model, ok := sw.state.Get(modelMapKey(handle))
	if !ok || isHTTPParticipant(model) {
		return nil
	}
	if !sw.isLiveAgent(handle) {
		if check != nil {
			return s.restoreTerminalPresence(ctx, sw, handle, check)
		}
		return nil
	}
	err = sw.touchAgent(ctx, handle, s.clock(), false)
	if errors.Is(err, errInvalidCallerState) {
		return nil
	}
	return err
}

// AgentWakePositions returns saved read positions for a live agent's inbox and
// subscribed channels, plus the latest committed unread message addressing it
// in each. An agent without a live registration has no wake positions.
func (s *Service) AgentWakePositions(ctx context.Context, swarm, handle string) (map[string]hcdriver.WakePosition, error) {
	sw, err := s.swarm(ctx, swarm)
	if err != nil {
		return nil, err
	}
	model, _ := sw.state.Get(modelMapKey(handle))
	if !sw.isLiveAgent(handle) || isHTTPParticipant(model) {
		return nil, nil
	}
	return sw.wakePositions(handle), nil
}

// WatchSwarm calls changed when it begins observing a swarm and on subsequent
// changes. The caller should return from changed promptly and cancel ctx when
// it no longer needs these notifications.
func (s *Service) WatchSwarm(ctx context.Context, swarm string, changed func()) error {
	sw, err := s.swarm(ctx, swarm)
	if err != nil {
		return err
	}
	events := sw.state.Subscribe()
	defer sw.state.Unsubscribe(events)
	changed()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case _, ok := <-events:
			if !ok {
				return errors.New("swarm observation closed")
			}
			changed()
		}
	}
}

// wakePositions checks retained metadata, leaving streams and read positions
// untouched until the agent invokes read.
func (sw *swarmHandle) wakePositions(handle string) map[string]hcdriver.WakePosition {
	targets := sw.readTargets(handle, "")
	positions := make(map[string]hcdriver.WakePosition, len(targets))
	lower := strings.ToLower(handle)
	for _, target := range targets {
		headRaw, _ := sw.state.Get(headMapKey(target))
		cursorRaw, _ := sw.state.Get(cursorMapKey(handle, target))
		head, cursor := parseSeq(headRaw), parseSeq(cursorRaw)
		seq := head
		if head > cursor && target[0] == '#' {
			mentionRaw, _ := sw.state.Get(mentionMapKey(lower, target))
			allRaw, _ := sw.state.Get(mentionMapKey("all", target))
			seq = max(parseSeq(mentionRaw), parseSeq(allRaw))
		}
		// Publication records the mention before advancing the head. Until it
		// finishes, the new mention cannot trigger a wake or hide read progress.
		if seq <= cursor || seq > head {
			seq = 0
		}
		positions[target] = hcdriver.WakePosition{Read: cursor, Addressed: seq}
	}
	return positions
}

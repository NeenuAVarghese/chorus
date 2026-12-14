// This file gives the terminal driver access to the shared reminder state.
package chorus

import (
	"context"
	"errors"
	"time"

	"github.com/goadesign/chorus/chorus/hcdriver"
	"github.com/google/uuid"
)

// WatchReminder reports when a labeled agent is due to receive one reminder.
// A program that reports status waits for an unread signal. A program without
// status can be reminded about a post that arrived without a watch once it
// has read from each conversation with a pending watch signal.
func (s *Service) WatchReminder(
	ctx context.Context, swarm, handle string, reportsStatus bool,
) (hcdriver.Reminder, error) {
	_, state, err := s.watchReminderState(ctx, swarm, handle, reportsStatus)
	if err != nil || state.deadline.IsZero() {
		return hcdriver.Reminder{}, err
	}
	claim := state.claim
	if state.staleClaim {
		claim = ""
	}
	return hcdriver.Reminder{
		Due:    time.Now().Add(state.deadline.Sub(state.now)),
		Claim:  claim,
		Gap:    state.gap,
		Unread: state.unread,
	}, nil
}

// ClaimWatchReminder reserves one due reminder across replicas. The driver
// releases the reservation only if it knows Herdr did not accept the prompt.
func (s *Service) ClaimWatchReminder(
	ctx context.Context, swarm, handle string, reportsStatus bool,
) (string, error) {
	sw, state, err := s.watchReminderState(ctx, swarm, handle, reportsStatus)
	if err != nil || state.remaining > 0 || state.deadline.IsZero() || state.now.Before(state.deadline) ||
		state.claim != "" && !state.staleClaim {
		return "", err
	}
	claim := uuid.NewString()
	if state.unread > 0 {
		claim = state.gap + "|" + claim
	}
	ok, err := sw.changeWatch(ctx, handle, "claim", state.field, state.obligation, claim, state.claim)
	if err != nil || !ok {
		return "", err
	}
	return claim, nil
}

// RefuseWatchReminder frees a claim when Herdr definitely did not type it.
func (s *Service) RefuseWatchReminder(ctx context.Context, swarm, handle, claim string) error {
	sw, err := s.swarm(ctx, swarm)
	if err != nil {
		return err
	}
	_, err = sw.changeWatch(ctx, handle, "refused", claim)
	return err
}

// WatchSwarm reports message, membership and watcher changes to the driver.
// The caller should return from changed promptly and cancel when done.
func (s *Service) WatchSwarm(ctx context.Context, swarm string, changed func()) error {
	sw, err := s.swarm(ctx, swarm)
	if err != nil {
		return err
	}
	events := sw.state.Subscribe()
	defer sw.state.Unsubscribe(events)
	watches, err := sw.observeWatches(ctx)
	if err != nil {
		return err
	}
	defer watches.Close()
	watchEvents := watches.ChannelWithSubscriptions()
	changed()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case _, ok := <-events:
			if !ok {
				return errors.New("swarm observation closed")
			}
		case _, ok := <-watchEvents:
			if !ok {
				return errors.New("watch observation closed")
			}
		}
		changed()
	}
}

// watchReminderState checks registration before consulting the shared gap.
// Terminal labels alone cannot give an expired handle a reminder.
func (s *Service) watchReminderState(
	ctx context.Context, swarm, handle string, reportsStatus bool,
) (*swarmHandle, watchReachability, error) {
	sw, err := s.swarm(ctx, swarm)
	if err != nil {
		return nil, watchReachability{}, err
	}
	model, _ := sw.state.Get(modelMapKey(handle))
	if !sw.isLiveAgent(handle) || isHTTPParticipant(model) {
		return sw, watchReachability{}, nil
	}
	state, err := sw.observeWatch(ctx, handle, reportsStatus)
	return sw, state, err
}

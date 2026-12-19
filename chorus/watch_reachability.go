// This file records active CLI watchers across servers.
package chorus

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type (
	// watchLease ties heartbeats and completion to one blocking CLI request.
	watchLease struct {
		swarm *swarmHandle
		agent string
		token string
	}

	// leaseOutcome reports what an owner-checked change to a watch lease found.
	leaseOutcome int64
)

const (
	// WatchLeaseTime bounds how long a disconnected request keeps its watch.
	// A fresh CLI waits this long before declaring an occupied watch a collision.
	WatchLeaseTime = 12 * time.Second
	// watchRenewInterval lets two heartbeats fail before a lease is lost.
	watchRenewInterval = 4 * time.Second

	// leaseLost means no wait held a live lease: it lapsed, for example while
	// the host slept, or a forget, leave, rejoin, or replacement removed it.
	leaseLost leaseOutcome = -1
	// leaseHeldElsewhere means another wait holds the live lease.
	leaseHeldElsewhere leaseOutcome = 0
	// leaseChanged means the change took effect.
	leaseChanged leaseOutcome = 1
)

// watchStateSource updates leases and reports changes to waiting dashboards.
//
//go:embed watch_reachability.lua
var watchStateSource string

var changeWatchState = redis.NewScript(watchStateSource)

// errWatchServerStopped lets a blocking watcher start a new request after its
// daemon stopped the old request without leaving that request's lease behind.
var errWatchServerStopped = fmt.Errorf("%w: %w", errWatchLeaseLost, ErrServerStopping)

// watchLeases reads the watch fact used by who, send, join, read, and the view.
// Missing or expired leases have no remaining time.
func (s *swarmHandle) watchLeases(ctx context.Context, agents []string) (map[string]time.Duration, error) {
	pipe := s.rdb.Pipeline()
	clock := pipe.Time(ctx)
	deadlines := make(map[string]*redis.StringCmd, len(agents))
	for _, agent := range agents {
		deadlines[agent] = pipe.HGet(ctx, s.watchKey(agent), "until")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("read watch leases in swarm %q: %w", s.name, err)
	}
	leases := make(map[string]time.Duration, len(agents))
	for agent, deadline := range deadlines {
		if err := deadline.Err(); err != nil && !errors.Is(err, redis.Nil) {
			return nil, fmt.Errorf("read watch lease for %q: %w", agent, err)
		}
		until, err := watchUnixMillis(deadline.Val())
		if err != nil {
			return nil, err
		}
		if until.After(clock.Val()) {
			leases[agent] = until.Sub(clock.Val())
		}
	}
	return leases, clock.Err()
}

// startWatchLease makes one positive CLI wait visible across server replicas.
// Keep its token on error because Redis may have saved the lease before the
// request received a reply. An occupied slot never belongs to this request.
func (s *swarmHandle) startWatchLease(ctx context.Context, agent string) (watchLease, error) {
	watch := watchLease{swarm: s, agent: agent, token: uuid.NewString()}
	outcome, err := s.changeWatch(ctx, agent, "start", watch.token)
	if err != nil {
		return watch, err
	}
	if outcome != leaseChanged {
		return watchLease{}, fmt.Errorf("%w: agent %q already has an active watch in swarm %q", errWatchInUse, agent, s.name)
	}
	return watch, nil
}

// watchInterruptedByShutdown distinguishes a canceled daemon wait from a
// caller disconnect or a separate failure that coincided with shutdown.
func watchInterruptedByShutdown(ctx context.Context, err error) bool {
	return errors.Is(context.Cause(ctx), ErrServerStopping) &&
		(errors.Is(err, context.Canceled) || errors.Is(err, ErrServerStopping))
}

// renew extends the same wait. A request that lost its lease can no longer signal.
func (w watchLease) renew(ctx context.Context) error {
	outcome, err := w.swarm.changeWatch(ctx, w.agent, "renew", w.token)
	switch {
	case err != nil:
		return err
	case outcome == leaseHeldElsewhere:
		return errWatchReplaced
	case outcome == leaseLost:
		return w.lost(ctx)
	}
	return nil
}

// close releases this wait even when its HTTP request was canceled. It
// reports what it found, so a wait that collected messages returns them only
// while it still owned the lease.
func (w watchLease) close(ctx context.Context) (leaseOutcome, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), watchRenewInterval)
	defer cancel()
	return w.swarm.changeWatch(ctx, w.agent, "close", w.token)
}

// lost ends a wait whose lease lapsed or was removed while no other wait held
// it. The open request still holds this server's watch slot, the proof the
// wait's heartbeat relies on, so it refreshes the registration once, unless a
// departure was recorded for it. It never takes the lease back: the command's
// next wait checks the registration again and starts a new lease. A wait that
// was canceled reports why, such as a takeover, and refreshes nothing.
func (w watchLease) lost(ctx context.Context) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if err := w.swarm.touchAgent(ctx, w.agent, w.swarm.clock(), false); err != nil {
		return err
	}
	return fmt.Errorf("%w: Chorus could not renew it, for example while the computer slept", errWatchLeaseLost)
}

// observeWatches establishes the subscription before the caller reads state.
func (s *swarmHandle) observeWatches(ctx context.Context) (*redis.PubSub, error) {
	sub := s.rdb.Subscribe(ctx, s.watchEvents())
	if _, err := sub.Receive(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("observe watches in swarm %q: %w", s.name, err), sub.Close())
	}
	return sub, nil
}

// unreadSignalDeadline returns when an unchanged read position after a
// confirmed watch signal becomes overdue. A read supersedes the old signal.
func unreadSignalDeadline(announcement watchAnnouncement, read, head int) time.Time {
	if announcement.sequence <= read || head <= read || announcement.signalledAt.IsZero() ||
		announcement.readAtSignal != read {
		return time.Time{}
	}
	return announcement.signalledAt.Add(signalledNotReadingAfter)
}

// changeWatch applies one owner-checked transition and reports what it found.
func (s *swarmHandle) changeWatch(
	ctx context.Context, agent, operation string, args ...any,
) (leaseOutcome, error) {
	params := append([]any{operation, WatchLeaseTime.Milliseconds()}, args...)
	outcome, err := changeWatchState.Run(ctx, s.rdb, []string{s.watchKey(agent), s.watchEvents()}, params...).Int64()
	if err != nil {
		return 0, fmt.Errorf("%s watch state for %q in swarm %q: %w", operation, agent, s.name, err)
	}
	return leaseOutcome(outcome), nil
}

// watchKey scopes a lease to the agent's current swarm.
func (s *swarmHandle) watchKey(agent string) string {
	return "chorus:" + s.name + ":watch:" + agent
}

// watchEvents identifies the shared notification channel for any watch change.
func (s *swarmHandle) watchEvents() string {
	return "chorus:" + s.name + ":watches"
}

// watchUnixMillis reads an absolute Redis time. Zero means no deadline set.
func watchUnixMillis(raw string) (time.Time, error) {
	if raw == "" || raw == "0" {
		return time.Time{}, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("decode watcher time: %w", err)
	}
	return time.UnixMilli(n), nil
}

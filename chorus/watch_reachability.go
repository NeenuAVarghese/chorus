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
)

const (
	// WatchLeaseTime bounds how long a disconnected request keeps its watch.
	// A fresh CLI waits this long before declaring an occupied watch a collision.
	WatchLeaseTime = 12 * time.Second
	// watchRenewInterval lets two heartbeats fail before a lease is lost.
	watchRenewInterval = 4 * time.Second
)

// watchStateSource updates leases and reports changes to waiting dashboards.
//
//go:embed watch_reachability.lua
var watchStateSource string

var changeWatchState = redis.NewScript(watchStateSource)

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
// Blocking MCP read and send keep their local slot without arming a watcher.
func (s *swarmHandle) startWatchLease(ctx context.Context, agent string) (watchLease, error) {
	watch := watchLease{swarm: s, agent: agent, token: uuid.NewString()}
	ok, err := s.changeWatch(ctx, agent, "start", watch.token)
	if err != nil {
		return watchLease{}, err
	}
	if !ok {
		return watchLease{}, fmt.Errorf("%w: agent %q already has an active watch in swarm %q", errWatchInUse, agent, s.name)
	}
	return watch, nil
}

// renew extends the same wait. A request that lost its lease can no longer signal.
func (w watchLease) renew(ctx context.Context) error {
	ok, err := w.swarm.changeWatch(ctx, w.agent, "renew", w.token)
	if err != nil {
		return err
	}
	if !ok {
		return errWatchReplaced
	}
	return nil
}

// close releases this wait even when its HTTP request was canceled.
func (w watchLease) close(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), watchRenewInterval)
	defer cancel()
	return w.swarm.changeWatch(ctx, w.agent, "close", w.token)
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

// changeWatch applies one owner-checked transition and reports whether it took effect.
func (s *swarmHandle) changeWatch(ctx context.Context, agent, operation string, args ...any) (bool, error) {
	params := append([]any{operation, WatchLeaseTime.Milliseconds()}, args...)
	changed, err := changeWatchState.Run(ctx, s.rdb, []string{s.watchKey(agent), s.watchEvents()}, params...).Bool()
	if err != nil {
		return false, fmt.Errorf("%s watch state for %q in swarm %q: %w", operation, agent, s.name, err)
	}
	return changed, nil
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

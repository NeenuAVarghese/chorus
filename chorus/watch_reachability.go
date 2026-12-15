// This file records active CLI watchers and the conversations that need a reminder.
package chorus

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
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

	// watchReachability gives the earliest reminder deadline and the shared
	// claim as observed with the watch lease.
	watchReachability struct {
		remaining  time.Duration
		deadline   time.Time
		now        time.Time
		field      string
		obligation string
		claim      string
		staleClaim bool
		gap        string
		unread     int
	}
)

const (
	// WatchLeaseTime bounds how long a disconnected request keeps its watch.
	// A fresh CLI waits this long before declaring an occupied watch a collision.
	WatchLeaseTime = 12 * time.Second
	// watchRenewInterval lets two heartbeats fail before a lease is lost.
	watchRenewInterval = 4 * time.Second
	// watchGrace gives an agent time to read and rearm.
	watchGrace = 30 * time.Second
	// unwatchedPrefix selects the deadlines created by a post with no watch.
	unwatchedPrefix = "unwatched:"
	// signalClaimPrefix distinguishes a claim made for an unread watch signal.
	signalClaimPrefix = "signal:"
)

// watchStateSource updates leases and reminder obligations together.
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

// observeWatch reads the shared clock, lease and reminder deadlines. Any
// program is reminded about an addressed post that arrived while no watch
// was running, because no watch printed a signal for it. A program that
// reports status also owes a read after a signal. A program without status
// gets the post's reminder only once the agent has read from each
// conversation with a pending watch signal.
func (s *swarmHandle) observeWatch(
	ctx context.Context, agent string, reportsStatus bool,
) (watchReachability, error) {
	pipe := s.rdb.Pipeline()
	clock := pipe.Time(ctx)
	fields := pipe.HGetAll(ctx, s.watchKey(agent))
	if _, err := pipe.Exec(ctx); err != nil {
		return watchReachability{}, fmt.Errorf("read watch state for %q: %w", agent, err)
	}
	raw := fields.Val()
	until, err := watchUnixMillis(raw["until"])
	if err != nil {
		return watchReachability{}, err
	}
	status := watchReachability{
		remaining: max(0, until.Sub(clock.Val())),
		now:       clock.Val(),
		claim:     raw["claim"],
		gap:       raw["gap"],
	}
	if reportsStatus {
		s.readSignalReminders(agent, true, &status)
		if err := s.readUnwatchedPosts(raw, &status); err != nil {
			return watchReachability{}, err
		}
		// A disconnected watcher may leave a live lease without a close
		// event. Check again at lease expiry if it still blocks the reminder.
		if status.remaining > 0 && !status.deadline.IsZero() && until.After(status.deadline) {
			status.deadline = until
		}
		return status, nil
	}

	if err := s.readUnwatchedPosts(raw, &status); err != nil {
		return watchReachability{}, err
	}
	if !status.deadline.IsZero() {
		// A confirmed signal already asks for a read. Without terminal status,
		// Chorus cannot tell whether the program is ready for another input.
		s.readSignalReminders(agent, false, &status)
		if status.unread > 0 {
			status.deadline = time.Time{}
		}
	}
	return status, nil
}

// readUnwatchedPosts selects the earliest deadline of an addressed post that
// arrived while no watch was running. Choosing one replaces an earlier signal
// choice, so the claim names this post's entry and its episode, not a signal.
func (s *swarmHandle) readUnwatchedPosts(raw map[string]string, status *watchReachability) error {
	for field, entry := range raw {
		target, unwatched := strings.CutPrefix(field, unwatchedPrefix)
		if !unwatched {
			continue
		}
		if !strings.HasPrefix(target, "@") && !strings.HasPrefix(target, "#") {
			continue
		}
		// The channel may have been recreated after an older server
		// removed the general entry and left this one behind.
		post, general, found := strings.Cut(entry, "|")
		if !found || general != raw[target] {
			continue
		}
		due, sequence, _ := strings.Cut(post, ":")
		head, _ := s.state.Get(headMapKey(target))
		if parseSeq(head) < parseSeq(sequence) {
			continue
		}
		deadline, err := watchUnixMillis(due)
		if err != nil {
			return err
		}
		if status.deadline.IsZero() || deadline.Before(status.deadline) {
			status.deadline, status.field, status.obligation = deadline, field, entry
			status.gap = raw["gap"]
		}
	}
	return nil
}

// readSignalReminders counts messages in outstanding watch signals and checks
// the shared claim. For a terminal that reports status, it also selects the
// first signal deadline.
// The first unread signal and the cursor at that signal identify one episode
// across further signals, watcher restarts, and different Chorus replicas.
func (s *swarmHandle) readSignalReminders(agent string, reportsStatus bool, status *watchReachability) {
	claimGap, _, _ := strings.Cut(status.claim, "|")
	status.staleClaim = strings.HasPrefix(claimGap, signalClaimPrefix)
	now := s.clock()
	for _, target := range s.readTargets(agent, "") {
		raw, _ := s.state.Get(announcedMapKey(agent, target))
		cursor, _ := s.state.Get(cursorMapKey(agent, target))
		head, _ := s.state.Get(headMapKey(target))
		announcement, read, headSeq := parseWatchAnnouncement(raw), parseSeq(cursor), parseSeq(head)
		due := unreadSignalDeadline(announcement, read, headSeq)
		if due.IsZero() {
			continue
		}
		gap := fmt.Sprintf("%s%s:%d:%d", signalClaimPrefix, target, announcement.signalledAt.Unix(), read)
		if gap == claimGap {
			status.staleClaim = false
		}
		status.unread += min(announcement.sequence, headSeq) - read
		if reportsStatus {
			deadline := status.now.Add(due.Sub(now))
			if status.deadline.IsZero() || deadline.Before(status.deadline) ||
				deadline.Equal(status.deadline) && gap < status.gap {
				status.deadline, status.gap = deadline, gap
			}
		}
	}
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

// armReminder records an addressed publication for clients without reported
// status while the target lease still holds. Only reachable recipients qualify.
func (s *swarmHandle) armReminder(
	ctx context.Context, sender, target string, sequence int, addressed []string,
) error {
	if recipient, direct := strings.CutPrefix(target, "@"); direct {
		st, known := s.handleState(s.clock(), recipient)
		if !known || !st.agent || !st.present || recipient == sender {
			return nil
		}
		_, err := s.changeWatch(ctx, recipient, "address", target, sequence, uuid.NewString())
		return err
	}
	if len(addressed) == 0 {
		return nil
	}
	all := slices.Contains(addressed, "all")
	for _, key := range s.state.Keys() {
		handle, ok := strings.CutPrefix(key, prefixModel)
		if !ok || handle == sender {
			continue
		}
		if !all && !slices.Contains(addressed, strings.ToLower(handle)) {
			continue
		}
		model, _ := s.state.Get(key)
		if isHTTPParticipant(model) || !s.isLiveAgent(handle) {
			continue
		}
		subs, _ := s.state.GetValues(subMapKey(handle))
		if !slices.Contains(subs, target) {
			continue
		}
		if _, err := s.changeWatch(ctx, handle, "address", target, sequence, uuid.NewString()); err != nil {
			return err
		}
	}
	return nil
}

// changeWatch applies one owner-checked transition and reports whether it took effect.
func (s *swarmHandle) changeWatch(ctx context.Context, agent, operation string, args ...any) (bool, error) {
	params := append([]any{operation, WatchLeaseTime.Milliseconds(), watchGrace.Milliseconds(),
		min(s.swarmTTL, s.onlineWindow+WatchLeaseTime+watchGrace).Milliseconds(), s.swarmTTL.Milliseconds()}, args...)
	changed, err := changeWatchState.Run(ctx, s.rdb, []string{s.watchKey(agent), s.watchEvents()}, params...).Bool()
	if err != nil {
		return false, fmt.Errorf("%s watch state for %q in swarm %q: %w", operation, agent, s.name, err)
	}
	return changed, nil
}

// watchKey scopes a lease and its obligations to the agent's current swarm.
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

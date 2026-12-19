// This file implements the command-line watch delivery and confirmation.
package chorus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	genwatch "github.com/goadesign/chorus/gen/watch"
	"go.opentelemetry.io/otel/attribute"
	goahttp "goa.design/goa/v3/http"
)

// watchService delivers CLI signals and records which notices were printed.
type watchService struct {
	// svc owns the swarm lookup and durable read positions.
	svc *Service
}

// watchAnnouncement is the latest position a CLI watcher printed or offered
// to Codex, or the baseline after join. Only a printed signal has a signal time.
type watchAnnouncement struct {
	sequence     int
	signalledAt  time.Time
	readAtSignal int
}

// maxWatchTrailingBytes matches net/http's limit on bytes drained after a
// handler returns. Watch endpoints need to finish that read before waiting.
const maxWatchTrailingBytes = 256 << 10

// Collect signals unread addressed messages at a fresh command, followed by
// messages past the announced and read positions on later collections. It
// leaves every message unread for the agent's next read call.
func (w *watchService) Collect(
	ctx context.Context, p *genwatch.CollectPayload,
) (result *genwatch.CollectResult, err error) {
	ctx, span := startToolSpan(ctx, w.svc.tracer, "watch.collect", "", p.Agent)
	var lease *watchLease
	if p.WaitSec > 0 {
		lease = new(watchLease)
	}
	defer func() {
		finishSpan(span, err)
		err = watchWaitError(ctx, lease, err)
	}()

	caller, err := w.svc.resolveTerminalAgent(ctx, p.Agent, p.WaitSec > 0)
	if err != nil {
		return nil, err
	}
	sw := caller.swarm
	span.SetAttributes(attribute.String("chorus.swarm", sw.name))
	from := ""
	if p.From != nil {
		from = *p.From
	}
	fresh := p.Fresh && p.WaitSec > 0
	collect := func(ctx context.Context, agent, from string, limit int, mentionsOnly bool) (unreadBatch, error) {
		if fresh {
			if err := sw.state.Sync(ctx); err != nil {
				return unreadBatch{}, fmt.Errorf("sync before fresh watch for %q: %w", agent, err)
			}
		}
		batch, err := sw.collectAnnounced(ctx, agent, from, limit, mentionsOnly, fresh)
		fresh = false
		return batch, err
	}
	batch, err := sw.readOrWait(ctx, p.Agent, from, p.WaitSec, p.Limit, p.MentionsOnly, collect, caller.watch, lease)
	if err != nil {
		return nil, err
	}
	if len(batch.lines) == 0 {
		return &genwatch.CollectResult{Outcome: genwatch.NewOutcomeNoMessages("none")}, nil
	}
	positions := make([]*genwatch.WatchPosition, len(batch.cursors))
	for i, position := range batch.cursors {
		positions[i] = &genwatch.WatchPosition{
			Target:     position.target,
			After:      position.after,
			Through:    position.through,
			Generation: position.generation,
		}
	}
	confirmation := &genwatch.WatchConfirmation{Swarm: sw.name, Positions: positions}
	if lease != nil {
		confirmation.WatchToken = &lease.token
	}
	return &genwatch.CollectResult{
		Outcome: genwatch.NewOutcomeDelivery(&genwatch.OutcomeBranchDelivery{
			Text:         formatReadOutput(batch.lines),
			Confirmation: confirmation,
		}),
	}, nil
}

// Confirm records that the command printed its signal: the announced
// positions advance so the signal does not repeat, and each advanced target
// stamps when it was signalled. Messages stay unread until the agent reads
// them. Membership, stream lifetime, and intervening reads can make a
// position redundant or stale.
func (w *watchService) Confirm(ctx context.Context, p *genwatch.ConfirmPayload) (err error) {
	ctx, span := startToolSpan(ctx, w.svc.tracer, "watch.confirm", p.Confirmation.Swarm, p.Agent)
	defer func() {
		finishSpan(span, err)
		err = watchCallerError(err)
	}()

	caller, err := w.svc.resolveTerminalAgent(ctx, p.Agent, false)
	if err != nil {
		return err
	}
	sw := caller.swarm
	if p.Confirmation.Swarm != sw.name {
		return fmt.Errorf("%w: delivery belongs to a different swarm", errInvalidCallerState)
	}
	for _, position := range p.Confirmation.Positions {
		if position.Through <= position.After ||
			(strings.HasPrefix(position.Target, "@") && position.Target != "@"+p.Agent) {
			return fmt.Errorf("%w: invalid watch position for %s", errInvalidCallerState, position.Target)
		}
	}
	for _, position := range p.Confirmation.Positions {
		if err := sw.confirmWatchPosition(ctx, p.Agent, position); err != nil {
			return err
		}
	}
	return nil
}

// watchWaitError maps a daemon shutdown before a blocking request attempts to
// acquire a lease. Once attempted, the wait's owner decides after cleanup.
func watchWaitError(ctx context.Context, lease *watchLease, err error) error {
	if lease != nil && lease.token == "" && watchInterruptedByShutdown(ctx, err) {
		err = errWatchServerStopped
	}
	return watchCallerError(err)
}

// watchCallerError maps membership conflicts to the generated transport error.
func watchCallerError(err error) error {
	if errors.Is(err, errWatchInUse) {
		return genwatch.MakeWatchInUse(err)
	}
	if errors.Is(err, errWatchLeaseLost) {
		return genwatch.MakeWatchLeaseLost(err)
	}
	if errors.Is(err, errInvalidCallerState) {
		return genwatch.MakeInvalidCaller(err)
	}
	return err
}

// watchRequestDecoder finishes the request before a watch can block. Goa's
// decoder stops after one value, which may end before the last HTTP chunk.
// Go detects an HTTP/1 peer disconnect after it sees the body reach EOF.
func watchRequestDecoder(r *http.Request) goahttp.Decoder {
	decoder := goahttp.RequestDecoder(r)
	return goahttp.EncodingFunc(func(value any) error {
		if err := decoder.Decode(value); err != nil {
			return err
		}
		_, err := io.CopyN(io.Discard, r.Body, maxWatchTrailingBytes+1)
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return err
		default:
			return fmt.Errorf("watch request has more than %d KiB of trailing data", maxWatchTrailingBytes/1024)
		}
	})
}

// watchOriginPolicy applies the same browser Origin rule as the MCP listener
// while allowing command-line callers to address a remote Chorus daemon.
func watchOriginPolicy(origins []string) func(http.Handler) http.Handler {
	allowed := make(map[string]struct{}, len(origins))
	for _, origin := range origins {
		if origin != "" {
			allowed[origin] = struct{}{}
		}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if !viewOriginAllowed(req, allowed) {
				http.Error(w, "Forbidden", http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, req)
		})
	}
}

// anchorWatch records the head a joining session starts from. The target
// lease orders that baseline with publication and any earlier watch signal.
func (s *swarmHandle) anchorWatch(ctx context.Context, agent, target string) error {
	ctx, release, err := s.acquireTargetLease(ctx, target)
	if err != nil {
		return err
	}
	defer release()
	if err := s.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync %s before joining watch: %w", target, err)
	}
	head, found := s.state.Get(headMapKey(target))
	if !found {
		return nil
	}
	if _, err := s.state.SetAndWait(ctx, announcedMapKey(agent, target), head); err != nil {
		return fmt.Errorf("start watch for %q on %s: %w", agent, target, err)
	}
	return nil
}

// confirmWatchPosition records the printed signal under the target lease.
// It refuses to advance past the published head or into a replacement stream
// and keeps the time of the first signal that has gone unread.
func (s *swarmHandle) confirmWatchPosition(
	ctx context.Context, agent string, position *genwatch.WatchPosition,
) error {
	ctx, release, err := s.acquireTargetLease(ctx, position.Target)
	if err != nil {
		return err
	}
	defer release()
	if err := s.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync state before confirming %s: %w", position.Target, err)
	}
	if strings.HasPrefix(position.Target, "#") {
		subs, _ := s.state.GetValues(subMapKey(agent))
		if !slices.Contains(subs, position.Target) {
			return nil
		}
	}
	key := announcedMapKey(agent, position.Target)
	raw, _ := s.state.Get(key)
	announcement := parseWatchAnnouncement(raw)
	cursor, _ := s.state.Get(cursorMapKey(agent, position.Target))
	read := parseSeq(cursor)
	current := max(read, announcement.sequence)
	head, _ := s.state.Get(headMapKey(position.Target))
	if current < position.After || position.Through > parseSeq(head) ||
		read >= position.Through || announcement.sequence > position.Through ||
		(announcement.sequence == position.Through && !announcement.signalledAt.IsZero()) {
		return nil
	}

	generation, _, err := s.replayTargetPosition(ctx, position.Target, "0-0")
	if err != nil {
		return err
	}
	if generation != position.Generation {
		return nil
	}
	announcement.sequence = position.Through
	if announcement.signalledAt.IsZero() || announcement.readAtSignal != read {
		announcement.signalledAt = s.clock()
		announcement.readAtSignal = read
	}
	value := fmt.Sprintf("%d:%d:%d", announcement.sequence, announcement.signalledAt.Unix(), announcement.readAtSignal)
	if _, err := s.state.SetAndWait(ctx, key, value); err != nil {
		return fmt.Errorf("record watch signal for %s: %w", position.Target, err)
	}
	return nil
}

// parseWatchAnnouncement reads a join or offer's bare sequence or a printed
// signal's sequence, Unix time and read position.
func parseWatchAnnouncement(raw string) watchAnnouncement {
	sequence, rest, found := strings.Cut(raw, ":")
	result := watchAnnouncement{sequence: parseSeq(sequence)}
	if !found {
		return result
	}
	timestamp, read, found := strings.Cut(rest, ":")
	if !found {
		return result
	}
	if seconds, err := strconv.ParseInt(timestamp, 10, 64); err == nil {
		result.signalledAt = time.Unix(seconds, 0)
		result.readAtSignal = parseSeq(read)
	}
	return result
}

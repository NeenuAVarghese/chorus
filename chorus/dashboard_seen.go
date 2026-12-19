// This file counts retained messages addressed to a dashboard viewer and saves
// acknowledgements separately from agent presence, reads, and wake signals.
package chorus

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	genview "github.com/goadesign/chorus/gen/view"
)

// dashboardConversation counts unseen messages while one source is read.
type dashboardConversation struct {
	// attention reports the conversation and its exact unseen messages.
	attention *genview.ConversationAttention
	// seenThrough is the legacy watermark if its entry is still in the source.
	seenThrough int
	// seen contains exact entry identifiers acknowledged by the current dashboard.
	seen map[string]struct{}
}

// prefixDashboardSeen identifies the swarm's dashboard acknowledgement fields.
const prefixDashboardSeen = "seen:"

var (
	// errInvalidViewer identifies a reserved or nonhuman dashboard handle.
	errInvalidViewer = fmt.Errorf("%w: viewer must be a person's handle", errInvalidCallerState)
	// errInvalidPosition identifies an inbox or channel inconsistent with the viewer and peer.
	errInvalidPosition = fmt.Errorf("%w: invalid dashboard position", errInvalidCallerState)
)

// Seen acknowledges only the supplied displayed messages for a person, so
// waiting dashboards can update their counts. Stale entries succeed unchanged.
func (v *viewService) Seen(ctx context.Context, p *genview.SeenPayload) error {
	ctx, span := startToolSpan(ctx, v.svc.tracer, "dashboard.seen", p.Swarm, p.Viewer)
	span.SetAttributes(attribute.Int("chorus.conversations", len(p.Conversations)))
	err := v.seen(ctx, p.Swarm, p.Viewer, p.Conversations)
	finishSpan(span, err)
	switch {
	case errors.Is(err, errInvalidViewer):
		return genview.MakeInvalidViewer(err)
	case errors.Is(err, errInvalidPosition):
		return genview.MakeInvalidPosition(err)
	default:
		return err
	}
}

// seen checks conversation identity before opening the swarm, then saves each
// group's exact entries under the person's handle lease and the source lease.
// A retry after a partial batch only adds receipts that were not saved.
func (v *viewService) seen(ctx context.Context, swarm, viewer string, groups []*genview.SeenConversation) error {
	if strings.EqualFold(viewer, "all") {
		return errInvalidViewer
	}
	for _, group := range groups {
		dm := strings.HasPrefix(group.Source, "@")
		if dm != (group.Peer != nil) || (dm && (group.Source[1:] != viewer || *group.Peer == viewer)) {
			return errInvalidPosition
		}
	}
	sw, err := v.openBoundSwarm(ctx, swarm)
	if err != nil || sw == nil {
		return err
	}
	ctx, release, err := acquireHandleLease(ctx, sw.rdb, viewer)
	if err != nil {
		return err
	}
	defer release()
	for _, group := range groups {
		if err := sw.acknowledgeDashboardMessages(ctx, viewer, group); err != nil {
			return err
		}
	}
	return nil
}

// dashboardViewerClaimed reports whether a registered agent, reachable or
// dormant, or a reachable local service uses the viewer's name, including a
// case variant of that name. bindings comes from swarmHandle.bindings.
func (sw *swarmHandle) dashboardViewerClaimed(
	snap map[string]string, viewer string, now time.Time, bindings map[string]string,
) bool {
	for key, raw := range snap {
		handle, ok := strings.CutPrefix(key, prefixAgent)
		if !ok || !strings.EqualFold(handle, viewer) || participantKind(snap[modelMapKey(handle)]) == humanModel {
			continue
		}
		if _, registered := parseRegisteredRecord(
			now, sw.onlineWindow, raw, snap[modelMapKey(handle)], sw.hasActiveWatch(handle),
			sw.boundElsewhere(bindings, handle),
		); registered {
			return true
		}
	}
	return false
}

// channelAttention counts top-level mentions and replies to the viewer's exact
// handle in the published portion of the channel.
func channelAttention(
	ctx context.Context, snap map[string]string, viewer, generation string,
	ch *genview.Channel, messages []storedMessage,
) *genview.ConversationAttention {
	position := &genview.SeenPosition{Source: ch.Name, Generation: generation}
	conversation := dashboardConversation{
		attention:   &genview.ConversationAttention{Position: position},
		seenThrough: retainedSeenThrough(ctx, snap, viewer, position, messages),
		seen:        dashboardSeenEntries(snap, viewer, position),
	}
	pinSeq := 0
	if ch.Pin != nil {
		pinSeq = ch.Pin.Seq
	}
	for _, msg := range messages {
		if msg.Seq > ch.HeadSeq {
			continue
		}
		if channelAddressesViewer(msg, viewer, pinSeq) {
			conversation.countUnseen(msg)
		}
	}
	if conversation.attention.Count == 0 {
		return nil
	}
	return conversation.attention
}

// channelAddressesViewer is the channel's eligibility rule for counting and
// acknowledging messages. A pinned plan and an author's own posts are excluded.
func channelAddressesViewer(msg storedMessage, viewer string, pinSeq int) bool {
	if msg.writtenByChorus() || msg.Sender == viewer || msg.Seq == pinSeq {
		return false
	}
	if msg.ReplyTo > 0 {
		return msg.ReplyToSender == viewer
	}
	return mentionsHandle(extractMentionedHandles(msg.Text), viewer)
}

// appendInboxAttention counts the person's published incoming messages
// separately for each exact sender using the viewer's saved reads.
func appendInboxAttention(
	ctx context.Context, snap map[string]string, attention []*genview.ConversationAttention,
	viewer, source, generation string, head int, messages []storedMessage,
) []*genview.ConversationAttention {
	byPeer := make(map[string]dashboardConversation)
	for _, msg := range messages {
		if msg.Seq > head || msg.writtenByChorus() || msg.Sender == viewer {
			continue
		}
		conversation, exists := byPeer[msg.Sender]
		if !exists {
			peer := msg.Sender
			position := &genview.SeenPosition{Source: source, Generation: generation, Peer: &peer}
			conversation = dashboardConversation{
				attention:   &genview.ConversationAttention{Position: position},
				seenThrough: retainedSeenThrough(ctx, snap, viewer, position, messages),
				seen:        dashboardSeenEntries(snap, viewer, position),
			}
			byPeer[peer] = conversation
		}
		conversation.countUnseen(msg)
	}
	for _, conversation := range byPeer {
		if conversation.attention.Count > 0 {
			attention = append(attention, conversation.attention)
		}
	}
	return attention
}

// retainedSeenThrough checks that the exact acknowledged entry still exists.
// Redis trims oldest first, so removal of the acknowledged entry also removes
// earlier messages. A newly created stream may reuse sequences after expiry.
func retainedSeenThrough(
	ctx context.Context, snap map[string]string, viewer string,
	position *genview.SeenPosition, messages []storedMessage,
) int {
	field := dashboardSeenField(viewer, position)
	through, anchor := dashboardSeenPosition(ctx, snap, field, position.Generation)
	if through == 0 {
		return 0
	}
	i, found := slices.BinarySearchFunc(messages, through, func(msg storedMessage, seq int) int {
		return cmp.Compare(msg.Seq, seq)
	})
	if !found || messages[i].entryID != anchor {
		return 0
	}
	if position.Peer != nil && messages[i].Sender != *position.Peer {
		trace.SpanFromContext(ctx).RecordError(fmt.Errorf("saved dashboard position %s names a different sender", field))
		return 0
	}
	return through
}

// acknowledgeDashboardMessages intersects receipts with the retained, published
// entries in this generation, then saves their union for the exact conversation.
// The source lease makes this serial with publishes, other writes and removal.
func (sw *swarmHandle) acknowledgeDashboardMessages(
	ctx context.Context, viewer string, group *genview.SeenConversation,
) error {
	ctx, release, err := sw.acquireTargetLease(ctx, group.Source)
	if err != nil {
		return err
	}
	defer release()
	if err := sw.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync swarm before acknowledging dashboard messages: %w", err)
	}
	snap := sw.state.Map()
	bindings, err := sw.rosterBindings(ctx, snap)
	if err != nil {
		return err
	}
	if sw.dashboardViewerClaimed(snap, viewer, sw.clock(), bindings) {
		return errInvalidViewer
	}
	events, _, err := sw.snapshotTarget(ctx, group.Source)
	if err != nil || len(events) == 0 {
		return err
	}
	if events[0].StreamGeneration() != group.Generation {
		return nil
	}

	position := &genview.SeenPosition{Source: group.Source, Peer: group.Peer, Generation: group.Generation}
	rawPin := snap[pinMapKey(group.Source)]
	var messages []storedMessage
	if group.Peer == nil {
		messages, _, err = channelMessages(ctx, events, group.Source, rawPin)
	} else {
		messages, _, err = storedMessages(ctx, events, group.Source)
	}
	if err != nil {
		return err
	}
	head := parseSeq(snap[headMapKey(group.Source)])
	pinSeq := 0
	if pin := channelPin(rawPin); pin != nil {
		pinSeq = pin.Seq
	}
	through := retainedSeenThrough(ctx, snap, viewer, position, messages)
	seen := dashboardSeenEntries(snap, viewer, position)
	retained := make(map[string]storedMessage, len(messages))
	current := make(map[string]struct{}, len(seen))
	for _, msg := range messages {
		if msg.Seq > head {
			continue
		}
		retained[msg.entryID] = msg
		if _, recorded := seen[msg.entryID]; recorded && msg.Seq > through {
			current[msg.entryID] = struct{}{}
		}
	}
	for _, ref := range group.Messages {
		msg, exists := retained[ref.Anchor]
		if !exists {
			continue
		}
		if msg.Seq != ref.Seq || group.Peer != nil && msg.Sender != *group.Peer {
			return errInvalidPosition
		}
		addressed := group.Peer == nil && channelAddressesViewer(msg, viewer, pinSeq) ||
			group.Peer != nil && !msg.writtenByChorus() && msg.Sender != viewer
		if addressed && msg.Seq > through {
			current[msg.entryID] = struct{}{}
		}
	}
	if maps.Equal(current, seen) {
		return nil
	}
	value := group.Generation + ":" + strings.Join(slices.Sorted(maps.Keys(current)), " ")
	if _, err := sw.state.SetAndWait(ctx, dashboardSeenEntriesField(viewer, position), value); err != nil {
		return fmt.Errorf("save dashboard message acknowledgements: %w", err)
	}
	return nil
}

// dashboardSeenEntriesField keeps exact receipts separate from the historical
// watermark. Older servers ignore this field and still honor their watermark.
// Both fields end in the channel name so channel removal clears them together.
func dashboardSeenEntriesField(viewer string, position *genview.SeenPosition) string {
	return prefixDashboardSeen + "entries:" + strings.TrimPrefix(dashboardSeenField(viewer, position), prefixDashboardSeen)
}

// dashboardSeenEntries reads exact receipts for this generation. Comparing the
// entry identifier as well as the generation protects against expiry followed by
// a new stream reusing the same message sequence numbers.
func dashboardSeenEntries(snap map[string]string, viewer string, position *genview.SeenPosition) map[string]struct{} {
	raw, ok := strings.CutPrefix(snap[dashboardSeenEntriesField(viewer, position)], position.Generation+":")
	if !ok {
		return nil
	}
	ids := strings.Fields(raw)
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		seen[id] = struct{}{}
	}
	return seen
}

// dashboardSeenField identifies one viewer's conversation in the swarm map.
// Channel fields end in the source so channel removal can delete them.
func dashboardSeenField(viewer string, position *genview.SeenPosition) string {
	key := prefixDashboardSeen + viewer + ":" + position.Source
	if position.Peer != nil {
		key += ":" + *position.Peer
	}
	return key
}

// dashboardSeenPosition reads a saved sequence and entry ID from the swarm
// snapshot. A malformed value is recorded and treated as absent. A value
// from an older stream generation is ignored.
func dashboardSeenPosition(ctx context.Context, snap map[string]string, field, generation string) (int, string) {
	raw, exists := snap[field]
	if !exists {
		return 0, ""
	}
	savedGeneration, rest, hasGeneration := strings.Cut(raw, ":")
	seq, anchor, hasAnchor := strings.Cut(rest, ":")
	through := parseSeq(seq)
	if !hasGeneration || savedGeneration == "" || !hasAnchor || through == 0 || !validDashboardAnchor(anchor) {
		trace.SpanFromContext(ctx).RecordError(fmt.Errorf("decode saved dashboard position %s", field))
		return 0, ""
	}
	if savedGeneration != generation {
		return 0, ""
	}
	return through, anchor
}

// validDashboardAnchor checks the two Redis stream ID numbers before a
// saved position can be used to search this stream.
func validDashboardAnchor(anchor string) bool {
	millis, ordinal, ok := strings.Cut(anchor, "-")
	if !ok || millis == "" || millis[0] == '0' || (len(ordinal) > 1 && ordinal[0] == '0') {
		return false
	}
	_, millisErr := strconv.ParseUint(millis, 10, 64)
	_, ordinalErr := strconv.ParseUint(ordinal, 10, 64)
	return millisErr == nil && ordinalErr == nil
}

// countUnseen makes one exact unacknowledged entry available to the dashboard.
func (c *dashboardConversation) countUnseen(msg storedMessage) {
	if _, seen := c.seen[msg.entryID]; seen || msg.Seq <= c.seenThrough {
		return
	}
	if c.attention.Count == 0 || msg.Seq < c.attention.OldestSeq {
		c.attention.OldestSeq = msg.Seq
	}
	c.attention.Count++
	c.attention.Unseen = append(c.attention.Unseen, &genview.DashboardMessage{Seq: msg.Seq, Anchor: msg.entryID})
}

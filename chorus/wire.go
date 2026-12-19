// Package chorus implements the Chorus multi-agent coordination service backed
// by Pulse replicated maps, bounded Redis streams, and leased semaphores.
//
// This file owns the compact line-oriented wire grammar returned to LLM agents
// and the internal JSON encodings stored in Pulse replicated maps and streams.
package chorus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	genchorus "github.com/goadesign/chorus/gen/chorus"
	"github.com/goadesign/chorus/internal/watchhint"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"goa.design/pulse/streaming"
)

type (
	// messageEvent is the canonical event payload stored in a Pulse stream for
	// a single channel post or direct message.
	messageEvent struct {
		// Seq is the dense, strictly monotonic sequence number (1, 2, ...)
		// assigned to this message within its target stream.
		Seq int `json:"seq"`
		// Sender is the handle of the agent that sent the message (without '@').
		Sender string `json:"sender"`
		// Human is true when the sender had declared model "human" when the
		// message was published. It is saved with the message and never
		// recomputed, so a later registration under the same handle cannot
		// change it.
		Human bool `json:"human,omitempty"`
		// Model is the model the sender had declared when the message was
		// published. Like Human it is saved with the message and never
		// recomputed, so the message keeps its sender's identity after the
		// sender leaves, expires, or the handle is reused. Empty for messages
		// published before senders' models were recorded.
		Model string `json:"model,omitempty"`
		// Text is the raw message body authored by the sender.
		Text string `json:"text"`
		// ReplyTo is the optional sequence number supplied by the sender. A
		// channel reply names a message in that channel; a direct-message
		// number does not identify which inbox contains its parent. Zero
		// means not a reply.
		ReplyTo int `json:"reply_to,omitempty"`
		// ReplyToSender is, on a channel reply, the handle that sent the
		// message ReplyTo names, as found when the reply was published. It is
		// saved with the reply and never recomputed, so the reply keeps its
		// addressee after that earlier message is trimmed from the channel.
		// Empty when the message is not a channel reply, when it replies to a
		// departure line or to a message that was already trimmed, and on
		// replies published before this field was recorded.
		ReplyToSender string `json:"reply_to_sender,omitempty"`
		// Reply keeps the verified original for the recipient of a dashboard
		// reply, including after the original is trimmed from its stream.
		Reply *messageReply `json:"reply,omitempty"`
		// Standalone records a deliberate dashboard post without a reply.
		Standalone bool `json:"standalone,omitempty"`
		// Channel is, on a direct message, the channel whose view also shows
		// it. Nil on channel posts and on a direct message that belongs to no
		// channel, including every one stored before Chorus recorded this.
		Channel *channelAssociation `json:"channel,omitempty"`
		// Gone is goneExpired or goneLeft on a departure line: the message
		// Chorus itself appends to a channel when Sender became unreachable
		// while staying subscribed, or left the channel. The line records
		// that event; it says nothing about Sender's state when it is read.
		// It is empty on every message a participant sent. Text then holds
		// the plain sentence ("api became unreachable", "db left #arch") for
		// readers that know nothing about this field.
		Gone string `json:"gone,omitempty"`
		// LastSeenUnix is, on a departure line, the Unix time in seconds of
		// the departed handle's last call. Readers render it as an age.
		LastSeenUnix int64 `json:"last_seen_unix,omitempty"`
		// Departure is set only on a line about a person's request that an
		// agent leave the channel (see departure_request.go): the request,
		// its withdrawal, its end, or the agent's leave that completed it.
		// Such a line never answers a question.
		Departure *departureLine `json:"departure,omitempty"`
	}

	// messagePosition identifies an entry in the selected stream generation.
	messagePosition struct {
		// Generation distinguishes a stream from any later stream at its address.
		Generation string `json:"generation"`
		// Anchor identifies one of that stream's entries.
		Anchor string `json:"anchor"`
	}

	// channelAssociation names the channel a direct message belongs to as it
	// existed when the message was stored. Generation is that channel
	// stream's Pulse generation: removing the channel destroys the stream,
	// and a channel created again under the same name gets a new generation,
	// so the message never appears in the new channel.
	channelAssociation struct {
		// Name is the channel, including '#'.
		Name string `json:"name"`
		// Generation is the channel stream's generation when the message was
		// stored.
		Generation string `json:"generation"`
	}

	// messageReply carries only the verified identity and words of the
	// original. The answer's destination and sender identify its source.
	messageReply struct {
		// Position identifies the original entry for the dashboard.
		Position messagePosition `json:"position"`
		// Seq is its display number in the original stream.
		Seq int `json:"seq"`
		// Sender authored the original and is the only agent shown its quote.
		Sender string `json:"sender"`
		// Text holds the original words exactly as published.
		Text string `json:"text"`
	}

	// agentRecord is the presence record stored under "agent:<handle>" in a
	// swarm's replicated map. Every Chorus call by the agent may rewrite it,
	// so it holds nothing the agent declares; see prefixRole and prefixModel.
	agentRecord struct {
		// LastSeenUnix is the Unix timestamp in seconds when the agent last
		// invoked a Chorus operation.
		LastSeenUnix int64 `json:"ts"`
		// RegistrationID identifies one registration of the handle. Chorus
		// preserves it while the handle remains registered. An absent value
		// identifies a record last written by an older daemon.
		RegistrationID string `json:"registration_id,omitempty"`
		// Origin distinguishes registrations written by older servers from
		// an ordinary caller or a particular local Codex thread.
		Origin *registrationOrigin `json:"origin,omitempty"`
		// InitialChannel holds the exact channel a person chose until Join
		// saves the new terminal's first subscription.
		InitialChannel *ChannelLifetime `json:"initial_channel,omitempty"`
		// Gone is empty while the handle is reachable. The departure check
		// sets it to goneExpired once it has found the handle unreachable
		// and told its channels, and leave sets it to goneLeft when the
		// handle leaves its last channel. An agent marked goneExpired is
		// dormant: it is still registered and subscribed, and its next call
		// clears the mark. A person or local service marked goneExpired, and
		// any handle marked goneLeft, is no longer registered: the next join
		// or who replaces the record with a fresh registration.
		Gone string `json:"gone,omitempty"`
		// Forgetting is set, with Gone, while the swarm deletes what it kept
		// about the handle (see swarmHandle.dropRegistration). Such a handle
		// is not listed, counted, or reported as having left, and a call
		// cannot resume it. Gone keeps a value older servers accept, so a
		// reader that knows nothing of this field sees an ended registration.
		Forgetting bool `json:"forgetting,omitempty"`
		// Untold is true from the write that records an agent's expiry until
		// every channel the agent is subscribed to has been told. The expiry
		// and this flag are one write, so a server that stops in between
		// leaves a record that says the channels are still owed their line;
		// the next check finishes the job and clears the flag.
		Untold bool `json:"untold,omitempty"`
	}

	// ChannelLifetime identifies one channel using its Pulse stream generation.
	// A new channel of the same name has a different generation.
	ChannelLifetime struct {
		// Name is the channel's name within its swarm.
		Name string `json:"name"`
		// Generation identifies the current Pulse stream lifetime for Name.
		Generation string `json:"generation"`
	}

	// leaveRecord is the value stored under leavingMapKey while a member's
	// leave of one channel is in progress.
	leaveRecord struct {
		// LeftUnix is the Unix time in seconds of the leave. The departure
		// line carries it, which is how a repeated attempt recognizes the
		// line it already wrote.
		LeftUnix int64 `json:"ts"`
		// ChannelRemoved is set once the channel itself was removed, by this
		// leave or by the leave of its last other member. A removed channel
		// is owed no line, and a later channel of the same name must not get
		// one; the record then only waits for the member's own departure to
		// be finished.
		ChannelRemoved bool `json:"channel_removed,omitempty"`
		// RequestID is the pending departure request this leave completes, if
		// any. Its departure line names the request, and a channel that the
		// leave would empty keeps its messages and only loses its pin.
		RequestID string `json:"request_id,omitempty"`
	}

	// storedMessage is one retained message of a channel or inbox stream
	// together with its immutable Redis entry ID and storage time.
	storedMessage struct {
		messageEvent
		// entryID distinguishes messages even when a swarm expires and reuses a sequence number.
		entryID string
		// generation identifies the stream that supplied entryID.
		generation string
		// sentAtMs is when the message was stored, in Unix milliseconds.
		sentAtMs int64
	}

	// mentionBacklog is what one member has been addressed with in its
	// channels and has not read; see addUnreadMentions for what counts.
	mentionBacklog struct {
		// count is the number of those messages.
		count int
		// oldestMs is when the oldest of them was sent, in Unix
		// milliseconds. It is zero when count is zero.
		oldestMs int64
	}
)

const (
	// Wake diagnoses shown in the directory and to the sender of a message.
	cannotWakeText     = "no chorus watch running"
	notifiedUnreadText = "notified, messages unread"

	// prefixAgent prefixes agent presence records in the swarm rmap.
	prefixAgent = "agent:"
	// prefixRole prefixes the role each agent last declared on join or who.
	// Only join and who write it, and only when they pass a role.
	prefixRole = "role:"
	// prefixModel prefixes the model each agent last declared on join or who
	// ("human" for a person using the dashboard). Only join and who write it.
	prefixModel = "model:"
	// prefixChannel prefixes channel topic records in the swarm rmap.
	prefixChannel = "chan:"
	// prefixPin prefixes active pinned channel message records in the swarm rmap.
	prefixPin = "pin:"
	// prefixSub prefixes per-agent channel subscription lists in the swarm rmap.
	prefixSub = "sub:"
	// prefixSeq prefixes monotonic per-target sequence counters in the swarm rmap.
	prefixSeq = "seq:"
	// prefixHead prefixes latest published sequence numbers in the swarm rmap.
	prefixHead = "head:"
	// prefixMention prefixes latest channel mention/reply sequence numbers in the swarm rmap.
	prefixMention = "mention:"
	// prefixCursor prefixes per-agent read watermarks in the swarm rmap.
	prefixCursor = "cur:"
	// prefixAnnounced prefixes per-agent announced watermarks in the swarm
	// rmap: the last sequence chorus watch signalled to the agent. Announcing
	// never moves the read watermark, so the messages stay unread until the
	// agent calls read.
	prefixAnnounced = "ann:"
	// prefixLeaving prefixes the records of leaves in progress, one per
	// handle and channel; see leavingMapKey.
	prefixLeaving = "leaving:"
)

// formatDirectory renders the who answer for caller in Chorus's compact
// line-oriented wire format: the participants that are present, the dormant
// agents (still registered and subscribed, but not reachable), the agents
// that left, every channel, and caller's own unread counts. Present means
// registered and reachable, which the section's heading says; it does not
// mean working. A member that has not read messages addressed to it shows
// how many and how old the oldest is, from backlogs (keyed by handle). The
// dormant and departed sections are left out when empty. departed holds both
// kinds of absent agent, as members returns them. undecoded holds, for each
// channel whose messages were read for those counts, the number of stored
// entries that could not be decoded: each such channel gets a closing note
// line, because a count can miss a message that was passed over.
// formatDirectory reads only its arguments and performs no I/O.
//
// Example output:
//
//	me: @lead (Tech Lead)
//	present (registered):
//	@api (API Engineer) [1 unread mention, 14m ago]
//	@db (Database Specialist) [3 unread mentions, oldest 2h ago]
//	@lead (Tech Lead)
//	not reachable (still subscribed):
//	@qa (QA Engineer) [last seen 8h ago, 6 unread mentions, oldest 7h ago]
//	departed:
//	@ops [left, last seen 22m ago]
//	channels:
//	#arch [sub, 1 unread, head #2] - Schema and API contract decisions
//	dm: 0 unread
//	note: 1 stored message in #arch could not be decoded (skipped)
func formatDirectory(
	now time.Time,
	caller string,
	present, departed []handleState,
	backlogs map[string]mentionBacklog,
	undecoded map[string]int,
	snap map[string]string,
	subs []string,
) string {
	var b strings.Builder

	b.WriteString("me: ")
	writeHandle(&b, caller, snap)
	b.WriteByte('\n')

	var channels []string
	for k := range snap {
		if strings.HasPrefix(k, prefixChannel) {
			channels = append(channels, strings.TrimPrefix(k, prefixChannel))
		}
	}
	slices.Sort(channels)

	// The caller is registered by the call itself, so this list is never
	// empty.
	b.WriteString("present (registered):\n")
	for _, member := range present {
		writeHandle(&b, member.handle, snap)
		var notes []string
		if backlog := backlogs[member.handle]; backlog.count > 0 {
			notes = append(notes, formatBacklog(now, backlog))
		}
		switch member.wakeProblem {
		case signalledNotReading:
			notes = append(notes, notifiedUnreadText)
		case noWakeRoute:
			notes = append(notes, cannotWakeText)
		}
		if len(notes) > 0 {
			fmt.Fprintf(&b, " [%s]", strings.Join(notes, "; "))
		}
		b.WriteByte('\n')
	}

	dormant := slices.DeleteFunc(slices.Clone(departed), func(member handleState) bool { return !member.dormant() })
	left := slices.DeleteFunc(slices.Clone(departed), handleState.dormant)
	if len(dormant) > 0 {
		b.WriteString("not reachable (still subscribed):\n")
	}
	for _, member := range dormant {
		writeHandle(&b, member.handle, snap)
		fmt.Fprintf(&b, " [last seen %s ago", formatAge(now.Sub(member.lastSeen)))
		if backlog := backlogs[member.handle]; backlog.count > 0 {
			b.WriteString(", ")
			b.WriteString(formatBacklog(now, backlog))
		}
		b.WriteString("]\n")
	}
	if len(left) > 0 {
		b.WriteString("departed:\n")
	}
	for _, member := range left {
		fmt.Fprintf(&b, "@%s [%s, last seen %s ago", member.handle, member.gone, formatAge(now.Sub(member.lastSeen)))
		if backlog := backlogs[member.handle]; backlog.count > 0 {
			b.WriteString(", ")
			b.WriteString(formatBacklog(now, backlog))
		}
		b.WriteString("]\n")
	}

	b.WriteString("channels:\n")
	if len(channels) == 0 {
		b.WriteString("(none)\n")
	} else {
		for _, ch := range channels {
			topic := snap[channelMapKey(ch)]
			headSeq := parseSeq(snap[headMapKey(ch)])
			b.WriteString(ch)
			if slices.Contains(subs, ch) {
				curSeq := parseSeq(snap[cursorMapKey(caller, ch)])
				unread := max(0, headSeq-curSeq)
				fmt.Fprintf(&b, " [sub, %d unread, head #%d]", unread, headSeq)
			} else {
				fmt.Fprintf(&b, " [unsub, head #%d]", headSeq)
			}
			if topic != "" {
				b.WriteString(" - ")
				b.WriteString(topic)
			}
			b.WriteByte('\n')
		}
	}

	dmTarget := "@" + caller
	dmHeadSeq := parseSeq(snap[headMapKey(dmTarget)])
	dmCurSeq := parseSeq(snap[cursorMapKey(caller, dmTarget)])
	dmUnread := max(0, dmHeadSeq-dmCurSeq)
	if dmHeadSeq > 0 {
		fmt.Fprintf(&b, "dm: %d unread (head #%d)", dmUnread, dmHeadSeq)
	} else {
		fmt.Fprintf(&b, "dm: %d unread", dmUnread)
	}
	for _, ch := range slices.Sorted(maps.Keys(undecoded)) {
		b.WriteByte('\n')
		b.WriteString(formatUndecodedNote(ch, undecoded[ch]))
	}
	return b.String()
}

// formatUndecodedNote renders the line that tells an agent that count stored
// entries of channel could not be decoded and were passed over, as in
// "note: 1 stored message in #arch could not be decoded (skipped)". who ends
// with it and join shows it after the channel's tail. Nobody can act on it,
// so it is not a "!" line.
func formatUndecodedNote(channel string, count int) string {
	noun := "messages"
	if count == 1 {
		noun = "message"
	}
	return fmt.Sprintf("note: %d stored %s in %s could not be decoded (skipped)", count, noun, channel)
}

// formatChannelMembers renders the compact "members: @a (Role), @b (Role)"
// line for a joined channel from the in-memory replicated map snapshot and
// per-agent subscription sets.
func formatChannelMembers(
	channel string,
	snap map[string]string,
	subsByAgent map[string][]string,
) string {
	var members []string
	for agent, subs := range subsByAgent {
		if slices.Contains(subs, channel) {
			members = append(members, agent)
		}
	}
	slices.Sort(members)

	var b strings.Builder
	b.WriteString("members: ")
	if len(members) == 0 {
		b.WriteString("(none)")
		return b.String()
	}
	for i, handle := range members {
		if i > 0 {
			b.WriteString(", ")
		}
		writeHandle(&b, handle, snap)
	}
	return b.String()
}

// formatMessageLine renders a single channel or direct message into its compact
// wire representation:
//   - Channel message: "#arch#14 @db: migration 004 applied"
//   - Human message:   "#arch#15 @raphael (human): please review the UI"
//   - Channel reply:   "#arch#16↩#15 @api: regenerating models"
//   - Direct message:  "@lead->me#3: check the auth test"
//   - Direct reply:    "@lead->me#3↩#2: sounds good"
//   - In a channel:    "@lead->me#4 (#arch): the auth test passes"
//   - Unreachable:     "#arch#17 ! api became unreachable"
//   - Leave:           "#arch#18 ! db left #arch"
//
// The last two are departure lines, which Chorus appends itself. "!" in place
// of "@sender:" marks them as a notice from Chorus rather than something the
// member said. Each records an event in the channel's history; who and the
// send result report a member's current state. An unreachable line is worded
// from its handle, so a line stored by an older server, whose text says "api
// expired", reads the same way. channel is the channel a direct message
// still belongs to (see currentChannels), or "" for none.
func formatMessageLine(target, reader, channel string, msg messageEvent) string {
	var b strings.Builder
	if msg.Gone != "" {
		if msg.Gone == goneExpired {
			fmt.Fprintf(&b, "%s#%d ! %s", target, msg.Seq, formatDepartureText(msg.Sender, msg.Gone, target))
			return b.String()
		}
		fmt.Fprintf(&b, "%s#%d ! %s", target, msg.Seq, msg.Text)
		return b.String()
	}
	// Chorus writes the line that ends a departure request; its sender only
	// names the agent the request was for.
	if msg.Departure != nil && msg.Departure.State == departureDropped {
		fmt.Fprintf(&b, "%s#%d ! %s", target, msg.Seq, msg.Text)
		return b.String()
	}
	if strings.HasPrefix(target, "#") {
		b.WriteString(target)
		b.WriteByte('#')
		b.WriteString(strconv.Itoa(msg.Seq))
		if msg.ReplyTo > 0 {
			b.WriteString("↩#")
			b.WriteString(strconv.Itoa(msg.ReplyTo))
		}
		b.WriteString(" @")
		b.WriteString(msg.Sender)
		if msg.Human {
			b.WriteString(" (human)")
		}
		b.WriteString(": ")
		writeReplyBody(&b, target, reader, msg)
		return b.String()
	}
	b.WriteByte('@')
	b.WriteString(msg.Sender)
	if msg.Human {
		b.WriteString(" (human)")
	}
	b.WriteString("->me#")
	b.WriteString(strconv.Itoa(msg.Seq))
	if msg.ReplyTo > 0 {
		b.WriteString("↩#")
		b.WriteString(strconv.Itoa(msg.ReplyTo))
	}
	if channel != "" {
		b.WriteString(" (")
		b.WriteString(channel)
		b.WriteByte(')')
	}
	b.WriteString(": ")
	writeReplyBody(&b, target, reader, msg)
	return b.String()
}

// writeReplyBody quotes the verified original only for its exact author. The
// escaped quote cannot add delivery lines, trigger mentions or join the answer.
func writeReplyBody(b *strings.Builder, target, reader string, msg messageEvent) {
	if reply := msg.Reply; reply.complete() && reply.Sender == reader {
		source := target
		if strings.HasPrefix(target, "@") {
			source = "@" + msg.Sender
		}
		fmt.Fprintf(b, "Original message %s#%d from @%s (quoted): %s\n  Answer: ",
			source, reply.Seq, reply.Sender, strconv.Quote(reply.Text))
	}
	b.WriteString(msg.Text)
}

// complete reports whether a stored reply contains its verified original.
func (r *messageReply) complete() bool {
	return r != nil && r.Seq > 0 && r.Sender != "" && r.Text != "" &&
		r.Position.Generation != "" && r.Position.Anchor != ""
}

// formatDepartureText returns the plain sentence stored as the text of a
// departure line: "api became unreachable" when handle stopped being
// reachable while staying subscribed, or "db left #arch" when handle left
// channel. The
// handle carries no "@" so the line never counts as a mention of the member
// it is about.
func formatDepartureText(handle, gone, channel string) string {
	if gone == goneLeft {
		return handle + " left " + channel
	}
	return handle + " became unreachable"
}

// formatSendOutput formats the acknowledgement for a sent message, followed by
// one line per addressed handle the message will not wake and by any unread
// messages drained during the same call:
//
//	sent #arch#14
//	! not reachable: @api (last seen 12m ago; saved for its next read)
//	! not present: @ops (left, last seen 2h ago)
//	! unknown handle: @alice (no record in this swarm)
//	--- unread ---
//	#arch#13 @qa: tests pass
//
// A direct message that belongs to a channel names it: "sent @api#4 (#arch)".
func formatSendOutput(target string, seq int, channel *channelAssociation, absent, unread []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "sent %s#%d", target, seq)
	if channel != nil {
		fmt.Fprintf(&b, " (%s)", channel.Name)
	}
	for _, line := range absent {
		b.WriteByte('\n')
		b.WriteString(line)
	}
	if len(unread) > 0 {
		b.WriteString("\n--- unread ---\n")
		b.WriteString(strings.Join(unread, "\n"))
	}
	return b.String()
}

// formatNotPresentLine tells a sender that handle, which its message
// addresses, is no longer registered in the swarm: it left, and age is the
// time since its leave. saved reports whether the handle kept a read
// position on the target, so the message is delivered if it returns.
func formatNotPresentLine(handle string, age time.Duration, saved bool) string {
	line := fmt.Sprintf("! not present: @%s (%s, last seen %s ago", handle, goneLeft, formatAge(age))
	if saved {
		line += "; saved for return"
	}
	return line + ")"
}

// formatNotReachableLine tells a sender that handle, which its message
// addresses, is a dormant agent: still registered, but not reachable since
// its last call age ago. saved reports whether handle reads the target, so
// its next read delivers the message: its own inbox, or a channel it is
// subscribed to.
func formatNotReachableLine(handle string, age time.Duration, saved bool) string {
	line := fmt.Sprintf("! not reachable: @%s (last seen %s ago", handle, formatAge(age))
	if saved {
		line += "; saved for its next read"
	}
	return line + ")"
}

// readingUnavailableLine reports a read failure without discarding a completed
// send or join. If the registration changed, only the current session can read.
func readingUnavailableLine(ctx context.Context, err error) string {
	if !errors.Is(err, errInvalidCallerState) && !errors.Is(err, context.Canceled) {
		recordReadFailure(ctx, err)
	}
	if errors.Is(err, errReadRegistrationChanged) {
		return "! reading unavailable. Read from the session currently registered for this handle."
	}
	return "! reading unavailable. Call read to retry."
}

// formatNotInChannelLine tells a sender that handle is present in the swarm
// but not subscribed to channel, so it never receives the channel's messages.
func formatNotInChannelLine(handle, channel string) string {
	return fmt.Sprintf("! not in %s: @%s (present in swarm, not subscribed)", channel, handle)
}

// formatSignalledNotReadingLine tells a sender that chorus watch signalled
// new messages to handle over two minutes ago and handle still has not read
// them. The message is saved and handle reads it on its next Chorus call.
func formatSignalledNotReadingLine(handle string) string {
	return fmt.Sprintf("! %s: @%s (saved for its next read)", notifiedUnreadText, handle)
}

// formatUnreachableLine tells a sender that handle has no active watch.
// The message is saved, and handle sees it on its next read.
func formatUnreachableLine(handle string) string {
	return fmt.Sprintf("! %s: @%s (saved for its next read)", cannotWakeText, handle)
}

// formatUnknownHandleLine tells a sender that the swarm holds no record of
// handle: a typo, a person's name, a handle that has not joined yet, or one
// that departed so long ago that the swarm forgot it.
func formatUnknownHandleLine(handle string) string {
	return fmt.Sprintf("! unknown handle: @%s (no record in this swarm)", handle)
}

// formatBacklog renders how many messages addressed to a member it has not
// read and how long ago the oldest was sent: "1 unread mention, 14m ago" or
// "3 unread mentions, oldest 2h ago".
func formatBacklog(now time.Time, backlog mentionBacklog) string {
	age := formatAge(now.Sub(time.UnixMilli(backlog.oldestMs)))
	if backlog.count == 1 {
		return fmt.Sprintf("1 unread mention, %s ago", age)
	}
	return fmt.Sprintf("%d unread mentions, oldest %s ago", backlog.count, age)
}

// formatAge renders an elapsed time in the single compact unit the dashboard
// uses: "42s" below a minute, "12m" below an hour, "8h" below a day, then "3d".
func formatAge(d time.Duration) string {
	switch d = max(d, 0); {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	}
}

// formatJoinHeader renders the first line of a channel's join summary:
// "joined #arch (head #18)", or "joined #arch (head #18, 8 unread)" when the
// agent kept a read position that is behind the head.
func formatJoinHeader(channel string, headSeq, unread int) string {
	if unread > 0 {
		return fmt.Sprintf("joined %s (head #%d, %d unread)", channel, headSeq, unread)
	}
	return fmt.Sprintf("joined %s (head #%d)", channel, headSeq)
}

// textResult wraps a plain-text wire string in the generated Goa TextResult
// union structure expected by ToolContent("content").
func textResult(text string) *genchorus.TextResult {
	return &genchorus.TextResult{
		Content: []*genchorus.TextBlock{
			{
				Content: genchorus.NewContentText(&genchorus.ContentBranchText{
					Text: text,
				}),
			},
		},
	}
}

// encodeAgentRecord serializes an agentRecord to JSON for storage in rmap.
func encodeAgentRecord(rec agentRecord) (string, error) {
	b, err := json.Marshal(rec)
	if err != nil {
		return "", fmt.Errorf("encode agent record: %w", err)
	}
	return string(b), nil
}

// writeHandle writes one participant as agents see it in directory and member
// lines, from the declarations in snap: "@api (API Engineer)" for an agent,
// and "human @raphael (Reviewer)" for a person. The kind comes only from the
// declared model and is written outside the parentheses, so no role text can
// make an agent read as a person.
func writeHandle(b *strings.Builder, handle string, snap map[string]string) {
	if snap[modelMapKey(handle)] == humanModel {
		b.WriteString("human ")
	}
	b.WriteByte('@')
	b.WriteString(handle)
	if role := snap[roleMapKey(handle)]; role != "" {
		b.WriteString(" (")
		b.WriteString(role)
		b.WriteString(")")
	}
}

// encodeLeaveRecord serializes a leaveRecord to JSON for storage in rmap.
func encodeLeaveRecord(rec leaveRecord) (string, error) {
	b, err := json.Marshal(rec)
	if err != nil {
		return "", fmt.Errorf("encode leave record: %w", err)
	}
	return string(b), nil
}

// parseLeaveRecord decodes a leaveRecord from its rmap JSON string. Only
// Chorus writes these records, so an undecodable value does not occur; it
// reads as a leave at time zero.
func parseLeaveRecord(raw string) leaveRecord {
	var rec leaveRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return leaveRecord{}
	}
	return rec
}

// parseAgentRecord decodes an agentRecord from its rmap JSON string.
func parseAgentRecord(raw string) (agentRecord, bool) {
	if raw == "" {
		return agentRecord{}, false
	}
	var rec agentRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return agentRecord{}, false
	}
	return rec, true
}

// parseLiveAgentRecord decodes raw as an agentRecord and reports whether the
// handle is reachable: its record is not marked gone, and it is watching or
// has been active within onlineWindow of now.
func parseLiveAgentRecord(
	now time.Time, onlineWindow time.Duration, raw string, watching bool,
) (agentRecord, bool) {
	rec, valid := parseAgentRecord(raw)
	if !valid || rec.Gone != "" {
		return agentRecord{}, false
	}
	if !watching && rec.LastSeenUnix > 0 && now.Sub(time.Unix(rec.LastSeenUnix, 0)) > onlineWindow {
		return agentRecord{}, false
	}
	return rec, true
}

// parseRegisteredRecord decodes raw, the record of a handle whose declared
// model is model, and reports whether the handle is still registered. An
// agent stays registered until it leaves its last channel or the swarm
// forgets it: being unreachable makes it dormant, not gone, so a timer never
// decides that an agent left. A person or a local service is registered
// only while it is reachable, since it is registered only while it posts.
// elsewhere reports that the handle's binding does not name this swarm: it
// names another one, or none. Every registration binds its handle first, so
// such a record was left behind, for example by a server older than dormancy
// that moved the handle to another swarm after it expired here. The binding
// is authoritative: such a record is not registered here, whatever this
// server's clock says about its last call.
func parseRegisteredRecord(
	now time.Time, onlineWindow time.Duration, raw, model string, watching, elsewhere bool,
) (agentRecord, bool) {
	if elsewhere {
		return agentRecord{}, false
	}
	if isHTTPParticipant(model) {
		return parseLiveAgentRecord(now, onlineWindow, raw, watching)
	}
	rec, valid := parseAgentRecord(raw)
	if !valid || rec.ended() {
		return agentRecord{}, false
	}
	return rec, true
}

// ended reports a record whose registration is over: the handle left its last
// channel, or the swarm is forgetting it.
func (r agentRecord) ended() bool {
	return r.Gone == goneLeft || r.Forgetting
}

// parseSeq parses a positive integer sequence number. An empty or
// uninitialized position is zero.
func parseSeq(raw string) int {
	if raw == "" {
		return 0
	}
	seq, err := strconv.Atoi(raw)
	if err != nil || seq <= 0 {
		return 0
	}
	return seq
}

// extractMentionedHandles returns the deduplicated, lowercase agent handles
// (and "all") referenced as "@<handle>" tokens in text. Tokens preceded or
// followed by handle characters (such as "user@api.com") are ignored.
func extractMentionedHandles(text string) []string {
	var handles []string
	for i := 0; i < len(text); i++ {
		if text[i] != '@' {
			continue
		}
		if i > 0 && isHandleChar(text[i-1]) {
			continue
		}
		start := i + 1
		if start >= len(text) || !isAlnumByte(text[start]) {
			continue
		}
		end := start + 1
		for end < len(text) && isHandleChar(text[end]) {
			end++
		}
		if end-start <= 32 {
			h := strings.ToLower(text[start:end])
			if !slices.Contains(handles, h) {
				handles = append(handles, h)
			}
		}
		i = end - 1
	}
	return handles
}

// declaredLead returns the handle a pinned message's text declares as its
// channel's lead, and whether it declares one. The text declares a lead only
// when it starts with "Lead: @" and a valid handle that ends the text or is
// followed by a byte that cannot continue a handle, as in "Lead: @api | Goal:
// ...". Anything else declares none: a declaration later in the text, one in
// Markdown emphasis, a lowercase "lead:", a name longer than a handle, or "all"
// in any letter case, which mentions every member rather than one agent. The
// handle keeps the text's exact spelling. Handles that differ only in letter
// case are distinct agents, although a mention of either spelling addresses all
// of them, so a caller uses the lead only when exactly one subscribed agent's
// handle matches it without regard to case and is spelled exactly as declared.
// This is the only reader of the declaration. A declaration only names a
// handle: it never shows that the agent is present or accepted the role, and
// never establishes who the agent is.
func declaredLead(text string) (string, bool) {
	rest, ok := strings.CutPrefix(text, "Lead: @")
	if !ok || rest == "" || !isAlnumByte(rest[0]) {
		return "", false
	}
	end := 1
	for end < len(rest) && isHandleChar(rest[end]) {
		end++
	}
	if end > 32 || strings.EqualFold(rest[:end], "all") {
		return "", false
	}
	return rest[:end], true
}

// isAlnumByte reports whether b is an ASCII letter or digit ([a-zA-Z0-9]).
func isAlnumByte(b byte) bool {
	return (b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9')
}

// isHandleChar reports whether b is a valid agent handle byte ([a-zA-Z0-9_-]).
func isHandleChar(b byte) bool {
	return isAlnumByte(b) || b == '_' || b == '-'
}

// formatReadOutput renders a slice of unread message lines, or "none" when empty.
func formatReadOutput(lines []string) string {
	if len(lines) == 0 {
		return "none"
	}
	return strings.Join(lines, "\n")
}

// formatHandleList renders a sorted slice of agent handles as "@a, @b".
func formatHandleList(handles []string) string {
	slices.Sort(handles)
	prefixed := make([]string, len(handles))
	for i, h := range handles {
		prefixed[i] = "@" + h
	}
	return strings.Join(prefixed, ", ")
}

// formatAnnouncedLine renders one chorus watch signal line for target: how
// many messages this watch is announcing and, when only some of them address
// it, how many mention it. Signalling only announces; the agent reads the
// messages with its next read call.
func formatAnnouncedLine(target string, count, mentions int) string {
	if mentions > 0 && mentions < count {
		return fmt.Sprintf("%s: %d new, %d mentions you. Call read.", target, count, mentions)
	}
	return fmt.Sprintf("%s: %d new. Call read.", target, count)
}

// formatJoinOutput shows the channel context and delivers unread messages
// once. The separate pinned manifest always remains in the channel context.
func formatJoinOutput(channels string, backlog unreadBatch) string {
	var out []string
	if channels != "" {
		delivered := make(map[string]bool, len(backlog.lines))
		for _, line := range backlog.lines {
			delivered[line] = true
		}
		for _, line := range strings.Split(channels, "\n") {
			if !delivered[line] {
				out = append(out, line)
			}
		}
	}
	if len(backlog.lines) > 0 {
		out = append(out, "--- unread ---")
		out = append(out, backlog.lines...)
	}
	if backlog.more {
		out = append(out, "Call read for more unread messages.")
	}
	return strings.Join(out, "\n")
}

// withWatchHint appends the supplied reminder when the caller has a watch.
// If the lease is absent it gives the start command, including the idle
// command for an opted-in local thread. A failed lease check leaves the
// result intact and adds a warning before any reminder.
func (s *swarmHandle) withWatchHint(
	ctx context.Context, agent, output, reminder string,
) *genchorus.TextResult {
	leases, err := s.watchLeases(ctx, []string{agent})
	if err != nil {
		warning := watchStatusUnavailable(ctx, err)
		if !strings.Contains(output, warning) {
			output += "\n" + warning
		}
		if reminder != "" {
			reminder = "Check for an existing watch. " + reminder
		}
	} else if leases[agent] == 0 {
		if thread := requestCodexThread(ctx); thread != "" {
			raw, _ := s.state.Get(agentMapKey(agent))
			record, valid := parseAgentRecord(raw)
			if valid && !record.ended() && record.Origin != nil &&
				record.Origin.NativeWake && record.Origin.ThreadID == thread {
				return textResult(output + "\n! watch: " + watchhint.CodexIdle(agent))
			}
		}
		reminder = watchhint.Instruction("chorus watch " + agent)
	}
	if reminder != "" {
		output += "\n! watch: " + reminder
	}
	return textResult(output)
}

// watchStatusUnavailable reports an observation failure without discarding a
// successful publication or the messages whose read positions just advanced.
func watchStatusUnavailable(ctx context.Context, err error) string {
	span := trace.SpanFromContext(ctx)
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	return "! watch status unavailable"
}

// deduplicateStrings returns a new slice preserving the order of first appearance
// with duplicate strings removed.
func deduplicateStrings(items []string) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		if !slices.Contains(out, item) {
			out = append(out, item)
		}
	}
	return out
}

// hasChannelSubscribers reports whether any agent in subsByAgent is subscribed
// to channel.
func hasChannelSubscribers(channel string, subsByAgent map[string][]string) bool {
	for _, subs := range subsByAgent {
		if slices.Contains(subs, channel) {
			return true
		}
	}
	return false
}

// agentMapKey returns the rmap key storing presence metadata for agent.
func agentMapKey(agent string) string {
	return prefixAgent + agent
}

// roleMapKey returns the rmap key storing the role agent declared.
func roleMapKey(agent string) string {
	return prefixRole + agent
}

// modelMapKey returns the rmap key storing the model agent declared.
func modelMapKey(agent string) string {
	return prefixModel + agent
}

// channelMapKey returns the rmap key storing the topic for channel ("#name").
func channelMapKey(channel string) string {
	return prefixChannel + channel
}

// pinMapKey returns the rmap key storing the active pinned messageEvent JSON
// for channel ("#name").
func pinMapKey(channel string) string {
	return prefixPin + channel
}

// subMapKey returns the rmap key storing the JSON array of subscribed channels
// for agent.
func subMapKey(agent string) string {
	return prefixSub + agent
}

// seqMapKey returns the rmap key storing the monotonic sequence counter for
// target ("#channel" or "@agent").
func seqMapKey(target string) string {
	return prefixSeq + target
}

// headMapKey returns the rmap key storing the latest sequence number published
// to target ("#channel" or "@agent").
func headMapKey(target string) string {
	return prefixHead + target
}

// mentionMapKey returns the rmap key storing the latest sequence number in
// channel where handleLower (lowercase agent handle or "all") was @mentioned
// or replied to.
func mentionMapKey(handleLower, channel string) string {
	return prefixMention + handleLower + ":" + channel
}

// leavingMapKey returns the rmap key that records that agent is leaving
// channel; its value is a leaveRecord. leave writes it before it removes the
// subscription and deletes it as its very last step, so a leave that stops
// partway is visible to the member's retry and to the periodic check: with the
// subscription still there the leave never took effect, with the subscription
// gone the rest of the leave is still owed.
func leavingMapKey(agent, channel string) string {
	return prefixLeaving + agent + ":" + channel
}

// cursorMapKey returns the rmap key storing agent's read watermark on target
// ("#channel" or "@agent").
func cursorMapKey(agent, target string) string {
	return prefixCursor + agent + ":" + target
}

// announcedMapKey identifies the latest confirmed signal or join position.
// The signal time and read position are stored together with its sequence.
func announcedMapKey(agent, target string) string {
	return prefixAnnounced + agent + ":" + target
}

// streamName returns the Pulse stream name for target ("#channel" or "@agent")
// within swarm.
func streamName(swarm, target string) string {
	if strings.HasPrefix(target, "#") {
		return fmt.Sprintf("chorus:%s:chan:%s", swarm, strings.TrimPrefix(target, "#"))
	}
	return fmt.Sprintf("chorus:%s:dm:%s", swarm, strings.TrimPrefix(target, "@"))
}

// semaphoreName returns the Pulse semaphore name serializing publications to
// target ("#channel" or "@agent") within swarm.
func semaphoreName(swarm, target string) string {
	return fmt.Sprintf("chorus:%s:pub:%s", swarm, target)
}

// decodeStoredEntry decodes ev, one retained entry of the stream of target
// ("#channel" or "@agent"). Chorus stores nothing but messages there, so an
// entry that does not decode is damaged data. One damaged entry must not stop
// a swarm: every reader of a stream decodes its entries here and passes over
// such an entry (ok is false and msg is empty), and the span of ctx records
// the entry with the cause. The call that passes over it succeeds, so the
// span keeps the evidence without an error status. A read, a count or a wake
// decided without the entry can miss that one message.
func decodeStoredEntry(
	ctx context.Context, ev streaming.SnapshotEvent, target string,
) (msg messageEvent, ok bool) {
	if err := json.Unmarshal(ev.Payload(), &msg); err != nil {
		trace.SpanFromContext(ctx).RecordError(
			fmt.Errorf("decode message event %s in %s: %w", ev.ID(), target, err),
		)
		// A failed decode can leave some fields filled; none is used.
		return messageEvent{}, false
	}
	return msg, true
}

// storedMessages decodes events, the retained entries of the stream of target
// ("#channel" or "@agent"), oldest first, with the time each was stored, and
// counts in undecoded the entries that were passed over (see
// decodeStoredEntry); who and the dashboard say how many. A send stores its
// message before it advances the target's head, so the result can end with a
// message that is not published yet.
func storedMessages(
	ctx context.Context, events []streaming.SnapshotEvent, target string,
) (msgs []storedMessage, undecoded int, err error) {
	msgs = make([]storedMessage, 0, len(events))
	for _, ev := range events {
		msg, ok := decodeStoredEntry(ctx, ev, target)
		if !ok {
			undecoded++
			continue
		}
		// An entry without a sequence number can never be read or listed.
		if msg.Seq <= 0 {
			continue
		}
		sent, err := sentAtMs(ev.ID())
		if err != nil {
			return nil, 0, err
		}
		msgs = append(msgs, storedMessage{
			messageEvent: msg, entryID: ev.ID(), generation: ev.StreamGeneration(), sentAtMs: sent,
		})
	}
	return msgs, undecoded, nil
}

// channelMessages decodes the retained messages of channel, oldest first, and
// counts the entries that do not decode, like storedMessages. It completes
// the replies among the messages that were stored
// without ReplyToSender, which a server older than that field wrote. It looks
// the answered message up among the retained messages and, for a pinned
// message that was trimmed, in rawPin, the channel's stored pin, as
// publication does now. A reply to a departure line, or to a message that is
// neither retained nor pinned, stays addressed to nobody. So does a reply that
// names a number no message had yet when it was sent: the message stored
// later under that number is not what the reply answered. This lookup can be
// deleted once no channel can still hold a reply from such a server.
func channelMessages(
	ctx context.Context, events []streaming.SnapshotEvent, channel, rawPin string,
) (msgs []storedMessage, undecoded int, err error) {
	msgs, undecoded, err = storedMessages(ctx, events, channel)
	if err != nil {
		return nil, 0, err
	}
	incomplete := func(m storedMessage) bool {
		return m.ReplyTo > 0 && m.ReplyTo < m.Seq && m.ReplyToSender == ""
	}
	if !slices.ContainsFunc(msgs, incomplete) {
		return msgs, undecoded, nil
	}
	senders := make(map[int]string, len(msgs))
	if rawPin != "" {
		var pin messageEvent
		// An unreadable pin names no author, as for join and the dashboard.
		if err := json.Unmarshal([]byte(rawPin), &pin); err == nil {
			senders[pin.Seq] = pin.Sender
		}
	}
	for i := range msgs {
		if incomplete(msgs[i]) {
			msgs[i].ReplyToSender = senders[msgs[i].ReplyTo]
		}
		if !msgs[i].writtenByChorus() {
			senders[msgs[i].Seq] = msgs[i].Sender
		}
	}
	return msgs, undecoded, nil
}

// deltaMessages returns the messages after afterSeq through the published
// head that a read would deliver to agent, skipping the agent's own messages
// while advancing over them, at most maxMessages of them. The second result
// is the last delivered sequence number, or zero when it does not move.
// Departure lines about the agent share the service's account of its absence
// and are included in the delivery. The last result reports another
// deliverable message beyond the limit.
// A fresh watch scans previously announced positions for addressed work
// through addressedThrough, skipping passive posts in that interval.
//
// An entry that cannot be decoded is passed over (see decodeStoredEntry).
// Read positions are message numbers and such an entry yields none, so the
// same messages are delivered as without it, and the position only ever
// moves to the number of a message that was decoded here. headSeq is not
// such a number: it was read before events and can belong to a channel that
// was removed and created again since. A channel whose newest entries cannot
// be decoded can therefore count as unread until a later message is read.
func deltaMessages(
	ctx context.Context,
	agent, target string,
	afterSeq, headSeq, addressedThrough, maxMessages int,
	events []streaming.SnapshotEvent,
) ([]messageEvent, int, bool) {
	var msgs []messageEvent
	var lastSeq int
	for _, ev := range events {
		msg, ok := decodeStoredEntry(ctx, ev, target)
		if !ok || msg.Seq <= afterSeq {
			continue
		}
		if msg.Seq > headSeq {
			break
		}
		if msg.sentBy(agent) || msg.Seq <= addressedThrough && !messageAddresses(msg, target, agent) {
			lastSeq = msg.Seq
			continue
		}
		if len(msgs) >= maxMessages {
			return msgs, lastSeq, true
		}
		msgs = append(msgs, msg)
		lastSeq = msg.Seq
	}
	return msgs, lastSeq, false
}

// countAddressed returns how many of msgs address handle: every direct
// message addresses its recipient, and a channel message addresses the
// handles it mentions or the sender of the message it replies to.
func countAddressed(msgs []messageEvent, target, handle string) int {
	count := 0
	for _, msg := range msgs {
		if messageAddresses(msg, target, handle) {
			count++
		}
	}
	return count
}

// messageAddresses reports whether this message explicitly reaches handle.
func messageAddresses(msg messageEvent, target, handle string) bool {
	return strings.HasPrefix(target, "@") || addressed(extractMentionedHandles(msg.Text), msg.ReplyToSender, handle)
}

// formatTailLines decodes the active pinned manifest line (if any) and up to
// tail most recent formatted messages from events (deduplicating the pinned
// message when it falls within the tail window) along with the current head
// sequence number of the stream. Entries that cannot be decoded are passed
// over (see decodeStoredEntry) and counted in undecoded, so that one of them
// does not keep an agent from joining the channel.
func formatTailLines(
	ctx context.Context,
	target, agent string,
	tail int,
	rawHead string,
	rawPin string,
	events []streaming.SnapshotEvent,
) (lines []string, headSeq, undecoded int) {
	headSeq = parseSeq(rawHead)

	var pinMsg messageEvent
	hasPin := false
	if rawPin != "" {
		if err := json.Unmarshal([]byte(rawPin), &pinMsg); err == nil && pinMsg.Seq > 0 {
			hasPin = true
			if pinMsg.Seq > headSeq {
				headSeq = pinMsg.Seq
			}
		}
	}

	decoded := make([]messageEvent, 0, len(events))
	for _, ev := range events {
		msg, ok := decodeStoredEntry(ctx, ev, target)
		if !ok {
			undecoded++
			continue
		}
		decoded = append(decoded, msg)
		headSeq = max(headSeq, msg.Seq)
	}

	if hasPin {
		lines = append(lines, "pin "+formatMessageLine(target, agent, "", pinMsg))
	}
	if tail <= 0 || len(decoded) == 0 {
		return lines, headSeq, undecoded
	}
	if len(decoded) > tail {
		decoded = decoded[len(decoded)-tail:]
	}
	for _, msg := range decoded {
		if hasPin && msg.Seq == pinMsg.Seq {
			continue
		}
		lines = append(lines, formatMessageLine(target, agent, "", msg))
	}
	return lines, headSeq, undecoded
}

// sentBy reports whether handle wrote the message. Handles are compared
// without regard to letter case, as they are for mentions. A line Chorus
// writes about its Sender was sent by nobody.
func (m messageEvent) sentBy(handle string) bool {
	return !m.writtenByChorus() && strings.EqualFold(m.Sender, handle)
}

// writtenByChorus reports a line Chorus writes about its Sender rather than a
// message a participant sent: a departure line, or the line that ends a
// departure request because the handle got a new registration or was
// forgotten. Nobody reads such a line as their own, and a reply to it
// addresses nobody.
func (m messageEvent) writtenByChorus() bool {
	return m.Gone != "" || m.Departure != nil && m.Departure.State == departureDropped
}

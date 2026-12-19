// This file owns departure requests: a person asks one agent, from the
// dashboard, to finish its work in one channel and leave it. Chorus saves the
// request for the agent's current registration, asks the agent in the channel,
// records the agent's handoff report, and lets the agent's leave of that
// channel complete only when the report and, for the channel's lead, a
// successor are in place. A request ends when the agent leaves, a person
// withdraws it, or the handle gets a new registration or is forgotten.
package chorus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	genview "github.com/goadesign/chorus/gen/view"
)

type (
	// departureRecord is the value stored under departureMapKey while a
	// person's request that one registration of an agent leave one channel is
	// pending. Every write happens under the agent's registration lease: the
	// request, its withdrawal, the agent's handoff report, the agent's leave,
	// and a new registration or a forget of the handle.
	departureRecord struct {
		// ID identifies the request. Withdrawal and the completing departure
		// line name it, so they can never affect a later request.
		ID string `json:"id"`
		// RegistrationID is the agent's registration the request is for. A
		// session that registers the handle later is never asked.
		RegistrationID string `json:"registration_id"`
		// By is the handle of the person who asked.
		By string `json:"by"`
		// RequestedUnix is when the person asked, in Unix seconds.
		RequestedUnix int64 `json:"ts"`
		// Seq is the channel line that asks the agent. The request is saved
		// only once that line is stored, and before it is published, so the
		// line that wakes the agent is always the one Seq names.
		Seq int `json:"seq"`
		// WasLead is set when the channel's pin identified the agent as its
		// lead at the time of the request. The agent then cannot leave until
		// another agent has re-pinned the board as the lead, even if the pin
		// changed in between.
		WasLead bool `json:"was_lead,omitempty"`
		// ReportSeq is the agent's reply to Seq that Chorus accepted as its
		// handoff report. It is kept here rather than looked up in the
		// stream, which may trim the reply.
		ReportSeq int `json:"report_seq,omitempty"`
	}

	// departureLine marks a channel line about a departure request. The line's
	// text is a plain sentence for display; this field says which request it
	// is about and what happened, so no reader parses the text.
	departureLine struct {
		// RequestID is the ID of the request.
		RequestID string `json:"request_id"`
		// Handle is the agent asked to leave.
		Handle string `json:"handle"`
		// State is one of departureRequested, departureWithdrawn,
		// departureDropped, or departureCompleted.
		State string `json:"state"`
	}

	// channelMembers is what a departure decision needs to know about one
	// channel's registered subscribers.
	channelMembers struct {
		// agents lists the registered agents subscribed to the channel.
		agents []string
		// all lists every registered subscriber: agents, people, and local
		// services.
		all []string
	}
)

const (
	// prefixDeparture prefixes pending departure requests, one per handle and
	// channel; see departureMapKey.
	prefixDeparture = "departure:"

	// The states a departure line records.
	departureRequested = "requested"
	departureWithdrawn = "withdrawn"
	departureDropped   = "dropped"
	departureCompleted = "completed"

	// What a pending request waits for before the agent's leave completes it
	// (see departureStep).
	waitingForReport  = "report"
	waitingForNewLead = "new_lead"
	waitingForLeave   = "leave"
)

var (
	// errDepartureAgentUnavailable refuses a request for a handle that is not
	// a registered agent subscribed to the channel under the registration the
	// dashboard showed.
	errDepartureAgentUnavailable = fmt.Errorf("%w: the agent is not in this channel under the registration shown", errInvalidCallerState)
	// errDepartureChannelChanged refuses a confirmation after the channel
	// was removed or replaced under the same name.
	errDepartureChannelChanged = fmt.Errorf("%w: the channel changed; reopen the current channel and ask again", errInvalidCallerState)
	// errDepartureRequestEnded refuses a withdrawal of a request that is no
	// longer pending.
	errDepartureRequestEnded = fmt.Errorf("%w: the departure request is no longer pending", errInvalidCallerState)
	// errDepartureNotReady refuses an agent's leave of a channel while the
	// pending request still needs the agent's report or a successor lead.
	errDepartureNotReady = fmt.Errorf("%w: a person asked you to leave this channel after handing off", errInvalidCallerState)
)

// RequestDeparture asks one agent to hand off its work in one channel and
// leave it, as the dashboard viewer. See requestDeparture.
func (v *viewService) RequestDeparture(
	ctx context.Context, p *genview.RequestDeparturePayload,
) (*genview.DepartureRequest, error) {
	ctx, span := startToolSpan(ctx, v.svc.tracer, "dashboard.request_departure", p.Swarm, p.Viewer)
	span.SetAttributes(attribute.String("chorus.channel", p.Channel), attribute.String("chorus.handle", p.Handle))
	res, err := v.requestDeparture(ctx, p)
	finishSpan(span, err)
	switch {
	case errors.Is(err, errInvalidViewer), errors.Is(err, errHandleInUse):
		return nil, genview.MakeInvalidViewer(err)
	case errors.Is(err, errDepartureAgentUnavailable):
		return nil, genview.MakeAgentUnavailable(err)
	case errors.Is(err, errDepartureChannelChanged):
		return nil, genview.MakeChannelChanged(err)
	default:
		return res, err
	}
}

// WithdrawDeparture withdraws one pending departure request by its ID, as the
// dashboard viewer. See withdrawDeparture.
func (v *viewService) WithdrawDeparture(ctx context.Context, p *genview.WithdrawDeparturePayload) error {
	ctx, span := startToolSpan(ctx, v.svc.tracer, "dashboard.withdraw_departure", p.Swarm, p.Viewer)
	span.SetAttributes(attribute.String("chorus.request", p.ID))
	err := v.withdrawDeparture(ctx, p.Swarm, p.Viewer, p.ID)
	finishSpan(span, err)
	switch {
	case errors.Is(err, errInvalidViewer), errors.Is(err, errHandleInUse):
		return genview.MakeInvalidViewer(err)
	case errors.Is(err, errDepartureRequestEnded):
		return genview.MakeRequestEnded(err)
	default:
		return err
	}
}

// requestDeparture registers the viewer as a person, as a dashboard post does,
// and saves and announces the request under the agent's registration lease.
// The viewer becomes a subscriber of the channel, so a channel whose last
// agent leaves stays with the person while their registration lasts.
func (v *viewService) requestDeparture(
	ctx context.Context, p *genview.RequestDeparturePayload,
) (*genview.DepartureRequest, error) {
	if strings.EqualFold(p.Viewer, "all") || strings.EqualFold(p.Viewer, p.Handle) {
		return nil, errInvalidViewer
	}
	// An unknown swarm has no agent to ask; registering the person would
	// create it.
	sw, err := v.openBoundSwarm(ctx, p.Swarm)
	if err != nil {
		return nil, err
	}
	if sw == nil {
		return nil, errDepartureAgentUnavailable
	}
	if sw, err = v.svc.registerParticipant(ctx, p.Viewer, p.Swarm, humanModel, nil, nil); err != nil {
		return nil, err
	}
	lifetime := ChannelLifetime{Name: p.Channel, Generation: p.Generation}
	return sw.requestDeparture(ctx, p.Viewer, p.Handle, p.RegistrationID, lifetime)
}

// withdrawDeparture registers the viewer as a person and, under the agent's
// registration lease, deletes the request with id and tells the channel, which
// wakes the agent so it stops. A request that already ended is refused with
// errDepartureRequestEnded and left as it is.
func (v *viewService) withdrawDeparture(ctx context.Context, swarm, viewer, id string) error {
	if strings.EqualFold(viewer, "all") {
		return errInvalidViewer
	}
	sw, err := v.openBoundSwarm(ctx, swarm)
	if err != nil {
		return err
	}
	if sw == nil {
		return errDepartureRequestEnded
	}
	if err := sw.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync swarm before withdrawing a departure request: %w", err)
	}
	key, found := sw.departureKeyByID(sw.state.Map(), id)
	if !found {
		return errDepartureRequestEnded
	}
	if sw, err = v.svc.registerParticipant(ctx, viewer, swarm, humanModel, nil, nil); err != nil {
		return err
	}
	return sw.withdrawDeparture(ctx, viewer, key, id)
}

// requestDeparture checks that the registration and channel lifetime shown in
// the confirmation are current, then saves and announces by's request.
// The caller registered by. Asking again for the same registration returns
// the pending request, finishing the publication of its line if an earlier
// attempt stopped before that. Everything the result reports comes from the
// channel's members read before the line is published, so once the agent is
// asked, nothing left can fail the request.
func (s *swarmHandle) requestDeparture(
	ctx context.Context, by, handle, registrationID string, lifetime ChannelLifetime,
) (*genview.DepartureRequest, error) {
	ctx, release, err := acquireHandleLease(ctx, s.rdb, handle)
	if err != nil {
		return nil, err
	}
	defer release()
	if err := s.state.Sync(ctx); err != nil {
		return nil, fmt.Errorf("sync swarm before a departure request: %w", err)
	}
	snap := s.state.Map()
	channel := lifetime.Name
	if !s.askable(snap, handle, channel, registrationID) {
		return nil, errDepartureAgentUnavailable
	}
	// This subscriber cannot leave while its registration lease is held,
	// so the channel cannot disappear between this check and the request.
	generation, err := s.currentChannelGeneration(ctx, channel)
	if err != nil {
		return nil, err
	}
	if generation != lifetime.Generation {
		return nil, errDepartureChannelChanged
	}
	members, err := s.channelMembers(ctx, snap, channel)
	if err != nil {
		return nil, err
	}
	key := departureMapKey(handle, channel)
	if rec, ok := parseDepartureRecord(snap[key]); ok && rec.RegistrationID == registrationID {
		if err := s.republishDepartureRequest(ctx, handle, channel, rec); err != nil {
			return nil, err
		}
		return viewDepartureRequest(snap, handle, channel, rec, members), nil
	}
	// A request saved for an earlier registration remains when ending it
	// failed as the new session registered. End it first, so its channel
	// says so before the new request replaces it.
	if err := s.endDepartures(ctx, handle, "another session registered "+handle); err != nil {
		return nil, err
	}
	// The agent is subscribed and its lease is held, so the channel exists
	// and cannot be removed while the person subscribes to it.
	if err := s.subscribePoster(ctx, by, channel); err != nil {
		return nil, err
	}
	rec := departureRecord{
		ID:             uuid.NewString(),
		RegistrationID: registrationID,
		By:             by,
		RequestedUnix:  s.clock().Unix(),
		WasLead:        identifiedLead(snap, channel, members) == handle,
	}
	if rec, err = s.announceDepartureRequest(ctx, key, handle, channel, rec); err != nil {
		return nil, err
	}
	return viewDepartureRequest(snap, handle, channel, rec, members), nil
}

// announceDepartureRequest stores the line that asks handle to leave channel,
// as the person who asked, saves rec with that line's number, and then
// publishes the line, waking handle. Saving between storing and publishing
// means no request exists without its line, and no published line asks for a
// request that was not saved: a line stored by an attempt that stopped before
// the save names a request nobody can act on, so it gives no instructions.
// The caller holds handle's registration lease, so the channel exists.
func (s *swarmHandle) announceDepartureRequest(
	ctx context.Context, key, handle, channel string, rec departureRecord,
) (departureRecord, error) {
	ctx, release, err := s.acquireTargetLease(ctx, channel)
	if err != nil {
		return departureRecord{}, err
	}
	defer release()
	event := messageEvent{
		Sender:    rec.By,
		Human:     true,
		Model:     humanModel,
		Text:      fmt.Sprintf("asked @%s to hand off its work and leave %s", handle, channel),
		Departure: &departureLine{RequestID: rec.ID, Handle: handle, State: departureRequested},
	}
	if _, _, err := s.storeMessage(ctx, channel, &event); err != nil {
		return departureRecord{}, err
	}
	rec.Seq = event.Seq
	if err := s.setDepartureRecord(ctx, key, rec); err != nil {
		return departureRecord{}, err
	}
	if _, err := s.state.Set(ctx, cursorMapKey(rec.By, channel), strconv.Itoa(rec.Seq)); err != nil {
		return departureRecord{}, fmt.Errorf("advance sender cursor for %s: %w", channel, err)
	}
	return rec, s.commitMessage(ctx, channel, rec.Seq, []string{strings.ToLower(handle)})
}

// republishDepartureRequest finishes publishing the line of rec, handle's
// pending request in channel, when an earlier request stopped after saving
// it. A line already published stays as it is and wakes nobody again (see
// republishMessage). The caller holds handle's registration lease.
func (s *swarmHandle) republishDepartureRequest(
	ctx context.Context, handle, channel string, rec departureRecord,
) error {
	ctx, release, err := s.acquireTargetLease(ctx, channel)
	if err != nil {
		return err
	}
	defer release()
	if err := s.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync swarm before publishing to %s: %w", channel, err)
	}
	return s.republishMessage(ctx, channel, rec.Seq, []string{strings.ToLower(handle)})
}

// withdrawDeparture deletes the request stored under key when it is still the
// pending request id, then tells the channel as viewer, waking the agent. The
// record goes first: a withdrawal that stops before its line leaves no request
// for the agent to act on, and the request line no longer gives instructions.
func (s *swarmHandle) withdrawDeparture(ctx context.Context, viewer, key, id string) error {
	handle, channel, _ := parseDepartureMapKey(key)
	ctx, release, err := acquireHandleLease(ctx, s.rdb, handle)
	if err != nil {
		return err
	}
	defer release()
	if err := s.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync swarm before withdrawing a departure request: %w", err)
	}
	snap := s.state.Map()
	rec, pending := pendingDeparture(snap, handle, channel)
	if !pending || rec.ID != id {
		return errDepartureRequestEnded
	}
	_, _, deleted, err := s.state.TestAndDeleteEx(ctx, key, snap[key])
	if err != nil {
		return fmt.Errorf("delete departure request %s: %w", id, err)
	}
	if !deleted {
		return errDepartureRequestEnded
	}
	if err := s.subscribePoster(ctx, viewer, channel); err != nil {
		return err
	}
	return s.publishDepartureLine(ctx, channel, messageEvent{
		Sender:    viewer,
		Human:     true,
		Model:     humanModel,
		Text:      fmt.Sprintf("withdrew the request for @%s to leave %s", handle, channel),
		Departure: &departureLine{RequestID: id, Handle: handle, State: departureWithdrawn},
	}, []string{strings.ToLower(handle)})
}

// recordDepartureReport accepts the agent's channel reply sent as its handoff
// report when it answers the line of the agent's pending request in that
// channel. When the pin identifies another agent as the channel's lead, the
// reply must mention that lead, so the lead learns about the handoff. It
// returns the line the send result adds, empty when the message is not a
// reply to such a request. The caller holds sender's registration lease.
func (s *swarmHandle) recordDepartureReport(
	ctx context.Context, sender, target string, sent *publishedMessage,
) (string, error) {
	if !strings.HasPrefix(target, "#") || sent.event.ReplyTo == 0 {
		return "", nil
	}
	snap := s.state.Map()
	rec, pending := pendingDeparture(snap, sender, target)
	if !pending || rec.Seq != sent.event.ReplyTo {
		return "", nil
	}
	members, err := s.channelMembers(ctx, snap, target)
	if err != nil {
		return "", err
	}
	request := target + "#" + strconv.Itoa(rec.Seq)
	lead := identifiedLead(snap, target, members)
	if lead != "" && lead != sender && !slices.Contains(sent.addressed, strings.ToLower(lead)) {
		return fmt.Sprintf(
			"! %s: not recorded as your handoff report. Reply to %s again, mentioning @%s, the lead of %s.",
			request, request, lead, target,
		), nil
	}
	rec.ReportSeq = sent.event.Seq
	if err := s.setDepartureRecord(ctx, departureMapKey(sender, target), rec); err != nil {
		return "", err
	}
	if needsSuccessor(snap, target, sender, rec, members) {
		return fmt.Sprintf(
			"! %s: handoff report recorded. You lead %s: leave it once a teammate re-pins the board "+
				"starting with `Lead: @<its handle>`.",
			request, target,
		), nil
	}
	return fmt.Sprintf("! %s: handoff report recorded. You can now leave %s.", request, target), nil
}

// checkRequestedLeave decides whether agent may leave channel now, and returns
// the ID of the pending request the leave completes, if any. Without a pending
// request an agent leaves as it always could. With one, the agent may leave
// at once when no other agent is subscribed. Otherwise it needs its handoff
// report and, when it led the channel at the request or leads it now, a
// teammate that re-pinned the board as the channel's lead. The caller holds
// agent's registration lease and channel's lease, so nothing it reads can
// change before the leave is recorded.
func (s *swarmHandle) checkRequestedLeave(ctx context.Context, agent, channel string) (string, error) {
	snap := s.state.Map()
	rec, pending := pendingDeparture(snap, agent, channel)
	if !pending {
		return "", nil
	}
	members, err := s.channelMembers(ctx, snap, channel)
	if err != nil {
		return "", err
	}
	switch departureStep(snap, channel, agent, rec, members) {
	case waitingForReport:
		lead := identifiedLead(snap, channel, members)
		return "", fmt.Errorf("%w: first %s", errDepartureNotReady, reportStep(channel, rec.Seq, agent, lead))
	case waitingForNewLead:
		return "", fmt.Errorf("%w: you lead %s, so first %s", errDepartureNotReady, channel, successorStep())
	}
	return rec.ID, nil
}

// departureInstruction returns the line read adds for agent after msg when msg
// is the line of agent's pending request in channel: what the agent must do
// before its leave can complete. It matches the line by request ID. The line
// of a request that ended, or one stored by an attempt that stopped before
// saving its request, names no pending request, so it gives no instructions.
func (s *swarmHandle) departureInstruction(
	ctx context.Context, snap map[string]string, agent, channel string, msg messageEvent,
) (string, error) {
	line := msg.Departure
	if line == nil || line.State != departureRequested || line.Handle != agent {
		return "", nil
	}
	rec, pending := pendingDeparture(snap, agent, channel)
	if !pending || rec.ID != line.RequestID {
		return "", nil
	}
	members, err := s.channelMembers(ctx, snap, channel)
	if err != nil {
		return "", err
	}
	request := channel + "#" + strconv.Itoa(msg.Seq)
	if !slices.ContainsFunc(members.agents, func(h string) bool { return h != agent }) {
		return fmt.Sprintf(
			"! %s asks you to leave %s. You are its last agent: finish your work, then leave %s.",
			request, channel, channel,
		), nil
	}
	lead := identifiedLead(snap, channel, members)
	steps := []string{reportStep(channel, msg.Seq, agent, lead)}
	if needsSuccessor(snap, channel, agent, rec, members) {
		steps = append(steps, successorStep())
	}
	return fmt.Sprintf(
		"! %s asks you to hand off your work and leave %s. Finish or hand off your work, %s, then leave %s.",
		request, channel, strings.Join(steps, ", "), channel,
	), nil
}

// endDepartures ends every stored departure request of handle that
// pendingDeparture no longer reports, because handle got a new registration or
// is being forgotten: it deletes each one and tells its channel why, as a
// Chorus line that wakes nobody. The caller holds handle's registration lease
// and has just written handle's agent record, so the local copy of the swarm's
// state is brought up to date before it is read.
func (s *swarmHandle) endDepartures(ctx context.Context, handle, reason string) error {
	if err := s.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync departure requests for %q: %w", handle, err)
	}
	snap := s.state.Map()
	prefix := prefixDeparture + handle + ":"
	var keys []string
	for k := range snap {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, key := range keys {
		_, channel, _ := parseDepartureMapKey(key)
		if _, pending := pendingDeparture(snap, handle, channel); pending {
			continue
		}
		_, _, deleted, err := s.state.TestAndDeleteEx(ctx, key, snap[key])
		if err != nil {
			return fmt.Errorf("end departure request %s: %w", key, err)
		}
		rec, ok := parseDepartureRecord(snap[key])
		if !deleted || !ok {
			continue
		}
		if err := s.publishDepartureLine(ctx, channel, messageEvent{
			Sender:    handle,
			Text:      fmt.Sprintf("the request for %s to leave %s ended: %s", handle, channel, reason),
			Departure: &departureLine{RequestID: rec.ID, Handle: handle, State: departureDropped},
		}, nil); err != nil {
			return err
		}
	}
	return nil
}

// endCompletedDeparture deletes handle's request in channel once the
// departure line that completes it is written, when the stored request is
// still requestID. The caller holds channel's lease.
func (s *swarmHandle) endCompletedDeparture(ctx context.Context, handle, channel, requestID string) error {
	key := departureMapKey(handle, channel)
	raw, _ := s.state.Get(key)
	if rec, ok := parseDepartureRecord(raw); !ok || rec.ID != requestID {
		return nil
	}
	if _, err := s.state.TestAndDelete(ctx, key, raw); err != nil {
		return fmt.Errorf("end the departure request %s: %w", requestID, err)
	}
	return nil
}

// publishDepartureLine stores event in channel under its lease and wakes the
// handles in wake. A person's line also advances their own read position, as
// their dashboard post does. A channel that no longer exists gets no line.
func (s *swarmHandle) publishDepartureLine(
	ctx context.Context, channel string, event messageEvent, wake []string,
) error {
	ctx, release, err := s.acquireTargetLease(ctx, channel)
	if err != nil {
		return err
	}
	defer release()
	if err := s.state.Sync(ctx); err != nil {
		return fmt.Errorf("sync swarm before publishing to %s: %w", channel, err)
	}
	if _, exists := s.state.Get(channelMapKey(channel)); !exists {
		return nil
	}
	if _, _, err := s.storeMessage(ctx, channel, &event); err != nil {
		return err
	}
	if event.Human {
		if _, err := s.state.Set(ctx, cursorMapKey(event.Sender, channel), strconv.Itoa(event.Seq)); err != nil {
			return fmt.Errorf("advance sender cursor for %s: %w", channel, err)
		}
	}
	return s.commitMessage(ctx, channel, event.Seq, wake)
}

// askable reports whether handle is a registered agent, under registrationID,
// subscribed to channel: the only kind of member a person can ask to leave.
func (s *swarmHandle) askable(snap map[string]string, handle, channel, registrationID string) bool {
	if participantKind(snap[modelMapKey(handle)]) != "agent" {
		return false
	}
	record, valid := parseAgentRecord(snap[agentMapKey(handle)])
	if !valid || record.ended() || record.Forgetting || record.RegistrationID != registrationID {
		return false
	}
	subs, _ := s.state.GetValues(subMapKey(handle))
	return slices.Contains(subs, channel)
}

// channelMembers lists channel's registered subscribers, with the agents
// among them, as every departure decision counts them.
func (s *swarmHandle) channelMembers(
	ctx context.Context, snap map[string]string, channel string,
) (channelMembers, error) {
	bindings, err := s.rosterBindings(ctx, snap)
	if err != nil {
		return channelMembers{}, err
	}
	return membersOf(snap, s.channelSubscriptions(snap, s.clock(), bindings), channel), nil
}

// departureKeyByID returns the key of the pending request with id.
func (s *swarmHandle) departureKeyByID(snap map[string]string, id string) (string, bool) {
	for key, raw := range snap {
		if !strings.HasPrefix(key, prefixDeparture) {
			continue
		}
		if rec, ok := parseDepartureRecord(raw); ok && rec.ID == id {
			return key, true
		}
	}
	return "", false
}

// pendingDeparture returns handle's pending request in channel. A stored
// request is pending only while handle keeps the registration it was made for:
// a new session under the same handle, or a forgotten handle, has none. Every
// reader of a request uses this predicate: the view, read, send, and leave.
func pendingDeparture(snap map[string]string, handle, channel string) (departureRecord, bool) {
	rec, ok := parseDepartureRecord(snap[departureMapKey(handle, channel)])
	if !ok {
		return departureRecord{}, false
	}
	record, valid := parseAgentRecord(snap[agentMapKey(handle)])
	if !valid || record.ended() || record.Forgetting || record.RegistrationID != rec.RegistrationID {
		return departureRecord{}, false
	}
	return rec, true
}

// identifiedLead returns the agent channel's pin declares as its lead, or ""
// when the declaration identifies no single agent. Handles that differ only
// in letter case are distinct agents, and a mention of either spelling
// addresses all of them, so the declaration identifies an agent only when
// exactly one registered subscriber's handle matches it without regard to
// case, that subscriber is an agent, and its handle is spelled exactly as
// declared.
func identifiedLead(snap map[string]string, channel string, members channelMembers) string {
	raw := snap[pinMapKey(channel)]
	if raw == "" {
		return ""
	}
	var pin messageEvent
	if err := json.Unmarshal([]byte(raw), &pin); err != nil {
		return ""
	}
	lead, ok := declaredLead(pin.Text)
	if !ok {
		return ""
	}
	var matches []string
	for _, handle := range members.all {
		if strings.EqualFold(handle, lead) {
			matches = append(matches, handle)
		}
	}
	if len(matches) != 1 || matches[0] != lead || !slices.Contains(members.agents, lead) {
		return ""
	}
	return lead
}

// needsSuccessor reports whether agent, asked to leave channel by rec, still
// has to hand over the lead: it led the channel when asked or leads it now, and
// no other agent has re-pinned the board as the channel's lead itself.
func needsSuccessor(
	snap map[string]string, channel, agent string, rec departureRecord, members channelMembers,
) bool {
	lead := identifiedLead(snap, channel, members)
	if !rec.WasLead && lead != agent {
		return false
	}
	if lead == "" || lead == agent {
		return true
	}
	var pin messageEvent
	if err := json.Unmarshal([]byte(snap[pinMapKey(channel)]), &pin); err != nil {
		return true
	}
	return pin.Sender != lead
}

// reportStep tells agent how to send its handoff report for the request line
// seq in channel.
func reportStep(channel string, seq int, agent, lead string) string {
	step := fmt.Sprintf("reply to %s#%d with your handoff report", channel, seq)
	if lead != "" && lead != agent {
		step += fmt.Sprintf(", mentioning @%s, the lead", lead)
	}
	return step
}

// successorStep tells a departing lead how to hand over the lead.
func successorStep() string {
	return "ask a teammate to take over as lead and wait until it re-pins the board starting with `Lead: @<its handle>`"
}

// viewDepartureRequest projects handle's pending request rec in channel for
// the dashboard, with what it waits for among members.
func viewDepartureRequest(
	snap map[string]string, handle, channel string, rec departureRecord, members channelMembers,
) *genview.DepartureRequest {
	return &genview.DepartureRequest{
		ID:            rec.ID,
		Channel:       channel,
		Handle:        handle,
		By:            rec.By,
		RequestedUnix: rec.RequestedUnix,
		Seq:           rec.Seq,
		WaitingFor:    departureStep(snap, channel, handle, rec, members),
	}
}

// channelDepartures lists channel's pending requests for the dashboard,
// sorted by handle, from the handles with a stored request in it, each with
// what it waits for among members.
func channelDepartures(
	snap map[string]string, channel string, requested []string, members channelMembers,
) []*genview.DepartureRequest {
	res := []*genview.DepartureRequest{}
	for _, handle := range requested {
		if rec, pending := pendingDeparture(snap, handle, channel); pending {
			res = append(res, viewDepartureRequest(snap, handle, channel, rec, members))
		}
	}
	slices.SortFunc(res, func(a, b *genview.DepartureRequest) int { return strings.Compare(a.Handle, b.Handle) })
	return res
}

// membersOf lists channel's registered subscribers, and the agents among them,
// from subsByAgent, the subscriptions channelSubscriptions counts.
func membersOf(snap map[string]string, subsByAgent map[string][]string, channel string) channelMembers {
	var members channelMembers
	for handle, subs := range subsByAgent {
		if slices.Contains(subs, channel) {
			members.add(snap, handle)
		}
	}
	return members
}

// add counts handle, a registered subscriber, among m, and among its agents
// unless it declared the model of a person or a local service.
func (m *channelMembers) add(snap map[string]string, handle string) {
	m.all = append(m.all, handle)
	if participantKind(snap[modelMapKey(handle)]) == "agent" {
		m.agents = append(m.agents, handle)
	}
}

// hasOtherAgent reports whether an agent other than agent is among m.
func (m channelMembers) hasOtherAgent(agent string) bool {
	return slices.ContainsFunc(m.agents, func(h string) bool { return h != agent })
}

// leadWithTeam returns the agent channel's pin identifies as its lead when
// another agent is among members, or "" otherwise: the agent that, asked to
// leave, waits for a teammate to re-pin the board (see departureStep).
func leadWithTeam(snap map[string]string, channel string, members channelMembers) string {
	if lead := identifiedLead(snap, channel, members); lead != "" && members.hasOtherAgent(lead) {
		return lead
	}
	return ""
}

// departureStep returns what agent's pending request rec in channel waits for
// before the agent's leave can complete it: the agent's handoff report, then,
// when the agent leads the channel, a teammate that re-pinned the board as the
// lead, and otherwise only the leave. The last agent in a channel has nobody
// to hand off to, so only its leave remains. The leave refusal and the
// dashboard read the same answer.
func departureStep(
	snap map[string]string, channel, agent string, rec departureRecord, members channelMembers,
) string {
	if !members.hasOtherAgent(agent) {
		return waitingForLeave
	}
	if rec.ReportSeq == 0 {
		return waitingForReport
	}
	if needsSuccessor(snap, channel, agent, rec, members) {
		return waitingForNewLead
	}
	return waitingForLeave
}

// departureMapKey returns the rmap key of handle's pending request to leave
// channel ("#name"); its value is a departureRecord.
func departureMapKey(handle, channel string) string {
	return prefixDeparture + handle + ":" + channel
}

// parseDepartureMapKey splits a departureMapKey. Handles contain no colon.
func parseDepartureMapKey(key string) (handle, channel string, ok bool) {
	rest, ok := strings.CutPrefix(key, prefixDeparture)
	if !ok {
		return "", "", false
	}
	return strings.Cut(rest, ":")
}

// parseDepartureRecord decodes a stored request; ok is false when raw holds
// none.
func parseDepartureRecord(raw string) (departureRecord, bool) {
	if raw == "" {
		return departureRecord{}, false
	}
	var rec departureRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil || rec.ID == "" {
		return departureRecord{}, false
	}
	return rec, true
}

// setDepartureRecord saves rec under key.
func (s *swarmHandle) setDepartureRecord(ctx context.Context, key string, rec departureRecord) error {
	encoded, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("encode departure request: %w", err)
	}
	if _, err := s.state.Set(ctx, key, string(encoded)); err != nil {
		return fmt.Errorf("save departure request %s: %w", rec.ID, err)
	}
	return nil
}

// recordDepartureError puts a failure to update a request on the span of the
// operation that triggered it, for steps that must not fail that operation.
func recordDepartureError(ctx context.Context, err error) {
	trace.SpanFromContext(ctx).RecordError(err)
}

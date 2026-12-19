// This file implements the dashboard's HTTP service. It reads swarm state
// and retained messages, and publishes posts from local people and services.

package chorus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"goa.design/pulse/rmap"

	genview "github.com/goadesign/chorus/gen/view"
)

type (
	// viewService implements genview.Service on top of a Service. It shares the
	// Service's Redis client, open swarm handles, and tracer.
	viewService struct {
		// svc owns the swarm handles and configuration the view reads from.
		svc *Service
	}

	// localTerminalViewKey marks a view request from and to a loopback socket.
	localTerminalViewKey struct{}
)

// errNotModified is returned by viewService.View when the caller's ETag still
// matches the swarm after the wait ends. It is an expected outcome, so spans
// do not record it as an error.
var errNotModified = errors.New("swarm view not modified")

// Swarms lists, sorted, the swarms in which at least one participant bound by
// join or who is still registered: a reachable or dormant agent, or a person
// or local service that posted within the online window. A swarm whose agents
// are all dormant stays listed, so its conversations stay discoverable until
// they leave or the swarm forgets them. A swarm with nobody registered is left
// out even before the existing leave, resolve, and reap paths delete its
// bindings, so the dashboard never offers a swarm with nobody in it.
func (v *viewService) Swarms(ctx context.Context) (*genview.SwarmsResult, error) {
	ctx, span := v.svc.tracer.Start(ctx, "chorus.view.swarms")
	names, err := v.registeredSwarmNames(ctx)
	span.SetAttributes(attribute.Int("chorus.swarm_count", len(names)))
	finishSpan(span, err)
	if err != nil {
		return nil, err
	}
	return &genview.SwarmsResult{Swarms: names}, nil
}

// View returns the snapshot of p.Swarm. When p.IfNoneMatch equals the current
// snapshot's ETag, View waits up to p.Wait seconds for the swarm's replicated
// map to change and returns the new snapshot as soon as its ETag differs; if
// nothing changes, it returns a not_modified error (HTTP 304).
//
// A swarm that no agent is bound to is returned as an empty snapshot without
// opening it, so requests for arbitrary names never make the server retain a
// replicated map for them.
func (v *viewService) View(ctx context.Context, p *genview.ViewPayload) (*genview.SwarmView, error) {
	ctx, span := v.svc.tracer.Start(ctx, "chorus.view", trace.WithAttributes(
		attribute.String("chorus.swarm", p.Swarm),
		attribute.Int("chorus.wait_sec", p.Wait),
	))
	res, err := v.view(ctx, p)
	if errors.Is(err, errNotModified) {
		span.SetAttributes(attribute.Bool("chorus.view.modified", false))
		span.End()
		return nil, genview.MakeNotModified(err)
	}
	if err == nil {
		span.SetAttributes(attribute.Bool("chorus.view.modified", true))
	}
	finishSpan(span, err)
	return res, err
}

// PostMessage registers the local sender and publishes a message through the
// same stream, pin, and wake sequence used by MCP send. The result acknowledges
// the exact stored entry, without draining the sender's inbox.
func (v *viewService) PostMessage(
	ctx context.Context, p *genview.PostMessagePayload,
) (*genview.PostMessageResult, error) {
	ctx, span := startToolSpan(ctx, v.svc.tracer, "post_message", p.Swarm, p.Sender)
	span.SetAttributes(attribute.String("chorus.to", p.To))
	res, err := v.postMessage(ctx, p)
	finishSpan(span, err)
	switch {
	case errors.Is(err, errPinRequiresChannel):
		return nil, genview.MakeInvalidTarget(err)
	case errors.Is(err, errInvalidReply):
		return nil, genview.MakeInvalidReply(err)
	case errors.Is(err, errHandleInUse):
		return nil, genview.MakeHandleInUse(err)
	default:
		return res, err
	}
}

// Forget forgets the inactive agents in p.Handles now (see
// swarmHandle.forgetInactive) and returns the handles it forgot. A swarm no
// agent is bound to holds nobody to forget and is not opened. Open dashboards
// see the forgotten agents disappear through their usual view wait.
func (v *viewService) Forget(ctx context.Context, p *genview.ForgetPayload) (*genview.ForgetResult, error) {
	ctx, span := v.svc.tracer.Start(ctx, "chorus.view.forget", trace.WithAttributes(
		attribute.String("chorus.swarm", p.Swarm),
		attribute.Int("chorus.forget.requested", len(p.Handles)),
	))
	forgotten := []string{}
	sw, err := v.openBoundSwarm(ctx, p.Swarm)
	if err == nil && sw != nil {
		var dropped []string
		dropped, err = sw.forgetInactive(ctx, p.Handles, v.svc.clock())
		forgotten = append(forgotten, dropped...)
	}
	span.SetAttributes(attribute.Int("chorus.forget.forgotten", len(forgotten)))
	finishSpan(span, err)
	if err != nil {
		return nil, err
	}
	return &genview.ForgetResult{Forgotten: forgotten}, nil
}

// LocalOnly returns middleware that rejects requests a DNS-rebinding page or
// another website could send, answering them with 403 Forbidden. The Host
// header must name a loopback address (localhost, 127.0.0.1, or ::1), because a
// rebound attacker page sends its own hostname as Host. When an Origin header
// is present it must be one of origins, which the composition root seeds with
// the server's own loopback origins. Requests without Origin (curl, tests) pass
// once Host is loopback. A browser request whose Sec-Fetch-Site says another
// site started it is rejected even without Origin, which covers <script src>
// loads. NewHTTPHandler wraps the dashboard's view API with it, and the chorus
// command wraps its own dashboard routes (such as /update) with the same rule.
func LocalOnly(origins ...string) func(http.Handler) http.Handler {
	allowed := make(map[string]struct{}, len(origins))
	for _, o := range origins {
		allowed[o] = struct{}{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !IsLoopbackHost(r.Host) || !viewOriginAllowed(r, allowed) || !sameSiteFetch(r) {
				http.Error(w, "forbidden: request must be addressed to this machine", http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// localDashboardPeer checks the TCP peer so a remote caller cannot pose as a
// local participant by sending a loopback Host header.
func localDashboardPeer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !dashboardLoopbackPeer(r) {
			http.Error(w, "forbidden: request must come from this machine", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// dashboardLoopbackPeer checks the TCP peer instead of client-supplied headers.
func dashboardLoopbackPeer(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	return err == nil && net.ParseIP(host).IsLoopback()
}

// localDashboardView protects the viewer's private projection and prevents
// caches from serving one viewer's response to another request.
func localDashboardView(next http.Handler) http.Handler {
	local := localDashboardPeer(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Chorus-Viewer")
		if dashboardLoopbackPeer(r) && localTerminalRequest(r.Context()) {
			r = r.WithContext(context.WithValue(r.Context(), localTerminalViewKey{}, true))
		}
		if r.Header.Get("Chorus-Viewer") != "" {
			w.Header().Set("Cache-Control", "private, no-store")
			local.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// IsLoopbackHost reports whether hostport (an HTTP Host header value, with or
// without a port) names localhost or a loopback IP address. The dashboard and
// its view API answer only requests addressed to such a host; the chorus CLI
// uses the same rule to decide whether it can print or open a dashboard URL.
func IsLoopbackHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// sameSiteFetch reports whether a browser marked r as coming from the page's
// own origin or from the user directly. Browsers send Sec-Fetch-Site on every
// request, including <script src> loads that carry no Origin header; requests
// from non-browser clients omit it and are allowed.
func sameSiteFetch(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "", "same-origin", "none":
		return true
	default:
		return false
	}
}

// postMessage performs the write and returns operation errors for HTTP mapping.
func (v *viewService) postMessage(
	ctx context.Context, p *genview.PostMessagePayload,
) (*genview.PostMessageResult, error) {
	channel := strings.HasPrefix(p.To, "#")
	if p.Pin && !channel {
		return nil, errPinRequiresChannel
	}
	if p.ReplyPosition != nil && (p.ReplyTo != nil || p.Kind != "human") {
		return nil, fmt.Errorf("%w: select one original message as a person", errInvalidReply)
	}

	sw, err := v.svc.registerParticipant(ctx, p.Sender, p.Swarm, p.Kind, p.Role, nil)
	if err != nil {
		return nil, err
	}
	event := messageEvent{
		Sender: p.Sender, Text: p.Text,
		Standalone: p.ReplyTo == nil && p.ReplyPosition == nil,
	}
	if p.ReplyTo != nil {
		event.ReplyTo = *p.ReplyTo
	}
	var parent *messagePosition
	if p.ReplyPosition != nil {
		parent = &messagePosition{Generation: p.ReplyPosition.Generation, Anchor: p.ReplyPosition.Anchor}
	}
	sent, err := sw.appendUnderSemaphore(ctx, p.To, event, parent, p.Pin, p.Kind, true)
	if err != nil {
		return nil, err
	}
	sentAt, err := sentAtMs(sent.position.Anchor)
	if err != nil {
		return nil, err
	}
	msg := viewMessage(sent.event, sent.position, sentAt)
	if sent.event.Channel != nil {
		// The reply kept its original's channel only after finding it current.
		msg.Channel = &sent.event.Channel.Name
	}
	return &genview.PostMessageResult{Target: p.To, Message: msg}, nil
}

// viewOriginAllowed reports whether r carries no Origin header, or exactly
// one whose value is in allowed.
func viewOriginAllowed(r *http.Request, allowed map[string]struct{}) bool {
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return true
	}
	if len(origins) > 1 {
		return false
	}
	_, ok := allowed[origins[0]]
	return ok
}

// viewETag hashes the swarm, present participants, dormant and departed
// agents, message streams, and any requested viewer's unseen counts into a
// quoted ETag, so a waiting dashboard also learns when a dormant agent leaves.
func viewETag(res *genview.SwarmView) (string, error) {
	body, err := json.Marshal(struct {
		Swarm                string
		Agents               []*genview.Agent
		Departed             []*genview.Departed
		Channels             []*genview.Channel
		Inboxes              []*genview.Inbox
		Attention            *genview.DashboardAttention `json:",omitempty"`
		AgentLaunchAvailable *bool                       `json:",omitempty"`
	}{res.Swarm, res.Agents, res.Departed, res.Channels, res.Inboxes, res.Attention, res.AgentLaunchAvailable})
	if err != nil {
		return "", fmt.Errorf("hash swarm view: %w", err)
	}
	sum := sha256.Sum256(body)
	return `"` + hex.EncodeToString(sum[:16]) + `"`, nil
}

// sentAtMs returns the Unix millisecond timestamp encoded in a Redis stream
// entry ID ("<unix_ms>-<sequence>").
func sentAtMs(id string) (int64, error) {
	ms, _, _ := strings.Cut(id, "-")
	v, err := strconv.ParseInt(ms, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse stream entry ID %q: %w", id, err)
	}
	return v, nil
}

// emptyView returns the snapshot of a swarm that has no state.
func emptyView(swarm string, viewer *string) (*genview.SwarmView, error) {
	res := &genview.SwarmView{
		Swarm:    swarm,
		Agents:   []*genview.Agent{},
		Departed: []*genview.Departed{},
		Channels: []*genview.Channel{},
		Inboxes:  []*genview.Inbox{},
	}
	if viewer != nil && !strings.EqualFold(*viewer, "all") {
		res.Attention = &genview.DashboardAttention{Viewer: *viewer, Conversations: []*genview.ConversationAttention{}}
	}
	etag, err := viewETag(res)
	if err != nil {
		return nil, err
	}
	res.Etag = etag
	return res, nil
}

// view builds the snapshot and, when the caller already holds its ETag, waits
// for the next change. It subscribes to replicated map changes before
// building the first snapshot, so a change that lands while the snapshot is
// built still wakes the wait.
func (v *viewService) view(ctx context.Context, p *genview.ViewPayload) (*genview.SwarmView, error) {
	known := ""
	if p.IfNoneMatch != nil {
		known = *p.IfNoneMatch
	}
	sw, err := v.openBoundSwarm(ctx, p.Swarm)
	if err != nil {
		return nil, err
	}
	// An unbound swarm has nothing to subscribe to: notifyCh stays nil, which
	// never fires, so the wait below runs on the timer alone. If an agent
	// binds the swarm meanwhile, the caller sees it on its next request, at
	// most p.Wait seconds later.
	var (
		notifyCh   <-chan rmap.EventKind
		terminalCh <-chan struct{}
		watchCh    <-chan any
		watchUntil time.Duration
		res        *genview.SwarmView
	)
	if sw == nil {
		res, err = emptyView(p.Swarm, p.Viewer)
	} else {
		if known != "" && p.Wait > 0 {
			ch := sw.state.Subscribe()
			defer sw.state.Unsubscribe(ch)
			notifyCh = ch
			watches, err := sw.observeWatches(ctx)
			if err != nil {
				return nil, err
			}
			defer watches.Close()
			watchCh = watches.ChannelWithSubscriptions()
			if v.terminalActions(ctx) {
				changes, stop := v.svc.terminalBindings.WatchObservation(p.Swarm)
				defer stop()
				terminalCh = changes
			}
		}
		res, err = v.build(ctx, sw, p.Viewer, &watchUntil)
	}
	if err != nil {
		return nil, err
	}
	if res.Etag != known {
		return res, nil
	}
	if p.Wait == 0 {
		return nil, errNotModified
	}

	// Wait phase: rebuild after a swarm or local terminal change.
	timer := time.NewTimer(time.Duration(p.Wait) * time.Second)
	defer timer.Stop()
	leaseTimer := time.NewTimer(0)
	leaseTimer.Stop()
	defer leaseTimer.Stop()
	for {
		var leaseExpired <-chan time.Time
		if watchUntil > 0 {
			leaseTimer.Reset(watchUntil)
			leaseExpired = leaseTimer.C
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, errNotModified
		case _, ok := <-notifyCh:
			if !ok {
				return nil, errNotModified
			}
		case <-terminalCh:
		case <-leaseExpired:
		case _, ok := <-watchCh:
			if !ok {
				return nil, errNotModified
			}
		}
		leaseTimer.Stop()
		res, err = v.build(ctx, sw, p.Viewer, &watchUntil)
		if err != nil {
			return nil, err
		}
		if res.Etag != known {
			return res, nil
		}
	}
}

// swarmNames returns the sorted, de-duplicated swarm names stored in the
// agent-to-swarm binding hash.
func (v *viewService) swarmNames(ctx context.Context) ([]string, error) {
	vals, err := v.svc.rdb.HVals(ctx, agentSwarmHashKey).Result()
	if err != nil {
		return nil, fmt.Errorf("list swarm bindings: %w", err)
	}
	slices.Sort(vals)
	return slices.Compact(vals), nil
}

// registeredSwarmNames returns the sorted names of the bound swarms in which
// at least one bound participant is registered in the swarm's latest
// committed state. It writes nothing and leaves no swarm open that was not
// open before.
func (v *viewService) registeredSwarmNames(ctx context.Context) ([]string, error) {
	bindings, err := v.svc.rdb.HGetAll(ctx, agentSwarmHashKey).Result()
	if err != nil {
		return nil, fmt.Errorf("list swarm bindings: %w", err)
	}
	agentsBySwarm := make(map[string][]string)
	for agent, name := range bindings {
		agentsBySwarm[name] = append(agentsBySwarm[name], agent)
	}
	names := []string{}
	for name, agents := range agentsBySwarm {
		registered, err := v.svc.swarmHasRegisteredAgent(ctx, name, agents)
		if err != nil {
			return nil, err
		}
		if registered {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names, nil
}

// openBoundSwarm returns the handle for name when at least one agent is bound
// to it, or nil when none is.
func (v *viewService) openBoundSwarm(ctx context.Context, name string) (*swarmHandle, error) {
	names, err := v.swarmNames(ctx)
	if err != nil {
		return nil, err
	}
	if _, found := slices.BinarySearch(names, name); !found {
		return nil, nil
	}
	return v.svc.swarm(ctx, name)
}

// build reads sw's replicated map snapshot and every channel and inbox stream,
// and returns the complete view with its ETag.
func (v *viewService) build(
	ctx context.Context, sw *swarmHandle, viewer *string, watchUntil *time.Duration,
) (*genview.SwarmView, error) {
	started := time.Now()
	snap := sw.state.Map()
	now := sw.clock()
	var attention *genview.DashboardAttention
	bindings, err := sw.rosterBindings(ctx, snap)
	if err != nil {
		return nil, err
	}
	// A browser can only resolve the person's handle once it has the roster.
	// Always return that roster, even if the requested handle is unavailable.
	if viewer != nil && !strings.EqualFold(*viewer, "all") && !sw.dashboardViewerClaimed(snap, *viewer, now, bindings) {
		attention = &genview.DashboardAttention{Viewer: *viewer, Conversations: []*genview.ConversationAttention{}}
	}

	// Phase 1: present participants with their subscriptions, and the agents
	// that are dormant or left.
	subsByAgent := sw.channelSubscriptions(snap, now, bindings)
	present, gone, err := sw.members(ctx, snap, now, bindings)
	if err != nil {
		return nil, err
	}
	*watchUntil = 0
	var terminals map[string]bool
	if len(present) != 0 && v.terminalActions(ctx) {
		terminals = v.svc.terminalBindings.ObservableHandles(sw.name)
	}
	agents := make([]*genview.Agent, 0, len(present))
	for _, member := range present {
		if remaining := member.watchRemaining; remaining > 0 && (*watchUntil == 0 || remaining < *watchUntil) {
			*watchUntil = remaining
		}
		channels := slices.Clone(subsByAgent[member.handle])
		slices.Sort(channels)
		if channels == nil {
			channels = []string{}
		}
		a := &genview.Agent{
			Handle:               member.handle,
			LastSeenUnix:         member.lastSeen.Unix(),
			Channels:             channels,
			WatchingOnThisServer: member.watchRemaining > 0,
			TerminalAvailable:    member.agent && terminals[member.handle],
		}
		// A departure request names the registration the person saw, so it
		// cannot reach a later session that reuses the handle.
		if record, _ := parseAgentRecord(snap[agentMapKey(member.handle)]); member.agent && record.RegistrationID != "" {
			a.RegistrationID = &record.RegistrationID
		}
		if member.wakeProblem != "" {
			a.WakeProblem = &member.wakeProblem
		}
		if role := snap[roleMapKey(member.handle)]; role != "" {
			a.Role = &role
		}
		if model := snap[modelMapKey(member.handle)]; model != "" {
			a.Model = &model
		}
		agents = append(agents, a)
	}
	departed := make([]*genview.Departed, 0, len(gone))
	for _, member := range gone {
		d := &genview.Departed{
			Handle:       member.handle,
			Gone:         member.gone,
			LastSeenUnix: member.lastSeen.Unix(),
		}
		if role := snap[roleMapKey(member.handle)]; role != "" {
			d.Role = &role
		}
		if model := snap[modelMapKey(member.handle)]; model != "" {
			d.Model = &model
		}
		departed = append(departed, d)
	}

	// Phase 2: channels with pins, member read positions, and history. The
	// decoded messages also supply unread counts for agents and unseen counts
	// for the dashboard viewer.
	readers := sw.mentionReaders(snap, slices.Concat(present, gone))
	backlogs := make(map[string]mentionBacklog)
	channels := []*genview.Channel{}
	current := newCurrentChannels(sw)
	// One pass over the snapshot finds each channel's topic and the handles
	// with a stored departure request in it.
	topics := make(map[string]string)
	requested := make(map[string][]string)
	for key, value := range snap {
		if name, ok := strings.CutPrefix(key, prefixChannel); ok {
			topics[name] = value
		} else if handle, name, ok := parseDepartureMapKey(key); ok {
			requested[name] = append(requested[name], handle)
		}
	}
	for name, topic := range topics {
		events, generation, err := sw.snapshotTarget(ctx, name)
		if err != nil {
			return nil, err
		}
		current.record(name, generation)
		msgs, undecoded, err := channelMessages(ctx, events, name, snap[pinMapKey(name)])
		if err != nil {
			return nil, err
		}
		lifetime := ChannelLifetime{Name: name, Generation: generation}
		channel := viewChannel(snap, subsByAgent, lifetime, topic, msgs, undecoded, requested[name])
		addUnreadMentions(backlogs, msgs, channel.HeadSeq, readers[name])
		channels = append(channels, channel)
		if attention != nil && len(msgs) > 0 {
			conversation := channelAttention(ctx, snap, attention.Viewer, events[0].StreamGeneration(), channel, msgs)
			if conversation != nil {
				attention.Conversations = append(attention.Conversations, conversation)
			}
		}
	}
	slices.SortFunc(channels, func(a, b *genview.Channel) int { return strings.Compare(a.Name, b.Name) })
	for _, a := range agents {
		a.UnreadMentions, a.OldestUnreadMentionMs = viewBacklog(backlogs[a.Handle])
	}
	for _, d := range departed {
		d.UnreadMentions, d.OldestUnreadMentionMs = viewBacklog(backlogs[d.Handle])
	}

	// Phase 3: direct-message inboxes, found from live agents and from every
	// head:@<recipient> key so messages sent before a recipient registers
	// still appear.
	recipients := map[string]struct{}{}
	for _, a := range agents {
		recipients[a.Handle] = struct{}{}
	}
	for key := range snap {
		if r, ok := strings.CutPrefix(key, prefixHead+"@"); ok {
			recipients[r] = struct{}{}
		}
	}
	inboxes := []*genview.Inbox{}
	for r := range recipients {
		target := "@" + r
		events, _, err := sw.snapshotTarget(ctx, target)
		if err != nil {
			return nil, err
		}
		// An inbox entry that cannot be decoded names no sender, so no
		// conversation between two members can show it; the span records it.
		stored, _, err := storedMessages(ctx, events, target)
		if err != nil {
			return nil, err
		}
		if len(stored) == 0 {
			continue
		}
		msgs := viewMessages(stored)
		for i, m := range stored {
			if channel := current.name(ctx, m.Channel); channel != "" {
				msgs[i].Channel = &channel
			}
		}
		head := parseSeq(snap[headMapKey(target)])
		if attention != nil && r == attention.Viewer {
			attention.Conversations = appendInboxAttention(
				ctx, snap, attention.Conversations, r, target, events[0].StreamGeneration(), head, stored)
		}
		read := parseSeq(snap[cursorMapKey(r, target)])
		inboxes = append(inboxes, &genview.Inbox{
			Recipient: r,
			HeadSeq:   head,
			ReadSeq:   read,
			Behind:    max(0, head-read),
			Messages:  msgs,
		})
	}
	slices.SortFunc(inboxes, func(a, b *genview.Inbox) int { return strings.Compare(a.Recipient, b.Recipient) })
	if attention != nil {
		slices.SortFunc(attention.Conversations, func(a, b *genview.ConversationAttention) int {
			if order := strings.Compare(a.Position.Source, b.Position.Source); order != 0 || a.Position.Peer == nil {
				return order
			}
			return strings.Compare(*a.Position.Peer, *b.Position.Peer)
		})
	}

	res := &genview.SwarmView{
		Swarm:     sw.name,
		Agents:    agents,
		Departed:  departed,
		Channels:  channels,
		Inboxes:   inboxes,
		Attention: attention,
	}
	if local, _ := ctx.Value(localTerminalViewKey{}).(bool); local && v.agentLaunchAvailable() {
		available := true
		res.AgentLaunchAvailable = &available
	}
	etag, err := viewETag(res)
	if err != nil {
		return nil, err
	}
	res.Etag = etag
	if *watchUntil > 0 {
		*watchUntil = max(time.Nanosecond, *watchUntil-time.Since(started))
	}
	return res, nil
}

// channelPin decodes the displayed plan with the lead it declares, if any
// (see declaredLead). A missing or unreadable plan cannot exclude any message
// from the viewer's notification count.
func channelPin(raw string) *genview.Pin {
	if raw == "" {
		return nil
	}
	var pin messageEvent
	if err := json.Unmarshal([]byte(raw), &pin); err != nil || pin.Seq <= 0 {
		return nil
	}
	result := &genview.Pin{Seq: pin.Seq, Sender: pin.Sender, Text: pin.Text}
	if lead, ok := declaredLead(pin.Text); ok {
		result.Lead = &lead
	}
	if pin.Human {
		result.Human = &pin.Human
	}
	if pin.Model != "" {
		result.Model = &pin.Model
	}
	return result
}

// viewChannel builds one channel's entry: its lifetime, topic, pin, the read position
// and mention state of each present subscribed member, msgs, its retained
// messages, undecoded, the number of stored entries that are missing from
// msgs because they could not be decoded, and the pending departure requests
// among those stored for the requested handles.
func viewChannel(
	snap map[string]string,
	subsByAgent map[string][]string,
	lifetime ChannelLifetime,
	topic string,
	msgs []storedMessage,
	undecoded int,
	requested []string,
) *genview.Channel {
	name := lifetime.Name
	head := parseSeq(snap[headMapKey(name)])
	ch := &genview.Channel{
		Name:      name,
		HeadSeq:   head,
		Positions: []*genview.Position{},
		Undecoded: undecoded,
	}
	if lifetime.Generation != "" {
		ch.Generation = &lifetime.Generation
	}
	if topic != "" {
		ch.Topic = &topic
	}
	ch.Pin = channelPin(snap[pinMapKey(name)])
	mentionAll := parseSeq(snap[mentionMapKey("all", name)])
	var members channelMembers
	for handle, subs := range subsByAgent {
		if !slices.Contains(subs, name) {
			continue
		}
		members.add(snap, handle)
		read := parseSeq(snap[cursorMapKey(handle, name)])
		mention := max(parseSeq(snap[mentionMapKey(strings.ToLower(handle), name)]), mentionAll)
		ch.Positions = append(ch.Positions, &genview.Position{
			Handle:    handle,
			ReadSeq:   read,
			Behind:    max(0, head-read),
			Mentioned: mention > read,
		})
	}
	slices.SortFunc(ch.Positions, func(a, b *genview.Position) int { return strings.Compare(a.Handle, b.Handle) })
	// Each request is listed only while pending, by the same predicate read,
	// send, and leave use, and says what it waits for by the rule the leave
	// refusal uses; the lead that would wait for a teammate comes from the
	// same rule, so the dashboard can say so before anyone is asked.
	ch.Departures = channelDepartures(snap, name, requested, members)
	if lead := leadWithTeam(snap, name, members); lead != "" {
		ch.LeadWithTeam = &lead
	}
	ch.Messages = viewMessages(msgs)
	return ch
}

// viewBacklog returns the two view fields for what a member has been
// addressed with and has not read: the count, and the send time of the oldest
// message, which is absent when the count is zero.
func viewBacklog(backlog mentionBacklog) (unread int, oldestMs *int64) {
	if backlog.count == 0 {
		return 0, nil
	}
	return backlog.count, &backlog.oldestMs
}

// viewMessages projects the retained messages of one channel or inbox, oldest
// first. A send stores its message before it advances head, so a snapshot
// taken during a send can list a message whose seq is above head_seq; the
// next snapshot, taken when head is written, is consistent again.
func viewMessages(stored []storedMessage) []*genview.Message {
	msgs := make([]*genview.Message, 0, len(stored))
	for _, m := range stored {
		position := messagePosition{Generation: m.generation, Anchor: m.entryID}
		msgs = append(msgs, viewMessage(m.messageEvent, position, m.sentAtMs))
	}
	return msgs
}

// viewMessage projects the saved message with the time it was stored.
func viewMessage(m messageEvent, position messagePosition, sentAt int64) *genview.Message {
	msg := &genview.Message{
		Seq:      m.Seq,
		Sender:   m.Sender,
		Text:     m.Text,
		SentAtMs: sentAt,
		Position: &genview.MessagePosition{Generation: position.Generation, Anchor: position.Anchor},
	}
	if m.Reply.complete() {
		msg.ReplyPosition = &genview.MessagePosition{
			Generation: m.Reply.Position.Generation, Anchor: m.Reply.Position.Anchor,
		}
	}
	if m.Standalone {
		msg.Standalone = &m.Standalone
	}
	if m.ReplyTo > 0 {
		msg.ReplyTo = &m.ReplyTo
	}
	if m.ReplyToSender != "" {
		msg.ReplyToSender = &m.ReplyToSender
	}
	if m.Human || m.Model == serviceModel {
		msg.Human = &m.Human
	}
	if m.Model != "" {
		msg.Model = &m.Model
	}
	if m.Gone != "" {
		msg.Gone = &m.Gone
		msg.LastSeenUnix = &m.LastSeenUnix
	}
	if d := m.Departure; d != nil {
		msg.Departure = &genview.DepartureRequestEvent{RequestID: d.RequestID, Handle: d.Handle, State: d.State}
	}
	return msg
}

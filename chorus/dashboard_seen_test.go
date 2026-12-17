package chorus_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
	"goa.design/pulse/streaming"
	"goa.design/pulse/streaming/options"

	"github.com/goadesign/chorus/chorus"
	genviewsrv "github.com/goadesign/chorus/gen/http/view/server"
)

// TestDashboardSeenScopesPositionsToViewerAndConversation exercises the HTTP
// view and acknowledgement against two Chorus replicas sharing one Redis.
// Sidebar counts include information, replies to trimmed posts, and @all.
func TestDashboardSeenScopesPositionsToViewerAndConversation(t *testing.T) {
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithStreamMaxLen(8)})
	const swarm, viewer = "sidebar", "maria"
	first, second := c.replicas[0].httpServer.URL, c.replicas[1].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	leaver := c.newAgent(0, swarm, "qa")
	otherPeer := c.newAgent(0, swarm, "Lead")
	join := map[string]any{"channels": []string{"#review"}}
	for _, agent := range []*emulatedAgent{lead, leaver} {
		agent.call("join", join)
	}
	otherPeer.call("who", nil)
	postLocalMessage(t, first, swarm, viewer, "human", "#review", "topic author", "")
	lead.send("#review", "@Maria the figures are in", 0)
	lead.send("#review", "@all status update", 0)
	postLocalMessage(t, first, swarm, viewer, "human", "#review", "@maria my notes", "")
	lead.call("send", map[string]any{"to": "#review", "text": "@maria latest plan", "pin": true})
	reply := lead.send("#review", "Reply with no mention", 1)
	lead.send("#review", "@qa please read this", 0)
	lead.send("#review", "ordinary progress", 0)
	leaver.call("leave", join) // The departure trims the original post at sequence 1.
	lead.send("@maria", "first incoming", 0)
	otherPeer.send("@maria", "other exact sender", 0)
	lead.send("@Maria", "other exact inbox", 0)
	postLocalMessage(t, first, swarm, viewer, "human", "@lead", "outbound", "")

	attn, etag := scopedDashboardView(t, first, swarm, viewer, "", http.StatusOK)
	require.Len(t, attn.Conversations, 3, "only the exact recipient can see or acknowledge an inbox's count")
	assert.Equal(t, viewer, attn.Viewer)
	channel := attn.Conversations[0]
	assert.Equal(t, "#review", channel.Position.Source)
	assert.Nil(t, channel.Position.Peer)
	assert.Equal(t, 3, channel.Count)
	assert.Equal(t, 2, channel.OldestSeq)
	assert.NotEmpty(t, channel.Position.Generation)
	assert.Equal(t, "@maria", attn.Conversations[1].Position.Source)
	assert.Equal(t, "Lead", *attn.Conversations[1].Position.Peer)
	assert.Equal(t, 2, attn.Conversations[1].OldestSeq)
	assert.Equal(t, "lead", *attn.Conversations[2].Position.Peer)
	assert.Equal(t, 1, attn.Conversations[2].OldestSeq)
	assert.Equal(t, 1, attn.Conversations[1].Count)
	assert.Equal(t, 1, attn.Conversations[2].Count)
	casePeer, _ := scopedDashboardView(t, first, swarm, "Maria", "", http.StatusOK)
	require.Len(t, casePeer.Conversations, 2)
	assert.Equal(t, "@Maria", casePeer.Conversations[1].Position.Source)
	assert.Equal(t, "invalid_position", acknowledgeConversation(t, first, swarm, viewer,
		casePeer.Conversations[1], http.StatusBadRequest))
	other, otherETag := scopedDashboardView(t, first, swarm, "visitor", "", http.StatusOK)
	require.Len(t, other.Conversations, 1)
	assert.Equal(t, 3, other.Conversations[0].OldestSeq, "the @all post addresses a visitor")
	assert.NotEqual(t, etag, otherETag)
	view, unscopedETag := getView(t, first, swarm, "", 0, http.StatusOK)
	assert.NotEqual(t, etag, unscopedETag)
	retained := view.Channels[0].Messages
	require.Len(t, retained, 8)
	assert.Equal(t, 2, retained[0].Seq, "the reply's parent is no longer in the channel")
	assert.Equal(t, viewer, retained[reply.seq-2].ReplyToSender)
	// Acknowledging this conversation changes neither another person's ETag
	// nor the agent state (including head, membership, cursor and wake keys).
	stateKey := "map:chorus:" + swarm + ":state:content"
	channelKey, dmKey := "seen:entries:maria:#review", "seen:entries:maria:@maria:lead"
	before, err := c.rdb.HGetAll(t.Context(), stateKey).Result()
	require.NoError(t, err)
	assert.NotContains(t, before, channelKey)
	assert.NotContains(t, before, dmKey)
	assert.Empty(t, acknowledgeConversation(t, second, swarm, viewer, channel, http.StatusNoContent))
	assert.Empty(t, acknowledgeConversation(t, second, swarm, viewer, attn.Conversations[2], http.StatusNoContent))
	after, err := c.rdb.HGetAll(t.Context(), stateKey).Result()
	require.NoError(t, err)
	assert.NotEmpty(t, after[channelKey])
	assert.NotEmpty(t, after[dmKey])
	for _, key := range []string{channelKey, dmKey, "=kind", "=rev"} {
		delete(before, key)
		delete(after, key)
	}
	assert.Equal(t, before, after)
	getView(t, first, swarm, unscopedETag, 0, http.StatusNotModified)
	scopedDashboardView(t, first, swarm, "visitor", otherETag, http.StatusNotModified)
	remaining, refreshed := scopedDashboardView(t, second, swarm, viewer, etag, http.StatusOK)
	require.Len(t, remaining.Conversations, 1)
	assert.Equal(t, attn.Conversations[1:2], remaining.Conversations)
	assert.NotEqual(t, etag, refreshed)
	same, _ := scopedDashboardView(t, first, swarm, viewer, etag, http.StatusOK, "?wait=5")
	assert.Equal(t, remaining, same, "both replicas serve the same person's positions")

	newer := lead.send("#review", "@maria the new report is ready", 0)
	later, _ := scopedDashboardView(t, first, swarm, viewer, "", http.StatusOK)
	require.Len(t, later.Conversations, 2)
	assert.Equal(t, 1, later.Conversations[0].Count)
	assert.Equal(t, newer.seq, later.Conversations[0].OldestSeq)
	acknowledgeConversation(t, second, swarm, viewer, later.Conversations[0], http.StatusNoContent)
	acknowledgeConversation(t, first, swarm, viewer, channel, http.StatusNoContent)
	final, _ := scopedDashboardView(t, first, swarm, viewer, "", http.StatusOK)
	assert.Equal(t, remaining, final, "the later request cannot lower a saved position")
}

// TestDashboardSeenPreservesGapsAndEarlierReads checks a new reader, an older
// tab submitting a watermark, and a reopened reader on a different replica.
func TestDashboardSeenPreservesGapsAndEarlierReads(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, viewer, channel = "seen-gaps", "viewer", "#review"
	first, second := c.replicas[0].httpServer.URL, c.replicas[1].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	lead.call("join", map[string]any{"channels": []string{channel}})
	lead.send(channel, "@viewer seen before update", 0)
	hidden := lead.send(channel, "@viewer hidden by a filter", 0)
	visible := lead.send(channel, "@viewer visible in the result", 0)
	initial, _ := scopedDashboardView(t, first, swarm, viewer, "", http.StatusOK)
	require.Len(t, initial.Conversations, 1)
	conv := initial.Conversations[0]
	require.Len(t, conv.Unseen, 3)
	legacy := fmt.Sprintf("%s:%d:%s", conv.Position.Generation, conv.Unseen[0].Seq, conv.Unseen[0].Anchor)
	state, err := rmap.Join(t.Context(), "chorus:"+swarm+":state", c.rdb)
	require.NoError(t, err)
	defer state.Close()
	_, err = state.SetAndWait(t.Context(), "seen:viewer:#review", legacy)
	require.NoError(t, err)

	projected, etag := scopedDashboardView(t, first, swarm, viewer, "", http.StatusOK)
	require.Len(t, projected.Conversations, 1)
	conv = projected.Conversations[0]
	require.Len(t, conv.Unseen, 2)
	sendSeenRequest(t, first, swarm, viewer, map[string]any{"position": map[string]any{
		"source": channel, "generation": conv.Position.Generation,
		"through": conv.Unseen[1].Seq, "anchor": conv.Unseen[1].Anchor,
	}}, http.StatusBadRequest)
	scopedDashboardView(t, first, swarm, viewer, etag, http.StatusNotModified)
	acknowledgeEntries(t, first, swarm, viewer, conv.Position, conv.Unseen[1:], http.StatusNoContent)
	after, afterETag := scopedDashboardView(t, second, swarm, viewer, etag, http.StatusOK, "?wait=5")
	require.Len(t, after.Conversations, 1)
	assert.Equal(t, 1, after.Conversations[0].Count)
	assert.Equal(t, hidden.seq, after.Conversations[0].OldestSeq)
	assert.Equal(t, visible.seq, conv.Unseen[1].Seq)
	assert.Equal(t, legacy, c.rdb.HGet(t.Context(), "map:chorus:"+swarm+":state:content", "seen:viewer:#review").Val())

	acknowledgeEntries(t, second, swarm, viewer, conv.Position, conv.Unseen[0:1], http.StatusNoContent)
	final, _ := scopedDashboardView(t, first, swarm, viewer, afterETag, http.StatusOK, "?wait=5")
	assert.Empty(t, final.Conversations)
	acknowledgeEntries(t, first, swarm, viewer, conv.Position, conv.Unseen[1:], http.StatusNoContent)
	final, _ = scopedDashboardView(t, second, swarm, viewer, "", http.StatusOK)
	assert.Empty(t, final.Conversations, "retry cannot restore the old gap or erase prior evidence")

	lead.send(channel, "@viewer still unseen when the retention window moves", 0)
	lead.send(channel, "@viewer recently seen", 0)
	beforeTrim, _ := scopedDashboardView(t, first, swarm, viewer, "", http.StatusOK)
	conv = beforeTrim.Conversations[0]
	require.Len(t, conv.Unseen, 2)
	acknowledgeEntries(t, first, swarm, viewer, conv.Position, conv.Unseen[1:], http.StatusNoContent)
	streamKey := "pulse:stream:chorus:" + swarm + ":chan:review"
	require.NoError(t, c.rdb.XTrimMaxLen(t.Context(), streamKey, 1).Err())
	quiet, _ := scopedDashboardView(t, second, swarm, viewer, "", http.StatusOK)
	assert.Empty(t, quiet.Conversations, "a quiet trim removes the expired unseen entry and keeps the retained receipt")
	lead.send(channel, "@viewer after retention", 0)
	afterTrim, _ := scopedDashboardView(t, second, swarm, viewer, "", http.StatusOK)
	require.Len(t, afterTrim.Conversations, 1)
	assert.Equal(t, 1, afterTrim.Conversations[0].Count)
	acknowledgeConversation(t, second, swarm, viewer, afterTrim.Conversations[0], http.StatusNoContent)
	stored := c.rdb.HGet(t.Context(), "map:chorus:"+swarm+":state:content", "seen:entries:viewer:#review").Val()
	_, receipts, found := strings.Cut(stored, ":")
	require.True(t, found)
	assert.Len(t, strings.Fields(receipts), 2, "only retained exact entry identifiers remain after another acknowledgement")
}

// TestDashboardSeenDistinguishesHumanHandleSpellings checks channel authors
// and reply recipients by their registered handles. Text mentions still
// address both spellings.
func TestDashboardSeenDistinguishesHumanHandleSpellings(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm, channel = "seen-human-case", "#review"
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	lead.call("join", map[string]any{"channels": []string{channel}})
	broadcast := postLocalMessage(t, base, swarm, "maria", "human", channel, "@all results are in", "")
	upperPost := postLocalMessage(t, base, swarm, "Maria", "human", channel, "The next topic", "")
	lead.send(channel, "Can @all review @maria's draft?", upperPost.Seq)
	lead.send(channel, "Can @maria review this?", 999)
	mention := lead.send(channel, "@mArIa the figures are ready", 0)

	lower, lowerETag := scopedDashboardView(t, base, swarm, "maria", "", http.StatusOK)
	require.Len(t, lower.Conversations, 1)
	assert.Equal(t, 1, lower.Conversations[0].Count, "only the written mention is addressed to maria")
	assert.Equal(t, mention.seq, lower.Conversations[0].OldestSeq)
	upper, _ := scopedDashboardView(t, base, swarm, "Maria", "", http.StatusOK)
	require.Len(t, upper.Conversations, 1)
	assert.Equal(t, 3, upper.Conversations[0].Count, "Maria receives the broadcast, exact reply and written mention")
	assert.Equal(t, broadcast.Seq, upper.Conversations[0].OldestSeq)

	acknowledgeConversation(t, base, swarm, "Maria", upper.Conversations[0], http.StatusNoContent)
	scopedDashboardView(t, base, swarm, "maria", lowerETag, http.StatusNotModified)
	seen, _ := scopedDashboardView(t, base, swarm, "Maria", "", http.StatusOK)
	assert.Empty(t, seen.Conversations)
}

// TestDashboardSeenFollowsAgentRegistration verifies that a person can see
// and acknowledge a conversation before posting under an agent's name once
// that agent left, but not while the agent is dormant: a dormant agent is
// still registered and keeps its name until it leaves.
func TestDashboardSeenFollowsAgentRegistration(t *testing.T) {
	for _, tc := range []struct {
		name  string
		leave bool
	}{
		{name: "left", leave: true},
		{name: "dormant"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
			const swarm, viewer, channel = "seen-former-agent", "you", "#review"
			base := c.replicas[0].httpServer.URL
			lead := c.newAgent(0, swarm, "lead")
			previous := c.newAgent(0, swarm, viewer)
			join := map[string]any{"channels": []string{channel}}
			lead.call("join", join)
			previous.call("join", join)
			lead.send(channel, "@all progress update", 0)
			if tc.leave {
				previous.call("leave", join)
			} else {
				c.advanceClock(90 * time.Second)
				lead.call("read", nil)
				c.advanceClock(90 * time.Second)
			}
			witness, _ := scopedDashboardView(t, base, swarm, "witness", "", http.StatusOK)
			require.Len(t, witness.Conversations, 1)
			if !tc.leave {
				acknowledgeConversation(t, base, swarm, viewer, witness.Conversations[0], http.StatusBadRequest)
				previous.call("leave", join)
			}

			t.Run("view", func(t *testing.T) {
				view, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
				require.Len(t, view.Conversations, 1)
				assert.Equal(t, 1, view.Conversations[0].Count)
			})
			t.Run("acknowledge", func(t *testing.T) {
				acknowledgeConversation(t, base, swarm, viewer, witness.Conversations[0], http.StatusNoContent)
				view, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
				assert.Empty(t, view.Conversations)
			})
		})
	}
}

// TestDashboardSeenUpdatesAnAlreadyWaitingReplica checks that a dashboard
// acknowledgement releases a conditional poll and leaves the agent's message unread.
func TestDashboardSeenUpdatesAnAlreadyWaitingReplica(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm, viewer = "seen-poll", "viewer"
	first, second := c.replicas[0].httpServer.URL, c.replicas[1].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	join := map[string]any{"channels": []string{"#review"}}
	lead.call("join", join)
	reader := c.newAgent(0, swarm, "reader")
	reader.call("join", join)
	const message = "@reader @viewer an update"
	lead.send("#review", message, 0)
	initial, etag := scopedDashboardView(t, second, swarm, viewer, "", http.StatusOK)
	require.Len(t, initial.Conversations, 1)
	ctx := t.Context()

	// The view subscribes before loading the first stream. Wait for that
	// read to begin and give the initial request a chance to finish building.
	started := make(chan struct{})
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:review", func() { close(started) })
	pollCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(pollCtx, http.MethodGet, second+"/swarms/"+swarm+"/view?wait=25", nil)
	require.NoError(t, err)
	req.Header.Set("Chorus-Viewer", viewer)
	req.Header.Set("If-None-Match", etag)
	poll := make(chan struct {
		response *http.Response
		err      error
	}, 1)
	go func() {
		res, err := http.DefaultClient.Do(req)
		poll <- struct {
			response *http.Response
			err      error
		}{res, err}
	}()
	select {
	case <-started:
	case <-pollCtx.Done():
		t.Fatal("poll did not reach its initial stream read")
	}
	select {
	case result := <-poll:
		if result.response != nil {
			result.response.Body.Close()
		}
		t.Fatalf("poll returned before the acknowledgement: %v", result.err)
	case <-time.After(100 * time.Millisecond):
	}
	acknowledgeConversation(t, first, swarm, viewer, initial.Conversations[0], http.StatusNoContent)
	result := <-poll
	require.NoError(t, result.err, "the other replica should see the changed count within this poll")
	defer result.response.Body.Close()
	require.Equal(t, http.StatusOK, result.response.StatusCode)
	var doc genviewsrv.ViewResponseBody
	require.NoError(t, json.NewDecoder(result.response.Body).Decode(&doc))
	require.NotNil(t, doc.Attention)
	assert.Empty(t, doc.Attention.Conversations)
	assert.NotEqual(t, etag, result.response.Header.Get("ETag"))

	// A second browser still has the snapshot from before the change. Its
	// next wait starts after the notification and returns on the old ETag.
	gapCtx, cancelGap := context.WithTimeout(ctx, 3*time.Second)
	defer cancelGap()
	afterGap, err := http.DefaultClient.Do(req.Clone(gapCtx))
	require.NoError(t, err)
	defer afterGap.Body.Close()
	require.Equal(t, http.StatusOK, afterGap.StatusCode)
	assert.Equal(t, result.response.Header.Get("ETag"), afterGap.Header.Get("ETag"))

	assert.Contains(t, reader.call("read", map[string]any{"mentions_only": true}), message)
}

// TestDashboardSeenRejectsUnpublishedAndRecreatedPositions distinguishes a
// stream entry from its published head and a replacement channel from its old
// stream, even when both incarnations have identical message numbers.
func TestDashboardSeenRejectsUnpublishedAndRecreatedPositions(t *testing.T) {
	const swarm, viewer = "recreated-sidebar", "viewer"
	const length, ttl = 8, time.Hour
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithStreamMaxLen(length), chorus.WithSwarmTTL(ttl)})
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	join := map[string]any{"channels": []string{"#review"}}
	lead.call("join", join)
	assert.Equal(t, 1, lead.send("#review", "@viewer first", 0).seq)
	stream, err := streaming.NewStream("chorus:"+swarm+":chan:review", c.rdb,
		options.WithStreamMaxLen(length), options.WithStreamSlidingTTL(ttl))
	require.NoError(t, err)
	provisional, err := stream.Add(t.Context(), "msg", []byte(`{"seq":2,"sender":"lead","text":"@viewer stored but not published"}`))
	require.NoError(t, err)
	first, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, first.Conversations, 1)
	old := first.Conversations[0]
	assert.Equal(t, 1, old.Count)
	assert.Equal(t, 1, old.OldestSeq)
	acknowledgeEntries(t, base, swarm, viewer, old.Position,
		[]*genviewsrv.DashboardMessageResponseBody{{Seq: 2, Anchor: provisional}}, http.StatusNoContent)
	unchanged, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	assert.Equal(t, first, unchanged)
	acknowledgeConversation(t, base, swarm, viewer, old, http.StatusNoContent)
	read, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	assert.Empty(t, read.Conversations)

	// A last-member leave purges this channel's seen field and leaves the
	// same viewer's independent incoming conversation intact.
	lead.send("@viewer", "a separate conversation", 0)
	inbox, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, inbox.Conversations, 1)
	acknowledgeConversation(t, base, swarm, viewer, inbox.Conversations[0], http.StatusNoContent)
	stateKey := "map:chorus:" + swarm + ":state:content"
	require.True(t, c.rdb.HExists(t.Context(), stateKey, "seen:entries:viewer:#review").Val())
	lead.call("leave", join)
	assert.False(t, c.rdb.HExists(t.Context(), stateKey, "seen:entries:viewer:#review").Val())
	assert.True(t, c.rdb.HExists(t.Context(), stateKey, "seen:entries:viewer:@viewer:lead").Val())
	lead.call("join", join)
	assert.Equal(t, 1, lead.send("#review", "@viewer replacement channel", 0).seq)
	replaced, etag := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, replaced.Conversations, 1)
	assert.NotEqual(t, old.Position.Generation, replaced.Conversations[0].Position.Generation)
	assert.Equal(t, old.OldestSeq, replaced.Conversations[0].OldestSeq)
	acknowledgeConversation(t, base, swarm, viewer, old, http.StatusNoContent)
	scopedDashboardView(t, base, swarm, viewer, etag, http.StatusNotModified)
	acknowledgeConversation(t, base, swarm, viewer, replaced.Conversations[0], http.StatusNoContent)
	read, _ = scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	assert.Empty(t, read.Conversations)
}

// TestDashboardSeenIgnoresExpiredAndTrimmedAnchors covers entry loss without
// a channel purge. Pulse can keep the same generation after the stream's
// Redis data expires and Chorus can also reuse the same sequence number.
func TestDashboardSeenIgnoresExpiredAndTrimmedAnchors(t *testing.T) {
	const swarm, viewer = "expired-sidebar", "viewer"
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithStreamMaxLen(2)})
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	join := map[string]any{"channels": []string{"#review"}}
	lead.call("join", join)
	assert.Equal(t, 1, lead.send("#review", "@viewer before expiry", 0).seq)
	old, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, old.Conversations, 1)
	previous := old.Conversations[0]
	acknowledgeConversation(t, base, swarm, viewer, previous, http.StatusNoContent)

	// Expire the swarm content and stream while keeping Pulse's stream
	// lifecycle and the copy of the position the browser already received.
	ctx := t.Context()
	for _, key := range []string{"map:chorus:" + swarm + ":state:content", "pulse:stream:chorus:" + swarm + ":chan:review"} {
		expired, err := c.rdb.PExpireAt(ctx, key, time.Unix(1, 0)).Result()
		require.NoError(t, err)
		require.True(t, expired)
	}
	c.advanceClock(24 * time.Hour)
	lead.call("join", join)
	assert.Equal(t, previous.OldestSeq, lead.send("#review", "@viewer after expiry", 0).seq)
	current, etag := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, current.Conversations, 1)
	replacement := current.Conversations[0]
	assert.Equal(t, previous.Position.Generation, replacement.Position.Generation)
	assert.NotEqual(t, previous.Unseen[0].Anchor, replacement.Unseen[0].Anchor)
	acknowledgeConversation(t, base, swarm, viewer, previous, http.StatusNoContent)
	scopedDashboardView(t, base, swarm, viewer, etag, http.StatusNotModified)
	acknowledgeConversation(t, base, swarm, viewer, replacement, http.StatusNoContent)
	read, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	assert.Empty(t, read.Conversations)

	second := lead.send("#review", "@viewer unacknowledged update", 0)
	lead.send("#review", "passive update trimming the prior anchor", 0)
	trimmed, etag := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, trimmed.Conversations, 1)
	assert.Equal(t, 1, trimmed.Conversations[0].Count)
	assert.Equal(t, second.seq, trimmed.Conversations[0].OldestSeq)
	acknowledgeConversation(t, base, swarm, viewer, replacement, http.StatusNoContent)
	scopedDashboardView(t, base, swarm, viewer, etag, http.StatusNotModified)
}

// TestDashboardSeenUsesSwarmRetention exercises the ordinary swarm-map
// deadline and verifies that a malformed position can be replaced.
func TestDashboardSeenUsesSwarmRetention(t *testing.T) {
	const swarm, viewer = "seen-expiry", "viewer"
	const ttl = time.Hour
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithSwarmTTL(ttl)})
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	join := map[string]any{"channels": []string{"#review"}}
	lead.call("join", join)
	lead.send("#review", "@viewer an update", 0)
	before, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, before.Conversations, 1)
	acknowledgeConversation(t, base, swarm, viewer, before.Conversations[0], http.StatusNoContent)
	key := "map:chorus:" + swarm + ":state:content"
	ctx := t.Context()
	require.NoError(t, c.rdb.PExpire(ctx, key, ttl/4).Err())
	shortDeadline, err := c.rdb.PExpireTime(ctx, key).Result()
	require.NoError(t, err)
	scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	assert.Equal(t, shortDeadline, c.rdb.PExpireTime(ctx, key).Val(), "GET does not extend retention")

	lead.send("#review", "@viewer the next update", 0)
	assert.Greater(t, c.rdb.PExpireTime(ctx, key).Val(), shortDeadline)
	latest, etag := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	require.Len(t, latest.Conversations, 1)
	assert.Equal(t, 1, latest.Conversations[0].Count, "the first update remains acknowledged")
	state, err := rmap.Join(ctx, "chorus:"+swarm+":state", c.rdb)
	require.NoError(t, err)
	defer state.Close()
	_, err = state.SetAndWait(ctx, "seen:entries:viewer:#review", "damaged")
	require.NoError(t, err)
	damaged, _ := scopedDashboardView(t, base, swarm, viewer, etag, http.StatusOK, "?wait=5")
	require.Len(t, damaged.Conversations, 1)
	assert.Equal(t, 2, damaged.Conversations[0].Count)
	acknowledgeConversation(t, base, swarm, viewer, damaged.Conversations[0], http.StatusNoContent)
	repaired, _ := scopedDashboardView(t, base, swarm, viewer, "", http.StatusOK)
	assert.Empty(t, repaired.Conversations)
}

// TestDashboardSeenEnforcesTheLocalHumanBoundary exercises the generated
// routes and both the remote-peer rule and the application-level errors.
func TestDashboardSeenEnforcesTheLocalHumanBoundary(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "seen-boundary"
	base := c.replicas[0].httpServer.URL
	api := c.newAgent(0, swarm, "api")
	api.call("join", map[string]any{"channels": []string{"#review"}})
	api.send("@visitor", "before the visitor first posts", 0)
	view, _ := scopedDashboardView(t, base, swarm, "visitor", "", http.StatusOK)
	require.Len(t, view.Conversations, 1)
	conversation := view.Conversations[0]
	position := conversation.Position
	_, publicETag := getView(t, base, swarm, "", 0, http.StatusOK)
	for _, viewer := range []string{"ALL", "API"} {
		res := viewRequest(t, base+"/swarms/"+swarm+"/view", func(r *http.Request) {
			r.Header.Set("Chorus-Viewer", viewer)
		})
		var doc genviewsrv.ViewResponseBody
		decodeErr := json.NewDecoder(res.Body).Decode(&doc)
		require.NoError(t, res.Body.Close())
		assert.Equal(t, http.StatusOK, res.StatusCode)
		require.NoError(t, decodeErr)
		assert.Equal(t, publicETag, res.Header.Get("ETag"))
		assert.Nil(t, doc.Attention)
		require.Len(t, doc.Agents, 1, "the roster lets the browser resolve the person again")
		assert.Equal(t, "api", doc.Agents[0].Handle)

		ch := genviewsrv.SeenPositionResponseBody{Source: "#review", Generation: position.Generation}
		assert.Equal(t, "invalid_viewer", acknowledgeEntries(t, base, swarm, viewer, &ch, conversation.Unseen, http.StatusConflict))
	}
	for _, bad := range []genviewsrv.SeenPositionResponseBody{
		{Source: "@visitor", Generation: position.Generation},
		{Source: "@elsewhere", Peer: position.Peer, Generation: position.Generation},
		{Source: "#review", Peer: position.Peer, Generation: position.Generation},
	} {
		assert.Equal(t, "invalid_position", acknowledgeEntries(t, base, swarm, "visitor", &bad, conversation.Unseen, http.StatusBadRequest))
	}
	otherPeer := "other"
	wrongPeer := *position
	wrongPeer.Peer = &otherPeer
	assert.Equal(t, "invalid_position", acknowledgeEntries(t, base, swarm, "visitor", &wrongPeer, conversation.Unseen, http.StatusBadRequest))
	acknowledgeConversation(t, base, swarm, "", conversation, http.StatusBadRequest)
	acknowledgeConversation(t, base, swarm, "visitor", conversation, http.StatusNoContent)
	seen, _ := scopedDashboardView(t, base, swarm, "visitor", "", http.StatusOK)
	assert.Empty(t, seen.Conversations, "a fallback handle does not need to register or post")

	handler := chorus.NewHTTPHandler(c.replicas[0].svc)
	for _, tt := range []struct {
		method, path, viewer string
		status               int
	}{
		{http.MethodGet, "/view", "", http.StatusOK},
		{http.MethodGet, "/view", "visitor", http.StatusForbidden},
		{http.MethodPost, "/seen", "visitor", http.StatusForbidden},
	} {
		req := httptest.NewRequest(tt.method, "http://localhost/swarms/"+swarm+tt.path, nil)
		req.RemoteAddr = "192.0.2.1:12345"
		req.Header.Set("X-Forwarded-For", "127.0.0.1")
		req.Header.Set("Chorus-Viewer", tt.viewer)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		assert.Equal(t, tt.status, res.Code)
		assert.NotContains(t, res.Body.String(), `"attention"`)
	}
}

// scopedDashboardView sends the same viewer header and optional ETag as the
// dashboard and decodes the private part of its HTTP response.
func scopedDashboardView(
	t *testing.T, base, swarm, viewer, etag string, status int, query ...string,
) (*genviewsrv.DashboardAttentionResponseBody, string) {
	t.Helper()
	res := viewRequest(t, base+"/swarms/"+swarm+"/view"+strings.Join(query, ""), func(r *http.Request) {
		r.Header.Set("Chorus-Viewer", viewer)
		if etag != "" {
			r.Header.Set("If-None-Match", etag)
		}
	})
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, status, res.StatusCode, string(raw))
	if status != http.StatusOK {
		return nil, res.Header.Get("ETag")
	}
	assert.Contains(t, strings.Join(res.Header.Values("Vary"), ","), "Chorus-Viewer")
	assert.Contains(t, res.Header.Get("Cache-Control"), "no-store")
	var doc genviewsrv.ViewResponseBody
	require.NoError(t, json.Unmarshal(raw, &doc))
	require.NotNil(t, doc.Attention)
	require.NotNil(t, doc.Attention.Conversations, "an empty count is a JSON array")
	return doc.Attention, res.Header.Get("ETag")
}

// acknowledgeConversation submits all of the displayed unseen entries in a
// conversation. Scenarios with gaps submit fewer entries via acknowledgeEntries.
func acknowledgeConversation(
	t *testing.T, base, swarm, viewer string, conv *genviewsrv.ConversationAttentionResponseBody, status int,
) string {
	t.Helper()
	return acknowledgeEntries(t, base, swarm, viewer, conv.Position, conv.Unseen, status)
}

// acknowledgeEntries sends one conversation's explicit entry list on the wire.
func acknowledgeEntries(
	t *testing.T, base, swarm, viewer string, position *genviewsrv.SeenPositionResponseBody,
	entries []*genviewsrv.DashboardMessageResponseBody, status int,
) string {
	t.Helper()
	group := map[string]any{"source": position.Source, "generation": position.Generation, "messages": entries}
	if position.Peer != nil {
		group["peer"] = *position.Peer
	}
	return sendSeenRequest(t, base, swarm, viewer, map[string]any{"conversations": []any{group}}, status)
}

// sendSeenRequest returns the typed failure name or an empty string after a 204.
func sendSeenRequest(t *testing.T, base, swarm, viewer string, payload any, status int) string {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/swarms/"+swarm+"/seen", bytes.NewReader(raw))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if viewer != "" {
		req.Header.Set("Chorus-Viewer", viewer)
	}
	res, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, status, res.StatusCode, string(body))
	if status == http.StatusNoContent {
		assert.Empty(t, body)
		return ""
	}
	var failure struct {
		Name string `json:"name"`
	}
	require.NoError(t, json.Unmarshal(body, &failure))
	return failure.Name
}

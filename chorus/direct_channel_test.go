package chorus_test

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDirectMessageBelongsToAChannel verifies which channel's view also shows
// a direct message. Without a choice, a message between two agents belongs to
// the one channel both are subscribed to; several shared channels leave it in
// none, and the sender is told which they share; a person never makes Chorus
// choose. An explicit channel or "none" decides. The sender's result, the
// recipient's delivered line, and the dashboard view name the same channel.
func TestDirectMessageBelongsToAChannel(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "placed"
	eli := c.newAgent(0, swarm, "eli")
	nora := c.newAgent(0, swarm, "nora")
	mira := c.newAgent(0, swarm, "mira")
	eli.call("join", map[string]any{"channels": []string{"#shipping", "#support"}})
	nora.call("join", map[string]any{"channels": []string{"#shipping"}})
	mira.call("join", map[string]any{"channels": []string{"#shipping", "#support", "#ops"}})
	base := c.replicas[0].httpServer.URL
	// The post subscribes sam to #shipping, so sam shares it with every agent.
	postLocalMessage(t, base, swarm, "sam", "human", "#shipping", "keep me posted", "Reviewer")

	tests := []struct {
		name        string
		to          string
		channel     string
		wantChannel string
		wantNotice  string
	}{
		{name: "one shared channel", to: "@nora", wantChannel: "#shipping"},
		{
			name:       "several shared channels",
			to:         "@mira",
			wantNotice: "! no channel: you and @mira share #shipping, #support, so this direct message appears in no channel view.",
		},
		{name: "explicit shared channel", to: "@mira", channel: "#support", wantChannel: "#support"},
		{name: "explicit none", to: "@nora", channel: "none"},
		{name: "a person never makes Chorus choose", to: "@sam"},
		{name: "explicit channel to a person", to: "@sam", channel: "#shipping", wantChannel: "#shipping"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := map[string]any{"to": tt.to, "text": "status for " + tt.name}
			if tt.channel != "" {
				args["channel"] = tt.channel
			}
			raw := eli.call("send", args)
			header, rest, _ := strings.Cut(raw, "\n")
			sent := placedSeq(t, header, tt.to, tt.wantChannel)
			if tt.wantNotice == "" {
				assert.NotContains(t, rest, "! no channel")
			} else {
				assert.Contains(t, rest, tt.wantNotice)
			}
			msg := inboxMessage(t, base, swarm, strings.TrimPrefix(tt.to, "@"), sent)
			assert.Equal(t, tt.wantChannel, deref(msg.Channel))
			if tt.to == "@sam" {
				return
			}
			recipient := map[string]*emulatedAgent{"@nora": nora, "@mira": mira}[tt.to]
			delivered := directMessages(parseWireMessages(t, recipient.call("read", map[string]any{})))
			require.Len(t, delivered, 1)
			assert.Equal(t, tt.wantChannel, delivered[0].channel)
		})
	}

	t.Run("refusals", func(t *testing.T) {
		// eli is not subscribed to #ops, and a channel post already has its channel.
		eli.callExpectingError("send", map[string]any{"to": "@mira", "text": "x", "channel": "#ops"})
		eli.callExpectingError("send", map[string]any{"to": "#shipping", "text": "x", "channel": "#shipping"})
	})
}

// TestDirectMessageLeavesARemovedChannel verifies that a direct message
// belongs to its channel only as that channel existed when it was stored. A
// message placed in a channel nobody has posted in yet shows there. Once the
// channel is removed, a channel created again under the same name shows none
// of the earlier messages: not in the view, not on a delivered line, and not
// through a person's reply to one of them.
func TestDirectMessageLeavesARemovedChannel(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "recreated"
	ivy := c.newAgent(0, swarm, "ivy")
	kai := c.newAgent(0, swarm, "kai")
	for _, ag := range []*emulatedAgent{ivy, kai} {
		ag.call("join", map[string]any{"channels": []string{"#home", "#quiet"}})
	}
	base := c.replicas[0].httpServer.URL
	postLocalMessage(t, base, swarm, "sam", "human", "#home", "here", "Reviewer")

	// Nobody has posted in #quiet, so the first send establishes its stream.
	toKai := placedSeq(t, firstLine(ivy.call("send", map[string]any{
		"to": "@kai", "text": "quiet plan", "channel": "#quiet",
	})), "@kai", "#quiet")
	toSam := placedSeq(t, firstLine(ivy.call("send", map[string]any{
		"to": "@sam", "text": "quiet question", "channel": "#quiet",
	})), "@sam", "#quiet")
	assert.Equal(t, "#quiet", deref(inboxMessage(t, base, swarm, "kai", toKai).Channel))
	original := inboxMessage(t, base, swarm, "sam", toSam)
	require.Equal(t, "#quiet", deref(original.Channel))

	// A person's reply keeps the channel of the message it answers.
	reply, _ := postMessage(t, base, swarm, map[string]any{
		"sender": "sam", "kind": "human", "to": "@ivy", "text": "yes",
		"reply_position": original.Position,
	}, http.StatusCreated)
	assert.Equal(t, "#quiet", deref(reply.Channel))

	// Both agents leave #quiet, which removes it, and ivy creates it again.
	ivy.call("leave", map[string]any{"channels": []string{"#quiet"}})
	kai.call("leave", map[string]any{"channels": []string{"#quiet"}})
	ivy.call("join", map[string]any{"channels": []string{"#quiet"}})

	delivered := directMessages(parseWireMessages(t, kai.call("read", map[string]any{})))
	require.Len(t, delivered, 1)
	assert.Equal(t, "quiet plan", delivered[0].text)
	assert.Empty(t, delivered[0].channel, "a recreated channel must not claim the message")
	assert.Nil(t, inboxMessage(t, base, swarm, "kai", toKai).Channel)

	// A post gives the new channel a generation of its own.
	ivy.send("#quiet", "fresh start", 0)
	assert.Nil(t, inboxMessage(t, base, swarm, "kai", toKai).Channel)
	assert.Nil(t, inboxMessage(t, base, swarm, "ivy", reply.Seq).Channel)

	// A reply to the earlier message no longer inherits the removed channel.
	late, _ := postMessage(t, base, swarm, map[string]any{
		"sender": "sam", "kind": "human", "to": "@ivy", "text": "still yes",
		"reply_position": original.Position,
	}, http.StatusCreated)
	assert.Nil(t, late.Channel)
}

// TestDirectMessageOutlivesAnUnavailableChannel verifies that a channel
// association is optional: when Chorus cannot read the channel a direct
// message would belong to, the message is still sent, read and answered,
// shown in no channel, while an explicitly named channel is refused before
// anything is sent. It also checks that a stale record of a handle now bound
// to another swarm never makes Chorus choose a channel.
func TestDirectMessageOutlivesAnUnavailableChannel(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "unchecked"
	eli := c.newAgent(0, swarm, "eli")
	nora := c.newAgent(0, swarm, "nora")
	eli.call("join", map[string]any{"channels": []string{"#shipping", "#support"}})
	nora.call("join", map[string]any{"channels": []string{"#shipping"}})
	base := c.replicas[0].httpServer.URL
	postLocalMessage(t, base, swarm, "sam", "human", "#shipping", "here", "Reviewer")
	unavailable := func(channel string) {
		failNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:"+strings.TrimPrefix(channel, "#")+":lifecycle")
	}

	// Stored while #support could be read: nora is not subscribed to it, so
	// only the association lookup reads it when she reads the message.
	placedSeq(t, firstLine(eli.call("send", map[string]any{
		"to": "@nora", "text": "support ticket", "channel": "#support",
	})), "@nora", "#support")
	toSam := placedSeq(t, firstLine(eli.call("send", map[string]any{
		"to": "@sam", "text": "can I close it?", "channel": "#support",
	})), "@sam", "#support")
	original := inboxMessage(t, base, swarm, "sam", toSam)
	require.Equal(t, "#support", deref(original.Channel))

	// A send without channel, from a client that predates it, is delivered.
	unavailable("#shipping")
	out := eli.call("send", map[string]any{"to": "@nora", "text": "shipping update"})
	placedSeq(t, firstLine(out), "@nora", "")
	assert.Contains(t, noticeLines(out), "! no channel: Chorus could not check which channel this direct message "+
		"belongs to, so it appears in no channel view. It was delivered, so there is nothing to send again.")

	// A channel the sender names but Chorus cannot open is refused unsent.
	unavailable("#support")
	eli.callExpectingError("send", map[string]any{"to": "@nora", "text": "not sent", "channel": "#support"})

	// nora reads both messages; the unreadable association shows no channel.
	unavailable("#support")
	delivered := directMessages(parseWireMessages(t, nora.call("read", map[string]any{})))
	require.Len(t, delivered, 2)
	assert.Equal(t, []string{"support ticket", "shipping update"}, []string{delivered[0].text, delivered[1].text})
	assert.Empty(t, delivered[0].channel, "an association that cannot be checked must not be shown")
	assert.Empty(t, delivered[1].channel)

	// sam's answer to the original is sent, in no channel.
	unavailable("#support")
	reply, _ := postMessage(t, base, swarm, map[string]any{
		"sender": "sam", "kind": "human", "to": "@eli", "text": "yes, close it",
		"reply_position": original.Position,
	}, http.StatusCreated)
	assert.Nil(t, reply.Channel)

	// ari still shares #shipping with eli in this swarm's records, but ari's
	// handle is now bound to another swarm, as an older server could leave it.
	ari := c.newAgent(0, swarm, "ari")
	ari.call("join", map[string]any{"channels": []string{"#shipping"}})
	require.NoError(t, c.rdb.HSet(t.Context(), "chorus:agents", "ari", "elsewhere").Err())
	placedSeq(t, firstLine(eli.call("send", map[string]any{"to": "@ari", "text": "still there?"})), "@ari", "")
}

// placedSeq checks a send's first result line, "sent <to>#<seq>" followed by
// " (<channel>)" when the message belongs to one, and returns the sequence.
func placedSeq(t *testing.T, header, to, channel string) int {
	t.Helper()
	rest, ok := strings.CutPrefix(header, "sent "+to+"#")
	require.True(t, ok, "unexpected send header %q", header)
	seq, suffix, _ := strings.Cut(rest, " ")
	if channel == "" {
		assert.Empty(t, suffix, "header %q", header)
	} else {
		assert.Equal(t, "("+channel+")", suffix, "header %q", header)
	}
	n, err := strconv.Atoi(seq)
	require.NoError(t, err, "header %q", header)
	return n
}

// inboxMessage returns message seq of recipient's inbox in the dashboard view.
func inboxMessage(t *testing.T, base, swarm, recipient string, seq int) viewMsg {
	t.Helper()
	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	for _, inbox := range doc.Inboxes {
		if inbox.Recipient != recipient {
			continue
		}
		for _, msg := range inbox.Messages {
			if msg.Seq == seq {
				return msg
			}
		}
	}
	t.Fatalf("no message %d in the inbox of %s", seq, recipient)
	return viewMsg{}
}

// directMessages keeps the delivered direct messages of msgs.
func directMessages(msgs []parsedMessage) []parsedMessage {
	return slices.DeleteFunc(msgs, func(m parsedMessage) bool { return m.target != "@me" })
}

// firstLine returns a tool result's first line.
func firstLine(raw string) string {
	line, _, _ := strings.Cut(raw, "\n")
	return line
}

// deref returns *s, or "" when s is nil.
func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

package chorus_test

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
	"goa.design/pulse/streaming"
	"goa.design/pulse/streaming/options"
)

// olderServer rewrites the Redis commands of a test cluster so that every
// message is stored the way a server older than messageEvent.ReplyToSender
// stored it: without the handle a reply answers.
type olderServer struct {
	// rewrites counts the stored values the hook changed, so a test can
	// check that its replies really were stored in the older form.
	rewrites atomic.Int64
}

// savedReplySender matches the field a current server adds to a stored reply.
var savedReplySender = regexp.MustCompile(`,"reply_to_sender":"[^"]*"`)

// TestUnreadMentionsAndDepartedMembersAreVisible follows a lead that addresses
// four members who then stop reading: one stays present and is mentioned once,
// one stays present and is replied to, mentioned and reached through @all in
// two channels, one expires with two unread mentions, and one leaves. who and
// the dashboard view must both show, for each of them, how many messages
// addressed to it it has not read and when the oldest was sent, and list the
// two that are gone with when they were last seen. A person is never counted
// and never listed as departed: Chorus does not record what a person reads,
// and a person is registered only while posting. A reply to the line that
// announced a departure addresses nobody. The counts go away when the
// member reads and start again from its read position. A returning member
// receives its pending mentions when it joins.
func TestUnreadMentionsAndDepartedMembersAreVisible(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(30 * time.Minute)})
	// Redis stamps each message with the real time, and who measures a
	// message's age on the service clock. Start that clock at the real time,
	// so that every message below is as old as the time the test advances
	// the clock by.
	c.advanceClock(time.Since(c.currentTime()))
	joined := c.currentTime()
	const swarm = "backlog"
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	db := c.newAgent(0, swarm, "db")
	qa := c.newAgent(0, swarm, "qa")
	ops := c.newAgent(0, swarm, "ops")
	lead.call("join", map[string]any{"channels": []string{"#arch", "#ops"}, "role": "Tech Lead"})
	api.call("join", map[string]any{"channels": []string{"#arch"}, "role": "API Engineer"})
	db.call("join", map[string]any{"channels": []string{"#arch", "#ops"}})
	qa.call("join", map[string]any{"channels": []string{"#arch"}, "role": "QA Engineer"})
	ops.call("join", map[string]any{"channels": []string{"#ops"}})

	postLocalMessage(t, base, swarm, "kim", "human", "#ops", "morning", "") // #ops#1
	db.send("#arch", "schema draft is up", 0)                               // #arch#1
	lead.send("#arch", "@qa please run the suite on the draft", 0)          // #arch#2
	lead.send("#arch", "which tables change?", 1)                           // #arch#3 answers @db

	// Twenty minutes later @ops leaves its only channel, which writes
	// #ops#2, and everyone but @qa and the first person calls Chorus again
	// without reading.
	c.advanceClock(20 * time.Minute)
	left := c.currentTime()
	ops.call("leave", map[string]any{"channels": []string{"#ops"}})
	for _, a := range []*emulatedAgent{api, db} {
		a.call("who", map[string]any{})
	}
	lead.send("#ops", "@db is the deploy window still noon?", 0) // #ops#3
	lead.send("#arch", "@qa any result?", 0)                     // #arch#4
	postLocalMessage(t, base, swarm, "sam", "human", "#arch", "looks good to me", "")
	lead.send("#arch", "@sam thanks. @api can you review the migration?", 0) // #arch#6
	lead.send("#ops", "@all deploy at noon", 0)                              // #ops#4

	// Another twenty minutes later the registrations of @qa and of the first
	// person have run out. The who call records that and tells #arch about
	// @qa in #arch#7, which is not a mention of anyone.
	c.advanceClock(20*time.Minute + 30*time.Second)
	who := lead.call("who", map[string]any{})
	assert.Equal(t, strings.Join([]string{
		"me: @lead (Tech Lead)",
		"present (registered):",
		"@api (API Engineer) [1 unread mention, 40m ago; no watcher or labeled terminal]",
		"@db [3 unread mentions, oldest 40m ago; no watcher or labeled terminal]",
		"@lead (Tech Lead) [no watcher or labeled terminal]",
		"human @sam",
		"departed:",
		"@ops [left, last seen 20m ago]",
		"@qa [expired, last seen 40m ago, 2 unread mentions, oldest 40m ago]",
		"channels:",
		"#arch [sub, 1 unread, head #7]",
		"#ops [sub, 0 unread, head #4]",
		"dm: 0 unread",
	}, "\n"), who)

	// The view gives the same counts, and names the oldest unread mention by
	// the time it was sent.
	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	sentAt := func(channel string, seq int) int64 {
		t.Helper()
		for _, ch := range doc.Channels {
			for _, m := range ch.Messages {
				if ch.Name == channel && m.Seq == seq {
					return m.SentAtMs
				}
			}
		}
		t.Fatalf("no message %s#%d in the view", channel, seq)
		return 0
	}
	require.Less(t, sentAt("#arch", 3), sentAt("#ops", 4), "the test needs @db's mentions sent at different times")
	type backlog struct {
		handle string
		unread int
		oldest int64
	}
	var present []backlog
	for _, a := range doc.Agents {
		b := backlog{handle: a.Handle, unread: a.UnreadMentions}
		if a.OldestUnreadMentionMs != nil {
			b.oldest = *a.OldestUnreadMentionMs
		}
		present = append(present, b)
	}
	assert.Equal(t, []backlog{
		{handle: "api", unread: 1, oldest: sentAt("#arch", 6)},
		{handle: "db", unread: 3, oldest: sentAt("#arch", 3)},
		{handle: "lead"},
		{handle: "sam"},
	}, present)
	assert.Nil(t, doc.Agents[2].OldestUnreadMentionMs, "a member with no unread mention has no oldest one")
	qaRole, model, oldestQA := "QA Engineer", "test-model", sentAt("#arch", 2)
	assert.Equal(t, []viewDeparted{
		{Handle: "ops", Gone: "left", LastSeen: left.Unix()},
		{
			Handle: "qa", Gone: "expired", LastSeen: joined.Unix(), Role: &qaRole, Model: &model,
			UnreadMentions: 2, OldestUnreadMentionMs: &oldestQA,
		},
	}, doc.Departed)

	// @lead answers the line about @qa, which addresses nobody. @api reads,
	// and @qa returns by joining the channel it never left. Its join
	// delivers the two mentions it received while away.
	lead.send("#arch", "noted, I will reassign the suite", 7)
	api.call("read", map[string]any{})
	rejoined := qa.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0})
	assert.Contains(t, joinUnreadLines(t, rejoined), "#arch#2 @lead: @qa please run the suite on the draft")
	assert.Contains(t, joinUnreadLines(t, rejoined), "#arch#4 @lead: @qa any result?")
	who = lead.call("who", map[string]any{})
	assert.Contains(t, who, "\n@api (API Engineer) [no watcher or labeled terminal]\n@db [3 unread mentions, oldest 40m ago; no watcher or labeled terminal]\n")
	assert.Contains(t, who, "\n@qa (QA Engineer) [no watcher or labeled terminal]\nhuman @sam\n"+
		"departed:\n@ops [left, last seen 20m ago]\nchannels:\n")
	assert.Equal(t, "none", qa.call("read", map[string]any{}))

	// A mention @qa has read is not counted again when the next one arrives.
	lead.send("#arch", "@qa thanks for coming back", 0)
	assert.Contains(t, lead.call("who", map[string]any{}), "\n@qa (QA Engineer) [1 unread mention, 40m ago; no watcher or labeled terminal]\n")
}

// TestUnreadMentionsCountOnlyWhatAMemberCanBeWaitingOn verifies the two kinds
// of message that are after a member's read position and still do not count
// as an unread mention of it: a message whose publication did not complete,
// which no reader has been shown, and the member's own message, here an @all
// it sent while it had more unread messages than one send returns.
func TestUnreadMentionsCountOnlyWhatAMemberCanBeWaitingOn(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "countable"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	both := map[string]any{"channels": []string{"#arch", "#busy"}}
	lead.call("join", both)
	api.call("join", both)

	// While nobody has been addressed, who answers from what the server
	// already holds: it does not read a channel's messages.
	var readArch atomic.Bool
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:arch", func() { readArch.Store(true) })
	lead.call("who", map[string]any{})
	assert.False(t, readArch.Load(), "who read #arch although nobody had an unread mention there")

	// #arch#1 is stored and recorded as addressed to @api, and then the
	// write that publishes it fails.
	failNextRedisCommand(c, "head:#arch")
	lead.callExpectingError("send", map[string]any{"to": "#arch", "text": "@api ping"})

	// @api falls 21 messages behind in #busy and then sends without reading
	// first: its send returns 20 of them and leaves its read position behind
	// its own message, #busy#22.
	for i := range 21 {
		lead.send("#busy", fmt.Sprintf("note %d", i+1), 0)
	}
	api.send("#busy", "@all I am in", 0)

	assert.Equal(t, strings.Join([]string{
		"me: @lead",
		"present (registered):",
		"@api [no watcher or labeled terminal]",
		"@lead [1 unread mention, 0s ago; no watcher or labeled terminal]",
		"channels:",
		"#arch [sub, 0 unread, head #0]",
		"#busy [sub, 1 unread, head #22]",
		"dm: 0 unread",
	}, "\n"), lead.call("who", map[string]any{}))
}

// TestReplyToTrimmedPinIsAnUnreadMention verifies that a reply to the pinned
// message counts as a mention of the pin's author after the pinned message
// itself is no longer retained: the pin keeps its author, as it does for the
// wake.
func TestReplyToTrimmedPinIsAnUnreadMention(t *testing.T) {
	for _, form := range []string{"current", "older server"} {
		t.Run(form, func(t *testing.T) {
			c := newTestCluster(t, 1, []chorus.Option{chorus.WithStreamMaxLen(5)})
			if form == "older server" {
				storeAsAnOlderServer(c)
			}
			const swarm = "trimmed-pin"
			lead := c.newAgent(0, swarm, "lead")
			api := c.newAgent(0, swarm, "api")
			arch := map[string]any{"channels": []string{"#arch"}}
			lead.call("join", arch)
			api.call("join", arch)
			lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
			for i := range 5 {
				api.send("#arch", fmt.Sprintf("progress %d", i+1), 0)
			}
			api.send("#arch", "the first part is done", 1)

			doc, _ := getView(t, c.replicas[0].httpServer.URL, swarm, "", 0, http.StatusOK)
			require.Len(t, doc.Channels, 1)
			require.Equal(t, 3, doc.Channels[0].Messages[0].Seq, "the pinned message #arch#1 must be trimmed")
			assert.Contains(t, api.call("who", map[string]any{}), "\n@lead [1 unread mention, 0s ago; no watcher or labeled terminal]\n")
		})
	}
}

// TestReplyStaysAnUnreadMentionAfterTheMessageItAnswersIsTrimmed covers a
// reply that does not spell the handle it answers. The reply is addressed to
// the sender of the message it answers, and stays so once that earlier
// message is trimmed from the channel: who, the view, and the member's own
// read must still agree that it is waiting. A later reply that an older server
// stored, whose addressee is looked up among the retained messages, must not
// cost the first reply the addressee it saved.
func TestReplyStaysAnUnreadMentionAfterTheMessageItAnswersIsTrimmed(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithStreamMaxLen(2)})
	const swarm = "trimmed-question"
	lead := c.newAgent(0, swarm, "lead")
	db := c.newAgent(0, swarm, "db")
	api := c.newAgent(0, swarm, "api")
	for _, a := range []*emulatedAgent{lead, db, api} {
		a.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	api.send("#arch", "which table first?", 0)
	lead.send("#arch", "users first", 1)
	storeAsAnOlderServer(c)
	db.send("#arch", "agreed", 2)

	doc, _ := getView(t, c.replicas[0].httpServer.URL, swarm, "", 0, http.StatusOK)
	require.Len(t, doc.Channels, 1)
	require.Equal(t, 2, doc.Channels[0].Messages[0].Seq, "the question #arch#1 must be trimmed")
	assert.Contains(t, db.call("who", map[string]any{}),
		"\n@api [1 unread mention, 0s ago; no watcher or labeled terminal]\n@db [no watcher or labeled terminal]\n@lead [1 unread mention, 0s ago; no watcher or labeled terminal]\n")
	for _, a := range doc.Agents {
		if a.Handle == "api" {
			assert.Equal(t, 1, a.UnreadMentions)
			require.NotNil(t, a.OldestUnreadMentionMs)
			assert.Equal(t, doc.Channels[0].Messages[0].SentAtMs, *a.OldestUnreadMentionMs)
		}
	}
	assert.Equal(t, "#arch#2↩#1 @lead: users first\n#arch#3↩#2 @db: agreed",
		api.call("read", map[string]any{"mentions_only": true}))
}

// TestUnreadMentionsNeverCountAMessageTheMemberCannotRead registers two
// handles that differ only in letter case. Mentions and a member's own
// messages are matched without regard to case, so a read never returns to one
// of them what the other sent. who must not report such a message as waiting.
func TestUnreadMentionsNeverCountAMessageTheMemberCannotRead(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "letter-case"
	lead := c.newAgent(0, swarm, "lead")
	lower := c.newAgent(0, swarm, "api")
	upper := c.newAgent(0, swarm, "API")
	arch := map[string]any{"channels": []string{"#arch"}}
	lead.call("join", arch)
	lower.call("join", arch)
	upper.call("join", arch)
	upper.send("#arch", "@all can you review this?", 0)
	upper.send("#arch", "@api please look", 0)

	who := lead.call("who", map[string]any{})
	assert.Contains(t, who, "\n@API [no watcher or labeled terminal]\n@api [no watcher or labeled terminal]\n@lead [1 unread mention, 0s ago; no watcher or labeled terminal]\n")
	assert.Equal(t, "none", lower.call("read", map[string]any{"mentions_only": true}))
}

// TestRepliesStoredByAnOlderServerStillCount covers the unread backlog a
// swarm carries across an upgrade. Two members answered a question without
// spelling its author's handle, and the server that stored the replies did not
// yet save whom a reply answers. The question is still retained, so who, the
// view and the member's own read must agree that both replies are waiting.
func TestRepliesStoredByAnOlderServerStillCount(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	older := storeAsAnOlderServer(c)
	const swarm = "older-replies"
	lead := c.newAgent(0, swarm, "lead")
	db := c.newAgent(0, swarm, "db")
	api := c.newAgent(0, swarm, "api")
	for _, a := range []*emulatedAgent{lead, db, api} {
		a.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	api.send("#arch", "which port does staging use?", 0)
	lead.send("#arch", "8443", 1)
	db.send("#arch", "and the firewall needs a rule", 1)
	require.EqualValues(t, 2, older.rewrites.Load(), "both replies must be stored in the older form")

	assert.Contains(t, lead.call("who", map[string]any{}), "\n@api [2 unread mentions, oldest 0s ago; no watcher or labeled terminal]\n")
	doc, _ := getView(t, c.replicas[0].httpServer.URL, swarm, "", 0, http.StatusOK)
	for _, a := range doc.Agents {
		if a.Handle == "api" {
			assert.Equal(t, 2, a.UnreadMentions)
		}
	}
	assert.Equal(t,
		"#arch#2↩#1 @lead: 8443\n#arch#3↩#1 @db: and the firewall needs a rule",
		api.call("read", map[string]any{"mentions_only": true}))
}

// TestReplyToANumberWithoutAMessageAddressesNobody covers a reply that names
// a number the channel had not reached when the reply was sent. It addressed
// nobody then. When a member later pins the message that takes that number,
// the earlier reply must not become an unread mention for that member.
func TestReplyToANumberWithoutAMessageAddressesNobody(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "reply-ahead"
	api := c.newAgent(0, swarm, "api")
	lead := c.newAgent(0, swarm, "lead")
	for _, a := range []*emulatedAgent{api, lead} {
		a.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	// A send returns at most 20 waiting messages and moves the sender's read
	// position past them only, so 20 earlier messages keep #arch#21 unread
	// for api after it sends the pin.
	for i := range 20 {
		lead.send("#arch", fmt.Sprintf("status %d", i+1), 0)
	}
	require.Equal(t, 21, lead.send("#arch", "answer to a number we do not have", 22).seq)
	pinned := api.call("send", map[string]any{"to": "#arch", "text": "Goal: ship", "pin": true})
	require.Contains(t, pinned, "sent #arch#22")
	lead.send("#arch", "@api now there is a message for you", 0)

	assert.Contains(t, lead.call("who", map[string]any{}), "\n@api [1 unread mention, 0s ago; no watcher or labeled terminal]\n")
	doc, _ := getView(t, c.replicas[0].httpServer.URL, swarm, "", 0, http.StatusOK)
	for _, a := range doc.Agents {
		if a.Handle == "api" {
			assert.Equal(t, 1, a.UnreadMentions)
		}
	}
}

// TestDamagedStoredMessageIsPassedOverAndReported verifies that one stored
// entry that cannot be decoded does not stop a swarm. who still answers and
// counts the messages it can read, and says in one closing line how many
// entries of which channel it passed over. The dashboard still shows the
// channel with its messages and the same number. A member can still leave,
// and a member whose registration ran out is still announced when somebody
// else joins, although both read the damaged channel to decide whom to wake.
// An agent can still join the damaged channel itself: it gets the messages
// that could be decoded and the same closing line.
func TestDamagedStoredMessageIsPassedOverAndReported(t *testing.T) {
	const swarm, length, ttl = "damaged-message", 8, time.Hour
	c := newTestCluster(t, 1, []chorus.Option{
		chorus.WithStreamMaxLen(length), chorus.WithSwarmTTL(ttl),
		chorus.WithOnlineWindow(2 * time.Minute),
	})
	base := c.replicas[0].httpServer.URL
	api := c.newAgent(0, swarm, "api")
	db := c.newAgent(0, swarm, "db")
	lead := c.newAgent(0, swarm, "lead")
	work := map[string]any{"channels": []string{"#work"}}
	api.call("join", work)
	db.call("join", work)
	lead.call("join", work)
	lead.send("#work", "@api release notes ready", 0)
	stream, err := streaming.NewStream("chorus:"+swarm+":chan:work", c.rdb,
		options.WithStreamMaxLen(length), options.WithStreamSlidingTTL(ttl))
	require.NoError(t, err)
	_, err = stream.Add(context.Background(), "msg", []byte("{"))
	require.NoError(t, err)

	who := lead.call("who", map[string]any{})
	assert.Contains(t, who, "@api [1 unread mention, ")
	assert.Contains(t, who, "\nnote: 1 stored message in #work could not be decoded (skipped)")

	view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	require.Len(t, view.Channels, 1)
	assert.Equal(t, 1, view.Channels[0].Undecoded)
	require.Len(t, view.Channels[0].Messages, 1)
	assert.Equal(t, "@api release notes ready", view.Channels[0].Messages[0].Text)

	// @api leaves, and @db stops calling until its registration runs out;
	// @lead stays registered and @ops joins the damaged channel afterwards.
	assert.Equal(t, "left #work", api.call("leave", work))
	c.advanceClock(90 * time.Second)
	lead.call("who", map[string]any{})
	c.advanceClock(60 * time.Second)
	ops := c.newAgent(0, swarm, "ops")
	// The join answers before it records that @db expired, so its head is the
	// line about @api.
	joined := strings.Split(ops.call("join", work), "\n")
	require.GreaterOrEqual(t, len(joined), 5, joined)
	assert.Equal(t, "joined #work (head #2)", joined[0])
	assert.Equal(t, []string{
		"#work#1 @lead: @api release notes ready",
		"#work#2 ! api left #work",
		"note: 1 stored message in #work could not be decoded (skipped)",
	}, joined[2:5], "the tail holds what could be decoded and ends with the note")

	view, _ = getView(t, base, swarm, "", 0, http.StatusOK)
	gone := map[string]string{}
	for _, ch := range view.Channels {
		if ch.Name != "#work" {
			continue
		}
		assert.Equal(t, 1, ch.Undecoded)
		for _, msg := range ch.Messages {
			if msg.Gone != nil {
				gone[msg.Sender] = *msg.Gone
			}
		}
	}
	assert.Equal(t, map[string]string{"api": "left", "db": "expired"}, gone)
}

// TestMembersReadAndSendPastADamagedStoredMessage verifies that a member of
// a channel whose history holds an entry that cannot be decoded keeps working
// there. A send first collects the sender's unread messages from every
// channel, so before this the member could neither read nor send anywhere.
// It now reads the messages around the entry, sends to another channel, and
// replies to a message stored before the entry.
func TestMembersReadAndSendPastADamagedStoredMessage(t *testing.T) {
	const swarm, length, ttl = "damaged-read", 8, time.Hour
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithStreamMaxLen(length), chorus.WithSwarmTTL(ttl)})
	ctx := context.Background()
	api := c.newAgent(0, swarm, "api")
	lead := c.newAgent(0, swarm, "lead")
	both := map[string]any{"channels": []string{"#work", "#other"}}
	api.call("join", both)
	lead.call("join", both)
	stream, err := streaming.NewStream("chorus:"+swarm+":chan:work", c.rdb,
		options.WithStreamMaxLen(length), options.WithStreamSlidingTTL(ttl))
	require.NoError(t, err)

	lead.send("#work", "first", 0)
	_, err = stream.Add(ctx, "msg", []byte("{"))
	require.NoError(t, err)
	lead.send("#work", "second", 0)

	sent := api.send("#other", "hello", 0)
	assert.Equal(t, "#other", sent.target)
	require.Len(t, sent.unread, 2, "the send returns what the sender had not read in #work")
	assert.Equal(t, "#work#1 @lead: first", sent.unread[0].raw)
	assert.Equal(t, "#work#2 @lead: second", sent.unread[1].raw)

	lead.call("read", map[string]any{})
	assert.Equal(t, 3, api.send("#work", "on it", 1).seq)
	assert.Equal(t, "#work#3↩#1 @api: on it", lead.call("read", map[string]any{"mentions_only": true}),
		"a reply to a message stored before the entry reaches its author")

	assert.Equal(t, "none", api.call("read", map[string]any{}), "nothing is delivered twice")
}

// TestUndecodableEntryCannotMoveAReadPastARecreatedChannel verifies that a
// read position only moves to the number of a message the read decoded. A
// read takes the channel's head (5) and then fetches the stored entries. In
// between, the channel is removed and created again, and its new history
// holds message 1 and an entry that cannot be decoded. Treating the entry as
// the reason why nothing up to the old head was found would put the position
// at 5, and the member would never be given message 2 of the new channel.
func TestUndecodableEntryCannotMoveAReadPastARecreatedChannel(t *testing.T) {
	const swarm = "recreated-history"
	c := newTestCluster(t, 1, nil)
	lead, api := c.newAgent(0, swarm, "lead"), c.newAgent(0, swarm, "api")
	work := map[string]any{"channels": []string{"#work"}}
	lead.call("join", work)
	api.call("join", work)
	for range 5 {
		lead.send("#work", "old channel", 0)
	}

	var replaced bool
	beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:work:lifecycle", func() {
		replaced = true
		api.call("leave", work)
		lead.call("leave", work)
		api.call("join", work)
		lead.call("join", work)
		assert.Equal(t, 1, lead.send("#work", "first in the recreated channel", 0).seq)
		stream, err := streaming.NewStream("chorus:"+swarm+":chan:work", c.rdb)
		require.NoError(t, err)
		_, err = stream.Add(context.Background(), "msg", []byte("{"))
		require.NoError(t, err)
	})
	api.call("read", map[string]any{"from": "#work"})
	require.True(t, replaced, "the channel must be replaced after the read took its head")
	assert.Equal(t, 2, lead.send("#work", "second in the recreated channel", 0).seq)
	assert.Equal(t, "#work#2 @lead: second in the recreated channel", api.call("read", map[string]any{"from": "#work"}))
}

// TestDamagedPinDoesNotStopADeparture verifies that a stored pin that cannot
// be decoded names no author to wake and nothing more. The damaged pin here
// is valid JSON with one field of the wrong type, so decoding fails after it
// has read a sender: the member that leaves still leaves, the channel is
// still told, the sender that was waiting on the member is woken, and the
// member the damaged pin names is not.
func TestDamagedPinDoesNotStopADeparture(t *testing.T) {
	const swarm = "damaged-pin"
	c := newTestCluster(t, 1, nil)
	base := c.replicas[0].httpServer.URL
	ctx := context.Background()
	api := c.newAgent(0, swarm, "api")
	lead := c.newAgent(0, swarm, "lead")
	qa := c.newAgent(0, swarm, "qa")
	work := map[string]any{"channels": []string{"#work"}}
	for _, a := range []*emulatedAgent{api, lead, qa} {
		a.call("join", work)
	}
	lead.call("send", map[string]any{"to": "#work", "text": "Goal: ship the migration", "pin": true})
	lead.send("#work", "@api which port does staging use?", 0)
	lead.call("read", map[string]any{})
	qa.call("read", map[string]any{})

	state, err := rmap.Join(ctx, "chorus:"+swarm+":state", c.rdb)
	require.NoError(t, err)
	t.Cleanup(state.Close)
	_, err = state.Set(ctx, "pin:#work", `{"seq":1,"sender":"qa","text":false}`)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		view, _ := getView(t, base, swarm, "", 0, http.StatusOK)
		return len(view.Channels) == 1 && view.Channels[0].Pin == nil
	}, 5*time.Second, 10*time.Millisecond, "the server must have seen the damaged pin")

	assert.Equal(t, "left #work", api.call("leave", work))
	onlyAddressed := map[string]any{"mentions_only": true}
	assert.Equal(t, "#work#3 ! api left #work", lead.call("read", onlyAddressed),
		"the line wakes the sender of a message the member never read")
	assert.Equal(t, "none", qa.call("read", onlyAddressed), "the damaged pin names nobody to wake")
}

// storeAsAnOlderServer makes c store messages as olderServer describes, from
// now on.
func storeAsAnOlderServer(c *testCluster) *olderServer {
	older := &olderServer{}
	c.rdb.AddHook(older)
	return older
}

// DialHook leaves connection setup unchanged.
func (o *olderServer) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

// ProcessPipelineHook leaves pipelined commands unchanged.
func (o *olderServer) ProcessPipelineHook(
	next redis.ProcessPipelineHook,
) redis.ProcessPipelineHook {
	return next
}

// ProcessHook removes the saved reply sender from every argument that holds a
// stored message.
func (o *olderServer) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		for i, arg := range args {
			switch value := arg.(type) {
			case string:
				if older := savedReplySender.ReplaceAllString(value, ""); older != value {
					args[i] = older
					o.rewrites.Add(1)
				}
			case []byte:
				if older := savedReplySender.ReplaceAll(value, nil); len(older) != len(value) {
					args[i] = older
					o.rewrites.Add(1)
				}
			}
		}
		return next(ctx, cmd)
	}
}

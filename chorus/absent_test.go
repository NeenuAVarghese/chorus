package chorus_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
	"goa.design/pulse/semaphore"
)

// TestSendReportsAbsentHandles verifies that a sender is told, in the result
// of the send itself, about every handle its message addresses that the message
// will not wake: a member whose registration expired, a member that left, a
// present member that is not in the channel, and a handle the swarm never
// registered. It then verifies that the message was stored all the same: an
// expired member that returns reads what it missed from its kept read position,
// while a member that left starts again at the channel head.
func TestSendReportsAbsentHandles(t *testing.T) {
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "absent"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(1, swarm, "api")
	db := c.newAgent(0, swarm, "db")
	qa := c.newAgent(1, swarm, "qa")
	ops := c.newAgent(0, swarm, "ops")
	infra := c.newAgent(1, swarm, "infra")
	for _, ag := range []*emulatedAgent{lead, api, db, qa} {
		ag.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	ops.call("join", map[string]any{"channels": []string{"#ops"}})
	infra.call("join", map[string]any{"channels": []string{"#ops"}})
	base := c.replicas[0].httpServer.URL
	postLocalMessage(t, base, swarm, "sam", "human", "#arch", "please keep me posted", "Reviewer")
	draft := api.send("#arch", "schema draft ready", 0)
	require.Equal(t, 2, draft.seq)
	lead.call("read", map[string]any{})

	// @api, @qa, @infra and the person stop calling. @lead, @db and @ops keep calling
	// read, which refreshes their own registration and records nothing about
	// anyone else: the first sends below run before any server has recorded
	// that a registration ran out.
	stayPresent := func(agents ...*emulatedAgent) {
		c.advanceClock(time.Minute)
		for _, ag := range agents {
			ag.call("read", map[string]any{})
		}
	}
	stayPresent(lead, db, ops)
	stayPresent(lead, db, ops)
	stayPresent(lead, db, ops)
	db.call("leave", map[string]any{"channels": []string{"#arch"}})
	stayPresent(lead, ops)
	lead.call("read", map[string]any{})

	const (
		apiExpired  = "! not reachable: @api (last seen 4m ago; saved for its next read)"
		ghostLine   = "! unknown handle: @ghost (no record in this swarm)"
		opsNotInArc = "! not in #arch: @ops (present in swarm, not subscribed)"
	)
	cases := []struct {
		// name describes the message under test.
		name string
		// to, text and replyTo are the send arguments.
		to, text string
		replyTo  int
		// want lists the expected notice lines of the send result, in order.
		want []string
	}{
		{
			name: "channel message naming every kind of handle",
			to:   "#arch",
			text: "@ops @infra @ghost @db @API @sam @all @lead status? mail user@api.com",
			want: []string{
				apiExpired,
				"! not present: @db (left, last seen 1m ago)",
				ghostLine,
				// @infra expired while subscribed elsewhere: it holds no read
				// position in #arch, so nothing is promised for its return.
				"! not reachable: @infra (last seen 4m ago)",
				opsNotInArc,
			},
		},
		{
			name:    "reply to a message of an expired member",
			to:      "#arch",
			text:    "any update on the draft?",
			replyTo: draft.seq,
			want:    []string{apiExpired},
		},
		{name: "channel message naming nobody", to: "#arch", text: "merging at noon"},
		{name: "direct message to an expired member", to: "@api", text: "ping", want: []string{apiExpired}},
		{
			name: "direct message to a member that left",
			to:   "@db",
			text: "ping",
			want: []string{"! not present: @db (left, last seen 1m ago; saved for return)"},
		},
		{name: "direct message to an unknown handle", to: "@ghost", text: "ping", want: []string{ghostLine}},
		{
			// An inbox is read only by the handle spelled the same way.
			name: "direct message in another letter case",
			to:   "@API",
			text: "ping",
			want: []string{"! unknown handle: @API (no record in this swarm)"},
		},
		{
			name: "direct message to a present member nothing wakes",
			to:   "@ops",
			text: "ping",
			want: []string{"! no chorus watch running: @ops (saved for its next read)"},
		},
		{name: "direct message to a person", to: "@sam", text: "ping"},
	}
	for _, tc := range cases {
		args := map[string]any{"to": tc.to, "text": tc.text}
		if tc.replyTo > 0 {
			args["reply_to"] = tc.replyTo
		}
		out := lead.call("send", args)
		assert.True(t, strings.HasPrefix(out, "sent "+tc.to+"#"), "%s: %s", tc.name, out)
		assert.Equal(t, tc.want, noticeLines(out), "%s:\n%s", tc.name, out)
	}

	// who records the expired registrations. The answer to the sender stays
	// the same.
	lead.call("who", map[string]any{})
	out := lead.call("send", map[string]any{"to": "#arch", "text": "@api still there?"})
	assert.Equal(t, []string{apiExpired}, noticeLines(out), out)

	// Join delivers @api's backlog. Who restores @qa's registration and
	// leaves its backlog for read. Both include the departure lines.
	rejoined := api.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0})
	assert.Contains(t, rejoined, "joined #arch (head #9, 7 unread)")
	assert.Equal(t, []string{
		"@lead->me#1 (#arch): ping",
		"#arch#3 ! db left #arch",
		"#arch#4 @lead: @ops @infra @ghost @db @API @sam @all @lead status? mail user@api.com",
		"#arch#5↩#2 @lead: any update on the draft?",
		"#arch#6 @lead: merging at noon",
		"#arch#7 ! api became unreachable",
		"#arch#8 ! qa became unreachable",
		"#arch#9 @lead: @api still there?",
	}, joinUnreadLines(t, rejoined))
	assert.Equal(t, "none", api.call("read", map[string]any{}))

	assert.Contains(t, qa.call("who", map[string]any{}), "#arch [sub, 9 unread, head #9]")
	assert.Len(t, parseWireMessages(t, qa.call("read", map[string]any{})), 9)

	// @db left, so it starts again at the channel head and is shown only the
	// direct message kept for it.
	returned := db.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0})
	assert.Contains(t, returned, "joined #arch (head #9)")
	assert.Equal(t, []string{"@lead->me#1: ping"}, joinUnreadLines(t, returned))
	assert.Equal(t, "none", db.call("read", map[string]any{}))
}

// TestMentionReachesHandleInAnyLetterCase verifies that a channel mention is
// judged against every registered handle with that spelling. With @API present
// outside the channel and @api present inside it, "@api" wakes @api, so the
// sender must not be told that @API is not in the channel.
func TestMentionReachesHandleInAnyLetterCase(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "lettercase"
	lead := c.newAgent(0, swarm, "lead")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	c.newAgent(0, swarm, "api").call("join", map[string]any{"channels": []string{"#arch"}})
	c.newAgent(0, swarm, "API").call("join", map[string]any{"channels": []string{"#ops"}})

	// The records are visited in a different order on each send. The one
	// present subscribed @api has no watcher and no terminal, so the send
	// says so the same way every time.
	for range 20 {
		out := lead.call("send", map[string]any{"to": "#arch", "text": "@api ping"})
		require.Equal(t,
			[]string{"! no chorus watch running: @api (saved for its next read)"},
			noticeLines(out), out)
	}
}

// TestForgettingResumesAfterFailure verifies that a Redis failure while the
// swarm forgets a departed handle leaves the handle's record in place, so the
// next check finishes the job. Had the record gone first, the subscription and
// read position left behind would apply again to whoever registers the handle
// next.
func TestForgettingResumesAfterFailure(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{
		chorus.WithOnlineWindow(2 * time.Minute),
		chorus.WithSwarmTTL(time.Hour),
	})
	const swarm = "resume"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	lead.send("#arch", "one", 0)
	c.advanceClock(3 * time.Minute)
	lead.call("who", map[string]any{})

	c.advanceClock(2 * time.Hour)
	failNextRedisCommand(c, "sub:api")
	lead.callExpectingError("who", map[string]any{})
	lead.call("who", map[string]any{})

	out := lead.call("send", map[string]any{"to": "#arch", "text": "@api ping"})
	assert.Equal(t, []string{"! unknown handle: @api (no record in this swarm)"}, noticeLines(out))
	joined := api.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0})
	assert.Contains(t, joined, "joined #arch (head #3)")
}

// TestJoinFinishesAnInterruptedForget verifies a forget that stopped partway:
// the handle is not shown, neither as not reachable nor as having left, and
// its join finishes the deletion before registering it again, so it starts
// fresh at the channel head.
func TestJoinFinishesAnInterruptedForget(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{
		chorus.WithOnlineWindow(2 * time.Minute),
		chorus.WithSwarmTTL(time.Hour),
	})
	const swarm = "forget-join"
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	lead.send("#arch", "one", 0)
	c.advanceClock(3 * time.Minute)
	lead.call("who", map[string]any{})
	c.advanceClock(2 * time.Hour)
	failNextRedisCommand(c, "sub:api")
	lead.callExpectingError("who", map[string]any{})
	raw, err := c.rdb.HGet(t.Context(), "map:chorus:"+swarm+":state:content", "agent:api").Result()
	require.NoError(t, err)
	assert.Contains(t, raw, `"gone":"expired"`, "a reader that knows nothing of forgetting sees an ended registration")
	assert.Contains(t, raw, `"forgetting":true`)

	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	assert.False(t, slices.ContainsFunc(doc.Departed, func(member viewDeparted) bool { return member.Handle == "api" }),
		"a handle being forgotten is not shown")
	joined := api.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0})
	assert.Contains(t, joined, "joined #arch (head #2)")
	assert.NotContains(t, joined, "unread", "the join starts fresh at the head")
}

// TestForgettingAndResumingDecideOnce runs a dormant agent's call against the
// swarm forgetting it after its retention period, in both orders. A call that
// resumes the agent before the swarm marks it as being forgotten keeps its
// registration and read position, and nothing is dropped. A call after that
// mark is refused, and the swarm finishes forgetting the agent.
func TestForgettingAndResumingDecideOnce(t *testing.T) {
	for _, tc := range []struct {
		name        string
		resumeFirst bool
	}{
		{name: "resume first", resumeFirst: true},
		{name: "forget first"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCluster(t, 1, []chorus.Option{
				chorus.WithOnlineWindow(2 * time.Minute),
				chorus.WithSwarmTTL(time.Hour),
			})
			const swarm = "decide-once"
			lead := c.newAgent(0, swarm, "lead")
			api := c.newAgent(0, swarm, "api")
			lead.call("join", map[string]any{"channels": []string{"#arch"}})
			api.call("join", map[string]any{"channels": []string{"#arch"}})
			lead.send("#arch", "one", 0)
			c.advanceClock(3 * time.Minute)
			lead.call("who", map[string]any{})
			c.advanceClock(2 * time.Hour)

			var resumed <-chan string
			if tc.resumeFirst {
				state, err := rmap.Join(t.Context(), "chorus:"+swarm+":state", c.rdb)
				require.NoError(t, err)
				defer state.Close()
				done := make(chan string, 1)
				resumed = done
				beforeNextRedisCommand(c, "agent:api", func() {
					go func() { done <- api.call("read", map[string]any{}) }()
					// The read refreshes presence before it waits for the
					// handle lease to commit. Let expiry release that lease
					// as soon as the refresh has reached Redis.
					assert.Eventually(t, func() bool {
						raw, _ := state.Get("agent:api")
						var rec struct {
							LastSeen int64 `json:"ts"`
						}
						return json.Unmarshal([]byte(raw), &rec) == nil && rec.LastSeen == c.currentTime().Unix()
					}, 3*time.Second, 10*time.Millisecond, "read resumes presence while expiry is paused")
				})
			} else {
				beforeNextRedisCommand(c, "sub:api", func() { api.callExpectingError("read", map[string]any{}) })
			}
			lead.call("who", map[string]any{})

			out := lead.call("send", map[string]any{"to": "#arch", "text": "@api ping"})
			if tc.resumeFirst {
				select {
				case result := <-resumed:
					assert.Contains(t, result, "#arch#1 @lead: one", "the resumed call reads from its position")
				case <-time.After(3 * time.Second):
					t.Fatal("the resumed read did not finish after expiry released the lease")
				}
				assert.NotContains(t, strings.Join(noticeLines(out), "\n"), "unknown handle")
				assert.Contains(t, api.call("read", map[string]any{}), "@lead: @api ping", "the registration and position stay")
				return
			}
			assert.Equal(t, []string{"! unknown handle: @api (no record in this swarm)"}, noticeLines(out))
		})
	}
}

// TestLeaveWaitsForJoinOfSameHandle verifies that a handle's leave of its last
// channel cannot slip between that handle's registration and the channel
// subscription of a join in flight. The join is held inside its subscription by
// reserving the channel it joins; the leave must then wait instead of recording
// the handle as left.
func TestLeaveWaitsForJoinOfSameHandle(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm = "samehandle"
	api := c.newAgent(0, swarm, "api")
	other := c.newAgent(1, swarm, "api")
	api.call("join", map[string]any{"channels": []string{"#old"}})
	sem, err := semaphore.New(c.rdb, "chorus:"+swarm+":pub:#new", 1)
	require.NoError(t, err)
	lease, err := sem.Acquire(context.Background())
	require.NoError(t, err)

	joined := make(chan string, 1)
	go func() {
		joined <- api.call("join", map[string]any{"channels": []string{"#new"}})
	}()
	time.Sleep(150 * time.Millisecond)
	left := make(chan string, 1)
	go func() {
		left <- other.call("leave", map[string]any{"channels": []string{"#old"}})
	}()
	time.Sleep(150 * time.Millisecond)
	require.NoError(t, lease.Release(context.Background()))
	for _, done := range []chan string{joined, left} {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("join and leave of one handle did not both finish")
		}
	}

	assert.Contains(t, api.call("send", map[string]any{"to": "#new", "text": "still here"}), "sent #new#1")
}

// redisFault is a Redis client hook that intercepts one command. Tests use it
// to stop a multi-step server operation partway, as a lost connection would,
// or to let another writer in just before one of its writes.
type redisFault struct {
	// mu guards arg.
	mu sync.Mutex
	// arg selects the command: the first one sent with this argument. It is
	// empty once the hook has fired.
	arg string
	// before, when set, runs just before the selected command, which is then
	// sent on unchanged. When nil the selected command fails instead.
	before func()
	// match limits an interception to the request under test.
	match func(context.Context) bool
	// after observes the context just after a successful selected command.
	after func(context.Context)
	// loseReply sends the selected command and then reports a failure, as a
	// timeout after Redis applied the command would.
	loseReply bool
}

// failNextRedisCommand makes the next Redis command that the cluster's servers
// send with arg among its arguments fail without reaching Redis.
func failNextRedisCommand(c *testCluster, arg string) {
	c.rdb.AddHook(&redisFault{arg: arg})
}

// beforeNextRedisCommand runs before just ahead of the next Redis command that
// the cluster's servers send with arg among its arguments, and then lets that
// command through.
func beforeNextRedisCommand(c *testCluster, arg string, before func()) {
	c.rdb.AddHook(&redisFault{arg: arg, before: before})
}

// loseNextRedisReply lets the next Redis command sent with arg among its
// arguments reach Redis, then reports it failed.
func loseNextRedisReply(c *testCluster, arg string) {
	c.rdb.AddHook(&redisFault{arg: arg, loseReply: true})
}

// DialHook leaves connection setup unchanged.
func (f *redisFault) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

// ProcessPipelineHook leaves pipelined commands unchanged.
func (f *redisFault) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// ProcessHook intercepts the selected command once and passes every other
// command on.
func (f *redisFault) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		f.mu.Lock()
		fire := f.arg != "" && slices.Contains(cmd.Args(), any(f.arg)) && (f.match == nil || f.match(ctx))
		if fire {
			f.arg = ""
		}
		f.mu.Unlock()
		if !fire {
			return next(ctx, cmd)
		}
		if f.before != nil {
			f.before()
			return next(ctx, cmd)
		}
		if f.loseReply {
			if err := next(ctx, cmd); err != nil {
				return err
			}
			err := errors.New("injected lost Redis reply")
			cmd.SetErr(err)
			return err
		}
		if f.after != nil {
			err := next(ctx, cmd)
			if err == nil {
				f.after(ctx)
			}
			return err
		}
		err := errors.New("injected Redis failure")
		cmd.SetErr(err)
		return err
	}
}

// noticeLines returns the lines of a tool result that Chorus adds about
// addressed handles, each of which starts with "! " and is not the reminder to
// start a watcher.
func noticeLines(out string) []string {
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "! ") && !strings.HasPrefix(line, "! watch:") {
			lines = append(lines, line)
		}
	}
	return lines
}

// TestChannelMembershipChangesWaitForChannelLease verifies that join and leave
// reserve the channel with the same lease a publication holds. That is what
// keeps a member that joins from being written into a channel that another
// server is removing because its last member just left.
func TestChannelMembershipChangesWaitForChannelLease(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "leases"
	lead := c.newAgent(0, swarm, "lead")
	peer := c.newAgent(0, swarm, "peer")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	peer.call("join", map[string]any{"channels": []string{"#other"}})
	sem, err := semaphore.New(c.rdb, "chorus:"+swarm+":pub:#arch", 1)
	require.NoError(t, err)

	cases := []struct {
		// name is the tool under test.
		name string
		// agent calls the tool on #arch.
		agent *emulatedAgent
		// want is the text the completed call must contain.
		want string
	}{
		{name: "join", agent: peer, want: "joined #arch"},
		{name: "leave", agent: lead, want: "left #arch"},
	}
	for _, tc := range cases {
		lease, err := sem.Acquire(context.Background())
		require.NoError(t, err, tc.name)
		done := make(chan string, 1)
		go func() {
			done <- tc.agent.call(tc.name, map[string]any{"channels": []string{"#arch"}})
		}()
		select {
		case out := <-done:
			t.Fatalf("%s returned while another holder reserved #arch: %s", tc.name, out)
		case <-time.After(150 * time.Millisecond):
		}
		require.NoError(t, lease.Release(context.Background()), tc.name)
		select {
		case out := <-done:
			assert.Contains(t, out, tc.want, tc.name)
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not finish after #arch was released", tc.name)
		}
	}
}

// TestLeaveKeepsTheChannelOfADormantMember verifies that an agent that stopped
// calling still counts as a member of its channels. When the last reachable
// member leaves, the channel keeps its messages and the dormant member's read
// position, and the dormant member's next call returns what it missed without
// a join. Before dormancy, that leave removed the channel and its history.
func TestLeaveKeepsTheChannelOfADormantMember(t *testing.T) {
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "removal"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(1, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	for _, text := range []string{"one", "two", "three"} {
		lead.send("#arch", text, 0)
	}
	require.Len(t, parseWireMessages(t, api.call("read", map[string]any{})), 3)
	for range 3 {
		c.advanceClock(time.Minute)
		lead.call("read", map[string]any{})
	}

	// @lead is the last reachable member, and @api is dormant.
	lead.call("leave", map[string]any{"channels": []string{"#arch"}})
	assert.Contains(t, lead.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0}),
		"joined #arch (head #4)", "the channel and its messages stay")
	lead.send("#arch", "new one", 0)

	missed := parseWireMessages(t, api.call("read", map[string]any{}))
	require.NotEmpty(t, missed)
	assert.Equal(t, 4, missed[0].seq, "the dormant member reads on from its position")
	assert.Equal(t, "lead", missed[len(missed)-1].sender)
	assert.Contains(t, api.call("who", map[string]any{}), "#arch [sub, 0 unread, head #")
}

// TestDepartedHandleForgottenAfterSwarmTTL verifies that the swarm keeps what
// it knows about a departed handle only as long as it keeps anything else: a
// handle last seen longer ago than the swarm TTL is unknown again, and starts
// at the channel head when it returns.
func TestDepartedHandleForgottenAfterSwarmTTL(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{
		chorus.WithOnlineWindow(2 * time.Minute),
		chorus.WithSwarmTTL(time.Hour),
	})
	const swarm = "forgotten"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	lead.send("#arch", "one", 0)

	c.advanceClock(3 * time.Minute)
	lead.call("who", map[string]any{})
	out := lead.call("send", map[string]any{"to": "#arch", "text": "@api ping"})
	assert.Equal(t, []string{"! not reachable: @api (last seen 3m ago; saved for its next read)"}, noticeLines(out))

	c.advanceClock(2 * time.Hour)
	lead.call("who", map[string]any{})
	out = lead.call("send", map[string]any{"to": "#arch", "text": "@api ping again"})
	assert.Equal(t, []string{"! unknown handle: @api (no record in this swarm)"}, noticeLines(out))
	joined := api.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0})
	assert.Contains(t, joined, "joined #arch (head #4)")
}

// TestForgettingTheLastDormantMemberRemovesItsChannel verifies that a channel
// kept alive by its dormant member is removed, with its pin, once the swarm
// forgets that member, while another channel in the same swarm stays.
func TestForgettingTheLastDormantMemberRemovesItsChannel(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{
		chorus.WithOnlineWindow(2 * time.Minute),
		chorus.WithSwarmTTL(time.Hour),
	})
	const swarm = "forget-channel"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	carol := c.newAgent(0, swarm, "carol")
	lead.call("join", map[string]any{"channels": []string{"#work"}})
	api.call("join", map[string]any{"channels": []string{"#work"}})
	carol.call("join", map[string]any{"channels": []string{"#live"}})
	lead.call("send", map[string]any{"to": "#work", "text": "Goal: ship", "pin": true})
	api.call("read", map[string]any{})

	c.advanceClock(3 * time.Minute)
	lead.call("leave", map[string]any{"channels": []string{"#work"}})
	assert.Contains(t, carol.call("who", map[string]any{}), "#work [unsub, head #", "the dormant member keeps #work")

	c.advanceClock(2 * time.Hour)
	carol.call("who", map[string]any{})
	who := carol.call("who", map[string]any{})
	assert.NotContains(t, who, "#work", "forgetting the last member removes #work")
	assert.Contains(t, who, "#live [sub, 0 unread, head #0]")
	assert.NotContains(t, who, "api")
}

// TestMovedHandleLeavesItsOldSwarm verifies a record a server older than
// dormancy left behind: the handle expired in one swarm and moved to another,
// leaving its record and subscription in the first. Its binding then names
// the other swarm, or none once it also left there. On a server that had not
// opened the first swarm, the first view, send and leave already ignore that
// record: the handle is neither listed nor promised the message, and it keeps
// no channel alive. The periodic check forgets the record.
func TestMovedHandleLeavesItsOldSwarm(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bound string
	}{
		{name: "bound elsewhere", bound: "moved-to"},
		{name: "unbound"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCluster(t, 2, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
			const swarm = "moved-from"
			lead := c.newAgent(0, swarm, "lead")
			api := c.newAgent(0, swarm, "api")
			lead.call("join", map[string]any{"channels": []string{"#work"}})
			api.call("join", map[string]any{"channels": []string{"#work"}})
			lead.call("send", map[string]any{"to": "#work", "text": "Goal: ship", "pin": true})
			c.advanceClock(3 * time.Minute)
			if tc.bound != "" {
				require.NoError(t, c.rdb.HSet(t.Context(), "chorus:agents", "api", tc.bound).Err())
			} else {
				require.NoError(t, c.rdb.HDel(t.Context(), "chorus:agents", "api").Err())
			}

			// The second server opens the swarm for this first view.
			base := c.replicas[1].httpServer.URL
			doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
			assert.False(t, slices.ContainsFunc(doc.Departed, func(member viewDeparted) bool { return member.Handle == "api" }),
				"the moved handle is not listed")
			require.Len(t, doc.Channels, 1)
			require.Len(t, doc.Channels[0].Positions, 1)
			assert.Equal(t, "lead", doc.Channels[0].Positions[0].Handle)
			second := c.newAgent(1, swarm, "lead")
			out := second.call("send", map[string]any{"to": "#work", "text": "@api ping"})
			assert.Equal(t, []string{"! unknown handle: @api (no record in this swarm)"}, noticeLines(out))
			c.replicas[1].svc.CheckDepartures(t.Context())
			kept, err := c.rdb.HExists(t.Context(), "map:chorus:"+swarm+":state:content", "agent:api").Result()
			require.NoError(t, err)
			assert.False(t, kept, "the periodic check forgets the moved handle")
			second.call("leave", map[string]any{"channels": []string{"#work"}})
			assert.Contains(t, second.call("join", map[string]any{"channels": []string{"#work"}, "tail": 0}),
				"joined #work (head #0)", "the moved handle kept neither #work nor its pin")
			bound, err := c.rdb.HGet(t.Context(), "chorus:agents", "api").Result()
			if tc.bound == "" {
				assert.ErrorIs(t, err, redis.Nil)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.bound, bound, "the binding to the other swarm stays")
		})
	}
}

// TestPersonPostingElsewhereKeepsTheirChannel verifies that a person who
// posts in another swarm after their presence ran out keeps what they posted
// in the first: the cleanup of moved agents leaves people alone, so the
// channel and pin they kept stay until retention removes them.
func TestPersonPostingElsewhereKeepsTheirChannel(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, "first", "lead")
	lead.call("join", map[string]any{"channels": []string{"#ops"}})
	lead.call("send", map[string]any{"to": "#ops", "text": "Goal: on call", "pin": true})
	postLocalMessage(t, base, "first", "sam", "human", "#ops", "I'll watch the queue", "")
	lead.call("leave", map[string]any{"channels": []string{"#ops"}})

	c.advanceClock(3 * time.Minute)
	postLocalMessage(t, base, "second", "sam", "human", "#elsewhere", "hello", "")
	observer := c.newAgent(0, "first", "observer")
	observer.call("who", map[string]any{})
	assert.Contains(t, observer.call("who", map[string]any{}), "#ops [unsub, head #3]")
}

// TestHandleReusedByAnotherKindStartsClean verifies that an agent registering
// under a handle a person last posted with does not inherit the channels the
// person's posts subscribed that handle to.
func TestHandleReusedByAnotherKindStartsClean(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "reuse"
	lead := c.newAgent(0, swarm, "lead")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	postLocalMessage(t, c.replicas[0].httpServer.URL, swarm, "sam", "human", "#arch", "hello", "Reviewer")
	for range 3 {
		c.advanceClock(time.Minute)
		lead.call("read", map[string]any{})
	}

	sam := c.newAgent(0, swarm, "sam")
	assert.Contains(t, sam.call("who", map[string]any{}), "#arch [unsub, head #1]")
}

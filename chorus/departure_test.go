package chorus_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"goa.design/pulse/rmap"
	"goa.design/pulse/semaphore"
)

// TestExpiredMemberIsAnnounced verifies what a swarm learns when a member's
// registration runs out while nobody calls join or who: the periodic check
// appends one line about the member to each channel it is subscribed to, that
// line wakes the author of the channel's pin and every sender still waiting on
// a message the member never read, and nobody else. It then verifies that a
// channel is told again only after the member returned and either wrote there
// or was addressed there.
func TestExpiredMemberIsAnnounced(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "departures"
	svc := c.replicas[0].svc
	base := c.replicas[0].httpServer.URL
	ctx := context.Background()
	lead := c.newAgent(0, swarm, "lead")
	db := c.newAgent(0, swarm, "db")
	qa := c.newAgent(0, swarm, "qa")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	db.call("join", map[string]any{"channels": []string{"#arch"}})
	qa.call("join", map[string]any{"channels": []string{"#ops"}})
	api.call("join", map[string]any{"channels": []string{"#arch", "#ops"}})

	// @lead keeps the board of #arch, @qa waits on @api in #ops, and @db is
	// waiting on nobody. A person posts once and then stays away as well.
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
	postLocalMessage(t, base, swarm, "sam", "human", "#arch", "looks good", "")
	qa.send("#ops", "@api which port does staging use?", 0)
	others := []*emulatedAgent{lead, db, qa}
	for _, a := range others {
		a.call("read", map[string]any{})
	}

	// Only @api and the person stop calling. Nobody calls join or who at the
	// time their registrations run out; the others stay registered because
	// each of them reads before and after every check.
	expire := func() {
		c.advanceClock(90 * time.Second)
		for _, a := range others {
			a.call("read", map[string]any{"mentions_only": true})
		}
		c.advanceClock(60 * time.Second)
		svc.CheckDepartures(ctx)
	}
	onlyAddressed := map[string]any{"mentions_only": true}
	expire()

	const first = "#arch#3 ! api became unreachable"
	assert.Equal(t, first, lead.call("read", onlyAddressed), "the line wakes the author of the pin")
	assert.Equal(t, "#ops#2 ! api became unreachable", qa.call("read", onlyAddressed),
		"the line wakes the sender of a message the member never read")
	assert.Equal(t, "none", db.call("read", onlyAddressed), "the line wakes nobody else")
	assert.Equal(t, first, db.call("read", map[string]any{}), "every member reads the line with the channel")
	out := lead.call("send", map[string]any{"to": "#arch", "text": "@api ping"})
	assert.Equal(t, []string{"! not reachable: @api (last seen 2m ago; saved for its next read)"}, noticeLines(out))

	// A second check adds nothing. Then @api returns (who keeps its
	// subscriptions) and drops out again without reading the ping: #arch is
	// told again because of the ping, #ops is not.
	svc.CheckDepartures(ctx)
	assert.Equal(t, "none", qa.call("read", map[string]any{}))
	api.call("who", map[string]any{})
	expire()
	const second = "#arch#5 ! api became unreachable"
	assert.Equal(t, second, lead.call("read", onlyAddressed))
	assert.Equal(t, "#arch#4 @lead: @api ping\n"+second, db.call("read", map[string]any{}))
	assert.Equal(t, "none", qa.call("read", map[string]any{}), "#ops has nothing new to learn")

	// @api returns, reads what it missed, including the lines that announced
	// its own expiry, writes in #ops only, and drops out a third time.
	api.call("who", map[string]any{})
	assert.Equal(t, []string{
		"#arch#1 @lead: Goal: ship the migration",
		"#arch#2 @sam (human): looks good",
		"#arch#3 ! api became unreachable",
		"#arch#4 @lead: @api ping",
		"#arch#5 ! api became unreachable",
		"#ops#1 @qa: @api which port does staging use?",
		"#ops#2 ! api became unreachable",
	}, strings.Split(api.call("read", map[string]any{}), "\n"), "a later reader sees each age as of its own read")
	api.send("#ops", "staging uses 8443", 0)
	assert.Equal(t, "#ops#3 @api: staging uses 8443", qa.call("read", map[string]any{}))
	expire()
	assert.Equal(t, "none", lead.call("read", map[string]any{}), "#arch has nothing new to learn")
	assert.Equal(t, "none", db.call("read", map[string]any{}))
	assert.Equal(t, "#ops#4 ! api became unreachable", qa.call("read", map[string]any{}))
}

// TestDepartureAnnouncementResumesAfterFailure verifies that an expiry cut
// short by a storage failure is finished by the next check: the line already
// stored in the first channel is published once, with its wake, and the second
// channel still gets its own line. The failure injected is the write that
// would have woken the author of the pin. Another member writes in between,
// which moves the channel past the unfinished line, so the next check must
// still deliver the wake that was lost.
func TestDepartureAnnouncementResumesAfterFailure(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "resume-departure"
	svc := c.replicas[0].svc
	ctx := context.Background()
	lead := c.newAgent(0, swarm, "lead")
	ops := c.newAgent(0, swarm, "ops")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch", "#ops"}})
	ops.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch", "#ops"}})
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
	lead.call("send", map[string]any{"to": "#ops", "text": "Goal: keep staging up", "pin": true})
	onlyAddressed := map[string]any{"mentions_only": true}

	c.advanceClock(90 * time.Second)
	lead.call("read", map[string]any{})
	ops.call("read", map[string]any{})
	c.advanceClock(60 * time.Second)
	failNextRedisCommand(c, "mention:lead:#arch")
	svc.CheckDepartures(ctx)
	require.Equal(t, "none", lead.call("read", map[string]any{}), "the interrupted line is not yet published")

	ops.send("#arch", "migration 3 of 5 applied", 0)
	require.Equal(t, "none", lead.call("read", onlyAddressed), "nothing has woken the author of the pin yet")

	svc.CheckDepartures(ctx)
	assert.Equal(t, []string{
		"#arch#2 ! api became unreachable",
		"#arch#3 @ops: migration 3 of 5 applied",
		"#ops#2 ! api became unreachable",
	}, strings.Split(lead.call("read", onlyAddressed), "\n"))

	svc.CheckDepartures(ctx)
	assert.Equal(t, "none", lead.call("read", map[string]any{}), "a finished expiry is not announced again")
}

// TestDormancyIsRecordedBeforeItIsAnnounced runs a member's blocking read on
// one server while the departure check on the other, which cannot see that
// read, finds the member unreachable. With the channel reserved by another
// holder, so that no line can be written yet, the dormancy is already
// recorded: the member is no longer listed as present, while its read keeps
// waiting because the member is still registered. The line follows once the
// channel is free, and the member's read, still open, delivers it. A line is
// thus never published about a member that is still reachable.
func TestDormancyIsRecordedBeforeItIsAnnounced(t *testing.T) {
	ctx := context.Background()
	c := newTestCluster(t, 2, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "two-servers"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(1, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	memberPresence := func() (present, watching bool, lastSeen int64) {
		doc, _ := getView(t, c.replicas[1].httpServer.URL, swarm, "", 0, http.StatusOK)
		for _, a := range doc.Agents {
			if a.Handle == "api" {
				return true, a.Watching, a.LastSeen
			}
		}
		return false, false, 0
	}
	present, _, lastSeen := memberPresence()
	require.True(t, present)
	// Start the read beyond the presence refresh interval. Its new last-seen
	// time proves the read used this clock before the test advances it again.
	c.advanceClock(20 * time.Second)
	reading := make(chan string, 1)
	go func() { reading <- api.call("read", map[string]any{"wait_sec": 30}) }()
	require.Eventually(t, func() bool {
		_, _, seen := memberPresence()
		return seen > lastSeen
	}, 5*time.Second, 10*time.Millisecond, "the member's read refreshed its registration")

	c.advanceClock(90 * time.Second)
	lead.call("read", map[string]any{})
	c.advanceClock(60 * time.Second)
	sem, err := semaphore.New(c.rdb, "chorus:"+swarm+":pub:#arch", 1)
	require.NoError(t, err)
	lease, err := sem.Acquire(ctx)
	require.NoError(t, err)
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		c.replicas[0].svc.CheckDepartures(ctx)
	}()

	require.Eventually(t, func() bool {
		present, _, _ := memberPresence()
		return !present
	}, 5*time.Second, 10*time.Millisecond, "the dormancy is recorded while the channel cannot be written")
	select {
	case out := <-reading:
		t.Fatalf("the dormant member's read ended: %q", out)
	case <-checked:
		t.Fatal("the check finished while another holder reserved #arch")
	default:
	}
	assert.Equal(t, "none", lead.call("read", map[string]any{}), "no line yet")

	require.NoError(t, lease.Release(ctx))
	select {
	case <-checked:
	case <-time.After(5 * time.Second):
		t.Fatal("the check did not finish after #arch was released")
	}
	const line = "#arch#1 ! api became unreachable"
	assert.Equal(t, line, lead.call("read", map[string]any{}))
	select {
	case out := <-reading:
		assert.Equal(t, line, out, "the dormant member's open read delivers what its channel was told")
	case <-time.After(5 * time.Second):
		t.Fatal("the dormant member's read did not deliver the line")
	}
}

// TestDormancyNoticeFollowsTheDecision runs a dormant agent's call against
// the departure check that tells its channel, in both orders. The check
// records the dormancy first, then decides under the channel's lease whether
// the dormancy still stands. A call that resumes the agent before that
// decision leaves the channel without a line. A call after it does not
// retract the line, which records an event, while the roster shows the agent
// present again.
func TestDormancyNoticeFollowsTheDecision(t *testing.T) {
	for _, tc := range []struct {
		name          string
		beforeDecided bool
	}{
		{name: "resumed before the decision", beforeDecided: true},
		{name: "resumed after the decision"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			c := newTestCluster(t, 2, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
			const swarm = "dormancy-notice"
			lead := c.newAgent(0, swarm, "lead")
			api := c.newAgent(1, swarm, "api")
			lead.call("join", map[string]any{"channels": []string{"#arch"}})
			api.call("join", map[string]any{"channels": []string{"#arch"}})
			present := func() bool {
				doc, _ := getView(t, c.replicas[1].httpServer.URL, swarm, "", 0, http.StatusOK)
				for _, a := range doc.Agents {
					if a.Handle == "api" {
						return true
					}
				}
				return false
			}
			marked := func() bool {
				raw, err := c.rdb.HGet(ctx, "map:chorus:"+swarm+":state:content", "agent:api").Result()
				return err == nil && strings.Contains(raw, `"gone":"expired"`)
			}
			c.advanceClock(90 * time.Second)
			lead.call("read", map[string]any{})
			c.advanceClock(60 * time.Second)

			if !tc.beforeDecided {
				beforeNextRedisCommand(c, "pulse:stream:chorus:"+swarm+":chan:arch", func() {
					require.True(t, marked(), "the dormancy is recorded before the decision")
					api.call("read", map[string]any{})
				})
				c.replicas[0].svc.CheckDepartures(ctx)
				assert.Equal(t, "#arch#1 ! api became unreachable", lead.call("read", map[string]any{}),
					"a later resume does not retract the notice")
				assert.True(t, present(), "the roster shows the resumed agent")
				return
			}

			sem, err := semaphore.New(c.rdb, "chorus:"+swarm+":pub:#arch", 1)
			require.NoError(t, err)
			lease, err := sem.Acquire(ctx)
			require.NoError(t, err)
			checked := make(chan struct{})
			go func() {
				defer close(checked)
				c.replicas[0].svc.CheckDepartures(ctx)
			}()
			require.Eventually(t, marked, 5*time.Second, 10*time.Millisecond,
				"the dormancy is recorded while the channel cannot be written")
			assert.Equal(t, "none", api.call("read", map[string]any{}))
			require.False(t, marked(), "the call cleared the dormancy")
			require.NoError(t, lease.Release(ctx))
			select {
			case <-checked:
			case <-time.After(5 * time.Second):
				t.Fatal("the check did not finish after #arch was released")
			}
			assert.Equal(t, "none", lead.call("read", map[string]any{}), "a resumed agent is not announced")
			assert.True(t, present())
		})
	}
}

// TestExpiryYieldsToARefreshedRegistration verifies that nothing is announced
// when a registration is refreshed between the moment a server judges it run
// out and the moment that server records the expiry, as a blocking read on
// another server does. The refresh is written straight into Redis just ahead
// of the conditional write.
func TestExpiryYieldsToARefreshedRegistration(t *testing.T) {
	ctx := context.Background()
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "refreshed"
	const stateKey = "map:chorus:" + swarm + ":state:content"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})

	c.advanceClock(90 * time.Second)
	lead.call("read", map[string]any{})
	c.advanceClock(60 * time.Second)
	refreshed := fmt.Sprintf(`{"ts":%d}`, c.currentTime().Unix())
	beforeNextRedisCommand(c, "agent:api", func() {
		require.NoError(t, c.rdb.HSet(ctx, stateKey, "agent:api", refreshed).Err())
	})
	c.replicas[0].svc.CheckDepartures(ctx)

	stored, err := c.rdb.HGet(ctx, stateKey, "agent:api").Result()
	require.NoError(t, err)
	assert.Equal(t, refreshed, stored, "the refreshed registration stands")
	assert.Equal(t, "none", lead.call("read", map[string]any{}), "nothing is announced")
}

// TestLeaveLineFollowsTheLeave verifies the order of a leave under failure. A
// leave that could not remove the subscription shows nothing and changes
// nothing. A leave that removed the subscription but could not publish its
// line is finished when the member retries, even after another member wrote in
// the channel: the line appears once and still wakes the author of the pin.
func TestLeaveLineFollowsTheLeave(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "leave-order"
	svc := c.replicas[0].svc
	lead := c.newAgent(0, swarm, "lead")
	ops := c.newAgent(0, swarm, "ops")
	api := c.newAgent(0, swarm, "api")
	for _, a := range []*emulatedAgent{lead, ops} {
		a.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	api.call("join", map[string]any{"channels": []string{"#arch", "#data"}})
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
	for _, a := range []*emulatedAgent{ops, api} {
		a.call("read", map[string]any{})
	}
	leave := map[string]any{"channels": []string{"#arch"}}
	onlyAddressed := map[string]any{"mentions_only": true}

	// The subscription cannot be removed: @api is still a member and nobody
	// is told otherwise, by this leave or by a later check.
	failNextRedisCommand(c, "sub:api")
	api.callExpectingError("leave", leave)
	svc.CheckDepartures(context.Background())
	assert.Equal(t, "none", lead.call("read", map[string]any{}))
	assert.Contains(t, api.call("send", map[string]any{"to": "#arch", "text": "still here"}), "sent #arch#2")
	assert.Equal(t, "#arch#2 @api: still here", lead.call("read", map[string]any{}))

	// The subscription is removed but the line is cut short before its wake.
	failNextRedisCommand(c, "mention:lead:#arch")
	api.callExpectingError("leave", leave)
	api.callExpectingError("send", map[string]any{"to": "#arch", "text": "no longer a member"})
	ops.send("#arch", "migration 3 of 5 applied", 0)
	require.Equal(t, "none", lead.call("read", onlyAddressed), "nothing has woken the author of the pin yet")

	assert.Equal(t, "left #arch", api.call("leave", leave))
	assert.Equal(t, []string{
		"#arch#3 ! api left #arch",
		"#arch#4 @ops: migration 3 of 5 applied",
	}, strings.Split(lead.call("read", onlyAddressed), "\n"))
	assert.Equal(t, "left #arch", api.call("leave", leave), "a leave that is already finished adds nothing")
	svc.CheckDepartures(context.Background())
	assert.Equal(t, "none", lead.call("read", map[string]any{}))
}

// TestPeriodicCheckFinishesAnInterruptedLeave verifies that a channel is told
// about a leave even when the member never retries it: the leave removed the
// subscription and then failed, and the next periodic check publishes the line.
func TestPeriodicCheckFinishesAnInterruptedLeave(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "leave-resume"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch", "#data"}})
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})

	failNextRedisCommand(c, "mention:lead:#arch")
	api.callExpectingError("leave", map[string]any{"channels": []string{"#arch"}})
	require.Equal(t, "none", lead.call("read", map[string]any{}))

	c.replicas[0].svc.CheckDepartures(context.Background())
	assert.Equal(t, "#arch#2 ! api left #arch", lead.call("read", map[string]any{"mentions_only": true}))
	c.replicas[0].svc.CheckDepartures(context.Background())
	assert.Equal(t, "none", lead.call("read", map[string]any{}))
}

// TestRetriedDepartureWritesOneLine verifies that a departure whose line was
// stored but not finished gets no second line when it is attempted again, even
// though a member addressed the absent handle in between. Without the first
// line's own identity that later message would read as a reason for a new one.
func TestRetriedDepartureWritesOneLine(t *testing.T) {
	ctx := context.Background()
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "one-line"
	svc := c.replicas[0].svc
	lead := c.newAgent(0, swarm, "lead")
	ops := c.newAgent(0, swarm, "ops")
	api := c.newAgent(0, swarm, "api")
	for _, a := range []*emulatedAgent{lead, ops, api} {
		a.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
	c.advanceClock(90 * time.Second)
	lead.call("read", map[string]any{})
	ops.call("read", map[string]any{})
	c.advanceClock(60 * time.Second)

	failNextRedisCommand(c, "mention:lead:#arch")
	svc.CheckDepartures(ctx)
	ops.call("send", map[string]any{"to": "#arch", "text": "@api can you review the migration?"})
	svc.CheckDepartures(ctx)
	svc.CheckDepartures(ctx)

	assert.Equal(t, []string{
		"#arch#2 ! api became unreachable",
		"#arch#3 @ops: @api can you review the migration?",
	}, strings.Split(lead.call("read", map[string]any{}), "\n"))
}

// TestPeriodicCheckFinishesLeaveOfLastChannel verifies that a member whose
// leave of its last channel stopped partway ends up recorded as left without
// calling again. The first check tells the channel but is cut short while it
// records the departure; the next check finishes it: senders are told the
// handle left, and the handle is free to join another swarm. A handle that
// registered without joining a channel is not touched by any of this.
func TestPeriodicCheckFinishesLeaveOfLastChannel(t *testing.T) {
	ctx := context.Background()
	c := newTestCluster(t, 1, nil)
	const swarm = "last-channel"
	svc := c.replicas[0].svc
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	guest := c.newAgent(0, swarm, "guest")
	arch := map[string]any{"channels": []string{"#arch"}}
	lead.call("join", arch)
	api.call("join", arch)
	guest.call("who", map[string]any{})
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
	askAPI := map[string]any{"to": "#arch", "text": "@api can you review the migration?"}

	failNextRedisCommand(c, "mention:lead:#arch")
	api.callExpectingError("leave", arch)
	failNextRedisCommand(c, "agent:api")
	svc.CheckDepartures(ctx)
	require.Equal(t, "#arch#2 ! api left #arch", lead.call("read", map[string]any{"mentions_only": true}))
	require.Equal(t,
		[]string{"! not in #arch: @api (present in swarm, not subscribed)"},
		noticeLines(lead.call("send", askAPI)), "the departure is not recorded yet")

	svc.CheckDepartures(ctx)
	assert.Equal(t,
		[]string{"! not present: @api (left, last seen 0s ago)"}, noticeLines(lead.call("send", askAPI)))
	bound, err := c.rdb.HExists(ctx, "chorus:agents", "api").Result()
	require.NoError(t, err)
	assert.False(t, bound, "the handle is no longer bound to the swarm it left")
	assert.Contains(t, c.newAgent(0, "another-swarm", "api").call("join", arch), "joined #arch")
	assert.Contains(t, guest.call("send", map[string]any{"to": "@lead", "text": "still registered"}), "sent @lead#1")
	svc.CheckDepartures(ctx)
	assert.NotContains(t, lead.call("read", map[string]any{}), "left #arch", "no second line")
}

// TestRegistrationSupersedesUnfinishedLeave verifies that a member whose leave
// of its last channel stopped partway and who then registers again stays
// registered. The registration finishes the older leave itself: the channel is
// told at once, and no later check records the member as left.
func TestRegistrationSupersedesUnfinishedLeave(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "registers-again"
	arch := map[string]any{"channels": []string{"#arch"}}
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", arch)
	api.call("join", arch)
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})

	failNextRedisCommand(c, "mention:lead:#arch")
	api.callExpectingError("leave", arch)
	assert.Contains(t, api.call("who", map[string]any{}), "me: @api")
	assert.Equal(t, "#arch#2 ! api left #arch", lead.call("read", map[string]any{"mentions_only": true}))

	c.replicas[0].svc.CheckDepartures(context.Background())
	assert.Equal(t, "none", api.call("read", map[string]any{}), "the registration stands")
	out := lead.call("send", map[string]any{"to": "#arch", "text": "@api can you review the migration?"})
	assert.Equal(t, []string{"! not in #arch: @api (present in swarm, not subscribed)"}, noticeLines(out))
}

// TestChannelRemovalDoesNotRestoreFinishedLeave verifies that removing a
// channel cannot bring back the record of a leave that has finished. The
// member's leave is paused before its last writes, the removal of the channel
// by its last other member is paused just before it marks that record, the
// first leave then finishes and deletes the record, and the removal resumes.
func TestChannelRemovalDoesNotRestoreFinishedLeave(t *testing.T) {
	ctx := context.Background()
	c := newTestCluster(t, 1, nil)
	const swarm = "removal-order"
	arch := map[string]any{"channels": []string{"#arch"}}
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch", "#ops"}})
	api.call("join", arch)

	// pauseBefore stops the server just before its next Redis command that
	// carries arg. reached is closed when the server is there; closing resume
	// lets it go on.
	pauseBefore := func(arg string) (reached, resume chan struct{}) {
		reached, resume = make(chan struct{}), make(chan struct{})
		beforeNextRedisCommand(c, arg, func() {
			close(reached)
			select {
			case <-resume:
			case <-time.After(5 * time.Second):
				t.Errorf("the server paused before %s was never resumed", arg)
			}
		})
		return reached, resume
	}
	wait := func(what string, ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s", what)
		}
	}

	apiClosing, finishAPI := pauseBefore("cur:api:#arch")
	apiLeft := make(chan struct{})
	go func() {
		defer close(apiLeft)
		assert.Equal(t, "left #arch", api.call("leave", arch))
	}()
	wait("the first leave to reach its last writes", apiClosing)
	leadMarking, finishLead := pauseBefore("leaving:api:#arch")
	leadLeft := make(chan struct{})
	go func() {
		defer close(leadLeft)
		assert.Equal(t, "left #arch", lead.call("leave", arch))
	}()
	wait("the channel removal to reach the leave record", leadMarking)
	close(finishAPI)
	wait("the first leave to finish", apiLeft)
	close(finishLead)
	wait("the channel removal to finish", leadLeft)

	restored, err := c.rdb.HExists(ctx, "map:chorus:"+swarm+":state:content", "leaving:api:#arch").Result()
	require.NoError(t, err)
	assert.False(t, restored, "the record of the finished leave is not written back")
}

// TestLeaveOfLastChannelSurvivesChannelRemoval verifies that an unfinished
// leave of a member's last channel is still finished after the channel itself
// was removed: nobody is owed a line any more, but the member is recorded as
// left.
func TestLeaveOfLastChannelSurvivesChannelRemoval(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "last-removed"
	arch := map[string]any{"channels": []string{"#arch"}}
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch", "#ops"}})
	api.call("join", arch)
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})

	failNextRedisCommand(c, "mention:lead:#arch")
	api.callExpectingError("leave", arch)
	assert.Equal(t, "left #arch", lead.call("leave", arch))
	lead.call("join", arch)
	c.replicas[0].svc.CheckDepartures(context.Background())

	assert.Equal(t, "none", lead.call("read", map[string]any{}), "the new #arch is not told")
	out := lead.call("send", map[string]any{"to": "#ops", "text": "@api are you still on this?"})
	assert.Equal(t, []string{"! not present: @api (left, last seen 0s ago)"}, noticeLines(out))
}

// TestRemovedChannelOwesNoLeaveLine verifies that a leave which stopped before
// its line was published is dropped when the channel itself is removed: a
// channel created later under the same name is not told about it.
func TestRemovedChannelOwesNoLeaveLine(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "leave-removed"
	arch := map[string]any{"channels": []string{"#arch"}}
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch", "#ops"}})
	api.call("join", map[string]any{"channels": []string{"#arch", "#data"}})
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})

	failNextRedisCommand(c, "mention:lead:#arch")
	api.callExpectingError("leave", arch)
	// The last member leaves, which removes #arch, and then creates it anew.
	assert.Equal(t, "left #arch", lead.call("leave", arch))
	lead.call("join", arch)
	c.replicas[0].svc.CheckDepartures(context.Background())
	assert.Equal(t, "none", lead.call("read", map[string]any{}))
}

// TestFailedJoinIsNotALeave verifies that a join which recorded a read
// position but could not subscribe leaves no trace that reads as a leave: the
// handle never became a member, so neither its own leave of that channel nor a
// periodic check tells the channel that it left.
func TestFailedJoinIsNotALeave(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "failed-join"
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
	api.call("join", map[string]any{"channels": []string{"#data"}})

	failNextRedisCommand(c, "sub:api")
	api.callExpectingError("join", map[string]any{"channels": []string{"#arch"}})
	c.replicas[0].svc.CheckDepartures(context.Background())
	assert.Equal(t, "left #arch", api.call("leave", map[string]any{"channels": []string{"#arch"}}))
	c.replicas[0].svc.CheckDepartures(context.Background())
	assert.Equal(t, "none", lead.call("read", map[string]any{}))
}

// TestDepartureLinesKeepHandleSpelling verifies that two members whose handles
// differ only by letter case are told apart: each one's leave is announced.
func TestDepartureLinesKeepHandleSpelling(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "spelling"
	lead := c.newAgent(0, swarm, "lead")
	upper := c.newAgent(0, swarm, "API")
	lower := c.newAgent(0, swarm, "api")
	for _, a := range []*emulatedAgent{lead, upper, lower} {
		a.call("join", map[string]any{"channels": []string{"#arch", "#data"}})
	}
	leave := map[string]any{"channels": []string{"#arch"}}
	upper.call("leave", leave)
	lower.call("leave", leave)
	assert.Equal(t, []string{
		"#arch#1 ! API left #arch",
		"#arch#2 ! api left #arch",
	}, strings.Split(lead.call("read", map[string]any{}), "\n"))
}

// TestLeaveIsAnnouncedToRemainingMembers verifies that the members who stay in
// a channel are told when another member leaves it: one line in that channel
// only, waking the author of the pin and a sender still waiting on the leaver,
// while the leaver stays registered through its other channel. A reply to that
// line is addressed to nobody.
func TestLeaveIsAnnouncedToRemainingMembers(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "leaving"
	lead := c.newAgent(0, swarm, "lead")
	qa := c.newAgent(0, swarm, "qa")
	ops := c.newAgent(0, swarm, "ops")
	db := c.newAgent(0, swarm, "db")
	for _, a := range []*emulatedAgent{lead, qa, ops} {
		a.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	db.call("join", map[string]any{"channels": []string{"#arch", "#data"}})
	lead.call("send", map[string]any{"to": "#arch", "text": "Goal: ship the migration", "pin": true})
	qa.send("#arch", "@db is migration 004 applied?", 0)
	for _, a := range []*emulatedAgent{lead, qa, ops} {
		a.call("read", map[string]any{})
	}

	assert.Equal(t, "left #arch", db.call("leave", map[string]any{"channels": []string{"#arch"}}))

	onlyAddressed := map[string]any{"mentions_only": true}
	assert.Equal(t, "#arch#3 ! db left #arch", lead.call("read", onlyAddressed), "the line wakes the author of the pin")
	assert.Equal(t, "#arch#3 ! db left #arch", qa.call("read", onlyAddressed),
		"the line wakes the sender of a message the leaver never read")
	assert.Equal(t, "none", ops.call("read", onlyAddressed), "the line wakes nobody else")
	assert.Equal(t, "#arch#3 ! db left #arch", ops.call("read", map[string]any{}))
	assert.Equal(t, "none", db.call("read", map[string]any{}), "#data is told nothing")
	assert.Contains(t, lead.call("who", map[string]any{}), "@db", "the leaver is still registered through #data")

	out := lead.call("send", map[string]any{"to": "#arch", "text": "noted", "reply_to": 3})
	assert.Empty(t, noticeLines(out), "a reply to the line is addressed to nobody")
}

// TestDepartureWakesTheSenderOfAnUnreadReply covers a member that expires
// with an unread reply to one of its messages, where the reply does not spell
// its handle and the message it answers has since been trimmed from the
// channel. The sender of the reply is waiting on the member, so the departure
// line wakes it; a member that only posted to the channel is not woken.
func TestDepartureWakesTheSenderOfAnUnreadReply(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{
		chorus.WithOnlineWindow(2 * time.Minute), chorus.WithStreamMaxLen(2),
	})
	const swarm = "unread-reply"
	lead := c.newAgent(0, swarm, "lead")
	db := c.newAgent(0, swarm, "db")
	api := c.newAgent(0, swarm, "api")
	for _, a := range []*emulatedAgent{lead, db, api} {
		a.call("join", map[string]any{"channels": []string{"#arch"}})
	}
	api.send("#arch", "which port does staging use?", 0)
	db.call("read", map[string]any{})
	db.send("#arch", "8443", 1)
	lead.send("#arch", "the staging database is back", 0)
	lead.call("read", map[string]any{})
	db.call("read", map[string]any{})

	onlyAddressed := map[string]any{"mentions_only": true}
	c.advanceClock(90 * time.Second)
	lead.call("read", onlyAddressed)
	db.call("read", onlyAddressed)
	c.advanceClock(60 * time.Second)
	c.replicas[0].svc.CheckDepartures(context.Background())

	assert.Equal(t, "#arch#4 ! api became unreachable", db.call("read", onlyAddressed))
	assert.Equal(t, "none", lead.call("read", onlyAddressed))
}

// TestDepartureWakesTheSenderOfAReplyStoredByAnOlderServer covers the same
// wait across an upgrade: the unread reply was stored by a server that did not
// yet save whom a reply answers, and the message it answers is still retained.
func TestDepartureWakesTheSenderOfAReplyStoredByAnOlderServer(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	storeAsAnOlderServer(c)
	const swarm = "older-unread-reply"
	db := c.newAgent(0, swarm, "db")
	api := c.newAgent(0, swarm, "api")
	db.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	api.send("#arch", "which port does staging use?", 0)
	db.call("read", map[string]any{})
	db.send("#arch", "8443", 1)

	onlyAddressed := map[string]any{"mentions_only": true}
	c.advanceClock(90 * time.Second)
	db.call("read", onlyAddressed)
	c.advanceClock(60 * time.Second)
	c.replicas[0].svc.CheckDepartures(context.Background())

	assert.Equal(t, "#arch#3 ! api became unreachable", db.call("read", onlyAddressed))
}

// TestLeaveAfterDormancyIsAnnounced verifies that a dormant agent can leave
// without joining again, and that its leave is told even when the channel was
// quiet since the line that said it was not reachable: that line stands for a
// repeated absence, never for a leave.
func TestLeaveAfterDormancyIsAnnounced(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "dormant-leave"
	bob := c.newAgent(0, swarm, "bob")
	alice := c.newAgent(0, swarm, "alice")
	join := map[string]any{"channels": []string{"#work"}}
	bob.call("join", join)
	alice.call("join", join)

	c.advanceClock(90 * time.Second)
	bob.call("read", map[string]any{})
	c.advanceClock(60 * time.Second)
	c.replicas[0].svc.CheckDepartures(t.Context())
	assert.Equal(t, "#work#1 ! alice became unreachable", bob.call("read", map[string]any{}))

	assert.Equal(t, "left #work", alice.call("leave", join))
	assert.Equal(t, "#work#2 ! alice left #work", bob.call("read", map[string]any{}))
}

// TestCallResumesARecentDormantMark verifies that any call resumes a dormant
// agent at once, even when the mark carries a recent last-seen time, as one
// written by a server whose clock runs behind would: the refresh that is
// otherwise written at most once per presence interval is not skipped.
func TestCallResumesARecentDormantMark(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "recent-mark"
	api := c.newAgent(0, swarm, "api")
	api.call("join", map[string]any{"channels": []string{"#work"}})
	state, err := rmap.Join(t.Context(), "chorus:"+swarm+":state", c.rdb)
	require.NoError(t, err)
	defer state.Close()
	marked := fmt.Sprintf(`{"ts":%d,"gone":"expired"}`, c.currentTime().Unix())
	_, err = state.SetAndWait(t.Context(), "agent:api", marked)
	require.NoError(t, err)

	c.advanceClock(time.Second)
	assert.Equal(t, "none", api.call("read", map[string]any{}))
	assertStoredRegistration(t, c, swarm, "api", c.currentTime().Unix(), "")
}

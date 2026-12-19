package chorus_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goadesign/chorus/chorus"
	genmcpchorus "github.com/goadesign/chorus/gen/mcp_chorus"
)

// TestDepartureRequestCompletesAfterHandoffReport follows a person's request
// that an agent which does not lead the channel leave it. The request is saved
// once per registration and asks only that agent. The agent cannot leave until
// it replies to the request with a report that mentions the channel's lead,
// and its leave then completes the request on the departure line.
func TestDepartureRequestCompletesAfterHandoffReport(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "handoff"
	base := c.replicas[0].httpServer.URL
	arch := map[string]any{"channels": []string{"#arch"}}
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	qa := c.newAgent(0, swarm, "qa")
	for _, a := range []*emulatedAgent{lead, api, qa} {
		a.call("join", arch)
	}
	lead.call("send", map[string]any{"to": "#arch", "text": "Lead: @lead | Goal: ship the migration", "pin": true})
	for _, a := range []*emulatedAgent{lead, api, qa} {
		a.call("read", map[string]any{})
	}
	registration := agentRegistration(t, base, swarm, "api")
	generation := departureChannelGeneration(t, base, swarm, "#arch")

	req, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", registration, generation, http.StatusCreated)
	assert.Equal(t, "#arch", req.Channel)
	assert.Equal(t, "api", req.Handle)
	assert.Equal(t, "sam", req.By)
	assert.Equal(t, 2, req.Seq)
	assert.Equal(t, "report", req.WaitingFor)
	again, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", registration, generation, http.StatusCreated)
	assert.Equal(t, req, again, "asking again returns the pending request")

	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	channel := viewChannelNamed(t, doc, "#arch")
	assert.Equal(t, 2, channel.HeadSeq, "asking again publishes no second line")
	assert.Equal(t, []viewDepartureRequest{req}, channel.Departures)
	asked := channel.Messages[len(channel.Messages)-1]
	assert.Equal(t, "sam", asked.Sender)
	require.NotNil(t, asked.Departure)
	assert.Equal(t, req.ID, asked.Departure.RequestID)
	assert.Equal(t, "api", asked.Departure.Handle)
	assert.Equal(t, "requested", asked.Departure.State)

	assert.Equal(t, "none", qa.call("read", map[string]any{"mentions_only": true}), "the request wakes only its agent")
	assert.Equal(t, "#arch#2 @sam (human): asked @api to hand off its work and leave #arch\n"+
		"! #arch#2 asks you to hand off your work and leave #arch. Finish or hand off your work, "+
		"reply to #arch#2 with your handoff report, mentioning @lead, the lead, then leave #arch.",
		api.call("read", map[string]any{"mentions_only": true}))

	refusal := toolRefusal(t, api, "", "leave", arch)
	assert.Contains(t, refusal, "a person asked you to leave this channel after handing off: "+
		"first reply to #arch#2 with your handoff report, mentioning @lead, the lead")
	unmentioned := api.call("send", map[string]any{
		"to": "#arch", "text": "Migration 004 is applied. qa owns the rollback test.", "reply_to": 2,
	})
	assert.Contains(t, unmentioned, "! #arch#2: not recorded as your handoff report. "+
		"Reply to #arch#2 again, mentioning @lead, the lead of #arch.")
	recorded := api.call("send", map[string]any{
		"to": "#arch", "text": "@lead Migration 004 is applied. qa owns the rollback test.", "reply_to": 2,
	})
	assert.Contains(t, recorded, "! #arch#2: handoff report recorded. You can now leave #arch.")
	doc, _ = getView(t, base, swarm, "", 0, http.StatusOK)
	reported := viewChannelNamed(t, doc, "#arch").Departures
	require.Len(t, reported, 1)
	assert.Equal(t, "leave", reported[0].WaitingFor)

	assert.Equal(t, "left #arch", api.call("leave", arch))
	doc, _ = getView(t, base, swarm, "", 0, http.StatusOK)
	channel = viewChannelNamed(t, doc, "#arch")
	assert.Empty(t, channel.Departures)
	left := channel.Messages[len(channel.Messages)-1]
	assert.Equal(t, "api", left.Sender)
	require.NotNil(t, left.Departure)
	assert.Equal(t, viewDepartureMark{req.ID, "api", "completed"}, *left.Departure)
	assert.Contains(t, lead.call("read", map[string]any{"mentions_only": true}), "#arch#5 ! api left #arch")
	_, code := requestDeparture(t, base, swarm, "sam", "#arch", "api", registration, generation, http.StatusConflict)
	assert.Equal(t, "agent_unavailable", code, "an agent that left is not asked again")
}

// TestDepartingLeadWaitsForItsSuccessor covers a request for the channel's
// lead. After its report, the lead may leave only once another agent re-pins
// the board as the lead itself; a pin the lead writes naming the teammate does
// not count, because it shows no agreement from that teammate.
func TestDepartingLeadWaitsForItsSuccessor(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "lead-handoff"
	base := c.replicas[0].httpServer.URL
	arch := map[string]any{"channels": []string{"#arch"}}
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", arch)
	api.call("join", arch)
	lead.call("send", map[string]any{"to": "#arch", "text": "Lead: @lead | Goal: ship the migration", "pin": true})
	lead.call("read", map[string]any{})
	requestDeparture(t, base, swarm, "sam", "#arch", "lead", agentRegistration(t, base, swarm, "lead"),
		departureChannelGeneration(t, base, swarm, "#arch"), http.StatusCreated)

	assert.Equal(t, "#arch#2 @sam (human): asked @lead to hand off its work and leave #arch\n"+
		"! #arch#2 asks you to hand off your work and leave #arch. Finish or hand off your work, "+
		"reply to #arch#2 with your handoff report, ask a teammate to take over as lead and wait until "+
		"it re-pins the board starting with `Lead: @<its handle>`, then leave #arch.",
		lead.call("read", map[string]any{"mentions_only": true}))
	recorded := lead.call("send", map[string]any{"to": "#arch", "text": "@api please take over the lead.", "reply_to": 2})
	assert.Contains(t, recorded, "! #arch#2: handoff report recorded. You lead #arch: "+
		"leave it once a teammate re-pins the board starting with `Lead: @<its handle>`.")
	waitingFor := func() string {
		doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
		requests := viewChannelNamed(t, doc, "#arch").Departures
		require.Len(t, requests, 1)
		return requests[0].WaitingFor
	}
	assert.Equal(t, "new_lead", waitingFor())

	lead.call("send", map[string]any{"to": "#arch", "text": "Lead: @api | Goal: ship the migration", "pin": true})
	refusal := toolRefusal(t, lead, "", "leave", arch)
	assert.Contains(t, refusal, "you lead #arch, so first ask a teammate to take over as lead",
		"the outgoing lead cannot name its successor")
	assert.Equal(t, "new_lead", waitingFor())
	api.call("send", map[string]any{"to": "#arch", "text": "Lead: @api | Goal: ship the migration", "pin": true})
	assert.Equal(t, "leave", waitingFor())
	assert.Equal(t, "left #arch", lead.call("leave", arch))
}

// TestLastAgentLeavesAtOnce covers a request for the only agent in a channel.
// It has nobody to hand off to, so it may leave without a report. A person
// who is still online keeps the channel and its plan; when nobody remains,
// the plan is retired and the messages stay.
func TestLastAgentLeavesAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		away    time.Duration
		wantPin bool
	}{
		{name: "the person stays", wantPin: true},
		{name: "nobody remains", away: 6 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCluster(t, 1, nil)
			const swarm = "last-agent"
			base := c.replicas[0].httpServer.URL
			arch := map[string]any{"channels": []string{"#arch"}}
			api := c.newAgent(0, swarm, "api")
			api.call("join", arch)
			api.call("send", map[string]any{"to": "#arch", "text": "Lead: @api | Goal: ship the migration", "pin": true})
			req, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", agentRegistration(t, base, swarm, "api"),
				departureChannelGeneration(t, base, swarm, "#arch"), http.StatusCreated)
			assert.Equal(t, "leave", req.WaitingFor, "the leading last agent waits for nobody")
			assert.Equal(t, "#arch#2 @sam (human): asked @api to hand off its work and leave #arch\n"+
				"! #arch#2 asks you to leave #arch. You are its last agent: finish your work, then leave #arch.",
				api.call("read", map[string]any{"mentions_only": true}))

			c.advanceClock(tc.away)
			assert.Equal(t, "left #arch", api.call("leave", arch))
			doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
			channel := viewChannelNamed(t, doc, "#arch")
			assert.Equal(t, tc.wantPin, channel.Pin != nil)
			require.Len(t, channel.Messages, 3, "the plan, the request and the departure line stay")
			assert.Equal(t, "Lead: @api | Goal: ship the migration", channel.Messages[0].Text)
			require.NotNil(t, channel.Messages[2].Departure)
			assert.Equal(t, "completed", channel.Messages[2].Departure.State)
		})
	}
}

// TestViewNamesTheLeadThatWaitsForATeammate covers the view's lead_with_team,
// which the dashboard reads before anyone is asked: the agent the pin
// identifies as the channel's lead, and only while another agent is there to
// take over, by the rule the leave refusal applies.
func TestViewNamesTheLeadThatWaitsForATeammate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		members []string
		pin     string
		want    string
	}{
		{name: "a lead with a teammate", members: []string{"nora", "eli"}, pin: "Lead: @nora | Ship orders.", want: "nora"},
		{name: "the only agent", members: []string{"nora"}, pin: "Lead: @nora | Ship orders."},
		{name: "handles that differ only in case", members: []string{"nora", "Nora"}, pin: "Lead: @nora | Ship orders."},
		{name: "a pin that spells the lead differently", members: []string{"nora", "eli"}, pin: "Lead: @Nora | Ship orders."},
		{name: "a pin without a lead", members: []string{"nora", "eli"}, pin: "Goal: ship orders."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCluster(t, 1, nil)
			const swarm = "lead-with-team"
			var first *emulatedAgent
			for _, handle := range tc.members {
				a := c.newAgent(0, swarm, handle)
				a.call("join", map[string]any{"channels": []string{"#shipping"}})
				first = cmp.Or(first, a)
			}
			first.call("send", map[string]any{"to": "#shipping", "text": tc.pin, "pin": true})
			doc, _ := getView(t, c.replicas[0].httpServer.URL, swarm, "", 0, http.StatusOK)
			got := viewChannelNamed(t, doc, "#shipping").LeadWithTeam
			if tc.want == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tc.want, *got)
		})
	}
}

// TestDepartureRequestRefusals sends requests the server must refuse, and
// checks that none of them asked anyone.
func TestDepartureRequestRefusals(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "refusals"
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	qa := c.newAgent(0, swarm, "qa")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	qa.call("join", map[string]any{"channels": []string{"#data"}})
	postLocalMessage(t, base, swarm, "pat", "human", "#arch", "Following along.", "")
	registration := agentRegistration(t, base, swarm, "api")
	generation := departureChannelGeneration(t, base, swarm, "#arch")

	for _, tc := range []struct {
		name, swarm, viewer, channel, handle, registration, want string
	}{
		{"another registration", swarm, "sam", "#arch", "api", "a-registration-shown-earlier", "agent_unavailable"},
		{"not in the channel", swarm, "sam", "#arch", "qa", agentRegistration(t, base, swarm, "qa"), "agent_unavailable"},
		{"unknown handle", swarm, "sam", "#arch", "db", registration, "agent_unavailable"},
		{"a person", swarm, "sam", "#arch", "pat", registration, "agent_unavailable"},
		{"unknown swarm", "elsewhere", "sam", "#arch", "api", registration, "agent_unavailable"},
		{"viewer is all", swarm, "all", "#arch", "api", registration, "invalid_viewer"},
		{"viewer is the agent", swarm, "api", "#arch", "api", registration, "invalid_viewer"},
		{"viewer is another agent", swarm, "lead", "#arch", "api", registration, "invalid_viewer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, code := requestDeparture(t, base, tc.swarm, tc.viewer, tc.channel, tc.handle, tc.registration,
				generation, http.StatusConflict)
			assert.Equal(t, tc.want, code)
		})
	}
	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	channel := viewChannelNamed(t, doc, "#arch")
	assert.Equal(t, 1, channel.HeadSeq)
	assert.Empty(t, channel.Departures)
	assert.Equal(t, "none", api.call("read", map[string]any{"mentions_only": true}))
	assert.NotContains(t, listSwarms(t, base), "elsewhere")
}

// TestDepartureConfirmationRejectsRecreatedEmptyChannel sends a confirmation
// after the same registered agent has left and rejoined a never-posted channel.
func TestDepartureConfirmationRejectsRecreatedEmptyChannel(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	const swarm = "empty-channel"
	base := c.replicas[0].httpServer.URL
	other := c.replicas[1].httpServer.URL
	api := c.newAgent(0, swarm, "api")
	arch := map[string]any{"channels": []string{"#arch"}}
	api.call("join", map[string]any{"channels": []string{"#arch", "#support"}})
	registration := agentRegistration(t, base, swarm, "api")
	before, etag := getView(t, base, swarm, "", 0, http.StatusOK)
	original := viewChannelNamed(t, before, "#arch")
	require.NotEmpty(t, original.Generation)
	require.Empty(t, original.Messages)

	assert.Equal(t, "left #arch", api.call("leave", arch))
	api.call("join", arch)
	require.Equal(t, registration, agentRegistration(t, other, swarm, "api"), "the agent stayed in #support")
	current, _ := getView(t, other, swarm, etag, 0, http.StatusOK)
	replacement := viewChannelNamed(t, current, "#arch")
	require.NotEmpty(t, replacement.Generation)
	require.NotEqual(t, original.Generation, replacement.Generation)
	require.Empty(t, replacement.Messages)

	_, code := requestDeparture(t, other, swarm, "sam", "#arch", "api", registration,
		original.Generation, http.StatusConflict)
	assert.Equal(t, "channel_changed", code)
	refused, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	refusedChannel := viewChannelNamed(t, refused, "#arch")
	assert.Empty(t, refusedChannel.Messages)
	assert.Empty(t, refusedChannel.Departures)
	require.Len(t, refusedChannel.Positions, 1, "the rejected confirmation did not subscribe the viewer")
	assert.Equal(t, "api", refusedChannel.Positions[0].Handle)

	request, _ := requestDeparture(t, other, swarm, "sam", "#arch", "api", registration,
		replacement.Generation, http.StatusCreated)
	again, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", registration,
		replacement.Generation, http.StatusCreated)
	assert.Equal(t, request, again)
	accepted, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	acceptedChannel := viewChannelNamed(t, accepted, "#arch")
	assert.Equal(t, replacement.Generation, acceptedChannel.Generation)
	assert.Equal(t, []viewDepartureRequest{request}, acceptedChannel.Departures)
	assert.Len(t, acceptedChannel.Messages, 1, "only the current confirmation published a request")
}

// TestWithdrawnDepartureRequestStopsAsking withdraws a request before the agent
// reads it. The request line then gives no instructions, the agent leaves as
// it always could, and only the pending request can be withdrawn. A person
// cannot answer a line about a request from the dashboard.
func TestWithdrawnDepartureRequestStopsAsking(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	const swarm = "withdrawn"
	base := c.replicas[0].httpServer.URL
	arch := map[string]any{"channels": []string{"#arch"}}
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	lead.call("join", arch)
	api.call("join", arch)
	req, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", agentRegistration(t, base, swarm, "api"),
		departureChannelGeneration(t, base, swarm, "#arch"), http.StatusCreated)

	assert.Empty(t, withdrawDeparture(t, base, swarm, "sam", req.ID, http.StatusNoContent))
	assert.Equal(t, "#arch#1 @sam (human): asked @api to hand off its work and leave #arch\n"+
		"#arch#2 @sam (human): withdrew the request for @api to leave #arch",
		api.call("read", map[string]any{"mentions_only": true}))
	assert.Equal(t, "request_ended", withdrawDeparture(t, base, swarm, "sam", req.ID, http.StatusConflict))
	assert.Equal(t, "request_ended", withdrawDeparture(t, base, swarm, "sam", "no-such-request", http.StatusConflict))

	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	channel := viewChannelNamed(t, doc, "#arch")
	assert.Empty(t, channel.Departures)
	require.Len(t, channel.Messages, 2)
	require.NotNil(t, channel.Messages[1].Departure)
	assert.Equal(t, viewDepartureMark{req.ID, "api", "withdrawn"}, *channel.Messages[1].Departure)
	_, code := postMessage(t, base, swarm, map[string]any{
		"sender": "sam", "kind": "human", "to": "#arch", "text": "Never mind.",
		"reply_position": channel.Messages[0].Position,
	}, http.StatusUnprocessableEntity)
	assert.Equal(t, "invalid_reply", code)
	assert.Equal(t, "left #arch", api.call("leave", arch))
}

// TestDepartureRequestEndsWithItsRegistration covers the two ways a request
// can outlive the session it asked: another session registers the handle, or
// the swarm forgets the handle. Either ends the request and tells the channel
// why, without waking anyone, and the new session is never asked.
func TestDepartureRequestEndsWithItsRegistration(t *testing.T) {
	arch := map[string]any{"channels": []string{"#arch"}}
	t.Run("another session registers", func(t *testing.T) {
		c := newTestCluster(t, 2, nil)
		const swarm = "replaced"
		base := c.replicas[0].httpServer.URL
		lead := c.newAgent(0, swarm, "lead")
		api := c.newAgent(0, swarm, "api")
		lead.call("join", arch)
		api.call("join", arch)
		earlier := agentRegistration(t, base, swarm, "api")
		generation := departureChannelGeneration(t, base, swarm, "#arch")
		req, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", earlier, generation, http.StatusCreated)

		// A join from another Codex conversation registers the handle anew.
		// When ending the earlier request fails, the registration stands and
		// the stale request is no longer pending: the view leaves it out, it
		// cannot be withdrawn, and the next call that registers ends it.
		replacement := c.newAgent(1, swarm, "api")
		failNextRedisCommand(c, "departure:api:#arch")
		toolRefusal(t, replacement, codexRoot, "join", arch)
		require.NotEqual(t, earlier, agentRegistration(t, base, swarm, "api"))
		doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
		assert.Empty(t, viewChannelNamed(t, doc, "#arch").Departures)
		assert.Equal(t, "request_ended", withdrawDeparture(t, base, swarm, "sam", req.ID, http.StatusConflict))
		joined := codexCall(t, replacement, codexRoot, "join", arch, false)
		const ended = "#arch#2 ! the request for api to leave #arch ended: another session registered api"
		assert.Contains(t, joined, "--- unread ---\n"+
			"#arch#1 @sam (human): asked @api to hand off its work and leave #arch\n"+ended+"\n",
			"the new session reads the request with its end, and no instructions")
		assert.Equal(t, "none", lead.call("read", map[string]any{"mentions_only": true}), "the end wakes nobody")
		assert.Contains(t, lead.call("read", map[string]any{}), ended)
		doc, _ = getView(t, base, swarm, "", 0, http.StatusOK)
		assert.Empty(t, viewChannelNamed(t, doc, "#arch").Departures)
		assert.Equal(t, "left #arch", codexCall(t, replacement, codexRoot, "leave", arch, false))
	})
	t.Run("a new request ends the one an interrupted registration left", func(t *testing.T) {
		c := newTestCluster(t, 2, nil)
		const swarm = "asked-again"
		base := c.replicas[0].httpServer.URL
		lead := c.newAgent(0, swarm, "lead")
		api := c.newAgent(0, swarm, "api")
		lead.call("join", arch)
		api.call("join", arch)
		generation := departureChannelGeneration(t, base, swarm, "#arch")
		earlier, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api",
			agentRegistration(t, base, swarm, "api"), generation, http.StatusCreated)
		replacement := c.newAgent(1, swarm, "api")
		failNextRedisCommand(c, "departure:api:#arch")
		toolRefusal(t, replacement, codexRoot, "join", arch)

		later, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api",
			agentRegistration(t, base, swarm, "api"), generation, http.StatusCreated)
		assert.NotEqual(t, earlier.ID, later.ID)
		assert.Contains(t, lead.call("read", map[string]any{}),
			"#arch#2 ! the request for api to leave #arch ended: another session registered api\n"+
				"#arch#3 @sam (human): asked @api to hand off its work and leave #arch")
		doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
		requests := viewChannelNamed(t, doc, "#arch").Departures
		require.Len(t, requests, 1)
		assert.Equal(t, later.ID, requests[0].ID)
	})
	t.Run("the swarm forgets the handle", func(t *testing.T) {
		c := newTestCluster(t, 1, []chorus.Option{
			chorus.WithOnlineWindow(2 * time.Minute),
			chorus.WithSwarmTTL(time.Hour),
		})
		const swarm = "forgotten"
		base := c.replicas[0].httpServer.URL
		lead := c.newAgent(0, swarm, "lead")
		api := c.newAgent(0, swarm, "api")
		lead.call("join", arch)
		api.call("join", arch)
		requestDeparture(t, base, swarm, "sam", "#arch", "api", agentRegistration(t, base, swarm, "api"),
			departureChannelGeneration(t, base, swarm, "#arch"), http.StatusCreated)
		lead.call("read", map[string]any{})

		c.advanceClock(3 * time.Minute)
		lead.call("who", map[string]any{})
		c.advanceClock(2 * time.Hour)
		lead.call("who", map[string]any{})
		read := lead.call("read", map[string]any{})
		assert.Contains(t, read, "! the request for api to leave #arch ended: api was forgotten")
		doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
		assert.Empty(t, viewChannelNamed(t, doc, "#arch").Departures)
	})
}

// TestInterruptedDepartureRequestKeepsOneReplyTarget stops a request at each
// step that can fail. A request is saved only with the line that asks the
// agent, and that line is the only one the agent is told to answer: a line
// stored by an attempt that stopped before saving its request gives no
// instructions, even once a later post publishes it, and asking again for a
// saved request finishes publishing its line instead of posting another.
func TestInterruptedDepartureRequestKeepsOneReplyTarget(t *testing.T) {
	arch := map[string]any{"channels": []string{"#arch"}}
	const asked = "@sam (human): asked @api to hand off its work and leave #arch"
	t.Run("saving the request fails", func(t *testing.T) {
		c := newTestCluster(t, 1, nil)
		const swarm = "unsaved"
		base := c.replicas[0].httpServer.URL
		lead := c.newAgent(0, swarm, "lead")
		api := c.newAgent(0, swarm, "api")
		lead.call("join", arch)
		api.call("join", arch)
		registration := agentRegistration(t, base, swarm, "api")
		generation := departureChannelGeneration(t, base, swarm, "#arch")
		failNextRedisCommand(c, "departure:api:#arch")
		requestDeparture(t, base, swarm, "sam", "#arch", "api", registration, generation, http.StatusInternalServerError)

		// An ordinary post publishes past the line the attempt stored.
		lead.call("send", map[string]any{"to": "#arch", "text": "Migration 004 is next."})
		read := api.call("read", map[string]any{})
		assert.Contains(t, read, "#arch#1 "+asked+"\n#arch#2 @lead: Migration 004 is next.")
		assert.NotContains(t, read, "asks you")
		doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
		assert.Empty(t, viewChannelNamed(t, doc, "#arch").Departures)

		req, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", registration, generation, http.StatusCreated)
		assert.Equal(t, 3, req.Seq)
		assert.Contains(t, api.call("read", map[string]any{"mentions_only": true}),
			"#arch#3 "+asked+"\n! #arch#3 asks you to hand off your work and leave #arch.")
		stale := api.call("send", map[string]any{"to": "#arch", "text": "@lead Handing off.", "reply_to": 1})
		assert.NotContains(t, stale, "handoff report")
		assert.Contains(t, api.call("send", map[string]any{"to": "#arch", "text": "@lead Handing off.", "reply_to": 3}),
			"! #arch#3: handoff report recorded. You can now leave #arch.")
		doc, _ = getView(t, base, swarm, "", 0, http.StatusOK)
		requests := viewChannelNamed(t, doc, "#arch").Departures
		require.Len(t, requests, 1)
		assert.Equal(t, req.ID, requests[0].ID)
		assert.Equal(t, "leave", requests[0].WaitingFor)
	})
	t.Run("publishing the line fails", func(t *testing.T) {
		c := newTestCluster(t, 1, nil)
		const swarm = "unpublished"
		base := c.replicas[0].httpServer.URL
		lead := c.newAgent(0, swarm, "lead")
		api := c.newAgent(0, swarm, "api")
		lead.call("join", arch)
		api.call("join", arch)
		registration := agentRegistration(t, base, swarm, "api")
		generation := departureChannelGeneration(t, base, swarm, "#arch")
		failNextRedisCommand(c, "mention:api:#arch")
		requestDeparture(t, base, swarm, "sam", "#arch", "api", registration, generation, http.StatusInternalServerError)
		doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
		saved := viewChannelNamed(t, doc, "#arch").Departures
		require.Len(t, saved, 1)
		assert.Equal(t, 1, saved[0].Seq)
		assert.Equal(t, "none", api.call("read", map[string]any{"mentions_only": true}), "nothing is published yet")

		again, _ := requestDeparture(t, base, swarm, "sam", "#arch", "api", registration, generation, http.StatusCreated)
		assert.Equal(t, saved[0].ID, again.ID)
		assert.Equal(t, 1, again.Seq)
		assert.Contains(t, api.call("read", map[string]any{"mentions_only": true}),
			"#arch#1 "+asked+"\n! #arch#1 asks you to hand off your work and leave #arch.")
		assert.Contains(t, api.call("send", map[string]any{"to": "#arch", "text": "@lead Handing off.", "reply_to": 1}),
			"! #arch#1: handoff report recorded. You can now leave #arch.")
		assert.Equal(t, 1, strings.Count(lead.call("read", map[string]any{}), asked), "one line asks the agent")
	})
}

// departureChannelGeneration reads the channel lifetime shown to the dashboard.
func departureChannelGeneration(t *testing.T, base, swarm, channel string) string {
	t.Helper()
	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	generation := viewChannelNamed(t, doc, channel).Generation
	require.NotEmpty(t, generation)
	return generation
}

// requestDeparture sends the registration and channel generation shown to the
// viewer. It returns the saved request or error name.
func requestDeparture(
	t *testing.T, base, swarm, viewer, channel, handle, registration, generation string, status int,
) (viewDepartureRequest, string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{
		"channel": channel, "handle": handle, "registration_id": registration, "generation": generation,
	})
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodPost, base+"/swarms/"+swarm+"/departures", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Chorus-Viewer", viewer)
	raw := departureCall(t, req, status)
	if status != http.StatusCreated {
		return viewDepartureRequest{}, errorName(t, raw)
	}
	var res viewDepartureRequest
	require.NoError(t, json.Unmarshal(raw, &res))
	return res, ""
}

// withdrawDeparture withdraws request id as viewer and returns the error name,
// empty on success.
func withdrawDeparture(t *testing.T, base, swarm, viewer, id string, status int) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodDelete, base+"/swarms/"+swarm+"/departures/"+id, nil)
	require.NoError(t, err)
	req.Header.Set("Chorus-Viewer", viewer)
	raw := departureCall(t, req, status)
	if status == http.StatusNoContent {
		return ""
	}
	return errorName(t, raw)
}

// departureCall sends req and returns its body after checking its status.
func departureCall(t *testing.T, req *http.Request, status int) []byte {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode, "%s", raw)
	return raw
}

// errorName decodes the name of a typed error response.
func errorName(t *testing.T, raw []byte) string {
	t.Helper()
	var failure struct {
		Name string `json:"name"`
	}
	require.NoError(t, json.Unmarshal(raw, &failure))
	return failure.Name
}

// agentRegistration returns the registration the view shows for handle.
func agentRegistration(t *testing.T, base, swarm, handle string) string {
	t.Helper()
	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	for _, agent := range doc.Agents {
		if agent.Handle == handle {
			require.NotEmpty(t, agent.RegistrationID)
			return agent.RegistrationID
		}
	}
	t.Fatalf("no agent %s in the view of %s", handle, swarm)
	return ""
}

// viewChannelNamed returns the channel name from doc.
func viewChannelNamed(t *testing.T, doc viewDoc, name string) viewChannel {
	t.Helper()
	i := slices.IndexFunc(doc.Channels, func(ch viewChannel) bool { return ch.Name == name })
	require.GreaterOrEqual(t, i, 0, "no channel %s", name)
	return doc.Channels[i]
}

// toolRefusal calls tool as a, from the Codex conversation thread when it is
// not empty, and returns the text of the error it must return.
func toolRefusal(t *testing.T, a *emulatedAgent, thread, tool string, args map[string]any) string {
	t.Helper()
	input, err := json.Marshal(a.withIdentity(tool, args))
	require.NoError(t, err)
	var meta json.RawMessage
	if thread != "" {
		meta, err = json.Marshal(map[string]string{"threadId": thread})
		require.NoError(t, err)
	}
	result, err := a.replica.mcpClient.ToolsCall()(context.Background(), &genmcpchorus.ToolsCallPayload{
		Name: tool, Arguments: input, Meta: meta,
	})
	require.NoError(t, err)
	complete, ok := result.(*genmcpchorus.ToolsCallResult).Outcome.AsComplete()
	require.True(t, ok)
	require.Len(t, complete.Content, 1)
	require.NotNil(t, complete.Content[0].Text)
	text := *complete.Content[0].Text
	require.True(t, complete.IsError != nil && *complete.IsError, text)
	return strings.TrimSpace(text)
}

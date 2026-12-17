// Tests of the who answer's layout, which only package-internal code can
// build without a server.
package chorus

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestDirectoryLayout verifies the lines of a who answer: the heading that
// says what present means, a present member's unread mentions in the singular
// and in the plural with the age of the oldest, a person marked as human, each
// departed agent with how it went and when it was last seen, that the
// departed section is left out when nobody departed, and the closing note for
// each channel that held stored entries the counts passed over.
func TestDirectoryLayout(t *testing.T) {
	now := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
	sent := func(ago time.Duration) int64 { return now.Add(-ago).UnixMilli() }
	snap := map[string]string{
		roleMapKey("api"):             "API Engineer",
		roleMapKey("db"):              "Database Specialist",
		roleMapKey("lead"):            "Tech Lead",
		roleMapKey("qa"):              "QA Engineer",
		roleMapKey("sam"):             "Reviewer",
		modelMapKey("sam"):            humanModel,
		channelMapKey("#arch"):        "Schema and API contract decisions",
		headMapKey("#arch"):           "2",
		cursorMapKey("lead", "#arch"): "1",
	}
	present := []handleState{
		{handle: "api", agent: true, present: true},
		{handle: "db", agent: true, present: true},
		{handle: "lead", agent: true, present: true},
		{handle: "sam", present: true},
	}
	departed := []handleState{
		{handle: "ops", agent: true, gone: goneLeft, lastSeen: now.Add(-22 * time.Minute)},
		{handle: "qa", agent: true, gone: goneExpired, lastSeen: now.Add(-8 * time.Hour)},
	}
	backlogs := map[string]mentionBacklog{
		"api": {count: 1, oldestMs: sent(14 * time.Minute)},
		"db":  {count: 3, oldestMs: sent(2 * time.Hour)},
		"qa":  {count: 6, oldestMs: sent(7 * time.Hour)},
	}

	want := strings.Join([]string{
		"me: @lead (Tech Lead)",
		"present (registered):",
		"@api (API Engineer) [1 unread mention, 14m ago]",
		"@db (Database Specialist) [3 unread mentions, oldest 2h ago]",
		"@lead (Tech Lead)",
		"human @sam (Reviewer)",
		"not reachable (still subscribed):",
		"@qa (QA Engineer) [last seen 8h ago, 6 unread mentions, oldest 7h ago]",
		"departed:",
		"@ops [left, last seen 22m ago]",
		"channels:",
		"#arch [sub, 1 unread, head #2] - Schema and API contract decisions",
		"dm: 0 unread",
	}, "\n")
	subs := []string{"#arch"}
	assert.Equal(t, want, formatDirectory(now, "lead", present, departed, backlogs, nil, snap, subs))

	nobodyGone := formatDirectory(now, "lead", present, nil, backlogs, nil, snap, subs)
	assert.Equal(t, strings.Replace(want, "not reachable (still subscribed):\n"+
		"@qa (QA Engineer) [last seen 8h ago, 6 unread mentions, oldest 7h ago]\n"+
		"departed:\n@ops [left, last seen 22m ago]\n", "", 1), nobodyGone)

	undecoded := map[string]int{"#ops": 2, "#arch": 1}
	assert.Equal(t, want+
		"\nnote: 1 stored message in #arch could not be decoded (skipped)"+
		"\nnote: 2 stored messages in #ops could not be decoded (skipped)",
		formatDirectory(now, "lead", present, departed, backlogs, undecoded, snap, subs))
}

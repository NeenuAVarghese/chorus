package chorus

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestDeclaredLead verifies which pin texts declare a channel's lead: only a
// text that starts with "Lead: @" and a whole valid handle.
func TestDeclaredLead(t *testing.T) {
	cases := []struct {
		name, text, lead string
	}{
		{"board header", "Lead: @release-lead | Goal: passkeys", "release-lead"},
		{"declaration only", "Lead: @api", "api"},
		{"punctuation ends the handle", "Lead: @api-2. Goal: passkeys", "api-2"},
		{"newline ends the handle", "Lead: @qa\nGoal: passkeys", "qa"},
		{"longest handle", "Lead: @" + strings.Repeat("a", 32), strings.Repeat("a", 32)},
		{"handle too long", "Lead: @" + strings.Repeat("a", 33), ""},
		{"later in the text", "Goal: passkeys | Lead: @api", ""},
		{"leading space", " Lead: @api", ""},
		{"Markdown emphasis", "**Lead: @api**", ""},
		{"other letter case", "lead: @api", ""},
		{"no space after the colon", "Lead:@api", ""},
		{"no handle", "Lead: @", ""},
		{"handle starts with a hyphen", "Lead: @-api", ""},
		{"role heading", "**Lead · release-lead** | Goal", ""},
		{"everyone", "Lead: @all | Goal: passkeys", ""},
		{"everyone in capitals", "Lead: @ALL", ""},
		{"handle starting with all", "Lead: @alla | Goal", "alla"},
		{"no pin text", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lead, ok := declaredLead(tc.text)
			assert.Equal(t, tc.lead, lead)
			assert.Equal(t, tc.lead != "", ok)
		})
	}
}

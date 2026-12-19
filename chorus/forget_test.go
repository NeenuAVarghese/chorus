// This file tests the dashboard's forget request: a person removes inactive
// agents now instead of waiting for the swarm TTL.

package chorus_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goadesign/chorus/chorus"
)

// TestDashboardForgetsInactiveAgents verifies that POST /swarms/{swarm}/forget
// forgets exactly the named agents that are dormant or left, long before the
// swarm TTL: the dormant agent's channels are told first, a channel only a
// forgotten agent kept is removed, and a forgotten handle is unknown until it
// joins again. A present agent, a person, and an unknown handle in the same
// request are left alone.
func TestDashboardForgetsInactiveAgents(t *testing.T) {
	c := newTestCluster(t, 1, []chorus.Option{chorus.WithOnlineWindow(2 * time.Minute)})
	const swarm = "forget-now"
	base := c.replicas[0].httpServer.URL
	lead := c.newAgent(0, swarm, "lead")
	api := c.newAgent(0, swarm, "api")
	qa := c.newAgent(0, swarm, "qa")
	db := c.newAgent(0, swarm, "db")
	lead.call("join", map[string]any{"channels": []string{"#arch"}})
	api.call("join", map[string]any{"channels": []string{"#arch"}})
	qa.call("join", map[string]any{"channels": []string{"#arch"}})
	db.call("join", map[string]any{"channels": []string{"#solo"}})
	postLocalMessage(t, base, swarm, "sam", "human", "#arch", "hello", "")
	qa.call("leave", map[string]any{"channels": []string{"#arch"}})
	lead.call("read", map[string]any{})

	// api and db stop calling; lead keeps reading. No check has marked them
	// yet, and the dashboard already lists them as inactive.
	c.advanceClock(3 * time.Minute)
	assert.Equal(t, "none", lead.call("read", map[string]any{}))
	doc, _ := getView(t, base, swarm, "", 0, http.StatusOK)
	var listed []string
	for _, d := range doc.Departed {
		listed = append(listed, d.Handle)
	}
	require.Equal(t, []string{"api", "db", "qa"}, listed)

	forgotten := forgetAgents(t, base, swarm, []string{"qa", "api", "lead", "sam", "ghost", "db", "api"})
	assert.Equal(t, []string{"api", "db", "qa"}, forgotten)

	// The members who stay learned that api became unreachable before it
	// was forgotten.
	assert.Equal(t, "#arch#3 ! api became unreachable", lead.call("read", map[string]any{}))
	doc, _ = getView(t, base, swarm, "", 0, http.StatusOK)
	assert.Empty(t, doc.Departed)
	who := lead.call("who", map[string]any{})
	assert.NotContains(t, who, "@api")
	assert.NotContains(t, who, "#solo", "a channel only a forgotten agent kept is removed")
	out := lead.call("send", map[string]any{"to": "#arch", "text": "@api ping"})
	assert.Equal(t, []string{"! unknown handle: @api (no record in this swarm)"}, noticeLines(out))
	assert.Contains(t, api.call("join", map[string]any{"channels": []string{"#arch"}, "tail": 0}), "joined #arch")

	// Nothing is left to forget: a repeat forgets nobody, including the
	// agent that came back.
	assert.Empty(t, forgetAgents(t, base, swarm, []string{"api", "qa"}))
}

// TestDashboardForgetValidatesHandles verifies that the forget request needs
// at least one well-formed handle.
func TestDashboardForgetValidatesHandles(t *testing.T) {
	c := newTestCluster(t, 1, nil)
	base := c.replicas[0].httpServer.URL
	for _, body := range []string{`{"handles":[]}`, `{"handles":["@api"]}`, `{}`} {
		resp := postForget(t, base, "forget-invalid", body)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, body)
	}
}

// forgetAgents asks the dashboard to forget handles in swarm and returns the
// handles the server reports as forgotten.
func forgetAgents(t *testing.T, base, swarm string, handles []string) []string {
	t.Helper()
	data, err := json.Marshal(map[string]any{"handles": handles})
	require.NoError(t, err)
	resp := postForget(t, base, swarm, string(data))
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s", raw)
	var res struct {
		Forgotten []string `json:"forgotten"`
	}
	require.NoError(t, json.Unmarshal(raw, &res))
	require.NotNil(t, res.Forgotten, "forgotten is always a list")
	return res.Forgotten
}

// postForget sends body to swarm's forget route and returns the response.
func postForget(t *testing.T, base, swarm, body string) *http.Response {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(base+"/swarms/"+swarm+"/forget", "application/json", bytes.NewReader([]byte(body)))
	require.NoError(t, err)
	return resp
}

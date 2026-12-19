// This file checks that only a native grant can start the local queue command.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCodexWatchQueuesOneFixedCueAfterGrant exercises the CLI and generated
// HTTP client with a fake Codex executable.
func TestCodexWatchQueuesOneFixedCueAfterGrant(t *testing.T) {
	type reply struct {
		status  int
		caller  string
		granted bool
		drop    bool
	}
	quiet := reply{status: http.StatusOK}
	grant := reply{status: http.StatusOK, granted: true}
	for _, tc := range []struct {
		name        string
		replies     []reply
		queueExit   string
		boundedWait bool
		wantQueue   bool
		wantError   string
	}{
		{name: "granted", replies: []reply{quiet, grant}, queueExit: "0", wantQueue: true},
		{
			name: "lost grant stays quiet until later work", replies: []reply{{drop: true}, quiet, grant},
			queueExit: "0", wantQueue: true,
		},
		{
			name: "daemon restart and elapsed lease",
			replies: []reply{
				{status: http.StatusServiceUnavailable},
				{status: http.StatusConflict, caller: "watch_lease_lost"},
				grant,
			},
			queueExit: "0", wantQueue: true,
		},
		{
			name: "daemon fault", replies: []reply{{status: http.StatusInternalServerError}},
			queueExit: "0", wantError: "Use Chorus read",
		},
		{
			name:      "thread or registration refused",
			replies:   []reply{{status: http.StatusConflict, caller: "invalid_caller"}},
			queueExit: "0", wantError: "watch claim failed",
		},
		{
			name: "old daemon", replies: []reply{{status: http.StatusNotFound}},
			queueExit: "0", wantError: "requires a matching Chorus server version",
		},
		{
			name: "queue fails after grant", replies: []reply{quiet, grant},
			queueExit: "1", wantQueue: true, wantError: "queue acceptance could not be confirmed",
		},
		{name: "watch deadline", replies: []reply{quiet}, queueExit: "0", boundedWait: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := t.TempDir()
			queueLog := filepath.Join(fixture, "attempts")
			// Record each argument on its own line without running Codex.
			stub := "#!/bin/sh\nprintf '%s\\n' \"$@\" >> \"$QUEUE_TEST_LOG\"\nexit " + tc.queueExit + "\n"
			require.NoError(t, os.WriteFile(filepath.Join(fixture, "codex"), []byte(stub), 0o700))
			t.Setenv("PATH", fixture)
			t.Setenv("QUEUE_TEST_LOG", queueLog)
			const thread = "18b6e467-893b-4e5b-ae6a-bfd2798e5153"
			t.Setenv("CODEX_THREAD_ID", thread)

			var claims atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, genwatchclient.ClaimWakeWatchPath(), r.URL.Path)
				assert.Equal(t, http.MethodPost, r.Method)
				var payload genwatchclient.ClaimWakeRequestBody
				if err := json.NewDecoder(r.Body).Decode(&payload); !assert.NoError(t, err) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				assert.Equal(t, "api", payload.Agent)
				assert.Equal(t, thread, payload.ThreadID)
				assert.GreaterOrEqual(t, payload.WaitSec, 1)
				assert.LessOrEqual(t, payload.WaitSec, 3)
				if assert.NotNil(t, payload.From) {
					assert.Equal(t, "#build", *payload.From)
				}
				attempt := claims.Add(1)
				if !assert.LessOrEqual(t, int(attempt), len(tc.replies)) {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if tc.boundedWait {
					// Simulate a connected daemon that never returns a grant.
					<-r.Context().Done()
					return
				}
				next := tc.replies[attempt-1]
				if next.drop {
					// The server has handled the claim, but its reply is lost.
					conn, _, err := w.(http.Hijacker).Hijack()
					if assert.NoError(t, err) {
						assert.NoError(t, conn.Close())
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if next.caller != "" {
					w.Header().Set("goa-error", next.caller)
				}
				w.WriteHeader(next.status)
				switch {
				case next.status == http.StatusOK:
					_, err := fmt.Fprintf(w, `{"granted":%t}`, next.granted)
					assert.NoError(t, err)
				case next.caller != "":
					_, err := fmt.Fprintf(
						w,
						`{"name":%q,"id":"fixture","message":"watch claim failed","temporary":%t,"timeout":false,"fault":false}`,
						next.caller, next.caller == "watch_lease_lost",
					)
					assert.NoError(t, err)
				}
			}))
			t.Cleanup(server.Close)

			var output bytes.Buffer
			wait := "3s"
			if tc.boundedWait {
				wait = "1s"
			}
			start := time.Now()
			err := runWatch(
				[]string{"-codex", "-addr", server.Listener.Addr().String(), "-from", "#build", "-wait", wait, "api"},
				&output,
			)
			switch {
			case tc.boundedWait:
				require.NoError(t, err)
				assert.Contains(t, output.String(), "No notification queued")
				assert.Less(t, time.Since(start), 3*time.Second)
			case tc.wantError == "":
				require.NoError(t, err)
				assert.Contains(t, output.String(), "Codex accepted a Chorus notification")
			default:
				assert.ErrorContains(t, err, tc.wantError)
			}
			assert.Equal(t, int32(len(tc.replies)), claims.Load())
			content, err := os.ReadFile(queueLog)
			if tc.wantQueue {
				require.NoError(t, err)
				want := "queue\n--thread\n" + thread + "\n--message\n" +
					"[Chorus notification] Check your unread messages with Chorus read.\n"
				assert.Equal(t, want, string(content))
			} else {
				assert.ErrorIs(t, err, os.ErrNotExist, "unexpected queue attempt: %s", content)
			}
		})
	}
}

// TestCodexWatchRequiresBlockingDirectedWait keeps text-only options out of an
// idle handoff that can start a Codex turn.
func TestCodexWatchRequiresBlockingDirectedWait(t *testing.T) {
	for _, option := range []string{"-wait=0", "-mentions=false", "-limit=10"} {
		t.Run(option, func(t *testing.T) {
			err := runWatch([]string{"-codex", "-addr", "127.0.0.1:1", option, "api"}, &bytes.Buffer{})
			assert.ErrorContains(t, err, "requires a positive -wait")
		})
	}
}

// TestCodexWatchRequiresCanonicalRuntimeThread rejects unusable local identity
// before asking Chorus for a wake.
func TestCodexWatchRequiresCanonicalRuntimeThread(t *testing.T) {
	for _, thread := range []string{
		"",
		"18B6E467-893B-4E5B-AE6A-BFD2798E5153",
		"00000000-0000-0000-0000-000000000000",
		"reply-thread-name",
	} {
		t.Run(thread, func(t *testing.T) {
			t.Setenv("CODEX_THREAD_ID", thread)
			err := runWatch([]string{"-codex", "-addr", "127.0.0.1:1", "api"}, &bytes.Buffer{})
			assert.ErrorContains(t, err, "requires a valid CODEX_THREAD_ID")
		})
	}
}

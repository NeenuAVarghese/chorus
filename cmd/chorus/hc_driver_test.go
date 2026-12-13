package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus/hcdriver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hcTestWait bounds each wait on a stand-in Herdr helper: long enough for a
// process to start while every package runs with -race on a busy machine, and
// far shorter than the 60 seconds the cancellation helpers hold their pipes.
const hcTestWait = 10 * time.Second

// serveBindingProbe answers the daemon's Herdr requests for one live local
// terminal and records what the running server asks Herdr to label.
const serveBindingProbe = `#!/bin/sh
IFS= read -r request || exit 1
case "$request" in
  *events.subscribe*)
    printf '{"jsonrpc":"2.0","id":1,"result":{"seq":0,"terminals":[]}}\n'
    IFS= read -r unused
    ;;
  *terminal.get*)
    printf '{"jsonrpc":"2.0","id":1,"result":{"address":"t1","state":"live","pid":%s,"foreground":{"pid":%s,"argv":["agent"]}}}\n' "$CHORUS_TEST_HERDR_PID" "$CHORUS_TEST_HERDR_PID"
    ;;
  *terminal.list*)
    printf '{"jsonrpc":"2.0","id":1,"result":{"terminals":[]}}\n'
    ;;
  *terminal.label*)
    printf '%s\n' "$request" >> "$CHORUS_TEST_HERDR_LABELS"
    printf '{"jsonrpc":"2.0","id":1,"result":{}}\n'
    ;;
  *) exit 1 ;;
esac
`

// TestHCWake exercises the installed hc's real event stream
// and PTY input path. Its state, config, socket and terminal are disposable.
func TestHCWake(t *testing.T) {
	program, err := exec.LookPath("hc")
	if err != nil {
		t.Skip("hc is not installed")
	}
	root := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", root)
	t.Setenv("XDG_STATE_HOME", root)
	t.Setenv("XDG_CONFIG_HOME", root)
	t.Setenv("HC_SOCKET", filepath.Join(root, "s"))
	t.Setenv("HC_SESSION", "test")
	t.Setenv("HC_TERMINAL_ID", "")
	t.Setenv("HC_SETTLE_MS", "0")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, program, "server", "start").CombinedOutput()
	require.NoError(t, err, "%s", output)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		output, err := exec.CommandContext(cleanup, program, "server", "stop").CombinedOutput()
		assert.NoError(t, err, "%s", output)
	})
	const terminal = "chorus-guard-test"
	received := filepath.Join(root, "received")
	const script = `stty -echo; printf '\033]7501;state=working\033\\\033]7501;state=idle\033\\'; IFS= read -r message; printf '%s' "$message" > "$1"; printf '\033]7501;state=working\033\\'`
	output, err = exec.CommandContext(ctx, program, "run", "--bg", "--name", terminal,
		"--no-parent",
		"--", "sh", "-c", script, "sh", received).CombinedOutput()
	require.NoError(t, err, "%s", output)

	hc := hcConnect{binary: program}
	var running hcdriver.Terminal
	require.Eventually(t, func() bool {
		terminals, err := hc.Terminals(ctx, false)
		if err != nil || len(terminals) != 1 || terminals[0].Foreground == nil || terminals[0].Turn < 1 {
			return false
		}
		running = terminals[0]
		return true
	}, 3*time.Second, 20*time.Millisecond, "Herdr must identify the foreground program")
	require.Empty(t, running.Labels)
	bindings := hcdriver.NewBindings(hc, "sh", processAlive, processIdentity)
	require.NoError(t, bindings.Bind(ctx, running.Address, "demo", "worker"))

	updates := make(chan hcdriver.Update)
	done := make(chan error, 1)
	go func() {
		done <- hc.Subscribe(ctx, func(update hcdriver.Update) {
			select {
			case updates <- update:
			case <-ctx.Done():
			}
		})
	}()
	defer func() {
		cancel()
		<-done
	}()
	address := waitHCTerminal(t, ctx, updates)
	assert.ErrorIs(t, hc.Send(ctx, address, "working", "must never appear"), hcdriver.ErrStatusChanged)
	const wake = "[Chorus] Read your messages."
	turn, err := hc.SendWithTurn(ctx, address, "idle", wake)
	require.NoError(t, err)
	assert.Equal(t, running.Turn, turn)
	data, err := os.ReadFile(received)
	require.NoError(t, err)
	assert.Equal(t, wake, string(data))
}

// TestHCSendDistinguishesLostReply checks that only an error before request
// submission is eligible for another try in the same turn.
func TestHCSendDistinguishesLostReply(t *testing.T) {
	root := t.TempDir()
	ctx := t.Context()
	missing := hcConnect{binary: filepath.Join(root, "missing")}
	assert.ErrorIs(t, missing.Send(ctx, "t1", "idle", "read"), hcdriver.ErrWakeNotSubmitted)
	program := filepath.Join(root, "accept-then-close")
	require.NoError(t, os.WriteFile(program, []byte("#!/bin/sh\nIFS= read -r request\n"), 0o755))
	err := (hcConnect{binary: program}).Send(ctx, "t1", "idle", "read")
	require.Error(t, err)
	assert.NotErrorIs(t, err, hcdriver.ErrWakeNotSubmitted)
}

// TestHCClassifiesOnlyTheUnknownDoneGuard keeps other refusals away from the
// compatibility path, including invalid parameters unrelated to the guard.
func TestHCClassifiesOnlyTheUnknownDoneGuard(t *testing.T) {
	for _, tc := range []struct {
		name, kind, message string
		code                int
		want                error
	}{
		{"unknown done", "invalid_params", "unknown variant `done`, expected `idle` or `working`", -32602, hcdriver.ErrGuardUnsupported},
		{"bad parameter", "invalid_params", "missing field `terminal`", -32602, nil},
		{"blocked dialog", "blocked", "terminal is blocked", -32000, hcdriver.ErrStatusChanged},
		{"working", "status_mismatch", "t1 is working, not done", -32000, hcdriver.ErrStatusChanged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply, err := json.Marshal(map[string]any{
				"jsonrpc": "2.0", "id": 1, "error": map[string]any{
					"code": tc.code, "message": tc.message, "data": map[string]string{"kind": tc.kind},
				},
			})
			require.NoError(t, err)
			program := filepath.Join(t.TempDir(), "hc")
			script := "#!/bin/sh\nIFS= read -r request || exit 1\ncat <<'JSON'\n" + string(reply) + "\nJSON\n"
			require.NoError(t, os.WriteFile(program, []byte(script), 0o755))
			err = (hcConnect{binary: program}).Send(t.Context(), "t1", "done", "read")
			require.Error(t, err)
			if tc.want == nil {
				assert.NotErrorIs(t, err, hcdriver.ErrGuardUnsupported)
			} else {
				assert.ErrorIs(t, err, tc.want)
			}
		})
	}
}

// TestHCCancellationClosesInheritedOutput runs a real child process because
// an inherited pipe stays open even after the direct child is killed. The
// call must return while that child still holds the output open.
func TestHCCancellationClosesInheritedOutput(t *testing.T) {
	root := t.TempDir()
	program, pidFile := filepath.Join(root, "hc"), filepath.Join(root, "child-pid")
	const script = `#!/bin/sh
IFS= read -r request || exit 1
/bin/sleep 60 &
printf '%s\n' "$!" > "$CHORUS_TEST_HC_CHILD_PID"
wait
`
	t.Setenv("CHORUS_TEST_HC_CHILD_PID", pidFile)
	require.NoError(t, os.WriteFile(program, []byte(script), 0o755))
	ctx, cancel := context.WithCancel(t.Context())
	var callErr error
	done := make(chan struct{})
	go func() {
		_, _, callErr = (hcConnect{binary: program}).Terminal(ctx, "t1")
		close(done)
	}()
	var pid int
	t.Cleanup(func() {
		cancel()
		if pid > 0 {
			if err := syscall.Kill(pid, syscall.SIGKILL); err != syscall.ESRCH {
				assert.NoError(t, err)
			}
		}
		select {
		case <-done:
		case <-time.After(hcTestWait):
			t.Error("the cancelled Herdr request did not stop")
		}
	})
	raw := awaitHelperMarker(t, pidFile, done, func() error { return callErr })
	pid, err := strconv.Atoi(raw)
	require.NoError(t, err)
	cancel()
	select {
	case <-done:
		assert.ErrorIs(t, callErr, context.Canceled)
		assert.NoError(t, syscall.Kill(pid, 0), "the child holding the output must outlive the call")
	case <-time.After(hcTestWait):
		t.Fatal("cancellation waited for the inherited pipe's holder")
	}
}

// TestHCCancelledWriteReturnsContextError cancels while the request is still
// being written to a helper that stopped reading after its first byte, and
// checks what the caller can classify. The helper holds its input open far
// longer than the test waits, so a write that returns in time was stopped by
// the cancellation, not by the helper exiting.
func TestHCCancelledWriteReturnsContextError(t *testing.T) {
	root := t.TempDir()
	program, ready := filepath.Join(root, "hc"), filepath.Join(root, "read-first-byte")
	const script = `#!/bin/sh
dd bs=1 count=1 of=/dev/null 2>/dev/null || exit 1
echo ready > "$CHORUS_TEST_HC_READY"
exec /bin/sleep 60
`
	t.Setenv("CHORUS_TEST_HC_READY", ready)
	require.NoError(t, os.WriteFile(program, []byte(script), 0o755))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var submitted bool
	var writeErr error
	done := make(chan struct{})
	go func() {
		submitted, writeErr = (hcConnect{binary: program}).exchange(ctx, "terminal.list", strings.Repeat("x", 1<<20), nil)
		close(done)
	}()
	awaitHelperMarker(t, ready, done, func() error { return writeErr })
	cancel()
	select {
	case <-done:
		assert.False(t, submitted)
		assert.ErrorIs(t, writeErr, context.Canceled)
	case <-time.After(hcTestWait):
		t.Fatal("the cancelled write did not return")
	}
}

// awaitHelperMarker waits for a stand-in Herdr helper to write a complete line
// to marker and returns the line. If the call under test returns first, the
// test fails with that call's own error, which says more than a timeout.
// callErr is read only after done is closed.
func awaitHelperMarker(t *testing.T, marker string, done <-chan struct{}, callErr func() error) string {
	t.Helper()
	deadline := time.After(hcTestWait)
	for {
		if raw, err := os.ReadFile(marker); err == nil && strings.HasSuffix(string(raw), "\n") {
			return strings.TrimSpace(string(raw))
		}
		select {
		case <-done:
			t.Fatalf("the Herdr call returned before its helper wrote %s: %v", filepath.Base(marker), callErr())
		case <-deadline:
			t.Fatalf("the helper did not write %s", filepath.Base(marker))
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// TestHCMissedEventsReplaceTerminalFacts checks the delta owning code without
// launching a process just to deliver JSON packets.
func TestHCMissedEventsReplaceTerminalFacts(t *testing.T) {
	wake := hcdriver.Terminal{Address: "t7", Status: &hcdriver.Status{State: "idle"}}
	terminals := map[string]hcdriver.Terminal{"t7": wake}
	var update hcdriver.Update
	emit := func(u hcdriver.Update) { update = u }
	loadHCSnapshot(hcSnapshot{Terminals: []hcdriver.Terminal{{Address: "t9"}}}, terminals, emit)
	assert.True(t, update.Snapshot)
	assert.NotContains(t, terminals, "t7")
	require.NoError(t, applyHCEvent(terminals, hcEvent{
		Terminal: "t9", Type: "status", Data: json.RawMessage(`{"status":{"state":"done"}}`),
	}, emit))
	require.Len(t, update.Terminals, 1)
	assert.Equal(t, "done", update.Terminals[0].Status.State)
	require.NoError(t, applyHCEvent(terminals, hcEvent{Terminal: "t9", Type: "removed"}, emit))
	assert.Empty(t, terminals)
}

// TestHCExitEventsKeepBindingsForCleanup verifies the driver receives the
// terminal's labels with a lost or finished event so it can release them.
func TestHCExitEventsKeepBindingsForCleanup(t *testing.T) {
	for _, kind := range []string{"lost", "finished"} {
		t.Run(kind, func(t *testing.T) {
			pid := 100
			original := hcdriver.Terminal{
				Address: "t1", PID: &pid, State: "live",
				Labels: map[string]string{"chorus.swarm": "demo", "chorus.handle": "worker", "chorus.bound": "100"},
			}
			terminals := map[string]hcdriver.Terminal{"t1": original}
			var update hcdriver.Update
			require.NoError(t, applyHCEvent(terminals, hcEvent{Terminal: "t1", Type: kind}, func(u hcdriver.Update) {
				update = u
			}))
			require.Len(t, update.Terminals, 1)
			changed := update.Terminals[0]
			assert.Nil(t, changed.PID)
			assert.Equal(t, kind, changed.State)
			assert.Equal(t, original.Labels, changed.Labels)
		})
	}
}

// waitHCTerminal reads the snapshot or the live notification for the idle PTY.
func waitHCTerminal(t *testing.T, ctx context.Context, updates <-chan hcdriver.Update) string {
	t.Helper()
	for {
		select {
		case update := <-updates:
			for _, term := range update.Terminals {
				if term.Labels["chorus.handle"] == "worker" && term.Status != nil && term.Status.State == "idle" {
					return term.Address
				}
			}
		case <-ctx.Done():
			t.Fatal("no idle terminal in the hc event stream")
			return ""
		}
	}
}

package hcdriver

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDriverDisconnectClearsObservation preserves the dashboard's access
// check across reconnects.
func TestDriverDisconnectClearsObservation(t *testing.T) {
	term := observableTerminal("t1", 73)
	hc := &observedTerminal{bindingTerminals{term.Address: term}, make(chan Update, 1)}
	bindings := NewBindings(hc, "zsh", func(int) bool { return true }, func(int) string { return "start" })
	d := &driver{hc: hc, bus: refreshPresence{}, bindings: bindings}
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() { done <- d.runSession(ctx, nil) }()
	hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	require.Eventually(t, func() bool { return bindings.ObservableHandles("work")["builder"] }, time.Second, time.Millisecond)
	changed, stop := bindings.WatchObservation("work")
	defer stop()
	close(hc.updates)
	require.ErrorIs(t, <-done, io.EOF)
	require.Len(t, changed, 1)
	require.Empty(t, bindings.ObservableHandles("work"))
}

// TestTerminalUpdatesRemoveBindings verifies the driver cleans up Herdr's labels when its foreground owner loses the process.
func TestTerminalUpdatesRemoveBindings(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state string
	}{
		{name: "lost process", state: "live"},
		{name: "finished terminal", state: "finished"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := observableTerminal("t1", 100)
			term.Labels[boundLabel] = "100"
			terminals := bindingTerminals{term.Address: term}
			bindings := NewBindings(terminals, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
			d := &driver{bindings: bindings}
			tracked := &terminalInventory{terminals: map[string]Terminal{term.Address: term}}

			term.State, term.PID = tc.state, nil
			terminals[term.Address] = term
			d.applyUpdate(t.Context(), tracked, Update{Terminals: []Terminal{term}})
			assert.Empty(t, terminals[term.Address].Labels)
			assert.Empty(t, tracked.terminals)
		})
	}
}

// TestRoleRunning protects the shared login-shell predicate.
func TestRoleRunning(t *testing.T) {
	for _, tc := range []struct {
		name string
		argv []string
		want bool
	}{
		{"unreported", nil, true},
		{"login shell", []string{"-/bin/zsh"}, false},
		{"environment shell", []string{"/opt/bin/myshell", "-l"}, false},
		{"shell command", []string{"/bin/zsh", "-lic", "exec codex"}, true},
		{"second shell flag", []string{"bash", "-l", "-c", "exec codex"}, true},
		{"long flag", []string{"bash", "--norc"}, false},
		{"agent", []string{"codex"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := Terminal{State: "live", Foreground: &Foreground{Argv: tc.argv}}
			assert.Equal(t, tc.want, roleRunning(term, "myshell"))
			term.State = "finished"
			assert.False(t, roleRunning(term, "myshell"))
		})
	}
}

// observedTerminal supplies the snapshot and connection lifetime to the driver.
type observedTerminal struct {
	bindingTerminals
	updates chan Update
}

func (h *observedTerminal) Subscribe(ctx context.Context, emit func(Update)) error {
	for {
		select {
		case update, ok := <-h.updates:
			if !ok {
				return io.EOF
			}
			emit(update)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type refreshPresence struct{}

func (refreshPresence) RefreshTerminalRegistration(context.Context, string, string, Terminal) error {
	return nil
}

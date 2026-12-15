package hcdriver

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWatchReminderGuard covers reported busy, idle, done and unreported
// terminals. A reserved reminder only passes to an eligible Herdr guard.
func TestWatchReminderGuard(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status *Status
		want   string
	}{
		{name: "busy", status: &Status{State: "working"}, want: "skip"},
		{name: "idle", status: &Status{State: "idle"}, want: "idle"},
		{name: "done", status: &Status{State: "done"}, want: "done"},
		{name: "unreported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := observableTerminal("t1", 73)
			term.Status = tc.status
			bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap1"}}
			hc := newReminderTerminal(term)
			ctx, done := runReminderSession(t, hc, bus)
			hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
			if tc.want == "skip" {
				// Observing the idle replacement must be what makes the send eligible.
				require.Eventually(t, func() bool { return hc.bindings.ObservableHandles("work")["builder"] }, time.Second, time.Millisecond)
				assert.Empty(t, hc.sent)
				term.Status = &Status{State: "idle"}
				hc.setTerminal(term)
				hc.updates <- Update{Terminals: []Terminal{term}}
				tc.want = "idle"
			}
			select {
			case sent := <-hc.sent:
				assert.Equal(t, tc.want, sent.guard)
				assert.Contains(t, sent.text, "Run `chorus watch builder` as a background command")
			case <-ctx.Done():
				t.Fatal("the eligible terminal did not receive a reminder")
			}
			close(hc.updates)
			require.ErrorIs(t, <-done, io.EOF)
		})
	}
}

// TestWatchReminderCancelsDraft waits inside Send, then rearms while no paste
// has occurred. Canceling the queued request keeps its draft intact.
func TestWatchReminderCancelsDraft(t *testing.T) {
	term := observableTerminal("t1", 73)
	bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap1"}}
	hc := newReminderTerminal(term)
	canceled := make(chan struct{})
	hc.send = func(ctx context.Context, _ string) error {
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	}
	ctx, done := runReminderSession(t, hc, bus)
	hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	select {
	case <-hc.sent:
	case <-ctx.Done():
		t.Fatal("the due reminder never reached the draft check")
	}
	bus.change(Reminder{})
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("rearming did not cancel the draft wait")
	}
	close(hc.updates)
	require.ErrorIs(t, <-done, io.EOF)
}

// TestWatchReminderLostReply holds the claim when Herdr might have pasted.
// A new event or driver reconnect cannot repeat that reminder.
func TestWatchReminderLostReply(t *testing.T) {
	term := observableTerminal("t1", 73)
	bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap1"}}
	hc := newReminderTerminal(term)
	hc.send = func(context.Context, string) error { return errors.New("connection lost after submission") }
	ctx, done := runReminderSession(t, hc, bus)
	hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	select {
	case <-hc.sent:
	case <-ctx.Done():
		t.Fatal("the due reminder did not run")
	}
	close(hc.updates)
	require.ErrorIs(t, <-done, io.EOF)
	state, err := bus.WatchReminder(ctx, "work", "builder", true)
	require.NoError(t, err)
	require.Equal(t, "claim", state.Claim)
}

// TestCompletedReminderRetriesOnlyUnsupportedGuard verifies that an older
// Core gets one compatible submission and other refusals type nothing.
func TestCompletedReminderRetriesOnlyUnsupportedGuard(t *testing.T) {
	for _, tc := range []struct {
		name    string
		turn    uint64
		refusal error
		guards  []string
	}{
		{name: "unknown done guard", turn: 2, refusal: ErrGuardUnsupported, guards: []string{"done", ""}},
		{name: "no completed turn", refusal: ErrGuardUnsupported, guards: []string{"done"}},
		{name: "draft or dialog", turn: 2, refusal: ErrStatusChanged, guards: []string{"done"}},
		{name: "program started working", turn: 2, refusal: ErrStatusChanged, guards: []string{"done"}},
		{name: "unsupported parameter", turn: 2, refusal: errors.New("invalid terminal parameter"), guards: []string{"done"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := observableTerminal("t1", 73)
			term.Status = &Status{State: "done"}
			term.Turn = tc.turn
			hc := newReminderTerminal(term)
			bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap", Claim: "claim"}}
			d := &driver{hc: hc, bus: bus, bindings: hc.bindings}
			hc.send = func(_ context.Context, guard string) error {
				if guard == "done" {
					return tc.refusal
				}
				return nil
			}
			err := d.pasteReminder(t.Context(), term, "claim")
			if len(tc.guards) == 1 {
				assert.ErrorIs(t, err, tc.refusal)
			} else {
				assert.NoError(t, err)
			}
			require.Len(t, hc.sent, len(tc.guards))
			for _, want := range tc.guards {
				assert.Equal(t, want, (<-hc.sent).guard)
			}
		})
	}
}

// TestCompletedReminderCancelsOnTurnChange holds a compatibility send before
// its paste and observes the program starting work or advancing a turn.
func TestCompletedReminderCancelsOnTurnChange(t *testing.T) {
	for _, change := range []struct {
		name   string
		status *Status
		turn   uint64
	}{
		{name: "starts working", status: &Status{State: "working"}, turn: 2},
		{name: "new completed turn", status: &Status{State: "done"}, turn: 3},
	} {
		t.Run(change.name, func(t *testing.T) {
			term := observableTerminal("t1", 73)
			term.Status, term.Turn = &Status{State: "done"}, 2
			bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap"}}
			hc := newReminderTerminal(term)
			canceled := make(chan struct{})
			hc.send = func(ctx context.Context, guard string) error {
				if guard == "done" {
					return ErrGuardUnsupported
				}
				<-ctx.Done()
				close(canceled)
				return ctx.Err()
			}
			ctx, done := runReminderSession(t, hc, bus)
			hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
			for _, guard := range []string{"done", ""} {
				select {
				case sent := <-hc.sent:
					assert.Equal(t, guard, sent.guard)
				case <-ctx.Done():
					t.Fatal("the compatibility send did not reach Herdr")
				}
			}
			term.Turn, term.Status = change.turn, change.status
			hc.setTerminal(term)
			hc.updates <- Update{Terminals: []Terminal{term}}
			select {
			case <-canceled:
			case <-ctx.Done():
				t.Fatal("the reported change did not cancel the pending send")
			}
			close(hc.updates)
			require.ErrorIs(t, <-done, io.EOF)
			assert.Empty(t, hc.sent, "an uncertain paste is never repeated in the same gap")
		})
	}
}

// TestCompletedReminderRetriesWhenForegroundChanges verifies that a guard
// refusal on one foreground process does not block the same turn forever.
func TestCompletedReminderRetriesWhenForegroundChanges(t *testing.T) {
	term := observableTerminal("t1", 73)
	term.Status, term.Turn = &Status{State: "done"}, 2
	bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap"}}
	hc := newReminderTerminal(term)
	hc.send = func(context.Context, string) error { return ErrStatusChanged }
	ctx, done := runReminderSession(t, hc, bus)
	hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	select {
	case sent := <-hc.sent:
		require.Equal(t, "done", sent.guard)
	case <-ctx.Done():
		t.Fatal("the first attempt never reached the guard")
	}
	require.Eventually(t, func() bool {
		state, _ := bus.WatchReminder(ctx, "work", "builder", true)
		return state.Claim == ""
	}, time.Second, time.Millisecond)

	term.Foreground = &Foreground{PID: 74, Argv: []string{"codex"}}
	hc.setTerminal(term)
	hc.updates <- Update{Terminals: []Terminal{term}}
	select {
	case sent := <-hc.sent:
		assert.Equal(t, "done", sent.guard)
	case <-ctx.Done():
		t.Fatal("the changed foreground did not get a new guard attempt")
	}
	close(hc.updates)
	require.ErrorIs(t, <-done, io.EOF)
}

// TestCompletedReminderRechecksAfterRefusal changes the terminal or claim
// between the guarded refusal and the compatible submission.
func TestCompletedReminderRechecksAfterRefusal(t *testing.T) {
	for _, tc := range []string{"working", "replacement process", "rearmed"} {
		t.Run(tc, func(t *testing.T) {
			term := observableTerminal("t1", 73)
			term.Status, term.Turn = &Status{State: "done"}, 2
			hc := newReminderTerminal(term)
			bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap", Claim: "claim"}}
			d := &driver{hc: hc, bus: bus, bindings: hc.bindings}
			hc.send = func(_ context.Context, guard string) error {
				if guard == "" {
					return nil
				}
				switch tc {
				case "working":
					current := term
					current.Status = &Status{State: "working"}
					hc.setTerminal(current)
				case "replacement process":
					current := observableTerminal("t1", 74)
					current.Status, current.Turn = term.Status, term.Turn
					hc.setTerminal(current)
				case "rearmed":
					bus.change(Reminder{})
				}
				return ErrGuardUnsupported
			}
			require.ErrorIs(t, d.pasteReminder(t.Context(), term, "claim"), ErrStatusChanged)
			require.Len(t, hc.sent, 1, "a changed terminal or claim cannot receive input")
			assert.Equal(t, "done", (<-hc.sent).guard)
		})
	}
}

// TestRefusedReminderReleaseRetries fails the release of a reminder Herdr did
// not submit. The driver keeps releasing it, so the agent's next reminder
// still reaches the terminal once Chorus recovers.
func TestRefusedReminderReleaseRetries(t *testing.T) {
	term := observableTerminal("t1", 73)
	term.Status = &Status{State: "idle"}
	bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap"}, releaseFailures: 2}
	hc := newReminderTerminal(term)
	attempts := 0
	hc.send = func(context.Context, string) error {
		attempts++
		if attempts == 1 {
			return ErrWakeNotSubmitted
		}
		return nil
	}
	ctx, done := runReminderSession(t, hc, bus)
	hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	for attempt := range 2 {
		select {
		case sent := <-hc.sent:
			assert.Equal(t, "idle", sent.guard)
		case <-ctx.Done():
			t.Fatalf("reminder attempt %d did not reach Herdr", attempt+1)
		}
	}
	close(hc.updates)
	require.ErrorIs(t, <-done, io.EOF)
	bus.mu.Lock()
	defer bus.mu.Unlock()
	assert.Zero(t, bus.releaseFailures, "the release was retried past each failure")
}

// TestDriverDisconnectClearsObservation preserves the dashboard's access
// check across reconnects independently of any reminder.
func TestDriverDisconnectClearsObservation(t *testing.T) {
	term := observableTerminal("t1", 73)
	hc := newReminderTerminal(term)
	_, done := runReminderSession(t, hc, &reminderBus{})
	hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	require.Eventually(t, func() bool { return hc.bindings.ObservableHandles("work")["builder"] }, time.Second, time.Millisecond)
	changed, stop := hc.bindings.WatchObservation("work")
	defer stop()
	close(hc.updates)
	require.ErrorIs(t, <-done, io.EOF)
	require.Len(t, changed, 1)
	require.Empty(t, hc.bindings.ObservableHandles("work"))
}

// TestExitedBoundChildCannotReceiveReminder gives the driver a due reminder
// for a live terminal whose last reported agent process has already exited.
func TestExitedBoundChildCannotReceiveReminder(t *testing.T) {
	term := observableTerminal("t1", 73)
	hc := newReminderTerminal(term)
	hc.bindings = NewBindings(hc, "zsh", func(pid int) bool {
		return pid == *term.PID
	}, unverifiedProcessIdentity)
	bus := &reminderBus{state: Reminder{Due: time.Now().Add(-time.Second), Gap: "gap1"}}
	_, done := runReminderSession(t, hc, bus)
	hc.updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	// The driver processes the snapshot before it sees the subscription end.
	close(hc.updates)
	require.ErrorIs(t, <-done, io.EOF)
	assert.Empty(t, bus.state.Claim, "the driver must leave the reminder unclaimed")
	assert.Empty(t, hc.sent, "the live terminal must receive no reminder")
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

// runReminderSession gives the event loop a deadline and one local terminal.
func runReminderSession(t *testing.T, hc *reminderTerminal, bus *reminderBus) (context.Context, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)
	d := &driver{hc: hc, bus: bus, bindings: hc.bindings}
	done := make(chan error, 1)
	go func() { done <- d.runSession(ctx, nil) }()
	return ctx, done
}

// reminderTerminal supplies a live terminal and captures guarded sends.
type reminderTerminal struct {
	mu       sync.Mutex
	term     Terminal
	bindings *Bindings
	updates  chan Update
	sent     chan reminderSend
	send     func(context.Context, string) error
}

type reminderSend struct {
	guard, text string
}

func newReminderTerminal(term Terminal) *reminderTerminal {
	hc := &reminderTerminal{term: term, updates: make(chan Update, 1), sent: make(chan reminderSend, 2)}
	hc.bindings = NewBindings(hc, "zsh", func(int) bool { return true }, func(int) string { return "start" })
	return hc
}

func (h *reminderTerminal) setTerminal(term Terminal) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.term = term
}

func (h *reminderTerminal) Terminal(_ context.Context, address string) (Terminal, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.term, h.term.Address == address, nil
}

func (h *reminderTerminal) Terminals(context.Context, bool) ([]Terminal, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return []Terminal{h.term}, nil
}

func (h *reminderTerminal) SetLabels(context.Context, string, map[string]string) error {
	return errors.New("unexpected label change")
}

func (h *reminderTerminal) Subscribe(ctx context.Context, emit func(Update)) error {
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

func (h *reminderTerminal) Send(ctx context.Context, _, guard, text string) error {
	h.sent <- reminderSend{guard: guard, text: text}
	if h.send != nil {
		return h.send(ctx, guard)
	}
	return nil
}

// reminderBus exposes the claim state to the driver without running Redis.
type reminderBus struct {
	mu     sync.Mutex
	state  Reminder
	notify func()
	// releaseFailures makes that many releases fail, as during an outage.
	releaseFailures int
}

func (b *reminderBus) WatchReminder(context.Context, string, string, bool) (Reminder, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state, nil
}

func (b *reminderBus) ClaimWatchReminder(context.Context, string, string, bool) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state.Claim != "" || b.state.Due.IsZero() {
		return "", nil
	}
	b.state.Claim = "claim"
	return b.state.Claim, nil
}

func (b *reminderBus) RefuseWatchReminder(_ context.Context, _, _, claim string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.releaseFailures > 0 {
		b.releaseFailures--
		return errors.New("chorus unavailable")
	}
	if b.state.Claim == claim {
		b.state.Claim = ""
	}
	return nil
}

func (*reminderBus) RefreshTerminalRegistration(context.Context, string, string, Terminal) error {
	return nil
}

func (b *reminderBus) WatchSwarm(ctx context.Context, _ string, changed func()) error {
	b.mu.Lock()
	b.notify = changed
	b.mu.Unlock()
	changed()
	<-ctx.Done()
	return ctx.Err()
}

func (b *reminderBus) change(state Reminder) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = state
	if b.notify != nil {
		b.notify()
	}
}

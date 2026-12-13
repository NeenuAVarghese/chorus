package hcdriver

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGuardedWake checks that a refused wake can retry on a new status and
// that one delivered prompt consumes the turn's opportunity to wake.
func TestGuardedWake(t *testing.T) {
	terminal := trackedTerminal()
	terminal.Status = &Status{State: "done"}
	bus := &testBus{sequences: map[string]int{"@guide": 1}}
	hc := &testHC{sendErr: ErrGuardUnsupported}
	d := &driver{bus: bus, hc: hc, wakes: make(map[string]delivery)}
	ctx := context.Background()
	attemptWake(ctx, d, terminal)
	attemptWake(ctx, d, terminal)
	require.Equal(t, []string{"done"}, hc.guards)

	hc.sendErr = ErrStatusChanged
	terminal.Status = &Status{State: "idle"}
	attemptWake(ctx, d, terminal)
	hc.sendErr = nil
	attemptWake(ctx, d, terminal)
	require.Equal(t, []string{"done", "idle", "idle"}, hc.guards)
	assert.Contains(t, hc.text, "swarm review for @guide")
	assert.Contains(t, hc.text, "agent \"guide\"")
	assert.Equal(t, terminal.Address, hc.address)

	bus.reads = map[string]int{"@guide": 1}
	attemptWake(ctx, d, terminal)
	assert.Len(t, hc.guards, 3, "reading the prompt does not wake the same turn again")
	terminal.Turn++
	bus.sequences = map[string]int{"#review": 1}
	terminal.Status = &Status{State: "working"}
	attemptWake(ctx, d, terminal)
	assert.Len(t, hc.guards, 3)
	terminal.Status = &Status{State: "idle"}
	attemptWake(ctx, d, terminal)
	attemptWake(ctx, d, terminal)
	assert.Equal(t, []string{"done", "idle", "idle", "idle"}, hc.guards)

	terminal.Turn++
	terminal.Status = &Status{State: "working"}
	bus.sequences = nil
	attemptWake(ctx, d, terminal)
	terminal.Status = &Status{State: "idle"}
	bus.sequences = map[string]int{"#review": 1}
	hc.sendErr = ErrWakeNotSubmitted
	attemptWake(ctx, d, terminal)
	hc.sendErr = errors.New("reply lost after submission")
	attemptWake(ctx, d, terminal)
	hc.sendErr = nil
	attemptWake(ctx, d, terminal)
	assert.Equal(t, []string{"done", "idle", "idle", "idle", "idle", "idle"}, hc.guards)
}

// TestWakeAfterUnsupportedDoneGuard proves the driver only tries the plain
// send after a fresh observation of the same completed turn.
func TestWakeAfterUnsupportedDoneGuard(t *testing.T) {
	for _, tc := range []struct {
		name   string
		guard  string
		change func(*Terminal)
		found  bool
		want   []string
	}{
		{name: "same completed turn", guard: "done", found: true, want: []string{"done", ""}},
		{name: "started working", guard: "done", change: func(term *Terminal) {
			term.Status = &Status{State: "working"}
		}, found: true, want: []string{"done"}},
		{name: "newer completed turn", guard: "done", change: func(term *Terminal) {
			term.Turn++
		}, found: true, want: []string{"done"}},
		{name: "different owner", guard: "done", change: func(term *Terminal) {
			pid := *term.PID + 1
			term.PID = &pid
		}, found: true, want: []string{"done"}},
		{name: "terminal disappeared", guard: "done", want: []string{"done"}},
		{name: "idle still uses its guard", guard: "idle", found: true, want: []string{"idle"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			terminal := trackedTerminal()
			terminal.Status = &Status{State: tc.guard}
			var guards []string
			var reads int
			hc := &testHC{
				send: func(_ context.Context, address, guard string) error {
					assert.Equal(t, terminal.Address, address)
					guards = append(guards, guard)
					if guard == "done" {
						return ErrGuardUnsupported
					}
					return nil
				},
				terminal: func(_ context.Context, address string) (Terminal, bool, error) {
					assert.Equal(t, terminal.Address, address)
					reads++
					observed := terminal
					if tc.change != nil {
						tc.change(&observed)
					}
					return observed, tc.found, nil
				},
			}
			bus := &testBus{sequences: map[string]int{"@guide": 1}}
			bindings := NewBindings(hc, "sh", nil, nil)
			d := &driver{bus: bus, hc: hc, bindings: bindings, wakes: make(map[string]delivery)}
			attemptWake(t.Context(), d, terminal)
			attemptWake(t.Context(), d, terminal)
			assert.Equal(t, tc.want, guards)
			if tc.guard == "done" {
				assert.Equal(t, 1, reads)
			} else {
				assert.Zero(t, reads)
			}
		})
	}
}

// TestTerminalWakeAfterDelay checks the grace period for each status. Reading
// the first message starts a new delay, while later unread messages do not.
func TestTerminalWakeAfterDelay(t *testing.T) {
	for _, state := range []string{"idle", "done", ""} {
		name := state
		if name == "" {
			name = "no status"
		}
		t.Run(name, func(t *testing.T) {
			terminal := trackedTerminal()
			if state != "" {
				terminal.Status = &Status{State: state}
			}
			bus := &testBus{sequences: map[string]int{"@guide": 1}, reads: make(map[string]int)}
			hc := &testHC{}
			now := time.Unix(1_700_000_000, 0)
			d := &driver{
				bus: bus, hc: hc, wakes: make(map[string]delivery),
				wakeDelay: terminalWakeDelay, now: func() time.Time { return now },
			}
			attemptWake(t.Context(), d, terminal)
			assert.Empty(t, hc.guards)

			// The watcher prompted a read before this message became due.
			now = now.Add(29 * time.Second)
			bus.reads["@guide"] = 1
			bus.sequences["@guide"] = 2
			attemptWake(t.Context(), d, terminal)
			now = now.Add(2 * time.Second)
			attemptWake(t.Context(), d, terminal)
			assert.Empty(t, hc.guards, "the original read cancels its wake")

			// This arrival must not postpone the still-unread second message.
			now = now.Add(27 * time.Second)
			bus.sequences["@guide"] = 3
			attemptWake(t.Context(), d, terminal)
			assert.Empty(t, hc.guards)
			now = now.Add(time.Second)
			attemptWake(t.Context(), d, terminal)
			attemptWake(t.Context(), d, terminal)
			assert.Equal(t, []string{state}, hc.guards, "one wake for the unread messages")

			terminal.Turn++
			terminal.Status = &Status{State: "working"}
			bus.sequences["@guide"] = 4
			attemptWake(t.Context(), d, terminal)
			now = now.Add(time.Minute)
			attemptWake(t.Context(), d, terminal)
			assert.Len(t, hc.guards, 1, "a working terminal must not be interrupted")
		})
	}
}

// TestUnreportedWakeWaitsForRead verifies that new mail in any conversation
// cannot stack prompts on a terminal that has not reported a completed turn.
func TestUnreportedWakeWaitsForRead(t *testing.T) {
	term := trackedTerminal()
	bus := &testBus{sequences: map[string]int{"#review": 2}, reads: make(map[string]int)}
	hc := &testHC{}
	d := &driver{bus: bus, hc: hc, wakes: make(map[string]delivery)}
	attemptWake(t.Context(), d, term)
	require.Equal(t, []string{""}, hc.guards)

	// A publisher can set the next mention before committing its head. This
	// leaves the saved read position unchanged while no mention can be sent.
	bus.sequences["#review"] = 0
	bus.sequences["@guide"] = 1
	attemptWake(t.Context(), d, term)
	bus.sequences["#review"] = 3
	attemptWake(t.Context(), d, term)
	assert.Len(t, hc.guards, 1, "new mail cannot stack a second prompt without a read")

	// A limited read can make progress without reading the whole conversation.
	bus.reads["#review"] = 1
	attemptWake(t.Context(), d, term)
	require.Len(t, hc.guards, 2, "read progress lets newer mail wake the terminal")
	bus.reads["#review"] = 2
	attemptWake(t.Context(), d, term)
	assert.Len(t, hc.guards, 2, "partial reads do not repeat a prompt for the same mail")

	bus.reads["#review"] = 3
	bus.sequences["@guide"] = 2
	attemptWake(t.Context(), d, term)
	assert.Len(t, hc.guards, 3, "a caught-up conversation also records read progress")
}

// TestReportedWakeAfterMissedRead verifies one retry for ignored mail and
// further prompts for newer mail after a terminal reports a later turn.
func TestReportedWakeAfterMissedRead(t *testing.T) {
	term := trackedTerminal()
	term.Status = &Status{State: "idle"}
	bus := &testBus{sequences: map[string]int{"#review": 1}}
	hc := &testHC{}
	d := &driver{bus: bus, hc: hc, wakes: make(map[string]delivery)}
	attemptWake(t.Context(), d, term)
	attemptWake(t.Context(), d, term)
	require.Equal(t, []string{"idle"}, hc.guards)

	term.Turn++
	term.Status = &Status{State: "done"}
	hc.sendErr = ErrGuardUnsupported
	attemptWake(t.Context(), d, term)
	attemptWake(t.Context(), d, term)
	term.Status = &Status{State: "idle"}
	hc.sendErr = nil
	attemptWake(t.Context(), d, term)
	attemptWake(t.Context(), d, term)
	assert.Equal(t, []string{"idle", "done", "idle"}, hc.guards, "a refusal leaves the one retry available")

	term.Turn++
	attemptWake(t.Context(), d, term)
	term.Status = &Status{State: "working"}
	bus.sequences["#review"] = 2
	attemptWake(t.Context(), d, term)
	assert.Len(t, hc.guards, 3, "a completed turn alone cannot repeat again, and working is ineligible")
	term.Turn++
	term.Status = &Status{State: "done"}
	attemptWake(t.Context(), d, term)
	assert.Equal(t, []string{"idle", "done", "idle", "done"}, hc.guards, "new addressed mail after a later turn can wake")
	term.Turn++
	attemptWake(t.Context(), d, term)
	assert.Len(t, hc.guards, 4, "new mail does not reset the retry while nothing has been read")
}

// TestWakeUsesTurnAtPaste covers a draft that delays the first wake until
// a later idle turn. That turn cannot also qualify for a recovery prompt.
func TestWakeUsesTurnAtPaste(t *testing.T) {
	term := trackedTerminal()
	term.Status = &Status{State: "idle"}
	bus := &testBus{sequences: map[string]int{"#review": 1}}
	hc := &testHC{pasteTurn: term.Turn + 1}
	d := &driver{bus: bus, hc: hc, wakes: make(map[string]delivery)}
	attemptWake(t.Context(), d, term)
	term.Turn = hc.pasteTurn
	attemptWake(t.Context(), d, term)
	assert.Equal(t, []string{"idle"}, hc.guards, "the turn at paste is not a later completed turn")

	term.Turn++
	hc.pasteTurn = term.Turn
	attemptWake(t.Context(), d, term)
	assert.Equal(t, []string{"idle", "idle"}, hc.guards, "a completed turn after paste can retry")
}

// TestWakeWithoutPasteTurn covers an accepted send with no paste turn. Only
// new addressed mail can wake a later turn while the original mail is unread.
func TestWakeWithoutPasteTurn(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sendErr error
	}{
		{name: "lost reply", sendErr: errors.New("reply lost after submission")},
		{name: "adapter without paste turn"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := trackedTerminal()
			term.Status = &Status{State: "idle"}
			bus := &testBus{sequences: map[string]int{"#review": 1}}
			hc := &testHC{sendErr: tc.sendErr, pasteTurn: term.Turn}
			var client HCClient = hc
			if tc.sendErr == nil {
				client = struct{ HCClient }{hc}
			}
			d := &driver{bus: bus, hc: client, wakes: make(map[string]delivery)}
			attemptWake(t.Context(), d, term)
			require.Equal(t, []string{"idle"}, hc.guards)

			hc.sendErr = nil
			term.Turn++
			attemptWake(t.Context(), d, term)
			assert.Equal(t, []string{"idle"}, hc.guards, "an unknown paste turn cannot qualify for a retry")
			bus.sequences["#review"] = 2
			attemptWake(t.Context(), d, term)
			assert.Equal(t, []string{"idle", "idle"}, hc.guards, "new mail can wake after a later reported turn")
		})
	}
}

// TestWakeDeadlineWithoutAnotherEvent proves a quiet terminal still receives
// its delayed wake when neither Herdr nor Chorus sends another notification.
func TestWakeDeadlineWithoutAnotherEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	updates := make(chan Update, 1)
	sent := make(chan string, 1)
	hc := &testHC{updates: updates, send: func(_ context.Context, _, guard string) error {
		sent <- guard
		return nil
	}}
	d := &driver{
		bus: &testBus{sequences: map[string]int{"@guide": 1}, touches: make(chan string, 1)}, hc: hc,
		wakes: make(map[string]delivery), wakeDelay: 50 * time.Millisecond,
	}
	done := make(chan error, 1)
	go func() { done <- d.runSession(ctx, nil) }()
	term := trackedTerminal()
	term.Status = &Status{State: "idle"}
	updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	select {
	case guard := <-sent:
		assert.Equal(t, "idle", guard)
	case <-ctx.Done():
		t.Fatal("no wake at the deadline")
	}
	cancel()
	assert.ErrorIs(t, <-done, context.Canceled)
}

// TestHasLabeledTerminal checks that reachability uses live labels for the
// handle in the same swarm.
func TestHasLabeledTerminal(t *testing.T) {
	labeled := func(address, swarm, handle string) Terminal {
		pid := 100
		return Terminal{
			Address: address, PID: &pid, State: "live",
			Labels: map[string]string{swarmLabel: swarm, handleLabel: handle},
		}
	}
	b := &Bindings{shell: "zsh"}
	b.live.terminals = map[string]Terminal{
		"t1": labeled("t1", "review", "guide"),
		"t2": labeled("t2", "other", "solo"),
	}
	assert.True(t, b.HasLabeledTerminal("review", "guide"))
	assert.False(t, b.HasLabeledTerminal("review", "solo"))
}

// attemptWake applies one driver decision and completes it synchronously.
func attemptWake(ctx context.Context, d *driver, term Terminal) {
	attempt, _ := d.planWake(ctx, term)
	if attempt == nil {
		return
	}
	sendCtx, cancel := context.WithCancel(ctx)
	attempt.cancel = cancel
	d.wakes[term.Address] = attempt.current
	results := make(chan wakeResult, 1)
	d.sendWake(sendCtx, attempt, results)
	d.finishWake(<-results)
}

// TestSessionRefreshesPresentTerminal drives the presence timer directly.
// A running owner is refreshed and its exited process loses the binding even
// if Herdr still shows a different foreground program in the same terminal.
func TestSessionRefreshesPresentTerminal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	updates := make(chan Update, 1)
	bus := &testBus{touches: make(chan string, 3)}
	hc := &testHC{updates: updates}
	terminal := trackedTerminal()
	terminal.Labels[boundLabel] = "100"
	terminal.Foreground = &Foreground{PID: 200, Argv: []string{"vim"}}
	terminals := bindingTerminals{terminal.Address: terminal}
	var alive atomic.Bool
	alive.Store(true)
	bindings := NewBindings(terminals, "zsh", func(pid int) bool { return pid == 100 && alive.Load() }, unverifiedProcessIdentity)
	d := &driver{bus: bus, hc: hc, bindings: bindings, wakes: make(map[string]delivery)}
	ticks := make(chan time.Time)
	done := make(chan error, 1)
	go func() { done <- d.runSession(ctx, ticks) }()
	updates <- Update{Snapshot: true, Terminals: []Terminal{terminal}}
	select {
	case target := <-bus.touches:
		assert.Equal(t, "review/guide", target)
	case <-ctx.Done():
		t.Fatal("terminal was never registered with the driver")
	}
	select {
	case ticks <- time.Now():
	case <-ctx.Done():
		t.Fatal("presence timer was never consumed")
	}
	select {
	case target := <-bus.touches:
		assert.Equal(t, "review/guide", target)
	case <-ctx.Done():
		t.Fatal("presence timer did not refresh the terminal")
	}
	alive.Store(false)
	for range 2 {
		select {
		case ticks <- time.Now():
		case <-ctx.Done():
			t.Fatal("driver did not recheck the exited process")
		}
	}
	cancel()
	assert.ErrorIs(t, <-done, context.Canceled)
	assert.Empty(t, bus.touches, "an editor cannot keep the exited agent present")
	assert.Empty(t, terminals[terminal.Address].Labels)
}

// TestTerminalUpdatesRemoveBindings verifies the driver drops wake state and
// cleans up Herdr's labels when its foreground owner loses the process.
func TestTerminalUpdatesRemoveBindings(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state string
	}{
		{name: "lost process", state: "live"},
		{name: "finished terminal", state: "finished"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := trackedTerminal()
			term.Labels[boundLabel] = "100"
			terminals := bindingTerminals{term.Address: term}
			bindings := NewBindings(terminals, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
			bus := &testBus{touches: make(chan string, 1)}
			d := &driver{bus: bus, bindings: bindings, wakes: map[string]delivery{term.Address: {owner: terminalIdentity(term)}}}
			tracked := &terminalInventory{terminals: map[string]Terminal{term.Address: term}}

			term.State, term.PID = tc.state, nil
			terminals[term.Address] = term
			d.applyUpdate(t.Context(), tracked, Update{Terminals: []Terminal{term}})
			assert.Empty(t, terminals[term.Address].Labels)
			assert.Empty(t, tracked.terminals)
			assert.Empty(t, d.wakes)
			assert.Empty(t, bus.touches)
		})
	}
}

// TestDriverIgnoresStaleProcessIdentity preserves the ordinary heartbeat
// after rollback and rejects a reused bound PID without querying Herdr.
func TestDriverIgnoresStaleProcessIdentity(t *testing.T) {
	for _, tc := range []struct {
		name        string
		label       string
		keepsLabels bool
	}{
		{name: "stale proof after rebinding by old server", label: "99:earlier-start", keepsLabels: true},
		{name: "same PID was reused", label: "100:earlier-start"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := trackedTerminal()
			term.Labels[boundLabel] = "100"
			term.Labels[processIdentityLabel] = tc.label
			terminals := &countingBindingReads{bindingTerminals: bindingTerminals{term.Address: term}}
			bindings := NewBindings(terminals, "zsh", func(int) bool { return true }, func(int) string { return "current-start" })
			bus := &testBus{touches: make(chan string, 1)}
			d := &driver{bus: bus, bindings: bindings, wakes: make(map[string]delivery)}
			tracked := &terminalInventory{}
			d.applyUpdate(t.Context(), tracked, Update{Snapshot: true, Terminals: []Terminal{term}})
			labels := terminals.bindingTerminals[term.Address].Labels
			assert.Zero(t, terminals.gets, "mismatched proof does not trigger a Herdr lookup")
			assert.Equal(t, term.Labels, labels, "neither invalid proof needs a Herdr label write")
			if tc.keepsLabels {
				assert.Len(t, bus.touches, 1, "a stale proof must not stop ordinary heartbeats")
			} else {
				assert.Empty(t, bus.touches)
				assert.Empty(t, tracked.terminals)
			}
		})
	}
}

// TestDriverSharesTerminalObservation ensures several expired registrations
// in a pass use one Herdr list, even when that list fails.
func TestDriverSharesTerminalObservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	first := runningBindingTerminal("t1", 11, "agent")
	first.Labels = map[string]string{swarmLabel: "work", handleLabel: "api", boundLabel: "11", processIdentityLabel: "11:start"}
	second := runningBindingTerminal("t2", 22, "agent")
	second.Labels = map[string]string{swarmLabel: "work", handleLabel: "docs", boundLabel: "22", processIdentityLabel: "22:start"}
	legacy := runningBindingTerminal("t3", 33, "agent")
	legacy.Labels = map[string]string{swarmLabel: "work", handleLabel: "legacy", boundLabel: "33"}
	inventory := &unavailableBindingInventory{bindingTerminals: bindingTerminals{"t1": first, "t2": second, "t3": legacy}}
	bindings := NewBindings(inventory, "zsh", func(int) bool { return true }, func(int) string { return "start" })
	bus := &testBus{touches: make(chan string, 3), verify: true}
	updates := make(chan Update, 1)
	d := &driver{hc: &testHC{updates: updates}, bus: bus, managed: bus, bindings: bindings, wakes: make(map[string]delivery)}
	ticks := make(chan time.Time, 1)
	done := make(chan error, 1)
	go func() { done <- d.runSession(ctx, ticks) }()
	updates <- Update{Snapshot: true, Terminals: []Terminal{first, second, legacy}}
	for pass := int32(1); pass <= 2; pass++ {
		for range 3 {
			select {
			case <-bus.touches:
			case <-ctx.Done():
				t.Fatal("driver did not finish its observations")
			}
		}
		assert.Equal(t, pass, inventory.lists.Load())
		if pass == 1 {
			ticks <- time.Now()
		}
	}
	cancel()
	assert.ErrorIs(t, <-done, context.Canceled)
}

// TestDriverDisconnectClearsObservation exercises the session's actual
// subscription cleanup and the notification sent to a waiting dashboard.
func TestDriverDisconnectClearsObservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	bindings := observationBindings()
	updates := make(chan Update, 1)
	bus := &testBus{touches: make(chan string, 1)}
	d := &driver{hc: &testHC{updates: updates}, bus: bus, bindings: bindings, wakes: make(map[string]delivery)}
	done := make(chan error, 1)
	go func() { done <- d.runSession(ctx, nil) }()
	updates <- Update{Snapshot: true, Terminals: []Terminal{observableTerminal("t1", 73)}}
	require.Eventually(t, func() bool { return bindings.ObservableHandles("work")["builder"] }, time.Second, time.Millisecond)
	changed, stop := bindings.WatchObservation("work")
	defer stop()
	close(updates)
	select {
	case err := <-done:
		require.ErrorIs(t, err, io.EOF)
	case <-ctx.Done():
		t.Fatal("Herdr disconnect did not end the driver session")
	}
	require.Len(t, changed, 1)
	require.Empty(t, bindings.ObservableHandles("work"))
}

// TestDraftWaitDoesNotBlockOtherTerminals holds one send open like a draft in
// hc. Two terminals can submit and both keep refreshing their presence.
func TestDraftWaitDoesNotBlockOtherTerminals(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	updates := make(chan Update, 1)
	started := make(chan string, 2)
	bus := &testBus{sequences: map[string]int{"#review": 1}, touches: make(chan string, 4)}
	hc := &testHC{updates: updates, send: func(ctx context.Context, address, _ string) error {
		select {
		case started <- address:
		case <-ctx.Done():
		}
		<-ctx.Done()
		return ctx.Err()
	}}
	d := &driver{bus: bus, hc: hc, wakes: make(map[string]delivery)}
	ticks, done := make(chan time.Time), make(chan error, 1)
	go func() { done <- d.runSession(ctx, ticks) }()
	first, second := trackedTerminal(), trackedTerminal()
	first.Status = &Status{State: "idle"}
	second.Address, second.Status = "t2", &Status{State: "done"}
	second.Labels["chorus.handle"] = "builder"
	updates <- Update{Snapshot: true, Terminals: []Terminal{first, second}}
	startedTerminals := make([]string, 0, 2)
	for range 2 {
		select {
		case address := <-started:
			startedTerminals = append(startedTerminals, address)
		case <-ctx.Done():
			t.Fatal("one terminal's send blocked its sibling")
		}
	}
	assert.ElementsMatch(t, []string{"t1", "t2"}, startedTerminals)
	select {
	case ticks <- time.Now():
	case <-ctx.Done():
		t.Fatal("the send blocked the presence timer")
	}
	touches := make([]string, 0, 4)
	for range 4 {
		select {
		case target := <-bus.touches:
			touches = append(touches, target)
		case <-ctx.Done():
			t.Fatal("the send delayed a presence refresh")
		}
	}
	assert.ElementsMatch(t, []string{"review/guide", "review/builder", "review/guide", "review/builder"}, touches)
	assert.Empty(t, started, "only one send can be in flight per terminal")
	cancel()
	assert.ErrorIs(t, <-done, context.Canceled)
}

// TestWakeReplansAfterStatusChanges queues an idle report before returning a
// refusal from a done send. The next send must use idle without a timer tick.
func TestWakeReplansAfterStatusChanges(t *testing.T) {
	for _, failure := range []error{ErrStatusChanged, ErrGuardUnsupported} {
		t.Run(failure.Error(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			updates, observed := make(chan Update, 2), make(chan struct{}, 2)
			guards, returnDone := make(chan string, 2), make(chan struct{})
			bus := &testBus{sequences: map[string]int{"#review": 1}, touches: make(chan string, 2)}
			hc := &testHC{updates: updates, observed: observed, send: func(ctx context.Context, _, guard string) error {
				select {
				case guards <- guard:
				case <-ctx.Done():
					return ctx.Err()
				}
				if guard == "done" {
					select {
					case <-returnDone:
						return failure
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}}
			d := &driver{bus: bus, hc: hc, wakes: make(map[string]delivery)}
			done := make(chan error, 1)
			go func() { done <- d.runSession(ctx, nil) }()
			term := trackedTerminal()
			term.Status = &Status{State: "done"}
			updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
			receiveObserved(t, ctx, observed)
			require.Equal(t, "done", receiveGuard(t, ctx, guards))
			term.Status = &Status{State: "idle"}
			updates <- Update{Terminals: []Terminal{term}}
			receiveObserved(t, ctx, observed)
			close(returnDone)
			assert.Equal(t, "idle", receiveGuard(t, ctx, guards))
			cancel()
			assert.ErrorIs(t, <-done, context.Canceled)
		})
	}
}

// TestWakeStateAcrossReconnect checks both the lost session's pending outcome
// and the first replacement snapshot's terminal identity.
func TestWakeStateAcrossReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	updates, started := make(chan Update, 1), make(chan string, 1)
	bus := &testBus{sequences: map[string]int{"#review": 2}, touches: make(chan string, 2)}
	hc := &testHC{updates: updates, send: func(ctx context.Context, _, guard string) error {
		select {
		case started <- guard:
		case <-ctx.Done():
		}
		<-ctx.Done()
		return ErrWakeNotSubmitted
	}}
	term := trackedTerminal()
	term.Status = &Status{State: "idle"}
	previous := delivery{owner: terminalIdentity(term), turn: 1, covered: map[string]WakePosition{"#review": {Addressed: 1}}}
	d := &driver{bus: bus, hc: hc, wakes: map[string]delivery{term.Address: previous}}
	done := make(chan error, 1)
	go func() { done <- d.runSession(ctx, nil) }()
	updates <- Update{Snapshot: true, Terminals: []Terminal{term}}
	require.Equal(t, "idle", receiveGuard(t, ctx, started))
	close(updates)
	select {
	case err := <-done:
		assert.ErrorIs(t, err, io.EOF)
	case <-ctx.Done():
		t.Fatal("session did not finish the unsubmitted wake")
	}
	assert.Equal(t, previous, d.wakes[term.Address])
	newPID := *term.PID + 1
	term.PID = &newPID
	d.applyUpdate(ctx, &terminalInventory{}, Update{Snapshot: true, Terminals: []Terminal{term}})
	assert.NotContains(t, d.wakes, term.Address)
}

// receiveObserved waits for a test update to enter the session loop.
func receiveObserved(t *testing.T, ctx context.Context, observed <-chan struct{}) {
	t.Helper()
	select {
	case <-observed:
	case <-ctx.Done():
		t.Fatal("terminal update did not reach the driver")
	}
}

// receiveGuard reads the exact status that the driver passes to hc.
func receiveGuard(t *testing.T, ctx context.Context, guards <-chan string) string {
	t.Helper()
	select {
	case guard := <-guards:
		return guard
	case <-ctx.Done():
		t.Fatal("the driver did not send the wake")
		return ""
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

// trackedTerminal is a local, labeled agent with a running process.
func trackedTerminal() Terminal {
	pid := 100
	return Terminal{
		Address: "t1", PID: &pid, State: "live", Turn: 2,
		Labels: map[string]string{"chorus.swarm": "review", "chorus.handle": "guide"},
	}
}

// testHC supplies terminal facts and records guarded sends.
type testHC struct {
	bindingTerminals
	updates   chan Update
	observed  chan struct{}
	sendErr   error
	guards    []string
	text      string
	address   string
	pasteTurn uint64
	send      func(context.Context, string, string) error
	terminal  func(context.Context, string) (Terminal, bool, error)
}

// Terminal returns a fresh fixture record independently of the subscription.
func (hc *testHC) Terminal(ctx context.Context, address string) (Terminal, bool, error) {
	if hc.terminal == nil {
		return Terminal{}, false, nil
	}
	return hc.terminal(ctx, address)
}

func (hc *testHC) Subscribe(ctx context.Context, emit func(Update)) error {
	for {
		select {
		case update, ok := <-hc.updates:
			if !ok {
				return io.EOF
			}
			emit(update)
			if hc.observed != nil {
				select {
				case hc.observed <- struct{}{}:
				case <-ctx.Done():
				}
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (hc *testHC) Send(ctx context.Context, address, guard, text string) error {
	_, err := hc.SendWithTurn(ctx, address, guard, text)
	return err
}

// SendWithTurn records a prompt and reports the fixture's actual paste turn.
func (hc *testHC) SendWithTurn(ctx context.Context, address, guard, text string) (uint64, error) {
	if hc.send != nil {
		return hc.pasteTurn, hc.send(ctx, address, guard)
	}
	hc.guards = append(hc.guards, guard)
	hc.address, hc.text = address, text
	return hc.pasteTurn, hc.sendErr
}

// testBus exposes one recipient's wake sequence and observes presence updates.
type testBus struct {
	sequences map[string]int
	reads     map[string]int
	touches   chan string
	// verify models a saved registration that has expired before the touch.
	verify bool
}

func (b *testBus) TouchAgent(ctx context.Context, swarm, handle string) error {
	return b.TouchManagedAgent(ctx, swarm, handle, nil)
}

func (b *testBus) TouchManagedAgent(ctx context.Context, swarm, handle string, check TerminalPresenceCheck) error {
	var err error
	if b.verify && check != nil {
		_, err = check(ctx, swarm, handle)
	}
	select {
	case b.touches <- swarm + "/" + handle:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// unavailableBindingInventory counts requests for a Herdr list that fails.
type unavailableBindingInventory struct {
	bindingTerminals
	lists atomic.Int32
}

// countingBindingReads observes cleanup lookups, independent of label writes.
type countingBindingReads struct {
	bindingTerminals
	gets int
}

func (i *countingBindingReads) Terminal(ctx context.Context, address string) (Terminal, bool, error) {
	i.gets++
	return i.bindingTerminals.Terminal(ctx, address)
}

func (i *unavailableBindingInventory) Terminals(context.Context, bool) ([]Terminal, error) {
	i.lists.Add(1)
	return nil, errors.New("Herdr temporarily unavailable")
}

func (b *testBus) AgentWakePositions(context.Context, string, string) (map[string]WakePosition, error) {
	positions := make(map[string]WakePosition)
	for target, sequence := range b.sequences {
		read := b.reads[target]
		if sequence <= read {
			sequence = 0
		}
		positions[target] = WakePosition{Read: read, Addressed: sequence}
	}
	return positions, nil
}

func (b *testBus) WatchSwarm(ctx context.Context, _ string, changed func()) error {
	changed()
	<-ctx.Done()
	return ctx.Err()
}

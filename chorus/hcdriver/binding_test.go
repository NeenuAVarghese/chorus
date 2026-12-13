package hcdriver

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bindingTerminals supplies fresh records and applies the same label updates
// as Herdr without requiring an OS process for each lifecycle case.
type bindingTerminals map[string]Terminal

// stalledBindingReads simulates Herdr returning no terminal facts until the
// context ends. A stalled read must never make it to a label write.
type stalledBindingReads struct{ bindingTerminals }

// unverifiedProcessIdentity models a caller that can only check PIDs.
func unverifiedProcessIdentity(int) string { return "" }

// TestTerminalBindingLifecycle verifies what survives an editor, a competing
// claim, and a final leave or process exit.
func TestTerminalBindingLifecycle(t *testing.T) {
	ctx := t.Context()
	terminals := bindingTerminals{
		"t1": runningBindingTerminal("t1", 11, "agent"),
		"t2": runningBindingTerminal("t2", 22, "agent"),
		"t3": runningBindingTerminal("t3", 33, "chorus"),
		"t4": runningBindingTerminal("t4", 44, "zsh"),
	}
	alive := map[int]bool{11: true, 22: true, 33: true, 44: true, 55: true}
	bind := NewBindings(terminals, "zsh", func(pid int) bool { return alive[pid] }, unverifiedProcessIdentity)

	require.NoError(t, bind.Bind(ctx, "t1", "work", "api"))
	assert.Equal(t, "work", terminals["t1"].Labels[swarmLabel])
	assert.Equal(t, "api", terminals["t1"].Labels[handleLabel])
	assert.Equal(t, "11", terminals["t1"].Labels[boundLabel])
	require.NoError(t, bind.Bind(ctx, "t1", "work", "api-helper"))
	assert.Equal(t, "api", terminals["t1"].Labels[handleLabel], "a second handle cannot replace the running owner")
	require.NoError(t, bind.Bind(ctx, "t1", "other", "api-helper"))
	assert.Equal(t, "work", terminals["t1"].Labels[swarmLabel], "a second handle cannot move the running owner")
	require.NoError(t, bind.Release(ctx, "work", "api-helper"))
	assert.Equal(t, "11", terminals["t1"].Labels[boundLabel], "the second handle's leave preserves the owner's binding")
	err := bind.Bind(ctx, "t2", "work", "api")
	require.ErrorIs(t, err, ErrHandleBound)
	assert.Equal(t, `handle in use: @api is already bound to terminal t1 in swarm "work"; choose a distinct handle (do not call leave on @api)`, err.Error())
	assert.Empty(t, terminals["t2"].Labels)

	// A concurrent editor does not replace the agent already associated with
	// the terminal. A dead agent still loses its claim while the editor lives.
	withEditor := terminals["t1"]
	withEditor.Foreground = &Foreground{PID: 55, Argv: []string{"vim"}}
	terminals["t1"] = withEditor
	require.NoError(t, bind.prune(ctx, withEditor))
	assert.Equal(t, "11", terminals["t1"].Labels[boundLabel])
	delete(alive, 11)
	require.NoError(t, bind.CheckLeave(ctx, "t2", "work", "api"), "an exited process cannot block leave while its labels remain")
	require.NoError(t, bind.Bind(ctx, "t2", "work", "api"), "an exited process cannot block rejoin while its labels remain")
	require.NoError(t, bind.prune(ctx, withEditor))
	assert.Empty(t, terminals["t1"].Labels)
	require.NoError(t, bind.Release(ctx, "work", "api"))
	assert.Empty(t, terminals["t2"].Labels)

	require.NoError(t, bind.Bind(ctx, "t3", "work", "manual"))
	require.NoError(t, bind.Bind(ctx, "t4", "work", "idle"))
	assert.Empty(t, terminals["t3"].Labels)
	assert.Empty(t, terminals["t4"].Labels)
}

// TestLauncherLabelsRemainOwnedByHerdr verifies that Chorus can recognize a
// launcher's binding without making those labels its own.
func TestLauncherLabelsRemainOwnedByHerdr(t *testing.T) {
	term := runningBindingTerminal("t1", 11, "agent")
	term.Labels = map[string]string{swarmLabel: "work", handleLabel: "api"}
	terminals := bindingTerminals{"t1": term}
	bind := NewBindings(terminals, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	ctx := t.Context()
	require.NoError(t, bind.Bind(ctx, "t1", "work", "api"))
	require.NoError(t, bind.Bind(ctx, "t1", "work", "other"))
	require.NoError(t, bind.Release(ctx, "work", "api"))
	assert.Equal(t, term.Labels, terminals["t1"].Labels)
}

// TestMatchingClaimUpgradesPIDOnlyBinding gives an old binding a process
// identity only after its original program makes a matching claim again.
func TestMatchingClaimUpgradesPIDOnlyBinding(t *testing.T) {
	ctx := t.Context()
	term := runningBindingTerminal("t1", 11, "agent")
	term.Labels = map[string]string{swarmLabel: "work", handleLabel: "api", boundLabel: "11"}
	editor := term
	editor.Foreground = &Foreground{PID: 55, Argv: []string{"vim"}}
	terminals := bindingTerminals{"t1": editor}
	identity := "original start"
	bind := NewBindings(terminals, "zsh", func(int) bool { return true }, func(int) string { return identity })

	require.NoError(t, bind.Bind(ctx, "t1", "work", "api"))
	assert.Empty(t, terminals["t1"].Labels[processIdentityLabel], "a child cannot attest to the old binding")
	terminals["t1"] = term
	require.NoError(t, bind.Bind(ctx, "t1", "work", "api"))
	assert.Equal(t, "11:"+identity, terminals["t1"].Labels[processIdentityLabel])

	identity = ""
	require.NoError(t, bind.prune(ctx, terminals["t1"]))
	assert.Equal(t, "11", terminals["t1"].Labels[boundLabel], "an unavailable identity does not remove live labels")
	require.NoError(t, bind.Release(ctx, "work", "api"))
	assert.Empty(t, terminals["t1"].Labels, "release removes the process proof too")
}

// TestUnattachedProcessIdentityCannotRecover models rollback to a server
// that removed or replaced the original PID label and left its proof behind.
func TestUnattachedProcessIdentityCannotRecover(t *testing.T) {
	for _, tc := range []struct{ name, bound string }{
		{name: "no binding"},
		{name: "binding for a different PID", bound: "11"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := runningBindingTerminal("t1", 11, "agent")
			term.Labels = map[string]string{swarmLabel: "work", handleLabel: "api", processIdentityLabel: "22:start"}
			if tc.bound != "" {
				term.Labels[boundLabel] = tc.bound
			}
			terminals := bindingTerminals{"t1": term}
			bind := NewBindings(terminals, "zsh", func(int) bool { return true }, func(int) string { return "start" })
			assert.True(t, bind.running(term), "a stale label leaves the running program intact")
			assert.Equal(t, term.Labels, terminals["t1"].Labels)
			if tc.bound != "" {
				require.NoError(t, bind.Bind(t.Context(), "t1", "work", "api"))
				assert.Equal(t, "11:start", terminals["t1"].Labels[processIdentityLabel])
			}
		})
	}
}

// TestLauncherSwarmAcceptsAJoin verifies that a pane opened without a roster
// gains a handle when it joins and retains the launcher's labels afterward.
func TestLauncherSwarmAcceptsAJoin(t *testing.T) {
	for _, tc := range []struct {
		name   string
		swarm  string
		labels bool
		prune  bool
	}{
		{name: "release after leave", swarm: "work", labels: true},
		{name: "prune after exit", swarm: "work", labels: true, prune: true},
		{name: "different swarm", swarm: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			term := runningBindingTerminal("t1", 11, "agent")
			term.Labels = map[string]string{swarmLabel: "work", "chorus.project": "/work"}
			terminals := bindingTerminals{"t1": term}
			alive := true
			bindings := NewBindings(terminals, "zsh", func(int) bool { return alive }, unverifiedProcessIdentity)
			require.NoError(t, bindings.Bind(ctx, "t1", tc.swarm, "api"))
			bound := terminals["t1"]
			if tc.labels {
				assert.Equal(t, "api", bound.Labels[handleLabel])
				assert.NotEmpty(t, bound.Labels[boundLabel])
				assert.True(t, bindings.running(bound))
				require.NoError(t, bindings.Bind(ctx, "t1", "other", "api"))
				assert.Equal(t, bound.Labels, terminals["t1"].Labels, "a launcher-owned swarm label is fixed")
			} else {
				assert.Equal(t, term.Labels, bound.Labels)
			}
			if tc.prune {
				alive = false
				require.NoError(t, bindings.prune(ctx, bound))
			} else {
				require.NoError(t, bindings.Release(ctx, tc.swarm, "api"))
			}
			assert.Equal(t, term.Labels, terminals["t1"].Labels)
		})
	}
}

// TestVerifyPresenceRequiresTheBoundProcess checks the current process
// identity, including when another child temporarily takes the foreground.
func TestVerifyPresenceRequiresTheBoundProcess(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start string
		edit  func(*Terminal)
		want  bool
	}{
		{name: "bound child", start: "start", want: true},
		{name: "editor foreground", start: "start", want: true, edit: func(term *Terminal) {
			term.Foreground = &Foreground{PID: 74, Argv: []string{"editor"}}
		}},
		{name: "reused PID", start: "new-start"},
		{name: "process start unavailable"},
		{name: "PID-only binding", start: "start", edit: func(term *Terminal) {
			delete(term.Labels, processIdentityLabel)
		}},
		{name: "bare label", start: "start", edit: func(term *Terminal) {
			delete(term.Labels, boundLabel)
			delete(term.Labels, processIdentityLabel)
		}},
		{name: "changed participant", start: "start", edit: func(term *Terminal) {
			term.Labels[handleLabel] = "other"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := observableTerminal("t1", 73)
			current := observed
			current.Labels = maps.Clone(observed.Labels)
			if tc.edit != nil {
				tc.edit(&current)
			}
			bindings := NewBindings(bindingTerminals{current.Address: current}, "zsh", func(int) bool {
				return true
			}, func(pid int) string {
				assert.Equal(t, 73, pid, "the terminal root is a different process")
				return tc.start
			})
			verified, err := bindings.VerifyPresence(t.Context(), "work", "builder", observed)
			require.NoError(t, err)
			assert.Equal(t, tc.want, verified)
		})
	}
}

// TestTerminalBindingDeadlines verifies the operation's shorter deadline
// bounds both waiting for Herdr and waiting for another label change.
func TestTerminalBindingDeadlines(t *testing.T) {
	for _, operation := range []struct {
		name string
		call func(*Bindings, context.Context) error
	}{
		{"bind", func(b *Bindings, ctx context.Context) error { return b.Bind(ctx, "t1", "work", "api") }},
		{"check_leave", func(b *Bindings, ctx context.Context) error { return b.CheckLeave(ctx, "t1", "work", "api") }},
		{"release", func(b *Bindings, ctx context.Context) error { return b.Release(ctx, "work", "api") }},
	} {
		t.Run(operation.name, func(t *testing.T) {
			for _, stall := range []string{"herdr", "guard"} {
				t.Run(stall, func(t *testing.T) {
					bind := NewBindings(stalledBindingReads{}, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
					bind.changeTimeout = 10 * time.Millisecond
					if stall == "guard" {
						bind.changing <- struct{}{}
					}
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					assert.ErrorIs(t, operation.call(bind, ctx), context.DeadlineExceeded)
					assert.NoError(t, ctx.Err(), "the operation must stop before the caller's deadline")
				})
			}
		})
	}
}

// runningBindingTerminal models a local program in the foreground.
func runningBindingTerminal(address string, pid int, program string) Terminal {
	return Terminal{
		Address:    address,
		State:      "live",
		PID:        &pid,
		Foreground: &Foreground{PID: pid, Argv: []string{program}},
	}
}

// Terminal returns the named record or an absence.
func (f bindingTerminals) Terminal(_ context.Context, address string) (Terminal, bool, error) {
	record, found := f[address]
	return record, found, nil
}

// Terminals returns all records in the fixture.
func (f bindingTerminals) Terminals(_ context.Context, _ bool) ([]Terminal, error) {
	return slices.Collect(maps.Values(f)), nil
}

// SetLabels preserves labels outside the requested update.
func (f bindingTerminals) SetLabels(_ context.Context, address string, labels map[string]string) error {
	record := f[address]
	record.Labels = maps.Clone(record.Labels)
	if record.Labels == nil {
		record.Labels = make(map[string]string)
	}
	for key, value := range labels {
		if value == "" {
			delete(record.Labels, key)
		} else {
			record.Labels[key] = value
		}
	}
	f[address] = record
	return nil
}

// Terminal never answers before the label operation's deadline.
func (stalledBindingReads) Terminal(ctx context.Context, _ string) (Terminal, bool, error) {
	<-ctx.Done()
	return Terminal{}, false, ctx.Err()
}

// Terminals never answers before the label operation's deadline.
func (stalledBindingReads) Terminals(ctx context.Context, _ bool) ([]Terminal, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

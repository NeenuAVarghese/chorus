package hcdriver

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bindingTerminals supplies fresh records and applies the same label updates
// as Herdr without requiring an OS process for each lifecycle case.
type bindingTerminals map[string]Terminal

// stalledBindingReads simulates Herdr returning no terminal facts until the
// context ends and counts the reads that reach it. A stalled read must never
// make it to a label write.
type stalledBindingReads struct {
	bindingTerminals
	reads *atomic.Int32
}

// heldTerminalReads reports each terminal read as it reaches Herdr and
// answers only after the test releases it. It ignores the caller's deadline,
// so a held read keeps its place in the label guard.
type heldTerminalReads struct {
	bindingTerminals
	reached chan string
	release chan struct{}
}

// relabeledBindingReads applies change after the first terminal list a claim
// reads, as a competing decision would between the claim's check and its
// label write.
type relabeledBindingReads struct {
	bindingTerminals
	lists  *atomic.Int32
	change func(bindingTerminals)
}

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
// bounds waiting for Herdr, for a label decision in progress, and, for a
// cleanup that takes the decision guard first, for a check in progress.
func TestTerminalBindingDeadlines(t *testing.T) {
	for _, operation := range []struct {
		name      string
		exclusive bool
		call      func(*Bindings, context.Context) error
	}{
		{"bind", false, func(b *Bindings, ctx context.Context) error { return b.Bind(ctx, "t1", "work", "api") }},
		{"check_leave", false, func(b *Bindings, ctx context.Context) error { return b.CheckLeave(ctx, "t1", "work", "api") }},
		{"release", true, func(b *Bindings, ctx context.Context) error { return b.Release(ctx, "work", "api") }},
		{"owner_identity", false, func(b *Bindings, ctx context.Context) error {
			_, _, err := b.OwnerIdentity(ctx, "t1", "work", "api")
			return err
		}},
		{"verify_presence", false, func(b *Bindings, ctx context.Context) error {
			_, err := b.VerifyPresence(ctx, "work", "api", Terminal{Address: "t1"})
			return err
		}},
	} {
		t.Run(operation.name, func(t *testing.T) {
			stalls := []string{"herdr", "decision"}
			if operation.exclusive {
				stalls = append(stalls, "check")
			}
			for _, stall := range stalls {
				t.Run(stall, func(t *testing.T) {
					herdr := stalledBindingReads{reads: new(atomic.Int32)}
					bind := NewBindings(herdr, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
					bind.changeTimeout = 10 * time.Millisecond
					begin := map[string]func(context.Context) (func(), error){
						"decision": bind.beginChange,
						"check":    bind.beginCheck,
					}[stall]
					if begin != nil {
						release, err := begin(t.Context())
						require.NoError(t, err)
						defer release()
					}
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					assert.ErrorIs(t, operation.call(bind, ctx), context.DeadlineExceeded)
					assert.NoError(t, ctx.Err(), "the operation must stop before the caller's deadline")
					if begin != nil {
						assert.Zero(t, herdr.reads.Load(), "the operation must not reach Herdr while the guard excludes it")
					}
				})
			}
		})
	}
}

// TestTerminalChecksRunTogether verifies that a check of one terminal, or the
// claim of a terminal that already holds its labels, does not wait for Herdr
// to answer a check of another terminal.
func TestTerminalChecksRunTogether(t *testing.T) {
	for _, second := range []struct {
		name string
		call func(*Bindings, Terminal) (bool, error)
	}{
		{"verify_presence", func(b *Bindings, term Terminal) (bool, error) {
			return b.VerifyPresence(t.Context(), "work", "db", term)
		}},
		{"claim_call", func(b *Bindings, term Terminal) (bool, error) {
			_, labeled, err := b.ClaimCall(t.Context(), term.Address, "work", "db")
			return labeled, err
		}},
	} {
		t.Run(second.name, func(t *testing.T) {
			terminals := bindingTerminals{}
			for i, handle := range []string{"api", "db"} {
				address, pid := fmt.Sprintf("t%d", i+1), 11*(i+1)
				term := runningBindingTerminal(address, pid, "agent")
				term.Labels = map[string]string{
					swarmLabel:           "work",
					handleLabel:          handle,
					boundLabel:           strconv.Itoa(pid),
					processIdentityLabel: fmt.Sprintf("%d:start", pid),
				}
				terminals[address] = term
			}
			reads := heldTerminalReads{bindingTerminals: terminals, reached: make(chan string), release: make(chan struct{})}
			bind := NewBindings(reads, "zsh", func(int) bool { return true }, func(int) string { return "start" })

			first := make(chan error, 1)
			go func() {
				owner, matched, err := bind.OwnerIdentity(t.Context(), "t1", "work", "api")
				assert.Equal(t, "11:start", owner)
				assert.True(t, matched)
				first <- err
			}()
			require.Equal(t, "t1", <-reads.reached)
			done := make(chan error, 1)
			go func() {
				ok, err := second.call(bind, terminals["t2"])
				assert.True(t, ok)
				done <- err
			}()
			select {
			case address := <-reads.reached:
				assert.Equal(t, "t2", address)
				close(reads.release)
				assert.NoError(t, <-done)
			case err := <-done:
				close(reads.release)
				assert.Fail(t, "the second call waited for the first check instead of reaching Herdr", "error: %v", err)
			}
			assert.NoError(t, <-first)
			assert.Equal(t, "22", terminals["t2"].Labels[boundLabel], "a terminal that holds its labels keeps them")
		})
	}
}

// TestClaimWritesWaitForChecks verifies that a claim that must write labels
// waits for checks in progress and writes nothing when its deadline passes.
func TestClaimWritesWaitForChecks(t *testing.T) {
	terminals := bindingTerminals{"t1": runningBindingTerminal("t1", 11, "agent")}
	bind := NewBindings(terminals, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
	bind.changeTimeout = 10 * time.Millisecond
	release, err := bind.beginCheck(t.Context())
	require.NoError(t, err)
	assert.ErrorIs(t, bind.Bind(t.Context(), "t1", "work", "api"), context.DeadlineExceeded)
	assert.Empty(t, terminals["t1"].Labels, "no label may be written while a check holds the guard")
	release()
	require.NoError(t, bind.Bind(t.Context(), "t1", "work", "api"))
	assert.Equal(t, "11", terminals["t1"].Labels[boundLabel])
}

// TestClaimDecidesAgainBeforeWriting verifies that a claim writes labels
// only from what it reads under the decision guard, not from what it saw
// beside other checks before a competing decision changed the terminals.
func TestClaimDecidesAgainBeforeWriting(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(bindingTerminals)
		refusal error
		bound   string
	}{
		{"another terminal took the handle", func(f bindingTerminals) {
			peer := f["t2"]
			peer.Labels = map[string]string{swarmLabel: "work", handleLabel: "api", boundLabel: "22"}
			f["t2"] = peer
		}, ErrHandleBound, ""},
		{"the program restarted", func(f bindingTerminals) {
			f["t1"] = runningBindingTerminal("t1", 12, "agent")
		}, nil, "12"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			terminals := bindingTerminals{
				"t1": runningBindingTerminal("t1", 11, "agent"),
				"t2": runningBindingTerminal("t2", 22, "agent"),
			}
			reads := relabeledBindingReads{bindingTerminals: terminals, lists: new(atomic.Int32), change: tc.change}
			bind := NewBindings(reads, "zsh", func(int) bool { return true }, unverifiedProcessIdentity)
			err := bind.Bind(t.Context(), "t1", "work", "api")
			assert.Equal(t, int32(2), reads.lists.Load(), "the claim must list the terminals again before writing")
			if tc.refusal != nil {
				assert.ErrorIs(t, err, tc.refusal)
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, tc.bound, terminals["t1"].Labels[boundLabel])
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
func (f stalledBindingReads) Terminal(ctx context.Context, _ string) (Terminal, bool, error) {
	f.reads.Add(1)
	<-ctx.Done()
	return Terminal{}, false, ctx.Err()
}

// Terminals never answers before the label operation's deadline.
func (f stalledBindingReads) Terminals(ctx context.Context, _ bool) ([]Terminal, error) {
	f.reads.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// Terminal reports the read and answers once the test releases it.
func (f heldTerminalReads) Terminal(ctx context.Context, address string) (Terminal, bool, error) {
	f.reached <- address
	<-f.release
	return f.bindingTerminals.Terminal(ctx, address)
}

// Terminals returns the fixture, then applies the change once.
func (f relabeledBindingReads) Terminals(ctx context.Context, includeFinished bool) ([]Terminal, error) {
	terminals, err := f.bindingTerminals.Terminals(ctx, includeFinished)
	if f.lists.Add(1) == 1 {
		f.change(f.bindingTerminals)
	}
	return terminals, err
}

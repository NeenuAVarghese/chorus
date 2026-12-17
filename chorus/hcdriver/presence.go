// This file uses Herdr's current records to keep a bound registration live.
package hcdriver

import (
	"context"
	"strings"
	"time"
)

// terminalParticipant names the Chorus identity a terminal's labels carry.
type terminalParticipant struct{ swarm, handle string }

// refreshRegistrations starts after the first snapshot. Only one pass runs
// at a time, so checking Redis and Herdr never delays terminal observation.
func (d *driver) refreshRegistrations(
	ctx context.Context, snapshots <-chan struct{}, ticks <-chan time.Time,
) {
	select {
	case <-snapshots:
	case <-ctx.Done():
		return
	}
	for ctx.Err() == nil {
		d.refreshPresentAgents(ctx)
		select {
		case <-ctx.Done():
			return
		case <-snapshots:
		case <-ticks:
		}
	}
}

// refreshPresentAgents reads the current local terminals and refreshes the
// registration of each handle that one labeled terminal holds.
func (d *driver) refreshPresentAgents(ctx context.Context) {
	listCtx, cancel := context.WithTimeout(ctx, activityTimeout)
	terms, err := d.bindings.hc.Terminals(listCtx, false)
	cancel()
	if err != nil {
		recordFailure(ctx, "list_registration_terminals", err)
		return
	}
	for id, term := range d.bindings.labeledOwners(terms) {
		if ctx.Err() != nil {
			return
		}
		if boundProcessIdentity(term) == "" {
			continue
		}
		refreshCtx, cancel := context.WithTimeout(ctx, activityTimeout)
		err := d.bus.RefreshTerminalRegistration(refreshCtx, id.swarm, id.handle, term)
		cancel()
		recordFailure(ctx, "refresh_terminal_registration", err)
	}
}

// VerifyBoundProcess reports whether the one running terminal labeled with
// swarm and handle still runs the process Chorus bound to it. The departure
// check calls it before it records that handle's expiry, so a host that slept
// past the online window keeps the registrations of programs that still run.
// A handle with no labeled terminal, two labeled terminals, or no recorded
// process start is not verified. An error means Herdr could not answer.
func (b *Bindings) VerifyBoundProcess(ctx context.Context, swarm, handle string) (bool, error) {
	owner, err := b.labeledOwner(ctx, swarm, handle)
	if err != nil {
		return false, err
	}
	return b.verifyOwner(ctx, swarm, handle, owner)
}

// VerifyCallingTerminal reports whether address, the terminal a request came
// from, is the one running terminal labeled for swarm and handle and whether
// the process Chorus bound to it still runs. Caller resolution calls it when
// the handle's registration ran out by the clock without a recorded departure,
// which happens right after the computer wakes. Any other terminal is not
// verified. An error means Herdr could not answer.
func (b *Bindings) VerifyCallingTerminal(ctx context.Context, address, swarm, handle string) (bool, error) {
	owner, err := b.labeledOwner(ctx, swarm, handle)
	if err != nil || owner.Address != address {
		return false, err
	}
	return b.verifyOwner(ctx, swarm, handle, owner)
}

// VerifyPresence rechecks that the same local terminal holds the Chorus
// binding and that the bound process's start identity still matches.
// The bound PID can belong to a child of the terminal's root shell.
func (b *Bindings) VerifyPresence(
	ctx context.Context, swarm, handle string, observed Terminal,
) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, b.changeTimeout)
	defer cancel()
	release, err := b.beginChange(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	term, found, err := b.hc.Terminal(ctx, observed.Address)
	if err != nil || !found {
		return false, err
	}
	if strings.Contains(term.Address, "/") || !labelsMatch(term, swarm, handle) || !sameTerminalProgram(term, observed) ||
		!roleRunning(term, b.shell) {
		return false, nil
	}
	start := boundProcessIdentity(term)
	return start != "" && b.processIdentity(boundPID(term)) == start, nil
}

// labeledOwner lists Herdr's terminals and returns the one running terminal
// labeled for swarm and handle, or an empty Terminal when there is none or more
// than one (see labeledOwners).
func (b *Bindings) labeledOwner(ctx context.Context, swarm, handle string) (Terminal, error) {
	ctx, cancel := context.WithTimeout(ctx, b.changeTimeout)
	defer cancel()
	terms, err := b.hc.Terminals(ctx, false)
	if err != nil {
		return Terminal{}, err
	}
	return b.labeledOwners(terms)[terminalParticipant{swarm: swarm, handle: handle}], nil
}

// verifyOwner checks that owner, found by labeledOwner, recorded the start of
// the process Chorus bound to it and that the same process still runs.
func (b *Bindings) verifyOwner(ctx context.Context, swarm, handle string, owner Terminal) (bool, error) {
	if boundProcessIdentity(owner) == "" {
		return false, nil
	}
	return b.VerifyPresence(ctx, swarm, handle, owner)
}

// labeledOwners maps each swarm and handle to the one running terminal that
// carries its labels. A second running terminal with the same labels makes the
// handle ambiguous: it maps to an empty Terminal, even if neither terminal has
// a recorded process start. A bare label never identifies an owner.
func (b *Bindings) labeledOwners(terms []Terminal) map[terminalParticipant]Terminal {
	owners := make(map[terminalParticipant]Terminal)
	for _, term := range terms {
		if !b.tracked(term) {
			continue
		}
		id := terminalParticipant{swarm: term.Labels[swarmLabel], handle: term.Labels[handleLabel]}
		if _, duplicate := owners[id]; duplicate {
			owners[id] = Terminal{}
			continue
		}
		owners[id] = term
	}
	return owners
}

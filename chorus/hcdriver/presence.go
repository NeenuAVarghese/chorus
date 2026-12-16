// This file uses Herdr's current records to keep a bound registration live.
package hcdriver

import (
	"context"
	"strings"
	"time"
)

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

// refreshPresentAgents reads the current local terminals. A second live
// binding for the same handle makes it ambiguous, even if it has no start
// identity. A bare label never renews a registration.
func (d *driver) refreshPresentAgents(ctx context.Context) {
	listCtx, cancel := context.WithTimeout(ctx, activityTimeout)
	terms, err := d.bindings.hc.Terminals(listCtx, false)
	cancel()
	if err != nil {
		recordFailure(ctx, "list_registration_terminals", err)
		return
	}
	type participant struct{ swarm, handle string }
	owners := make(map[participant]Terminal)
	for _, term := range terms {
		if !d.tracked(term) {
			continue
		}
		id := participant{swarm: term.Labels[swarmLabel], handle: term.Labels[handleLabel]}
		if _, duplicate := owners[id]; duplicate {
			owners[id] = Terminal{}
			continue
		}
		owners[id] = term
	}
	for id, term := range owners {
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

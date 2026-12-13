// This file shares the driver's current terminal inventory with dashboard
// readers. Only the driver writes terminal records.
package hcdriver

import (
	"maps"
	"slices"
	"sync"
)

// terminalInventory holds the live session's single map and routes changes to
// callers currently waiting for a named swarm.
type terminalInventory struct {
	// mu protects writes and the dashboard's concurrent reads.
	mu sync.RWMutex
	// terminals holds the session's tracked local records keyed by address.
	terminals map[string]Terminal
	// waiters holds one channel per in-flight dashboard wait.
	waiters map[string]map[chan struct{}]struct{}
}

// ObservableHandles derives action availability from the current driver
// session. An inactive or disconnected driver has no available terminals.
func (b *Bindings) ObservableHandles(swarm string) map[string]bool {
	b.live.mu.RLock()
	defer b.live.mu.RUnlock()
	owners := b.observationOwners(maps.Values(b.live.terminals), swarm)
	available := make(map[string]bool, len(owners))
	for handle, term := range owners {
		available[handle] = term.Address != ""
	}
	return available
}

// HasLabeledTerminal reports whether the live inventory holds a running
// terminal labeled for handle in swarm: a terminal Chorus can type a wake
// message into for that handle.
func (b *Bindings) HasLabeledTerminal(swarm, handle string) bool {
	b.live.mu.RLock()
	defer b.live.mu.RUnlock()
	for _, term := range b.live.terminals {
		if labelsMatch(term, swarm, handle) && b.running(term) {
			return true
		}
	}
	return false
}

// WatchObservation lets a long poll wait for changes to a local terminal in
// swarm. Call stop when the poll ends. Callers subscribe before reading state.
func (b *Bindings) WatchObservation(swarm string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	b.live.mu.Lock()
	if b.live.waiters == nil {
		b.live.waiters = make(map[string]map[chan struct{}]struct{})
	}
	waiters := b.live.waiters[swarm]
	if waiters == nil {
		waiters = make(map[chan struct{}]struct{})
		b.live.waiters[swarm] = waiters
	}
	waiters[ch] = struct{}{}
	b.live.mu.Unlock()
	return ch, sync.OnceFunc(func() {
		b.live.mu.Lock()
		defer b.live.mu.Unlock()
		delete(waiters, ch)
		if len(waiters) == 0 {
			delete(b.live.waiters, swarm)
		}
	})
}

// replace installs a complete snapshot or clears it when the connection ends.
// A missed snapshot can change any binding, so it wakes affected swarms.
func (i *terminalInventory) replace(terms map[string]Terminal) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, term := range i.terminals {
		i.signal(term.Labels[swarmLabel])
	}
	i.terminals = terms
	for _, term := range terms {
		i.signal(term.Labels[swarmLabel])
	}
}

// put updates an address and signals when facts affecting terminal access
// change. Status and turn notifications alone have no effect on access.
func (i *terminalInventory) put(term Terminal) (Terminal, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	previous, found := i.terminals[term.Address]
	i.terminals[term.Address] = term
	if !found || observationChanged(previous, term) {
		if old := previous.Labels[swarmLabel]; old != term.Labels[swarmLabel] {
			i.signal(old)
		}
		i.signal(term.Labels[swarmLabel])
	}
	return previous, found
}

// remove forgets a terminal and wakes its dashboard viewers.
func (i *terminalInventory) remove(address string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if old, found := i.terminals[address]; found {
		delete(i.terminals, address)
		i.signal(old.Labels[swarmLabel])
	}
}

// signal coalesces observations while a long poll rebuilds its view.
// The caller holds mu.
func (i *terminalInventory) signal(swarm string) {
	for ch := range i.waiters[swarm] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// observationChanged compares the Herdr facts that affect the observation
// proof. Each view checks the current process lifetime as it derives the flag.
func observationChanged(before, after Terminal) bool {
	for _, label := range []string{swarmLabel, handleLabel, boundLabel, processIdentityLabel} {
		if before.Labels[label] != after.Labels[label] {
			return true
		}
	}
	if before.State != after.State || (before.PID == nil) != (after.PID == nil) {
		return true
	}
	if before.Foreground == nil || after.Foreground == nil {
		return before.Foreground != after.Foreground
	}
	return before.Foreground.PID != after.Foreground.PID ||
		!slices.Equal(before.Foreground.Argv, after.Foreground.Argv)
}

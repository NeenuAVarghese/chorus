// This file assigns and removes Chorus labels on local Herdr terminals.
package hcdriver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/semaphore"
)

type (
	// AssignedTerminal identifies the running program that owns an opted-in
	// launcher identity. Chorus uses it to retire a watch when that program ends.
	AssignedTerminal struct {
		bindings *Bindings
		address  string
		swarm    string
		handle   string
		pid      int
		start    string
	}

	// claimDecision is what a claim found for the calling terminal before it
	// writes anything.
	claimDecision struct {
		// assigned is the launcher-assigned program the terminal runs, or nil.
		assigned *AssignedTerminal
		// labeled reports that the terminal owns the requested labels once
		// labels, if any, are written.
		labeled bool
		// labels are written to the terminal before the claim holds. Empty when
		// the terminal already holds every label the claim needs.
		labels map[string]string
	}

	// LabelClient reads Herdr's terminal records and atomically sets the given
	// labels. An empty label value removes that label.
	LabelClient interface {
		Terminal(ctx context.Context, address string) (Terminal, bool, error)
		Terminals(ctx context.Context, includeFinished bool) ([]Terminal, error)
		SetLabels(ctx context.Context, address string, labels map[string]string) error
	}

	// Bindings orders Chorus label changes and the checks that read those
	// labels. Herdr holds the only records of which terminal and process are
	// assigned to a participant.
	Bindings struct {
		// hc owns the terminal inventory and label writes.
		hc LabelClient
		// shell identifies the interactive shell to which a terminal returns.
		shell string
		// processAlive checks local process IDs reported by Herdr.
		processAlive func(int) bool
		// processIdentity identifies one lifetime of a local process for recovery.
		processIdentity func(int) string
		// changing orders label decisions and read-only label checks. A
		// decision that writes labels holds all of it, so writes cannot
		// interleave and no check sees one in progress. Each check holds one
		// unit, so checks for independent terminals do not wait for one another.
		changing *semaphore.Weighted
		// changeTimeout bounds a caller's wait for the guard and the Herdr calls.
		changeTimeout time.Duration
		// live is the current driver session's inventory, shared with dashboard readers.
		live terminalInventory
	}
)

const (
	swarmLabel  = "chorus.swarm"
	handleLabel = "chorus.handle"
	boundLabel  = "chorus.bound"
	// AssignedIdentityLabel makes the launcher's swarm and handle mandatory for
	// local claims from that terminal.
	AssignedIdentityLabel = "chorus.assigned-identity"
	// processIdentityLabel ties the bound PID to its original process.
	processIdentityLabel = "chorus.process-start"
	// borrowedSwarmSuffix follows the process ID when Chorus uses a swarm
	// label supplied by the launcher and must keep it after the agent leaves.
	borrowedSwarmSuffix = ":existing-swarm"
	// assignedIdentitySuffix marks a bound PID whose swarm and handle are
	// both owned by a launcher.
	assignedIdentitySuffix = ":assigned"
	// labelChangeTimeout bounds the whole decision while a Chorus caller waits.
	// A local get, list, and label exchange measured under 85 ms in total. One
	// second allows for scheduling delays and leaves time for the watch request.
	labelChangeTimeout = time.Second
	// labelDecisionWeight is the guard's whole capacity, which a label decision
	// holds alone. Checks hold one unit each, so their number is not limited.
	labelDecisionWeight = math.MaxInt64
)

// ErrHandleBound means another live terminal already owns this participant.
var (
	ErrHandleBound = errors.New("handle in use")
	// ErrAssignedIdentity tells a launcher-managed program to retry its assigned identity.
	ErrAssignedIdentity = errors.New("assigned terminal identity")
	// ErrSwarmChanged means the program running in the calling terminal
	// registered its handle in a different swarm than the one the request
	// was resolved to: the handle now belongs to another session.
	ErrSwarmChanged = errors.New("terminal registered in another swarm")
)

// NewBindings creates the label owner for one running Chorus daemon. The
// process checks refer to PIDs on the Herdr core's local machine. Identity
// returns an empty string when the system cannot verify a process lifetime.
func NewBindings(
	hc LabelClient, shell string, processAlive func(int) bool, processIdentity func(int) string,
) *Bindings {
	return &Bindings{
		hc:              hc,
		shell:           shellName(shell),
		processAlive:    processAlive,
		processIdentity: processIdentity,
		changing:        semaphore.NewWeighted(labelDecisionWeight),
		changeTimeout:   labelChangeTimeout,
	}
}

// Bind assigns a participant to a terminal with a live foreground program.
// An inherited terminal claim cannot replace a running owner. Launcher labels
// remain under the launcher's ownership. A different live terminal with the
// same participant causes an ErrHandleBound error.
func (b *Bindings) Bind(ctx context.Context, address, swarm, handle string) error {
	_, _, err := b.Claim(ctx, address, swarm, handle)
	return err
}

// Claim reports whether the calling address owns the requested labels. It
// also returns the exact process when the launcher assigned its identity.
// Join and who call it for a registration they have accepted: when the
// terminal's running program carries the same handle in another swarm, that
// earlier registration is over and the labels move to swarm.
func (b *Bindings) Claim(ctx context.Context, address, swarm, handle string) (*AssignedTerminal, bool, error) {
	return b.claim(ctx, address, swarm, handle, true)
}

// ClaimCall is Claim for any other call, which never moves a terminal to
// another swarm: when the terminal's running program carries the same handle
// in another swarm, it returns an ErrSwarmChanged error and changes nothing,
// so a session whose handle was given to another swarm is refused instead of
// being answered there.
func (b *Bindings) ClaimCall(ctx context.Context, address, swarm, handle string) (*AssignedTerminal, bool, error) {
	return b.claim(ctx, address, swarm, handle, false)
}

// claim implements Claim and ClaimCall; move says whether the terminal's
// labels may move to swarm (see decideUnassigned). After a join, a terminal
// already holds its labels on every call, so claim first decides beside
// other checks. Only a decision that writes labels takes the decision guard,
// and it decides again from fresh reads under that guard before writing.
func (b *Bindings) claim(
	ctx context.Context, address, swarm, handle string, move bool,
) (*AssignedTerminal, bool, error) {
	if strings.Contains(address, "/") {
		return nil, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, b.changeTimeout)
	defer cancel()
	release, err := b.beginCheck(ctx)
	if err != nil {
		return nil, false, err
	}
	decision, err := b.decideClaim(ctx, address, swarm, handle, move)
	release()
	if err != nil || len(decision.labels) == 0 {
		return decision.assigned, decision.labeled, err
	}
	release, err = b.beginChange(ctx)
	if err != nil {
		return nil, false, err
	}
	defer release()
	decision, err = b.decideClaim(ctx, address, swarm, handle, move)
	if err != nil || len(decision.labels) == 0 {
		return decision.assigned, decision.labeled, err
	}
	if err := b.hc.SetLabels(ctx, address, decision.labels); err != nil {
		return nil, false, err
	}
	return decision.assigned, decision.labeled, nil
}

// decideClaim reads the calling terminal and Herdr's running terminals and
// decides the claim without writing. The caller holds the label guard and
// bounds the Herdr exchange.
func (b *Bindings) decideClaim(
	ctx context.Context, address, swarm, handle string, move bool,
) (claimDecision, error) {
	term, found, err := b.hc.Terminal(ctx, address)
	if err != nil {
		return claimDecision{}, err
	}
	if found && term.Labels[AssignedIdentityLabel] == "true" {
		labels, err := b.decideAssigned(ctx, term, swarm, handle)
		if err != nil {
			return claimDecision{}, err
		}
		return claimDecision{
			assigned: &AssignedTerminal{
				bindings: b, address: address, swarm: swarm, handle: handle,
				pid: *term.PID, start: b.processIdentity(*term.PID),
			},
			labeled: true,
			labels:  labels,
		}, nil
	}
	terminals, err := b.hc.Terminals(ctx, false)
	if err != nil {
		return claimDecision{}, err
	}
	if err := b.checkAssignedPeer(terminals, address, swarm, handle); err != nil {
		return claimDecision{}, err
	}
	if !found {
		return claimDecision{}, nil
	}
	labeled, labels, err := b.decideUnassigned(term, terminals, swarm, handle, move)
	return claimDecision{labeled: labeled, labels: labels}, err
}

// decideUnassigned reports whether the ordinary terminal owns the requested
// labels and which labels must be written first. A subagent can join without
// taking its parent's binding. move says whether a running program's labels
// may move to swarm from another swarm.
func (b *Bindings) decideUnassigned(
	term Terminal, terminals []Terminal, swarm, handle string, move bool,
) (bool, map[string]string, error) {
	address := term.Address
	if labelsMatch(term, swarm, handle) && b.running(term) {
		// A matching request can establish the missing identity of a PID-only
		// binding. A child in the foreground cannot attest to its parent.
		if pid := boundPID(term); pid > 0 && boundProcessIdentity(term) == "" &&
			term.Foreground != nil && term.Foreground.PID == pid {
			if identity := b.processLabel(pid); identity != "" {
				return true, map[string]string{processIdentityLabel: identity}, nil
			}
		}
		return true, nil, nil
	}
	bound := term.Labels[boundLabel]
	if strings.HasSuffix(bound, assignedIdentitySuffix) {
		bound = ""
	}
	ownerAlive := bound != "" && b.running(term)
	if !ownerAlive && !b.canBind(term) {
		return false, nil, nil
	}
	_, peer := b.liveBinding(terminals, address, swarm, handle)
	if peer != "" {
		return false, nil, handleBoundError(swarm, handle, peer)
	}
	if !move {
		if err := b.swarmChanged(term, swarm, handle); err != nil {
			return false, nil, err
		}
	}
	if bound == "" && term.Labels[handleLabel] != "" {
		return false, nil, nil
	}
	previousSwarm := term.Labels[swarmLabel]
	keepSwarm := strings.HasSuffix(bound, borrowedSwarmSuffix) || bound == "" && previousSwarm != ""
	if keepSwarm && previousSwarm != swarm {
		return false, nil, nil
	}
	if ownerAlive {
		// A join registered the handle in a new swarm after it left or was
		// forgotten in the earlier one. Keep the original process ID as the
		// owner.
		if term.Labels[handleLabel] == handle {
			return true, map[string]string{swarmLabel: swarm}, nil
		}
		return false, nil, nil
	}
	labels := map[string]string{
		handleLabel:          handle,
		boundLabel:           strconv.Itoa(term.Foreground.PID),
		processIdentityLabel: b.processLabel(term.Foreground.PID),
	}
	if keepSwarm {
		labels[boundLabel] += borrowedSwarmSuffix
	} else {
		labels[swarmLabel] = swarm
	}
	return true, labels, nil
}

// Ended checks whether the claimed terminal still runs the same assigned
// program. A failed Herdr read cannot establish that the program ended.
func (t *AssignedTerminal) Ended(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, t.bindings.changeTimeout)
	defer cancel()
	term, found, err := t.bindings.hc.Terminal(ctx, t.address)
	if err != nil || !found {
		return !found && err == nil, err
	}
	if term.State != "live" || term.PID == nil || *term.PID != t.pid ||
		term.Labels[AssignedIdentityLabel] != "true" || !labelsMatch(term, t.swarm, t.handle) {
		return true, nil
	}
	start := t.bindings.processIdentity(t.pid)
	return t.start != "" && start != "" && t.start != start, nil
}

// Changes wakes a waiter when Herdr observes a terminal change in this swarm.
// The caller checks Ended before treating a notification as termination.
func (t *AssignedTerminal) Changes() (<-chan struct{}, func()) {
	return t.bindings.WatchObservation(t.swarm)
}

// checkAssignedClaim verifies the launcher identity and preserves the first
// running terminal that claimed it.
func (b *Bindings) checkAssignedClaim(ctx context.Context, term Terminal, swarm, handle string) error {
	assignedSwarm, assignedHandle := term.Labels[swarmLabel], term.Labels[handleLabel]
	if assignedSwarm == "" || assignedHandle == "" {
		return fmt.Errorf("%w: the terminal launcher must supply both a swarm and a handle", ErrAssignedIdentity)
	}
	if !labelsMatch(term, swarm, handle) {
		return fmt.Errorf("%w: the main agent must use @%s in swarm %q; subagents should report through it",
			ErrAssignedIdentity, assignedHandle, assignedSwarm)
	}
	if !b.assignedRunning(term) {
		return fmt.Errorf("%w: wait for the terminal to start, then retry @%s in swarm %q", ErrAssignedIdentity, assignedHandle, assignedSwarm)
	}
	assigned := strings.HasSuffix(term.Labels[boundLabel], assignedIdentitySuffix)
	if assigned && boundPID(term) == *term.PID && b.running(term) {
		return nil
	}
	terminals, err := b.hc.Terminals(ctx, false)
	if err != nil {
		return err
	}
	for _, peer := range terminals {
		if peer.Address != term.Address && labelsMatch(peer, swarm, handle) &&
			peer.Labels[AssignedIdentityLabel] == "true" &&
			strings.HasSuffix(peer.Labels[boundLabel], assignedIdentitySuffix) && b.running(peer) {
			return fmt.Errorf("%w: @%s in swarm %q already has a running terminal; retry @%s after it ends",
				ErrAssignedIdentity, assignedHandle, assignedSwarm, assignedHandle)
		}
	}
	return nil
}

// checkAssignedPeer refuses a claim for a role currently held by a different
// live terminal. The caller's address can have disappeared or been inherited.
func (b *Bindings) checkAssignedPeer(
	terminals []Terminal, address, swarm, handle string,
) error {
	for _, term := range terminals {
		if term.Address != address && term.Labels[AssignedIdentityLabel] == "true" &&
			labelsMatch(term, swarm, handle) && b.assignedRunning(term) {
			return fmt.Errorf(
				"%w: @%s in swarm %q belongs to terminal %s",
				ErrAssignedIdentity, handle, swarm, term.Address,
			)
		}
	}
	return nil
}

// assignedRunning checks the launcher's program before Chorus can bind it.
func (b *Bindings) assignedRunning(term Terminal) bool {
	return term.PID != nil && roleRunning(term, b.shell) && b.processAlive(*term.PID)
}

// decideAssigned returns the labels that give the first live claimant the
// same process proof used for ordinary terminal bindings while leaving the
// launcher labels intact. It returns no labels when the claimant holds them.
func (b *Bindings) decideAssigned(
	ctx context.Context, term Terminal, swarm, handle string,
) (map[string]string, error) {
	if err := b.checkAssignedClaim(ctx, term, swarm, handle); err != nil {
		return nil, err
	}
	pid := *term.PID
	bound := strconv.Itoa(pid) + assignedIdentitySuffix
	if term.Labels[boundLabel] == bound && b.running(term) {
		return nil, nil
	}
	return map[string]string{boundLabel: bound, processIdentityLabel: b.processLabel(pid)}, nil
}

// CheckLeave allows a live terminal to leave for its own participant, even
// when a launcher label caused two terminals to share the registration. An
// unmatched caller is refused if a live peer owns the handle, and so is a
// terminal whose running program registered the handle in another swarm
// (see swarmChanged). Labels stay intact.
func (b *Bindings) CheckLeave(ctx context.Context, address, swarm, handle string) error {
	ctx, cancel := context.WithTimeout(ctx, b.changeTimeout)
	defer cancel()
	release, err := b.beginCheck(ctx)
	if err != nil {
		return err
	}
	defer release()
	term, found, err := b.hc.Terminal(ctx, address)
	if err != nil {
		return err
	}
	if found && term.Labels[AssignedIdentityLabel] == "true" {
		return b.checkAssignedClaim(ctx, term, swarm, handle)
	}
	terminals, err := b.hc.Terminals(ctx, false)
	if err != nil {
		return err
	}
	if err := b.checkAssignedPeer(terminals, address, swarm, handle); err != nil {
		return err
	}
	if !found {
		return nil
	}
	callerMatches, peer := b.liveBinding(terminals, address, swarm, handle)
	if !callerMatches && peer != "" {
		return handleBoundError(swarm, handle, peer)
	}
	return b.swarmChanged(term, swarm, handle)
}

// swarmChanged returns an ErrSwarmChanged error when the program Chorus bound
// to term still runs and carries handle in a swarm other than swarm: the
// handle has since been registered elsewhere by another session, so a call
// from this terminal must not act there. A terminal whose launcher owns its
// identity, or one without Chorus labels for handle, is not judged here.
func (b *Bindings) swarmChanged(term Terminal, swarm, handle string) error {
	bound := term.Labels[boundLabel]
	previous := term.Labels[swarmLabel]
	if bound == "" || strings.HasSuffix(bound, assignedIdentitySuffix) || term.Labels[handleLabel] != handle ||
		previous == "" || previous == swarm || !b.running(term) {
		return nil
	}
	return fmt.Errorf(
		"%w: @%s in this terminal registered in swarm %q, but @%s now belongs to swarm %q; "+
			"call join with a distinct handle",
		ErrSwarmChanged, handle, previous, handle, swarm,
	)
}

// Release removes labels Chorus owns for the departed participant, including
// when its final leave came from a different client.
func (b *Bindings) Release(ctx context.Context, swarm, handle string) error {
	ctx, cancel := context.WithTimeout(ctx, b.changeTimeout)
	defer cancel()
	release, err := b.beginChange(ctx)
	if err != nil {
		return err
	}
	defer release()
	terminals, err := b.hc.Terminals(ctx, true)
	if err != nil {
		return err
	}
	for _, term := range terminals {
		if term.Labels[boundLabel] == "" || !labelsMatch(term, swarm, handle) || strings.Contains(term.Address, "/") {
			continue
		}
		if err := b.clear(ctx, term); err != nil {
			return err
		}
	}
	return nil
}

// handleBoundError tells the caller which peer currently holds the handle.
func handleBoundError(swarm, handle, peer string) error {
	return fmt.Errorf(
		"%w: @%s is already bound to terminal %s in swarm %q; choose a distinct handle (do not call leave on @%s)",
		ErrHandleBound, handle, peer, swarm, handle,
	)
}

// liveBinding checks the caller and finds a matching peer in one Herdr snapshot.
// The caller holds the label guard and bounds the Herdr exchange.
func (b *Bindings) liveBinding(
	terminals []Terminal, address, swarm, handle string,
) (callerMatches bool, peer string) {
	for _, term := range terminals {
		if !labelsMatch(term, swarm, handle) || !b.running(term) {
			continue
		}
		if term.Address == address {
			callerMatches = true
		} else if peer == "" {
			peer = term.Address
		}
		if callerMatches && peer != "" {
			break
		}
	}
	return callerMatches, peer
}

// prune removes labels for a program that ended, under the label guard. An
// observation may predate a fresh bind, so it checks Herdr before writing.
func (b *Bindings) prune(ctx context.Context, observed Terminal) error {
	if !b.canPrune(observed) {
		return nil
	}
	release, err := b.beginChange(ctx)
	if err != nil {
		return err
	}
	defer release()
	term, found, err := b.hc.Terminal(ctx, observed.Address)
	if err != nil || !found {
		return err
	}
	if term.Labels[boundLabel] == observed.Labels[boundLabel] &&
		labelsMatch(term, observed.Labels[swarmLabel], observed.Labels[handleLabel]) && b.canPrune(term) {
		return b.clear(ctx, term)
	}
	return nil
}

// running checks both the terminal and the process that Chorus bound. An
// editor or another child can take the foreground while that process lives.
func (b *Bindings) running(term Terminal) bool {
	if strings.Contains(term.Address, "/") || term.PID == nil || !roleRunning(term, b.shell) {
		return false
	}
	bound := term.Labels[boundLabel]
	if bound == "" {
		return true
	}
	pid := boundPID(term)
	if pid <= 0 {
		return false
	}
	if identity := boundProcessIdentity(term); identity != "" {
		if current := b.processIdentity(pid); current != "" {
			return current == identity
		}
	}
	// An unavailable identity cannot prove recovery or invalidate a live PID.
	return b.processAlive(pid)
}

// canPrune identifies Chorus-owned labels eligible for the existing cleanup
// when a program ends. A mismatched identity gives no presence to the old
// process, but the next claim can replace its label while the new PID is live.
func (b *Bindings) canPrune(term Terminal) bool {
	if term.Labels[boundLabel] == "" || strings.Contains(term.Address, "/") {
		return false
	}
	pid := boundPID(term)
	return term.PID == nil || !roleRunning(term, b.shell) || pid <= 0 || !b.processAlive(pid)
}

// canBind refuses an idle terminal and a manually invoked Chorus watcher.
func (b *Bindings) canBind(term Terminal) bool {
	return !strings.Contains(term.Address, "/") && term.PID != nil && roleRunning(term, b.shell) &&
		term.Foreground != nil && term.Foreground.PID > 0 && len(term.Foreground.Argv) > 0 &&
		shellName(term.Foreground.Argv[0]) != "chorus" && b.processAlive(term.Foreground.PID)
}

// beginChange serializes read-and-write decisions. A decision waits for the
// decisions and checks that started or queued before it, and later arrivals
// wait for it. A caller whose context ends while waiting holds nothing.
func (b *Bindings) beginChange(ctx context.Context) (func(), error) {
	if err := b.changing.Acquire(ctx, labelDecisionWeight); err != nil {
		return nil, err
	}
	return func() { b.changing.Release(labelDecisionWeight) }, nil
}

// beginCheck admits a check that reads Herdr and writes nothing. Checks run
// together, but each waits for a label decision that started or queued
// before it. A caller whose context ends while waiting holds nothing.
func (b *Bindings) beginCheck(ctx context.Context) (func(), error) {
	if err := b.changing.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	return func() { b.changing.Release(1) }, nil
}

// clear removes only the labels managed by this service.
func (b *Bindings) clear(ctx context.Context, term Terminal) error {
	labels := map[string]string{
		boundLabel:           "",
		processIdentityLabel: "",
	}
	bound := term.Labels[boundLabel]
	if !strings.HasSuffix(bound, assignedIdentitySuffix) {
		labels[handleLabel] = ""
		if !strings.HasSuffix(bound, borrowedSwarmSuffix) {
			labels[swarmLabel] = ""
		}
	}
	return b.hc.SetLabels(ctx, term.Address, labels)
}

// boundPID returns a positive PID for a Chorus-owned label and zero otherwise.
func boundPID(term Terminal) int {
	value, _ := strings.CutSuffix(term.Labels[boundLabel], borrowedSwarmSuffix)
	value, _ = strings.CutSuffix(value, assignedIdentitySuffix)
	pid, err := strconv.Atoi(value)
	if err != nil || pid < 1 {
		return 0
	}
	return pid
}

// processLabel identifies which bound PID the starting process belongs to.
// Older servers may change the PID and leave this label alone on rollback.
func (b *Bindings) processLabel(pid int) string {
	identity := b.processIdentity(pid)
	if identity == "" {
		return ""
	}
	return strconv.Itoa(pid) + ":" + identity
}

// boundProcessIdentity reads only evidence that belongs to the bound PID.
func boundProcessIdentity(term Terminal) string {
	pid, identity, ok := strings.Cut(term.Labels[processIdentityLabel], ":")
	if !ok || pid != strconv.Itoa(boundPID(term)) || pid == "0" {
		return ""
	}
	return identity
}

// labelsMatch checks that a terminal's claims refer to this participant.
func labelsMatch(term Terminal, swarm, handle string) bool {
	return term.Labels[swarmLabel] == swarm && term.Labels[handleLabel] == handle
}

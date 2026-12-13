// Package hcdriver preserves the presence of terminal-backed Chorus agents
// and wakes them for unread messages at safe turn boundaries.
package hcdriver

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

type (
	// HCClient observes terminal events and submits wake prompts. Subscribe
	// begins with a snapshot and emits updates until the context or connection
	// ends. A driver with Bindings may pass an empty status to Send after
	// verifying a completed turn. The terminal still protects drafts and dialogs.
	// Clients can also report the paste turn through SendWithTurn for recovery.
	HCClient interface {
		Subscribe(ctx context.Context, emit func(Update)) error
		Send(ctx context.Context, address, status, message string) error
	}

	// Chorus supplies registered presence and wake information without opening
	// message history or consuming an agent's unread messages.
	Chorus interface {
		TouchAgent(ctx context.Context, swarm, handle string) error
		// AgentWakePositions returns one position per current conversation.
		AgentWakePositions(ctx context.Context, swarm, handle string) (map[string]WakePosition, error)
		WatchSwarm(ctx context.Context, swarm string, changed func()) error
	}

	// WakePosition reports the agent's saved read position and latest committed
	// unread message that addresses it in one conversation.
	WakePosition struct {
		// Read is the last sequence the agent has read through.
		Read int
		// Addressed is zero when there is no committed unread addressed message.
		Addressed int
	}

	// managedChorus adds recovery for a bus that accepts the driver's process
	// checks. Existing implementations still support ordinary refreshes.
	managedChorus interface {
		TouchManagedAgent(ctx context.Context, swarm, handle string, check TerminalPresenceCheck) error
	}

	// Terminal holds the hc terminal facts that affect presence and wake-ups.
	Terminal struct {
		// Address is the stable name hc accepts for a send.
		Address string `json:"address"`
		// State says whether this terminal is live or finished.
		State string `json:"state"`
		// PID is absent while a kept terminal has no running program.
		PID *int `json:"pid"`
		// Labels connect the terminal to a named Chorus participant.
		Labels map[string]string `json:"labels"`
		// Foreground identifies the process currently using the terminal.
		Foreground *Foreground `json:"foreground"`
		// Status is absent until the program reports its state.
		Status *Status `json:"status"`
		// Turn increases when the program completes a working turn.
		Turn uint64 `json:"turn"`
	}

	// Foreground describes the current foreground program's arguments.
	Foreground struct {
		// PID identifies the program currently using the terminal.
		PID  int      `json:"pid"`
		Argv []string `json:"argv"`
	}

	// Status is the terminal program's reported OSC 7501 state.
	Status struct {
		State string `json:"state"`
	}

	// Update replaces the terminal snapshot or changes one terminal in it.
	// A terminal with just its address removes that terminal from consideration.
	Update struct {
		// Snapshot replaces the terminal set after startup or missed events.
		Snapshot bool
		// Terminals supplies the complete facts for the affected addresses.
		Terminals []Terminal
	}

	// driver runs one subscription at a time and remembers completed wake-ups
	// across reconnects for terminals still present in the new snapshot.
	driver struct {
		hc  HCClient
		bus Chorus
		// managed provides recovery when the supplied bus implements it.
		managed managedChorus
		// bindings removes labels that the daemon assigned to exited programs.
		bindings *Bindings
		// shell is the login executable used in the idle foreground check.
		shell string
		// wakes survives reconnection so lost replies cannot cause duplicates.
		wakes map[string]delivery
		// pending holds the delay for new unread messages on each terminal.
		pending map[string]pendingWake
		// wakeDelay gives an independently resumed watcher time to read.
		wakeDelay time.Duration
		// now returns the current time for pending tracking; nil uses time.Now.
		now func() time.Time
	}

	// delivery records the last submit attempt that may have typed.
	delivery struct {
		// owner disambiguates reused terminal addresses across snapshots.
		owner terminalOwner
		// turn is the reported turn at paste, or at request if no paste is confirmed.
		turn uint64
		// covered records addressed messages and read positions at submission.
		covered map[string]WakePosition
		// recoverySpent rules out a repeat after retry or an unconfirmed paste.
		recoverySpent bool
		// unsupported records a definitely refused done guard on older hc.
		unsupported bool
	}

	// pendingWake holds unread targets for the process that can receive them.
	pendingWake struct {
		owner   terminalOwner
		targets map[string]pendingTarget
	}

	// pendingTarget remembers the first new addressed message observed while
	// it stays unread. Further messages don't postpone that message's wake.
	pendingTarget struct {
		sequence int
		due      time.Time
	}

	// terminalOwner identifies the process labeled for a Chorus participant.
	terminalOwner struct {
		pid           int
		swarm, handle string
	}

	// wakeAttempt owns one request, including the previous delivery state
	// restored if hc definitely refused the request.
	wakeAttempt struct {
		// terminal is the process and status observed before the request.
		terminal Terminal
		// prior can be restored only after a confirmed refusal.
		prior *delivery
		// current records an attempt that might reach the terminal.
		current delivery
		// cancel stops the hc command when the terminal or session ends.
		cancel context.CancelFunc
		// retired means the terminal disappeared or changed its participant.
		retired bool
	}

	// wakeResult hands a completed request back to the session loop.
	wakeResult struct {
		attempt *wakeAttempt
		turn    *uint64
		err     error
	}
)

const (
	// presenceInterval is the default period between presence refreshes.
	presenceInterval = time.Minute
	// retryInterval backs off after a lost subscription.
	retryInterval = time.Second
	// activityTimeout bounds a single Chorus state operation.
	activityTimeout = 12 * time.Second
	// sendTimeout covers hc's default 60s draft wait, 3s quiet period, and
	// 5s wait for the program to report its next state after submission.
	sendTimeout = 75 * time.Second
	// terminalWakeDelay is the time a watcher has to wake the client and let
	// it read a message before the terminal driver attempts to type a wake.
	terminalWakeDelay = 30 * time.Second
)

var (
	// ErrStatusChanged means the terminal could not be safely woken. No input
	// went into the terminal, so the driver can observe the next status event.
	ErrStatusChanged = errors.New("terminal status changed before wake")
	// ErrGuardUnsupported means the installed hc cannot guard this status.
	ErrGuardUnsupported = errors.New("terminal status guard is unsupported")
	// ErrWakeNotSubmitted means the adapter could not forward the command.
	ErrWakeNotSubmitted = errors.New("terminal wake was not submitted")

	// Chorus and terminal labels use the same spelling for each identifier.
	swarmName  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	handleName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)

	// idleShells matches the launcher skill's idle-shell predicate.
	idleShells = []string{"sh", "bash", "zsh", "fish", "dash", "ksh", "csh", "tcsh", "nu", "pwsh", "xonsh", "elvish"}
)

// Run reconnects to hc after a lost connection and continues observing until
// the owning Chorus server cancels ctx. The caller waits for Run to return
// before closing bus.
func Run(ctx context.Context, hc HCClient, bus Chorus, bindings *Bindings, onlineWindow time.Duration) {
	d := &driver{
		hc: hc, bus: bus, bindings: bindings,
		wakes: make(map[string]delivery), wakeDelay: terminalWakeDelay,
	}
	d.managed, _ = bus.(managedChorus)
	ticker := time.NewTicker(min(presenceInterval, max(time.Second, onlineWindow/2)))
	defer ticker.Stop()
	for ctx.Err() == nil {
		err := d.runSession(ctx, ticker.C)
		recordFailure(ctx, "subscribe", err)
		if !waitRetry(ctx) {
			return
		}
	}
}

// runSession owns the current hc connection, its tracked terminals, and one
// notification subscription for each swarm represented by those terminals.
func (d *driver) runSession(ctx context.Context, presence <-chan time.Time) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	inFlight := make(map[string]*wakeAttempt)
	results := make(chan wakeResult)
	defer func() {
		cancel()
		// Collect the outcomes before reconnecting. A confirmed refusal must
		// restore the previous state even when the subscription has ended.
		for range len(inFlight) {
			d.finishWake(<-results)
		}
		workers.Wait()
	}()
	changes := make(chan Update)
	ended := make(chan error, 1)
	workers.Go(func() { d.subscribe(ctx, changes, ended) })

	inventory := &terminalInventory{}
	if d.bindings != nil {
		inventory = &d.bindings.live
	}
	inventory.replace(make(map[string]Terminal))
	defer inventory.replace(nil)
	swarms := make(map[string]context.CancelFunc)
	changed := make(chan struct{}, 1)
	retry := time.NewTimer(retryInterval)
	retry.Stop()
	defer retry.Stop()
	var retrySignal <-chan time.Time
	wake := time.NewTimer(time.Hour)
	wake.Stop()
	defer wake.Stop()
	var wakeSignal <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-ended:
			return err
		case update := <-changes:
			d.applyUpdate(ctx, inventory, update)
			d.watchSwarms(ctx, &workers, inventory.terminals, swarms, changed)
			for address, attempt := range inFlight {
				if current, ok := inventory.terminals[address]; !ok || terminalIdentity(current) != attempt.current.owner {
					attempt.retired = true
					attempt.cancel()
				}
			}
		case result := <-results:
			attempt := result.attempt
			delete(inFlight, attempt.terminal.Address)
			d.finishWake(result)
			if !attempt.retired && errors.Is(result.err, ErrWakeNotSubmitted) {
				if retrySignal == nil {
					retry.Reset(retryInterval)
					retrySignal = retry.C
				}
				continue
			}
			if !attempt.retired && errors.Is(result.err, ErrStatusChanged) {
				current := inventory.terminals[attempt.terminal.Address]
				if current.Turn == attempt.terminal.Turn && current.wakeGuard() == attempt.terminal.wakeGuard() {
					continue
				}
			}
		case <-retrySignal:
			retrySignal = nil
		case <-wakeSignal:
			wakeSignal = nil
		case <-presence:
			check := d.managedTerminalCheck()
			for address, term := range inventory.terminals {
				if !d.tracked(term) {
					inventory.remove(address)
					d.prune(ctx, term)
					d.forgetWake(address)
					if attempt := inFlight[address]; attempt != nil {
						attempt.retired = true
						attempt.cancel()
					}
					continue
				}
				d.touch(ctx, term, check)
			}
			d.watchSwarms(ctx, &workers, inventory.terminals, swarms, changed)
		case <-changed:
		}
		var earliestWake time.Time
		for address, term := range inventory.terminals {
			if _, pending := inFlight[address]; pending {
				continue
			}
			attempt, due := d.planWake(ctx, term)
			if !due.IsZero() && (earliestWake.IsZero() || due.Before(earliestWake)) {
				earliestWake = due
			}
			if attempt == nil {
				continue
			}
			sendCtx, stop := context.WithTimeout(ctx, sendTimeout)
			attempt.cancel = stop
			inFlight[address] = attempt
			// Once the worker starts, a lost reply can leave input queued or
			// submitted. Mark the attempt until hc proves otherwise.
			d.wakes[address] = attempt.current
			workers.Go(func() { d.sendWake(sendCtx, attempt, results) })
		}
		if earliestWake.IsZero() {
			wake.Stop()
			wakeSignal = nil
		} else {
			wake.Reset(earliestWake.Sub(d.wakeNow()))
			wakeSignal = wake.C
		}
	}
}

// subscribe stops delivering updates if its session has already ended.
func (d *driver) subscribe(ctx context.Context, dst chan<- Update, ended chan<- error) {
	ended <- d.hc.Subscribe(ctx, func(update Update) {
		select {
		case dst <- update:
		case <-ctx.Done():
		}
	})
}

// applyUpdate retains only local labeled terminal sessions with a running
// program. New registrations get a presence check immediately.
func (d *driver) applyUpdate(ctx context.Context, inventory *terminalInventory, update Update) {
	target := inventory
	if update.Snapshot {
		target = &terminalInventory{terminals: make(map[string]Terminal)}
	}
	check := d.managedTerminalCheck()
	for _, term := range update.Terminals {
		if !d.tracked(term) {
			target.remove(term.Address)
			d.prune(ctx, term)
			d.forgetWake(term.Address)
			continue
		}
		old, existed := target.put(term)
		owner := terminalIdentity(term)
		if last, seen := d.wakes[term.Address]; seen && last.owner != owner {
			d.forgetWake(term.Address)
		}
		if !existed || terminalIdentity(old) != owner {
			d.touch(ctx, term, check)
		}
	}
	if update.Snapshot {
		inventory.replace(target.terminals)
		for address := range d.wakes {
			if _, ok := inventory.terminals[address]; !ok {
				d.forgetWake(address)
			}
		}
		for address := range d.pending {
			if _, ok := inventory.terminals[address]; !ok {
				delete(d.pending, address)
			}
		}
	}
}

// watchSwarms subscribes once per represented swarm and cancels subscriptions
// when their last terminal disappears.
func (d *driver) watchSwarms(
	ctx context.Context, workers *sync.WaitGroup,
	terminals map[string]Terminal, swarms map[string]context.CancelFunc,
	changed chan<- struct{},
) {
	wanted := make(map[string]bool)
	for _, term := range terminals {
		swarm := term.Labels["chorus.swarm"]
		wanted[swarm] = true
		if _, ok := swarms[swarm]; !ok {
			watchCtx, cancel := context.WithCancel(ctx)
			swarms[swarm] = cancel
			workers.Go(func() { d.watchSwarm(watchCtx, swarm, changed) })
		}
	}
	for swarm, cancel := range swarms {
		if !wanted[swarm] {
			cancel()
			delete(swarms, swarm)
		}
	}
}

// watchSwarm coalesces notifications while the driver reads current state.
func (d *driver) watchSwarm(ctx context.Context, swarm string, changed chan<- struct{}) {
	for ctx.Err() == nil {
		err := d.bus.WatchSwarm(ctx, swarm, func() {
			select {
			case changed <- struct{}{}:
			default:
			}
		})
		recordFailure(ctx, "watch_swarm", err)
		if !waitRetry(ctx) {
			return
		}
	}
}

// touch refreshes an existing profile. A launcher label or a PID alone
// supports ordinary heartbeats, but cannot ask Chorus to verify recovery.
func (d *driver) touch(ctx context.Context, term Terminal, check TerminalPresenceCheck) {
	ctx, cancel := context.WithTimeout(ctx, activityTimeout)
	defer cancel()
	swarm, handle := term.Labels[swarmLabel], term.Labels[handleLabel]
	var err error
	if d.managed != nil && check != nil && boundProcessIdentity(term) != "" {
		err = d.managed.TouchManagedAgent(ctx, swarm, handle, check)
	} else {
		err = d.bus.TouchAgent(ctx, swarm, handle)
	}
	recordFailure(ctx, "touch_agent", err)
}

// managedTerminalCheck starts an observation shared by a whole driver pass.
func (d *driver) managedTerminalCheck() TerminalPresenceCheck {
	if d.bindings == nil {
		return nil
	}
	return d.bindings.ManagedTerminalCheck()
}

// forgetWake drops the wake and pending records for one terminal address.
func (d *driver) forgetWake(address string) {
	delete(d.wakes, address)
	delete(d.pending, address)
}

// wakeNow returns the driver's current time.
func (d *driver) wakeNow() time.Time {
	if d.now != nil {
		return d.now()
	}
	return time.Now()
}

// planWake tracks how long newly addressed messages remain unread. It returns
// either a wake attempt or the next deadline for this terminal. A working
// terminal keeps its unread state but waits for an eligible status.
func (d *driver) planWake(ctx context.Context, term Terminal) (*wakeAttempt, time.Time) {
	previous, seen := d.wakes[term.Address]
	ctx, cancel := context.WithTimeout(ctx, activityTimeout)
	defer cancel()
	swarm, handle := term.Labels["chorus.swarm"], term.Labels["chorus.handle"]
	positions, err := d.bus.AgentWakePositions(ctx, swarm, handle)
	if err != nil {
		recordFailure(ctx, "wake_positions", err)
		return nil, time.Time{}
	}
	owner := terminalIdentity(term)
	pending := d.pending[term.Address]
	if pending.owner != owner {
		pending = pendingWake{owner: owner}
	}
	for target := range pending.targets {
		position := positions[target]
		if position.Addressed == 0 || position.Addressed == previous.covered[target].Addressed {
			delete(pending.targets, target)
		}
	}
	now := d.wakeNow()
	var due time.Time
	for target, position := range positions {
		if position.Addressed == 0 || position.Addressed == previous.covered[target].Addressed {
			continue
		}
		waiting, tracked := pending.targets[target]
		if !tracked || position.Read >= waiting.sequence || position.Addressed < waiting.sequence {
			waiting = pendingTarget{sequence: position.Addressed, due: now.Add(d.wakeDelay)}
			if pending.targets == nil {
				pending.targets = make(map[string]pendingTarget)
			}
			pending.targets[target] = waiting
		}
		if due.IsZero() || waiting.due.Before(due) {
			due = waiting.due
		}
	}
	if due.IsZero() {
		delete(d.pending, term.Address)
	} else {
		if d.pending == nil {
			d.pending = make(map[string]pendingWake)
		}
		d.pending[term.Address] = pending
	}
	guard := term.wakeGuard()
	if guard != "" && guard != "idle" && guard != "done" {
		return nil, time.Time{}
	}
	// A definitely refused done guard leaves that same turn eligible for an
	// idle send. Otherwise a reported turn must be newer than the last wake.
	retryIdle := previous.unsupported && guard == "idle" && term.Turn == previous.turn
	if guard != "" && seen && term.Turn <= previous.turn && !retryIdle {
		return nil, time.Time{}
	}
	// Without a reported turn boundary, only a read can confirm the agent
	// acted on a previous wake. New mail alone could stack another queued line.
	awaitingRead := previous.awaitingRead(positions)
	if guard == "" && awaitingRead {
		return nil, time.Time{}
	}
	repeat := due.IsZero()
	if repeat && (!awaitingRead || previous.recoverySpent) {
		return nil, time.Time{}
	}
	if !repeat && now.Before(due) {
		return nil, due
	}
	covered := make(map[string]WakePosition)
	for target, position := range positions {
		if position.Addressed > 0 {
			covered[target] = position
		}
	}
	if len(covered) == 0 {
		return nil, time.Time{}
	}
	attempt := &wakeAttempt{
		terminal: term,
		current: delivery{
			owner:         owner,
			turn:          term.Turn,
			covered:       covered,
			recoverySpent: repeat || awaitingRead && previous.recoverySpent,
		},
	}
	if seen {
		attempt.prior = &previous
	}
	return attempt, time.Time{}
}

// awaitingRead reports whether any of the conversations covered by the
// previous prompt remain subscribed and none of their read positions moved.
func (w delivery) awaitingRead(positions map[string]WakePosition) bool {
	awaiting := false
	for target, previous := range w.covered {
		current, subscribed := positions[target]
		if !subscribed {
			continue
		}
		if current.Read > previous.Read {
			return false
		}
		awaiting = true
	}
	return awaiting
}

// sendWake can wait for a draft to clear without stopping sibling wakes or
// presence refreshes. The session owns cancellation and consumes the result.
func (d *driver) sendWake(ctx context.Context, attempt *wakeAttempt, results chan<- wakeResult) {
	defer attempt.cancel()
	term := attempt.terminal
	swarm, handle := term.Labels["chorus.swarm"], term.Labels["chorus.handle"]
	message := fmt.Sprintf("[Chorus] Unread message(s) waiting in swarm %s for @%s. Call the Chorus read tool with agent %q and respond in Chorus.", swarm, handle, handle)
	ctx, span := otel.Tracer("goa.design/chorus/hcdriver").Start(ctx, "chorus.hc.send_wake")
	span.SetAttributes(attribute.String("chorus.swarm", swarm), attribute.String("chorus.agent", handle))
	guard := term.wakeGuard()
	turn, err := d.submitWake(ctx, term.Address, guard, message)
	if guard == "done" && errors.Is(err, ErrGuardUnsupported) && d.bindings != nil {
		// Older Herdr releases cannot enforce done at the point of paste.
		// Re-read the terminal before submitting with its draft and dialog checks.
		current, found, readErr := d.bindings.hc.Terminal(ctx, term.Address)
		switch {
		case readErr != nil:
			err = fmt.Errorf("%w: re-read completed terminal: %w", ErrWakeNotSubmitted, readErr)
		case found && current.Status != nil && current.Status.State == "done" &&
			current.Turn == term.Turn && d.tracked(current) &&
			terminalIdentity(current) == attempt.current.owner && boundPID(current) == boundPID(term) &&
			boundProcessIdentity(current) == boundProcessIdentity(term):
			span.SetAttributes(attribute.Bool("chorus.hc.unguarded_done_wake", true))
			turn, err = d.submitWake(ctx, term.Address, "", message)
		}
	}
	if err != nil && !errors.Is(err, ErrStatusChanged) && !errors.Is(err, ErrGuardUnsupported) &&
		!errors.Is(err, context.Canceled) {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
	results <- wakeResult{attempt: attempt, turn: turn, err: err}
}

// submitWake uses the paste turn when the client can return it. An older
// adapter can still send a wake, but cannot verify when that wake went in.
func (d *driver) submitWake(ctx context.Context, address, guard, message string) (*uint64, error) {
	if sender, ok := d.hc.(interface {
		SendWithTurn(context.Context, string, string, string) (uint64, error)
	}); ok {
		turn, err := sender.SendWithTurn(ctx, address, guard, message)
		return &turn, err
	}
	return nil, d.hc.Send(ctx, address, guard, message)
}

// finishWake keeps a submitted or indeterminate delivery. Confirmed refusal
// restores the previous delivery so a later status event can retry safely.
func (d *driver) finishWake(result wakeResult) {
	attempt, err := result.attempt, result.err
	if attempt.retired {
		return
	}
	address := attempt.terminal.Address
	switch {
	case err == nil && result.turn != nil:
		delivered := attempt.current
		delivered.turn = max(delivered.turn, *result.turn)
		d.wakes[address] = delivered
	case errors.Is(err, ErrGuardUnsupported):
		refusal := delivery{owner: attempt.current.owner, turn: attempt.current.turn, unsupported: true}
		if attempt.prior != nil {
			refusal.covered = attempt.prior.covered
			refusal.recoverySpent = attempt.prior.recoverySpent
		}
		d.wakes[address] = refusal
	case errors.Is(err, ErrStatusChanged) || errors.Is(err, ErrWakeNotSubmitted):
		if attempt.prior == nil {
			delete(d.wakes, address)
			return
		}
		d.wakes[address] = *attempt.prior
	default:
		// A lost reply can hide a paste on a later turn than the one observed
		// at request time. Only confirmed turn information qualifies for retry.
		unconfirmed := attempt.current
		unconfirmed.recoverySpent = true
		d.wakes[address] = unconfirmed
	}
}

// terminalIdentity derives the owner from a tracked terminal with a live PID.
func terminalIdentity(term Terminal) terminalOwner {
	return terminalOwner{pid: *term.PID, swarm: term.Labels["chorus.swarm"], handle: term.Labels["chorus.handle"]}
}

// wakeGuard returns the state Herdr checks before it pastes. A program
// that provides no state still uses Herdr's draft and dialog checks.
func (t Terminal) wakeGuard() string {
	if t.Status == nil {
		return ""
	}
	return t.Status.State
}

// tracked accepts only local terminals whose labels name Chorus participants.
func (d *driver) tracked(term Terminal) bool {
	if !swarmName.MatchString(term.Labels[swarmLabel]) || !handleName.MatchString(term.Labels[handleLabel]) {
		return false
	}
	if d.bindings != nil {
		return d.bindings.running(term)
	}
	return !strings.Contains(term.Address, "/") && term.PID != nil && roleRunning(term, d.shell)
}

// prune checks managed labels that no longer point to a running program.
func (d *driver) prune(ctx context.Context, term Terminal) {
	if d.bindings == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, activityTimeout)
	defer cancel()
	recordFailure(ctx, "release_binding", d.bindings.prune(ctx, term))
}

// roleRunning treats a live terminal with unreported foreground as running.
// A reported interactive login shell is idle unless it is executing a command.
func roleRunning(term Terminal, shell string) bool {
	if term.State != "live" {
		return false
	}
	if term.Foreground == nil || len(term.Foreground.Argv) == 0 || term.Foreground.Argv[0] == "" {
		return true
	}
	argv := term.Foreground.Argv
	base := shellName(argv[0])
	if !slices.Contains(idleShells, base) && base != shell {
		return true
	}
	for _, arg := range argv[1:min(3, len(argv))] {
		if strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") && strings.Contains(arg[1:], "c") {
			return true
		}
	}
	return false
}

// shellName accepts both executable paths and login names such as -zsh.
func shellName(value string) string {
	if value == "" {
		return ""
	}
	return strings.TrimLeft(filepath.Base(strings.TrimLeft(value, "-")), "-")
}

// recordFailure captures a failed operation on the driver without ending it.
func recordFailure(ctx context.Context, operation string, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	_, span := otel.Tracer("goa.design/chorus/hcdriver").Start(ctx, "chorus.hc."+operation)
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	span.End()
}

// waitRetry avoids spinning when hc or Redis is temporarily unavailable.
func waitRetry(ctx context.Context) bool {
	timer := time.NewTimer(retryInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

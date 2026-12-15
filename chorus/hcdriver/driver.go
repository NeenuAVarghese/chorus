// Package hcdriver observes local Chorus terminals and submits a reminder
// when an agent owes a read and has no watch running.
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

	"github.com/goadesign/chorus/internal/watchhint"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type (
	// HCClient observes terminal events and submits prompts through Herdr's
	// status, draft and dialog checks. Send distinguishes a definite refusal
	// from a lost reply after a possibly accepted submission.
	HCClient interface {
		Subscribe(ctx context.Context, emit func(Update)) error
		Send(ctx context.Context, address, status, message string) error
	}

	// Chorus owns participant registrations and the shared reminder claim.
	// It notifies the driver when that claim might have changed.
	Chorus interface {
		WatchReminder(ctx context.Context, swarm, handle string, reportsStatus bool) (Reminder, error)
		ClaimWatchReminder(ctx context.Context, swarm, handle string, reportsStatus bool) (string, error)
		RefuseWatchReminder(ctx context.Context, swarm, handle, claim string) error
		WatchSwarm(ctx context.Context, swarm string, changed func()) error
		RefreshTerminalRegistration(ctx context.Context, swarm, handle string, observed Terminal) error
	}

	// Reminder describes when the terminal can receive a prompt and whether
	// an attempt already owns it. A zero Due means no reminder is pending.
	Reminder struct {
		Due   time.Time
		Claim string
		Gap   string
		// Unread counts messages in unread signals. Zero denotes a post made
		// without a watch to a terminal that reports no status.
		Unread int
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

	// driver observes only the current Herdr backend. Redis retains claims
	// across terminal, driver, and daemon reconnects.
	driver struct {
		hc       HCClient
		bus      Chorus
		bindings *Bindings
		// releases holds claims on reminders Herdr refused whose release
		// failed. A held claim blocks every later reminder for its agent, so
		// the run loop retries each release until Chorus frees it. Only the
		// goroutine running the session reads or writes it.
		releases map[reminderClaim]struct{}
	}

	// reminderClaim names one agent's reservation of a reminder.
	reminderClaim struct {
		swarm, handle, claim string
	}

	// wakeAttempt owns one request. A rearm, departure, or terminal
	// replacement cancels the pending call to Herdr.
	wakeAttempt struct {
		terminal Terminal
		claim    string
		gap      string
		cancel   context.CancelFunc
	}

	// wakeResult gives a completed send back to the terminal event loop.
	wakeResult struct {
		attempt *wakeAttempt
		err     error
	}

	// refusal holds the facts to wait for after a definite refusal. A
	// connection refusal retries after a delay. A guard refusal waits for
	// a change to the terminal's state.
	refusal struct {
		terminal Terminal
		retryAt  time.Time
		gap      string
	}
)

const (
	// retryInterval backs off after a lost subscription or unforwarded send.
	retryInterval = time.Second
	// activityTimeout bounds one Redis or terminal observation.
	activityTimeout = 12 * time.Second
	// sendTimeout covers Herdr's draft wait, quiet period, and result wait.
	sendTimeout = 75 * time.Second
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

// Run observes terminal connections until the Chorus server cancels ctx.
// The caller waits for it to return before closing the service.
func Run(ctx context.Context, hc HCClient, bus Chorus, bindings *Bindings, onlineWindow time.Duration) {
	d := &driver{hc: hc, bus: bus, bindings: bindings}
	presence := time.NewTicker(min(time.Minute, max(time.Second, onlineWindow/2)))
	defer presence.Stop()
	for ctx.Err() == nil {
		recordFailure(ctx, "subscribe", d.runSession(ctx, presence.C))
		if !waitRetry(ctx) {
			return
		}
	}
}

// runSession owns one Herdr connection, its inventory, and one change
// subscription for each swarm with a tracked terminal.
func (d *driver) runSession(ctx context.Context, presence <-chan time.Time) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	inFlight := make(map[string]*wakeAttempt)
	refused := make(map[string]refusal)
	results := make(chan wakeResult)
	defer func() {
		cancel()
		for range len(inFlight) {
			d.finishWake(ctx, <-results)
		}
		workers.Wait()
	}()
	changes := make(chan Update)
	ended := make(chan error, 1)
	workers.Go(func() { d.subscribe(ctx, changes, ended) })
	refresh := make(chan struct{}, 1)
	workers.Go(func() { d.refreshRegistrations(ctx, refresh, presence) })

	inventory := &d.bindings.live
	inventory.replace(make(map[string]Terminal))
	defer inventory.replace(nil)
	swarms := make(map[string]context.CancelFunc)
	changed := make(chan struct{}, 1)
	wake := time.NewTimer(0)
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
			if update.Snapshot {
				select {
				case refresh <- struct{}{}:
				default:
				}
			}
			d.watchSwarms(ctx, &workers, inventory.terminals, swarms, changed)
		case result := <-results:
			address := result.attempt.terminal.Address
			delete(inFlight, address)
			if d.finishWake(ctx, result) {
				block := refusal{terminal: result.attempt.terminal, gap: result.attempt.gap}
				if errors.Is(result.err, ErrWakeNotSubmitted) {
					block.retryAt = time.Now().Add(retryInterval)
				}
				refused[address] = block
			}
		case <-wakeSignal:
		case <-changed:
		}
		var next time.Time
		for address, attempt := range inFlight {
			term, found := inventory.terminals[address]
			if !found || !sameTerminalProgram(term, attempt.terminal) ||
				attempt.terminal.wakeGuard() == "done" && !sameTerminalTurn(term, attempt.terminal) {
				attempt.cancel()
			}
		}
		for address := range refused {
			if _, found := inventory.terminals[address]; !found {
				delete(refused, address)
			}
		}
		if !d.releaseRefusedClaims(ctx) {
			next = firstDeadline(next, time.Now().Add(retryInterval))
		}
		for address, term := range inventory.terminals {
			swarm, handle := term.Labels[swarmLabel], term.Labels[handleLabel]
			state, err := d.watchReminder(ctx, term)
			if err != nil {
				recordFailure(ctx, "watch_reminder", err)
				next = firstDeadline(next, time.Now().Add(retryInterval))
				continue
			}
			if attempt := inFlight[address]; attempt != nil {
				if state.Claim != attempt.claim || time.Now().Before(state.Due) {
					attempt.cancel()
				}
				continue
			}
			if state.Due.IsZero() || state.Claim != "" || !d.tracked(term) || !term.canReceiveReminder() {
				continue
			}
			now := time.Now()
			if block, found := refused[address]; found {
				if block.gap == state.Gap && sameTerminalProgram(term, block.terminal) &&
					sameTerminalTurn(term, block.terminal) {
					if block.retryAt.IsZero() {
						continue
					}
					state.Due = firstAfter(state.Due, block.retryAt)
				}
				if !now.Before(state.Due) {
					delete(refused, address)
				}
			}
			if now.Before(state.Due) {
				next = firstDeadline(next, state.Due)
				continue
			}
			claimCtx, stop := context.WithTimeout(ctx, activityTimeout)
			claim, err := d.bus.ClaimWatchReminder(claimCtx, swarm, handle, term.wakeGuard() != "")
			stop()
			if err != nil {
				recordFailure(ctx, "claim_watch_reminder", err)
				next = firstDeadline(next, now.Add(retryInterval))
			}
			if claim == "" {
				continue
			}
			sendCtx, stop := context.WithTimeout(ctx, sendTimeout)
			attempt := &wakeAttempt{terminal: term, claim: claim, gap: state.Gap, cancel: stop}
			inFlight[address] = attempt
			workers.Go(func() { d.sendWake(sendCtx, attempt, results) })
		}
		wake.Stop()
		wakeSignal = nil
		if !next.IsZero() {
			wake.Reset(time.Until(next))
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

// applyUpdate retains only live labeled local terminal sessions. Label
// release still belongs to Bindings when their program ends.
func (d *driver) applyUpdate(ctx context.Context, inventory *terminalInventory, update Update) {
	target := inventory
	if update.Snapshot {
		target = &terminalInventory{terminals: make(map[string]Terminal)}
	}
	for _, term := range update.Terminals {
		if !d.tracked(term) {
			target.remove(term.Address)
			d.prune(ctx, term)
			continue
		}
		target.put(term)
	}
	if update.Snapshot {
		inventory.replace(target.terminals)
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

// watchReminder bounds state reads so a failed store cannot hang the driver.
func (d *driver) watchReminder(ctx context.Context, term Terminal) (Reminder, error) {
	ctx, cancel := context.WithTimeout(ctx, activityTimeout)
	defer cancel()
	return d.bus.WatchReminder(ctx, term.Labels[swarmLabel], term.Labels[handleLabel], term.wakeGuard() != "")
}

// sendWake keeps draft waits off the terminal event loop. The current
// terminal and Redis claim are rechecked immediately before submission.
func (d *driver) sendWake(ctx context.Context, attempt *wakeAttempt, results chan<- wakeResult) {
	defer attempt.cancel()
	term := attempt.terminal
	swarm, handle := term.Labels[swarmLabel], term.Labels[handleLabel]
	ctx, span := otel.Tracer("goa.design/chorus/hcdriver").Start(ctx, "chorus.hc.send_watch_reminder")
	span.SetAttributes(attribute.String("chorus.swarm", swarm), attribute.String("chorus.agent", handle))
	err := d.pasteReminder(ctx, term, attempt.claim)
	if err != nil && !errors.Is(err, ErrStatusChanged) && !errors.Is(err, ErrGuardUnsupported) &&
		!errors.Is(err, context.Canceled) {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
	results <- wakeResult{attempt: attempt, err: err}
}

// pasteReminder verifies the owner and uses Herdr's status guard when it is
// available. Herdr checks drafts and dialogs for either submission.
func (d *driver) pasteReminder(ctx context.Context, term Terminal, claim string) error {
	state, err := d.checkReminder(ctx, term, claim)
	if err != nil {
		return err
	}
	handle := term.Labels[handleLabel]
	guard := term.wakeGuard()
	err = d.hc.Send(ctx, term.Address, guard, reminderMessage(handle, state.Unread))
	if guard != "done" || term.Turn == 0 || !errors.Is(err, ErrGuardUnsupported) {
		return err
	}

	// Older Herdr versions refuse the done guard. Recheck this completed
	// turn and cancel on reported changes while Herdr waits. A prompt the
	// person submits between the check and the paste can still queue the
	// reminder. Remove this path when supported Herdr versions enforce
	// done at paste time (https://github.com/herdrdev/herdr-core/issues/154).
	state, err = d.checkReminder(ctx, term, claim)
	if err != nil {
		return err
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("chorus.hc.completed_turn_compatibility_send", true))
	return d.hc.Send(ctx, term.Address, "", reminderMessage(handle, state.Unread))
}

// checkReminder verifies that the same program and turn still exist and that
// the shared claim still needs a reminder. Any failure happens before paste.
func (d *driver) checkReminder(ctx context.Context, term Terminal, claim string) (Reminder, error) {
	swarm, handle := term.Labels[swarmLabel], term.Labels[handleLabel]
	terminals, err := d.bindings.hc.Terminals(ctx, false)
	if err != nil {
		return Reminder{}, fmt.Errorf("%w: verify reminder terminal: %w", ErrWakeNotSubmitted, err)
	}
	caller, peer := d.bindings.liveBinding(terminals, term.Address, swarm, handle)
	if !caller || peer != "" {
		return Reminder{}, ErrStatusChanged
	}
	index := slices.IndexFunc(terminals, func(t Terminal) bool { return t.Address == term.Address })
	current := terminals[index]
	if !sameTerminalProgram(current, term) || !sameTerminalTurn(current, term) {
		return Reminder{}, ErrStatusChanged
	}
	state, err := d.watchReminder(ctx, term)
	if err != nil {
		return Reminder{}, fmt.Errorf("%w: verify reminder claim: %w", ErrWakeNotSubmitted, err)
	}
	if state.Claim != claim || time.Now().Before(state.Due) {
		return Reminder{}, ErrStatusChanged
	}
	return state, nil
}

// reminderMessage tells the agent which wake condition Chorus observed.
func reminderMessage(handle string, unread int) string {
	switch unread {
	case 0:
		return "[Chorus] No Chorus watch is running. " + watchhint.Instruction("chorus watch "+handle)
	case 1:
		return "[Chorus] 1 new message: call read"
	default:
		return fmt.Sprintf("[Chorus] %d new messages: call read", unread)
	}
}

// finishWake makes another attempt possible only after a proven refusal.
// A lost reply could mean the prompt reached the terminal. A refused claim
// whose release fails stays in releases until a later pass frees it.
func (d *driver) finishWake(ctx context.Context, result wakeResult) bool {
	err := result.err
	if !errors.Is(err, ErrStatusChanged) && !errors.Is(err, ErrGuardUnsupported) &&
		!errors.Is(err, ErrWakeNotSubmitted) {
		return false
	}
	term := result.attempt.terminal
	held := reminderClaim{swarm: term.Labels[swarmLabel], handle: term.Labels[handleLabel], claim: result.attempt.claim}
	if d.releases == nil {
		d.releases = make(map[reminderClaim]struct{})
	}
	d.releases[held] = struct{}{}
	d.releaseRefusedClaims(ctx)
	return true
}

// releaseRefusedClaims asks Chorus to free each refused claim still held and
// reports whether all are free. Releasing a claim that another reminder has
// replaced changes nothing, so a repeated release is safe.
func (d *driver) releaseRefusedClaims(ctx context.Context) bool {
	for held := range d.releases {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), activityTimeout)
		err := d.bus.RefuseWatchReminder(releaseCtx, held.swarm, held.handle, held.claim)
		cancel()
		if err != nil {
			recordFailure(ctx, "release_watch_reminder", err)
			continue
		}
		delete(d.releases, held)
	}
	return len(d.releases) == 0
}

// firstDeadline takes the earlier of two deadlines. A zero value is unset.
func firstDeadline(current, candidate time.Time) time.Time {
	if current.IsZero() || candidate.Before(current) {
		return candidate
	}
	return current
}

// firstAfter keeps both the grace period and a connection retry delay.
func firstAfter(due, retryAt time.Time) time.Time {
	if retryAt.After(due) {
		return retryAt
	}
	return due
}

// sameTerminalProgram rejects reused addresses and changed Chorus labels.
func sameTerminalProgram(a, b Terminal) bool {
	return a.PID != nil && b.PID != nil && *a.PID == *b.PID &&
		a.Labels[swarmLabel] == b.Labels[swarmLabel] && a.Labels[handleLabel] == b.Labels[handleLabel] &&
		boundPID(a) == boundPID(b) && boundProcessIdentity(a) == boundProcessIdentity(b)
}

// sameTerminalTurn compares reported state, turn, and the foreground program
// that would receive a reminder for a completed turn.
func sameTerminalTurn(a, b Terminal) bool {
	if a.Turn != b.Turn || a.wakeGuard() != b.wakeGuard() {
		return false
	}
	return a.wakeGuard() != "done" ||
		a.Foreground != nil && b.Foreground != nil && a.Foreground.PID == b.Foreground.PID
}

// canReceiveReminder accepts genuinely idle or completed reported states.
// An unreported program still has Herdr's draft and dialog protections.
func (t Terminal) canReceiveReminder() bool {
	guard := t.wakeGuard()
	return guard == "" || guard == "idle" || guard == "done" && t.Foreground != nil
}

// wakeGuard returns the state Herdr checks before it pastes. A program
// that provides no state still uses Herdr's draft and dialog checks.
func (t Terminal) wakeGuard() string {
	if t.Status == nil {
		return ""
	}
	return t.Status.State
}

// tracked limits observation and prompts to a running local Chorus terminal.
func (d *driver) tracked(term Terminal) bool {
	return swarmName.MatchString(term.Labels[swarmLabel]) && handleName.MatchString(term.Labels[handleLabel]) &&
		d.bindings.running(term)
}

// prune checks managed labels that no longer point to a running program.
func (d *driver) prune(ctx context.Context, term Terminal) {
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

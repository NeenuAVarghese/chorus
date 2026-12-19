// Package hcdriver observes local Chorus terminals for registration
// and read-only terminal views.
package hcdriver

import (
	"context"
	"errors"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
)

type (
	// HCClient observes changes to local terminals for the life of ctx.
	HCClient interface {
		Subscribe(ctx context.Context, emit func(Update)) error
	}

	// Chorus refreshes a participant whose bound program is still running.
	Chorus interface {
		RefreshTerminalRegistration(ctx context.Context, swarm, handle string, observed Terminal) error
	}

	// Terminal holds the Herdr facts used for presence and terminal views.
	Terminal struct {
		// Address identifies the local terminal in Herdr.
		Address string `json:"address"`
		// CWD is the directory the terminal was started in.
		CWD string `json:"cwd"`
		// State says whether this terminal is live or finished.
		State string `json:"state"`
		// PID is absent while a kept terminal has no running program.
		PID *int `json:"pid"`
		// Labels connect the terminal to a named Chorus participant.
		Labels map[string]string `json:"labels"`
		// Foreground identifies the process currently using the terminal.
		Foreground *Foreground `json:"foreground"`
	}

	// Foreground describes the current foreground program's arguments.
	Foreground struct {
		// PID identifies the program currently using the terminal.
		PID  int      `json:"pid"`
		Argv []string `json:"argv"`
	}

	// Update replaces the terminal snapshot or changes one terminal in it.
	// A terminal with just its address removes that terminal from consideration.
	Update struct {
		// Snapshot replaces the terminal set after startup or missed events.
		Snapshot bool
		// Terminals supplies the complete facts for the affected addresses.
		Terminals []Terminal
	}

	// driver observes terminals on the current Herdr backend.
	driver struct {
		hc       HCClient
		bus      Chorus
		bindings *Bindings
	}
)

const (
	// retryInterval backs off after a lost subscription.
	retryInterval = time.Second
	// activityTimeout bounds one Redis or terminal observation.
	activityTimeout = 12 * time.Second
)

var (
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

// runSession tracks the terminals in one Herdr connection and refreshes
// their registrations until that connection ends.
func (d *driver) runSession(ctx context.Context, presence <-chan time.Time) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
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
		if !d.bindings.tracked(term) {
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

// sameTerminalProgram rejects reused addresses and changed Chorus labels.
func sameTerminalProgram(a, b Terminal) bool {
	return a.PID != nil && b.PID != nil && *a.PID == *b.PID &&
		a.Labels[swarmLabel] == b.Labels[swarmLabel] && a.Labels[handleLabel] == b.Labels[handleLabel] &&
		boundPID(a) == boundPID(b) && boundProcessIdentity(a) == boundProcessIdentity(b)
}

// tracked limits observation to a running local Chorus terminal.
func (b *Bindings) tracked(term Terminal) bool {
	return swarmName.MatchString(term.Labels[swarmLabel]) && handleName.MatchString(term.Labels[handleLabel]) &&
		b.running(term)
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

// waitRetry avoids spinning when Herdr is temporarily unavailable.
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

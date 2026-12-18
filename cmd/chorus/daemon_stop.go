// This file owns the stop paths for Chorus's user service and detached process.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type (
	// detachedProcess identifies the exact child started by a detached up.
	// Supervisor jobs and foreground servers do not write this record.
	detachedProcess struct {
		// Address is the listener the launcher told the child to bind.
		Address string `json:"address"`
		// PID and Identity together identify one process through an exec restart.
		PID      int    `json:"pid"`
		Identity string `json:"identity"`
	}
)

const (
	// detachedProcessFile keeps the existing path so down can identify an old
	// record containing only a PID. Such a record cannot authorize a signal.
	detachedProcessFile = "chorus.pid"
	// serviceStopTimeout covers one supervisor stop and its confirmation.
	serviceStopTimeout = 15 * time.Second
	// launchdServiceNotFound is the exit status when a reachable domain does
	// not contain the requested job.
	launchdServiceNotFound = 113
)

// errSupervisorUnavailable means the manager could not be queried and no
// Chorus registration file was found. It does not establish a job is absent.
var errSupervisorUnavailable = errors.New("the user service manager is unavailable")

// lockBackgroundService serializes up and down through their settings and
// process changes. The directory stays in place across settings replacement.
func lockBackgroundService(homeDir string) (func(), error) {
	stateDir := filepath.Join(homeDir, ".chorus")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, fmt.Errorf("create Chorus state directory: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), serviceStopTimeout)
	defer cancel()
	unlock, err := lockDir(ctx, stateDir)
	if err != nil {
		return nil, fmt.Errorf("lock Chorus background service: %w", err)
	}
	return func() {
		if err := unlock(); err != nil {
			slog.Error("release Chorus background service lock", "error", err)
		}
	}, nil
}

// tryLockBackgroundService lets an HTTP update acquire the same ownership as
// up and down without waiting on a command that may shut down this server.
// os.Open marks the descriptor close-on-exec, so a successful restart releases
// the lock even when the new executable has no knowledge of it.
func tryLockBackgroundService(homeDir string) (func() error, error) {
	stateDir := filepath.Join(homeDir, ".chorus")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, fmt.Errorf("create Chorus state directory: %w", err)
	}
	file, err := os.Open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("open Chorus state directory: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file.Close, nil
}

// readDetachedProcess loads the managed child recorded by up. A legacy numeric
// record has no address or start identity and only informs the error message.
func readDetachedProcess(homeDir string) (detachedProcess, error) {
	path := filepath.Join(homeDir, ".chorus", detachedProcessFile)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return detachedProcess{}, nil
	}
	if err != nil {
		return detachedProcess{}, fmt.Errorf("read Chorus process record: %w", err)
	}
	if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && pid > 0 {
		return detachedProcess{PID: pid}, nil
	}
	var child detachedProcess
	if err := json.Unmarshal(raw, &child); err != nil {
		return detachedProcess{}, fmt.Errorf("decode Chorus process record %s: %w", path, err)
	}
	if child.Address == "" || child.PID <= 0 || child.Identity == "" {
		return detachedProcess{}, fmt.Errorf("incomplete Chorus process record %s", path)
	}
	return child, nil
}

// writeDetachedProcess commits the address and identity together before up
// relinquishes ownership of its child. The caller reaps the child on failure.
func writeDetachedProcess(stateDir string, child detachedProcess) error {
	if child.Identity == "" {
		return fmt.Errorf("verify detached Chorus process %d at %s", child.PID, child.Address)
	}
	raw, err := json.Marshal(child)
	if err != nil {
		return fmt.Errorf("encode Chorus process record: %w", err)
	}
	return writeBackgroundState(filepath.Join(stateDir, detachedProcessFile), append(raw, '\n'))
}

// writeBackgroundState replaces a settings or process file in one step. A
// concurrent status or update command sees one complete set of flags.
func writeBackgroundState(path string, data []byte) (err error) {
	file, err := os.CreateTemp(filepath.Dir(path), ".chorus-state-*")
	if err != nil {
		return fmt.Errorf("stage %s: %w", path, err)
	}
	defer func() {
		if err != nil {
			if removeErr := os.Remove(file.Name()); !errors.Is(removeErr, os.ErrNotExist) {
				err = errors.Join(err, removeErr)
			}
		}
	}()
	_, writeErr := file.Write(data)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return fmt.Errorf("publish %s: %w", path, err)
	}
	return nil
}

// stopBackgroundService stops the installed job or the detached child, then
// checks the exact address. It leaves stop information intact on failure.
func stopBackgroundService(homeDir, addr string, child detachedProcess) error {
	stateDir := filepath.Join(homeDir, ".chorus")
	pidFile := filepath.Join(stateDir, detachedProcessFile)
	ctx, cancel := context.WithTimeout(context.Background(), serviceStopTimeout)
	defer cancel()
	if err := stopSupervisor(ctx, homeDir); err != nil {
		if !errors.Is(err, errSupervisorUnavailable) {
			return fmt.Errorf("stop Chorus at %s: %w", addr, err)
		}
		if err := checkUnsupervised(stateDir, addr, child, err); err != nil {
			return err
		}
	}
	if child.Identity != "" {
		if err := stopDetachedProcess(child); err != nil {
			return fmt.Errorf("stop detached Chorus at %s: %w", addr, err)
		}
	} else if child.PID != 0 {
		// An older process might be replacing itself while its listener is
		// closed. Check for exit without sending it a terminating signal.
		if err := syscall.Kill(child.PID, 0); !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf(
				"cannot confirm Chorus stopped at %s. An older Chorus command recorded PID %d in %s without a process identity. "+
					"If you verify it is the Chorus server at that address, stop it with kill %d. "+
					"If it belongs to another process, remove %s. Then try again",
				addr, child.PID, pidFile, child.PID, pidFile,
			)
		}
	}
	if err := checkServiceAddress(addr); err != nil {
		return err
	}
	current, err := readDetachedProcess(homeDir)
	if err != nil {
		return fmt.Errorf("confirm Chorus process record at %s: %w", addr, err)
	}
	if current.PID != 0 && current != child {
		return fmt.Errorf("Chorus process record changed while stopping %s", addr)
	}
	if err := os.Remove(pidFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove Chorus process record for %s: %w", addr, err)
	}
	return nil
}

// checkUnsupervised decides whether a stop may continue when the service
// manager cannot be queried and Chorus registered no job with it. A record
// that up wrote for a process it started shows that no manager owns the
// server, and so does having neither a record nor saved flags (a dangling
// link for either file counts as present). Chorus 1.6.x left a bare PID record
// and saved flags for supervised servers too, so those cannot tell a detached
// server from a job whose registration file was removed while it stayed
// loaded. Stopping such a server by hand would only make its manager restart
// it, so the returned error first sends the user to a session that can query
// the manager, and offers the manual steps only after the user verifies that
// no Chorus job is loaded.
func checkUnsupervised(stateDir, addr string, child detachedProcess, cause error) error {
	if child.Identity != "" {
		return nil
	}
	argsFile := filepath.Join(stateDir, serveArgsFile)
	pidFile := filepath.Join(stateDir, detachedProcessFile)
	_, argsErr := os.Lstat(argsFile)
	_, pidErr := os.Lstat(pidFile)
	if child.PID == 0 && errors.Is(argsErr, os.ErrNotExist) && errors.Is(pidErr, os.ErrNotExist) {
		return nil
	}
	// A recorded PID can belong to a server at another address, so the
	// message sends the user to that process before the default address.
	stop := fmt.Sprintf("stop any Chorus server at %s", addr)
	if child.PID != 0 {
		stop = fmt.Sprintf("check PID %d, which %s names, and stop it if it is a Chorus server, then %s", child.PID, pidFile, stop)
	}
	return fmt.Errorf(
		"stop Chorus at %s: %w. Retry from a session that can query your user service manager. "+
			"If you can verify that no launchd or systemd job for Chorus is loaded for this user, "+
			"%s. Keep a copy of the flags saved in %s to pass to chorus up, "+
			"remove that file and %s if they exist, then try again",
		addr, cause, stop, argsFile, pidFile,
	)
}

// checkServiceAddress checks the exact bind and then tries a connection. Some
// kernels allow a specific bind while a wildcard socket still accepts TCP
// connections at that address. A listener does not need to speak HTTP.
func checkServiceAddress(addr string) error {
	ctx, cancel := context.WithTimeout(context.Background(), addressProbeTimeout)
	defer cancel()
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", addr)
	inUse := fmt.Errorf("Chorus address %s is still in use. Stop the process that owns the listener", addr)
	if errors.Is(err, syscall.EADDRINUSE) {
		return inUse
	}
	if err != nil {
		return fmt.Errorf("cannot confirm Chorus address %s is free: %w", addr, err)
	}
	if err := listener.Close(); err != nil {
		return fmt.Errorf("close address check for %s: %w", addr, err)
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("resolve address check for %s: %w", addr, err)
	}
	// A wildcard bind has no single destination for a client. Use the
	// corresponding loopback addresses while leaving specific hosts intact.
	hosts := []string{host}
	switch host {
	case "", "::":
		hosts = []string{"127.0.0.1", "::1"}
	case "0.0.0.0":
		hosts = []string{"127.0.0.1"}
	}
	var dialer net.Dialer
	for _, host := range hosts {
		conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
		if err == nil {
			return errors.Join(inUse, conn.Close())
		}
		if errors.Is(err, syscall.ECONNREFUSED) ||
			(len(hosts) > 1 && errors.Is(err, syscall.EAFNOSUPPORT)) {
			continue
		}
		return fmt.Errorf("cannot confirm Chorus address %s is free: %w", addr, err)
	}
	return nil
}

// stopDetachedProcess signals only the lifetime recorded when up started the
// child. It confirms exit even if an update temporarily closes the listener.
func stopDetachedProcess(child detachedProcess) error {
	proc, err := os.FindProcess(child.PID)
	if err != nil {
		if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	defer func() {
		if err := proc.Release(); err != nil {
			slog.Debug("release detached Chorus process", "error", err)
		}
	}()
	if child.PID == os.Getpid() {
		return errors.New("the saved process is the current command")
	}
	identity := processIdentity(child.PID)
	if identity == "" {
		if err := proc.Signal(syscall.Signal(0)); errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return fmt.Errorf("cannot verify the identity of PID %d", child.PID)
	}
	if identity != child.Identity {
		return nil
	}
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	if waitDetachedProcess(proc, child, shutdownTimeout) {
		return nil
	}
	if processIdentity(child.PID) == child.Identity {
		if err := proc.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
			return err
		}
	}
	if waitDetachedProcess(proc, child, time.Second) {
		return nil
	}
	return fmt.Errorf("could not confirm PID %d stopped", child.PID)
}

// waitDetachedProcess observes the registered lifetime, not the listener. A
// temporarily unreadable identity is not evidence that the process has exited.
func waitDetachedProcess(proc *os.Process, child detachedProcess, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := proc.Signal(syscall.Signal(0)); errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) {
			return true
		}
		if current := processIdentity(child.PID); current != "" && current != child.Identity {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

// stopSupervisor removes this user's Chorus registration only after the
// manager confirms it stopped. A failed query for a configured job is an
// error, not evidence that the job is absent.
func stopSupervisor(ctx context.Context, homeDir string) error {
	var path string
	switch runtime.GOOS {
	case "darwin":
		path = filepath.Join(homeDir, "Library", "LaunchAgents", launchdLabel+".plist")
	case "linux":
		path = filepath.Join(homeDir, ".config", "systemd", "user", systemdUnitName)
	default:
		return nil
	}
	_, err := os.Stat(path)
	installed := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect Chorus service registration: %w", err)
	}
	if runtime.GOOS == "darwin" {
		return stopLaunchd(ctx, path, installed)
	}
	return stopSystemd(ctx, path, installed)
}

// stopLaunchd checks the GUI job by label so it can unload a job even if its
// plist was removed. Bootout removes the running job and its KeepAlive policy.
func stopLaunchd(ctx context.Context, path string, installed bool) error {
	job := fmt.Sprintf("gui/%d/%s", os.Getuid(), launchdLabel)
	output, err := exec.CommandContext(ctx, "launchctl", "print", job).CombinedOutput()
	if err != nil && !launchdAbsent(err) {
		if !installed {
			if errors.Is(err, exec.ErrNotFound) {
				return nil
			}
			return fmt.Errorf("%w: inspect launchd job: %w (%s)", errSupervisorUnavailable, err, strings.TrimSpace(string(output)))
		}
		return fmt.Errorf("inspect launchd job: %w (%s)", err, strings.TrimSpace(string(output)))
	}
	if err == nil {
		if output, err := exec.CommandContext(ctx, "launchctl", "bootout", job).CombinedOutput(); err != nil && !launchdAbsent(err) {
			return fmt.Errorf("stop launchd job: %w (%s)", err, strings.TrimSpace(string(output)))
		}
		// Bootout can return while the job is still draining. Keep the
		// registration until launchd confirms that it has removed the job.
		for {
			err := exec.CommandContext(ctx, "launchctl", "print", job).Run()
			if launchdAbsent(err) {
				break
			}
			if err != nil {
				return fmt.Errorf("confirm launchd job stopped: %w", errors.Join(err, ctx.Err()))
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("wait for launchd job to stop: %w", ctx.Err())
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove launchd registration: %w", err)
	}
	return nil
}

// launchdAbsent recognizes the manager's specific missing-service result.
func launchdAbsent(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == launchdServiceNotFound
}

// stopSystemd waits for the user unit's stop job, then removes its enablement
// and local unit file. A loaded unit can still be stopped without that file.
func stopSystemd(ctx context.Context, path string, installed bool) error {
	output, err := exec.CommandContext(ctx, "systemctl", "--user", "show", "--property=LoadState", "--value", systemdUnitName).CombinedOutput()
	if err != nil {
		if !installed {
			if errors.Is(err, exec.ErrNotFound) {
				return nil
			}
			return fmt.Errorf("%w: inspect systemd unit: %w (%s)", errSupervisorUnavailable, err, strings.TrimSpace(string(output)))
		}
		return fmt.Errorf("inspect systemd unit: %w (%s)", err, strings.TrimSpace(string(output)))
	}
	state := strings.TrimSpace(string(output))
	if state == "not-found" && !installed {
		return nil
	}
	if state != "not-found" {
		if output, err := exec.CommandContext(ctx, "systemctl", "--user", "stop", systemdUnitName).CombinedOutput(); err != nil {
			return fmt.Errorf("stop systemd unit: %w (%s)", err, strings.TrimSpace(string(output)))
		}
	}
	if output, err := exec.CommandContext(ctx, "systemctl", "--user", "disable", systemdUnitName).CombinedOutput(); err != nil {
		return fmt.Errorf("disable systemd unit: %w (%s)", err, strings.TrimSpace(string(output)))
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove systemd registration: %w", err)
	}
	if output, err := exec.CommandContext(ctx, "systemctl", "--user", "daemon-reload").CombinedOutput(); err != nil {
		return fmt.Errorf("reload systemd units: %w (%s)", err, strings.TrimSpace(string(output)))
	}
	return nil
}

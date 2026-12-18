// This file checks whether up may replace a service whose version is unknown.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
)

// daemonHealth records the response from a concrete listen address. Only a
// refused connection or unavailable address family establishes absence.
type daemonHealth struct {
	// origin is the actual endpoint that supplied this evidence.
	origin string
	// version identifies the daemon even when Redis is unavailable.
	version string
	// ready records a successful health response.
	ready bool
	// absent means the client established that no local listener answered.
	absent bool
}

// daemonProbeOrigins resolves a bind without replacing an explicit loopback
// family with localhost. A wildcard listener may cover both families.
func daemonProbeOrigins(addr string) ([]string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("parse Chorus listen address: %w", err)
	}
	if port == "" {
		return nil, errors.New("Chorus listen address requires a port")
	}
	switch strings.ToLower(host) {
	case "", "::", "0.0.0.0", "localhost":
		return []string{"http://" + net.JoinHostPort("127.0.0.1", port), "http://" + net.JoinHostPort("::1", port)}, nil
	}
	if _, err := netip.ParseAddr(host); err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), daemonProbeTimeout)
		defer cancel()
		addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, fmt.Errorf("resolve Chorus listener %s: %w", addr, err)
		}
		if len(addresses) != 1 {
			return nil, fmt.Errorf("cannot identify one Chorus listener for %s. Use an explicit listen address", addr)
		}
		host = addresses[0].String()
	}
	origin := url.URL{Scheme: "http", Host: net.JoinHostPort(host, port)}
	return []string{origin.String()}, nil
}

// probeManagedDaemon requires a matching version from each reachable family
// before using the result to replace a managed listener.
func probeManagedDaemon(origins []string) (daemonHealth, error) {
	var status daemonHealth
	for _, origin := range origins {
		current := readDaemonHealth(origin)
		if current.absent {
			continue
		}
		if err := refuseDaemonDowngrade(origin, current.version); err != nil {
			return daemonHealth{}, err
		}
		if status.origin == "" {
			status = current
			continue
		}
		if status.version == "" || status.version != current.version {
			return daemonHealth{}, fmt.Errorf("cannot identify one Chorus listener at %s or %s. Use the managed service's exact listen address", status.origin, origin)
		}
		status.ready = status.ready || current.ready
	}
	return status, nil
}

// readDaemonHealth preserves the version from a Redis health failure and
// distinguishes a listener that did not answer from an absent one.
func readDaemonHealth(origin string) daemonHealth {
	health := daemonHealth{origin: origin}
	response, err := daemonProbeClient().Get(origin + "/healthz")
	if err != nil {
		health.absent = errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EAFNOSUPPORT) ||
			errors.Is(err, syscall.EADDRNOTAVAIL)
		return health
	}
	// The response headers provide all the evidence this probe needs.
	response.Body.Close()
	health.ready = response.StatusCode == http.StatusOK
	if health.ready || response.StatusCode == http.StatusServiceUnavailable {
		health.version = strings.TrimSpace(response.Header.Get("X-Chorus-Version"))
	}
	return health
}

// requireUnoccupiedManagedService refuses to stop a managed process that may
// still be starting or replacing itself. An inactive job and a free address
// allow normal recovery. A failed inspection cannot establish either fact.
func requireUnoccupiedManagedService(homeDir, addr string, child detachedProcess) error {
	if detachedProcessMayBeRunning(child) {
		return unknownDaemonVersion(addr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), serviceStopTimeout)
	defer cancel()
	active, err := supervisorMayBeRunning(ctx)
	if errors.Is(err, errSupervisorUnavailable) {
		err = checkUnsupervised(filepath.Join(homeDir, ".chorus"), addr, child, err)
	}
	if err != nil {
		return err
	}
	if active {
		return unknownDaemonVersion(addr)
	}
	return checkServiceAddress(addr)
}

// unknownDaemonVersion gives the operator a chance to let a managed process
// finish starting or deliberately stop it before replacing it.
func unknownDaemonVersion(addr string) error {
	return fmt.Errorf("cannot verify the version of managed Chorus at %s. Retry after it starts. To stop it deliberately, run chorus down first", addr)
}

// detachedProcessMayBeRunning distinguishes a stale record from a process
// that still has, or could have, the recorded identity. An exec restart keeps
// that identity even while no listener answers.
func detachedProcessMayBeRunning(child detachedProcess) bool {
	if child.PID == 0 {
		return false
	}
	if identity := processIdentity(child.PID); identity != "" && child.Identity != "" {
		return identity == child.Identity
	}
	return !errors.Is(syscall.Kill(child.PID, 0), syscall.ESRCH)
}

// supervisorMayBeRunning asks the user service manager about the Chorus job,
// allowing replacement only if the manager confirms it is absent or inactive.
func supervisorMayBeRunning(ctx context.Context) (bool, error) {
	switch runtime.GOOS {
	case "darwin":
		job := fmt.Sprintf("gui/%d/%s", os.Getuid(), launchdLabel)
		out, err := exec.CommandContext(ctx, "launchctl", "print", job).Output()
		if launchdAbsent(err) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("%w: inspect launchd job: %w", errSupervisorUnavailable, err)
		}
		return launchdMayBeRunning(string(out)), nil
	case "linux":
		out, err := exec.CommandContext(ctx, "systemctl", "--user", "show",
			"--property=ActiveState,MainPID,LoadState", systemdUnitName).Output()
		if err != nil {
			return false, fmt.Errorf("%w: inspect systemd unit: %w", errSupervisorUnavailable, err)
		}
		return systemdMayBeRunning(string(out)), nil
	default:
		return false, nil
	}
}

// launchdMayBeRunning allows an inactive job only when launchd reports that it
// is not running and reports no PID. Other states may start a process.
func launchdMayBeRunning(output string) bool {
	var state, pid string
	for line := range strings.SplitSeq(output, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), " = ")
		if !ok {
			continue
		}
		switch key {
		case "state":
			if state == "" {
				state = value
			}
		case "pid":
			pid = value
		}
	}
	return state != "not running" || pid != "" && pid != "0"
}

// systemdMayBeRunning uses the active state and live main process, rather
// than inferring that an installed or unloaded unit has no process.
func systemdMayBeRunning(output string) bool {
	var state, pid, load string
	for line := range strings.SplitSeq(output, "\n") {
		key, value, _ := strings.Cut(line, "=")
		switch key {
		case "ActiveState":
			state = value
		case "MainPID":
			pid = value
		case "LoadState":
			load = value
		}
	}
	inactive := state == "inactive" || state == "failed"
	noPID := pid == "0" || pid == "" && load == "not-found"
	return !inactive || !noPID
}

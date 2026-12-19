// This file implements background service lifecycle management ("chorus up",
// "chorus down", "chorus status"), opening the dashboard ("chorus ui"), and
// zero-token background message watching ("chorus watch"). MCP client
// configuration ("chorus setup") lives in setup.go.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/goadesign/chorus/chorus"
	genchorus "github.com/goadesign/chorus/gen/chorus"
	genmcpchorusclient "github.com/goadesign/chorus/gen/jsonrpc/mcp_chorus/client"
	genmcpchorus "github.com/goadesign/chorus/gen/mcp_chorus"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/goadesign/chorus/internal/watchhint"
	goahttp "goa.design/goa/v3/http"
)

const (
	// launchdLabel is the macOS LaunchAgent identifier for the Chorus background service.
	launchdLabel = "design.goa.chorus"
	// systemdUnitName is the Linux systemd user service unit filename.
	systemdUnitName = "chorus.service"
	// daemonReadyTimeout bounds waiting for GET /healthz after starting the daemon.
	daemonReadyTimeout = 15 * time.Second
	// daemonProbeTimeout leaves time for the server's 500 ms Redis health ping
	// to return the daemon version, even when the ping reports a failure.
	daemonProbeTimeout = time.Second
	// healthProbeTimeout bounds ordinary CLI readiness and TCP listener checks.
	healthProbeTimeout = 500 * time.Millisecond
	// defaultWatchWait is the default blocking duration for "chorus watch".
	defaultWatchWait = 24 * time.Hour
	// maxReadWaitSec is the maximum wait_sec accepted by one watch request.
	maxReadWaitSec = 600
	// watchReconnectBackoff is the delay between reconnect attempts when a
	// blocking "chorus watch" stream is interrupted by a daemon restart.
	watchReconnectBackoff = 200 * time.Millisecond
	// serveArgsFile names the file under ~/.chorus that records the server
	// flags "chorus up" last started Chorus with, as a JSON array of strings.
	serveArgsFile = "chorus.args"
)

// watchReconnectWindow bounds how long a blocking "chorus watch" waits for the
// server to come back up after a transport disconnect before failing. It
// covers a full restart by "chorus up" or an update: stopping the old server
// and waiting for the new one to answer can each take up to
// daemonReadyTimeout. It is a variable only so tests can shorten it.
var watchReconnectWindow = 2 * daemonReadyTimeout

// runUp is the one command a new user runs after installing Chorus. It
// registers Chorus with the coding agents on this machine (the same global
// setup as "chorus setup -global", including the launcher when Herdr has a
// settings directory, skipped when CHORUS_NO_SETUP=1), starts
// Chorus in the background (a user service when supported, otherwise a
// detached daemon) unless the current version already answers, waits until
// GET /healthz reports that version, and writes the dashboard and MCP
// addresses to out. A newer running version is refused before changing client
// setup or the managed service. A setup error stops runUp before any start.
//
// The server flags start from the ones "chorus up" last started Chorus with
// (recorded in ~/.chorus/chorus.args), and flags given in args override them,
// so a bare "chorus up" restarts Chorus with the same address and settings.
// For example, after "chorus up -addr :9550 -swarm-ttl 48h", a later
// "chorus up -swarm-ttl 1h" keeps -addr :9550.
func runUp(args []string, out io.Writer) error {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("resolve home directory: %w", err)
	}
	unlock, err := lockBackgroundService(homeDir)
	if err != nil {
		return err
	}
	defer unlock()
	saved, err := loadServeArgs(homeDir)
	if err != nil {
		return err
	}
	cfg, err := parseServerFlags(append(saved, args...))
	if err != nil {
		return err
	}

	baseURL, err := localBaseURL(cfg.addr)
	if err != nil {
		return err
	}
	origins, err := daemonProbeOrigins(cfg.addr)
	if err != nil {
		return err
	}
	status, err := probeManagedDaemon(origins)
	if err != nil {
		return err
	}
	alreadyRunning := status.ready && status.version == genchorus.APIVersion

	// A move can stop a managed daemon that answers at the previous address.
	oldAddr := cfg.addr
	var detached detachedProcess
	if !alreadyRunning {
		previous, err := parseServerFlags(saved)
		if err != nil {
			return err
		}
		if len(saved) > 0 {
			oldAddr = previous.addr
		}
		detached, err = readDetachedProcess(homeDir)
		if err != nil {
			return err
		}
		if detached.Address != "" {
			oldAddr = detached.Address
		}
		oldOrigins, err := daemonProbeOrigins(oldAddr)
		if err != nil {
			return err
		}
		previousStatus := status
		if !slices.Equal(oldOrigins, origins) {
			previousStatus, err = probeManagedDaemon(oldOrigins)
			if err != nil {
				return err
			}
		}
		if _, err := parseVersion(previousStatus.version); err != nil &&
			!(previousStatus.ready && previousStatus.version == "" && legacyDaemonResponds(previousStatus.origin)) {
			if err := requireUnoccupiedManagedService(homeDir, oldAddr, detached); err != nil {
				return err
			}
		}
	}

	// Refresh integrations only after confirming up can use this version.
	if os.Getenv("CHORUS_NO_SETUP") != "1" {
		if err := setupForUp(homeDir, baseURL+"/mcp", out); err != nil {
			return err
		}
	}
	if alreadyRunning {
		writeEndpoints(out, status.version, baseURL)
		return nil
	}

	exePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve chorus executable path: %w", err)
	}

	// Replace the previous managed service before publishing new settings. A
	// listener at a new address belongs to someone else until this start binds it.
	if cfg.addr != oldAddr {
		if err := checkServiceAddress(cfg.addr); err != nil {
			return err
		}
	}
	if err := stopBackgroundService(homeDir, oldAddr, detached); err != nil {
		return err
	}

	// Save the address before launch so a later down can target it even when
	// the command is interrupted while waiting for readiness.
	if err := saveServeArgs(homeDir, cfg); err != nil {
		return err
	}
	if err := startBackgroundService(homeDir, serviceExecutable(exePath), cfg); err != nil {
		return err
	}

	// A hostname can confirm readiness after a start, but cannot identify the
	// address a previous process originally bound.
	if len(origins) == 0 {
		origins = []string{baseURL}
	}
	deadline := time.Now().Add(daemonReadyTimeout)
	for time.Now().Before(deadline) {
		status, err := probeManagedDaemon(origins)
		if err != nil {
			return err
		}
		if status.ready && status.version == genchorus.APIVersion {
			writeEndpoints(out, genchorus.APIVersion, baseURL)
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("chorus did not become healthy at %s/healthz within %s", baseURL, daemonReadyTimeout)
}

// refuseDaemonDowngrade rejects replacement when a reachable server reports a
// version newer than this binary.
func refuseDaemonDowngrade(baseURL, serverVersion string) error {
	if versionBefore(genchorus.APIVersion, serverVersion) {
		return fmt.Errorf("Chorus v%s is running at %s, but this executable is v%s. Run chorus up with v%s or later",
			serverVersion, baseURL, genchorus.APIVersion, serverVersion)
	}
	return nil
}

// runDown stops the managed Chorus service and forgets its flags after the
// address is free. If the owner or listener cannot be stopped, those flags
// remain available for another attempt.
func runDown(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("chorus down", flag.ContinueOnError)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("resolve home directory: %w", err)
	}
	unlock, err := lockBackgroundService(homeDir)
	if err != nil {
		return err
	}
	defer unlock()
	detached, err := readDetachedProcess(homeDir)
	if err != nil {
		return err
	}
	addr := detached.Address
	if addr == "" {
		args, err := loadServeArgs(homeDir)
		if err != nil {
			return err
		}
		cfg, err := parseServerFlags(args)
		if err != nil {
			return fmt.Errorf("read managed Chorus address: %w", err)
		}
		addr = cfg.addr
	}
	if err := stopBackgroundService(homeDir, addr, detached); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(homeDir, ".chorus", serveArgsFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove saved server flags: %w", err)
	}
	_, err = fmt.Fprintln(out, "Chorus stopped")
	return err
}

// runStatus checks whether Chorus is reachable at GET /healthz and writes the
// running server's version and its dashboard and MCP addresses to out. It
// returns an error naming the address when nothing answers there.
func runStatus(args []string, out io.Writer) error {
	var addr string
	var jsonOutput bool
	fs := flag.NewFlagSet("chorus status", flag.ContinueOnError)
	fs.StringVar(&addr, "addr", defaultListenAddr, "Chorus HTTP listen address")
	fs.BoolVar(&jsonOutput, "json", false, "Print the healthy server's base URL and running version as JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	baseURL, err := clientBaseURL(fs, addr)
	if err != nil {
		return err
	}
	if ok, srvVer := probeServer(baseURL); ok {
		if jsonOutput {
			return json.NewEncoder(out).Encode(struct {
				// BaseURL is the resolved HTTP origin shared by the MCP and view endpoints.
				BaseURL string `json:"base_url"`
				// Version is what the daemon reported in its health check.
				Version string `json:"version"`
			}{BaseURL: baseURL, Version: srvVer})
		}
		writeEndpoints(out, srvVer, baseURL)
		return nil
	}
	return fmt.Errorf("chorus is not running at %s", baseURL)
}

// runUI opens the Chorus dashboard in the user's browser with open. It refuses
// an address whose host is not a loopback host, because the dashboard rejects
// requests addressed to any other host. It then checks that Chorus answers:
// when nothing answers, it opens nothing and returns an error telling the
// user to run "chorus up". When
// Chorus answers, it writes the dashboard address to out before opening it,
// so the user can still open the address by hand if the browser cannot be
// launched; that failure is returned with the address.
func runUI(args []string, out io.Writer, open func(string) error) error {
	var addr string
	fs := flag.NewFlagSet("chorus ui", flag.ContinueOnError)
	fs.StringVar(&addr, "addr", defaultListenAddr, "Chorus HTTP listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	baseURL, err := clientBaseURL(fs, addr)
	if err != nil {
		return err
	}
	dashboard, err := dashboardURL(baseURL)
	if err != nil {
		return err
	}
	if ok, _ := probeServer(baseURL); !ok {
		return fmt.Errorf("chorus is not running at %s; run 'chorus up' first", baseURL)
	}
	fmt.Fprintf(out, "Dashboard: %s\n", dashboard)
	if err := open(dashboard); err != nil {
		return fmt.Errorf("open the dashboard in your browser at %s (%w)", dashboard, err)
	}
	return nil
}

// runWatch blocks until unread Chorus messages arrive for the specified agent
// (consuming zero LLM tokens while waiting as a background command or hook),
// writes the unread wire lines to out, and exits 0. When no matching messages
// arrive before -wait elapses, a blocking runWatch prints how to rearm.
func runWatch(args []string, out io.Writer) error {
	var (
		addr            string
		agent           string
		positionalAgent string
		from            string
		wait            time.Duration
		mentionsOnly    bool
		limit           int
		codex           bool
	)
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		positionalAgent = args[0]
		args = args[1:]
	}
	fs := flag.NewFlagSet("chorus watch", flag.ContinueOnError)
	fs.StringVar(&addr, "addr", defaultListenAddr, "Chorus HTTP listen address")
	fs.StringVar(&agent, "agent", "", "Your agent handle (e.g. 'api' or '@api')")
	fs.StringVar(&from, "from", "", "Optional '#channel' filter")
	fs.DurationVar(&wait, "wait", defaultWatchWait, "Maximum duration to wait for unread messages (0s for instant hook check)")
	fs.BoolVar(&mentionsOnly, "mentions", true, "Only wake on direct messages, @agent/@all mentions, or replies to your messages")
	fs.IntVar(&limit, "limit", 20, "Maximum unread messages to drain per target")
	fs.BoolVar(&codex, "codex", false, "Wake this local Codex session for a direct message, mention, or reply after its turn ends")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if positionalAgent != "" {
		if agent != "" {
			return errors.New("chorus watch cannot specify both positional <agent> and -agent")
		}
		if fs.NArg() > 0 {
			return fmt.Errorf("unexpected argument %q", fs.Arg(0))
		}
		agent = positionalAgent
	} else if fs.NArg() > 0 {
		if agent != "" || fs.NArg() > 1 {
			return fmt.Errorf("unexpected argument %q", fs.Arg(0))
		}
		agent = fs.Arg(0)
	}

	agent = strings.TrimPrefix(strings.TrimSpace(agent), "@")
	if agent == "" {
		return errors.New("chorus watch requires <agent> (e.g. 'chorus watch api')")
	}
	if wait < 0 {
		return errors.New("-wait must not be negative")
	}
	if limit < 1 || limit > 50 {
		return errors.New("-limit must be between 1 and 50")
	}

	baseURL, err := clientBaseURL(fs, addr)
	if err != nil {
		return err
	}
	parsedURL, err := url.Parse(baseURL)
	if err != nil {
		return fmt.Errorf("parse chorus address %q: %w", addr, err)
	}
	var rearmAddr string
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "addr" {
			rearmAddr = addr
		}
	})
	rearmCommand := formatWatchRearmCommand(agent, from, rearmAddr, wait, limit, mentionsOnly)

	// A broken stdout pipe still reports EPIPE. A broken HTTP connection can
	// also send SIGPIPE and must go through the normal reconnect path.
	if !signal.Ignored(syscall.SIGPIPE) {
		signal.Ignore(syscall.SIGPIPE)
		defer signal.Reset(syscall.SIGPIPE)
	}
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	watchCtx, stopOutputWatch := watchOutputContext(sigCtx, out)
	defer stopOutputWatch()

	if codex {
		if wait == 0 || !mentionsOnly || limit != 20 {
			return errors.New("chorus watch -codex requires a positive -wait and only accepts the default -mentions and -limit")
		}
		rearmCommand += " -codex"
		return runCodexWatch(watchCtx, parsedURL, agent, from, wait, rearmCommand, out)
	}
	rearm := "! watch: " + watchhint.Instruction(rearmCommand)

	deadline := time.Now().Add(wait)
	var (
		retryDeadline time.Time
		watchedOnce   bool
	)
	for {
		chunkSec := 0
		if wait > 0 {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return writeWatchOutput(out, rearm)
			}
			chunkSec = max(1, int(remaining.Round(time.Second).Seconds()))
			if chunkSec > maxReadWaitSec {
				chunkSec = maxReadWaitSec
			}
		}

		fresh := !watchedOnce && chunkSec > 0
		delivery, err := collectWatch(watchCtx, parsedURL, agent, from, chunkSec, limit, mentionsOnly, fresh)
		if watchCtx.Err() != nil {
			return nil
		}
		if err != nil {
			if errors.Is(err, errWatchUnsupported) {
				return err
			}
			inUse := watchInUse(err)
			callerError := isWatchCallerError(err) && !inUse
			if callerError && watchedOnce {
				return nil
			}
			if wait == 0 || callerError {
				return err
			}
			if watchLeaseLost(err) {
				// The server answered and ended a wait whose lease lapsed, for
				// example while the computer slept. A lost lease takes at least
				// the lease time or a new join, so the next wait starts at once.
				// -wait still bounds the command, and no earlier disconnect
				// counts against the reconnect window any more.
				retryDeadline = time.Time{}
				continue
			}
			now := time.Now()
			if retryDeadline.IsZero() {
				// A fresh command may have arrived just after its predecessor
				// stopped. A live predecessor keeps renewing its lease.
				retryFor := watchReconnectWindow
				if inUse {
					retryFor = chorus.WatchLeaseTime
				}
				retryDeadline = now.Add(retryFor)
			}
			retryLimit := retryDeadline
			if deadline.Before(retryLimit) {
				retryLimit = deadline
			}
			sleepDur := min(watchReconnectBackoff, time.Until(retryLimit))
			if sleepDur <= 0 {
				return err
			}
			select {
			case <-watchCtx.Done():
				return nil
			case <-time.After(sleepDur):
				if !time.Now().Before(deadline) {
					return err
				}
				continue
			}
		}
		retryDeadline = time.Time{}
		watchedOnce = true
		if delivery != nil {
			text := delivery.Text
			if wait > 0 {
				text += "\n" + rearm
			}
			if err := writeWatchOutput(out, text); err != nil {
				if errors.Is(err, syscall.EPIPE) {
					return nil
				}
				return err
			}
			// Keep the printed signal from repeating even if the reader closes.
			if err := confirmWatch(sigCtx, parsedURL, &genwatch.ConfirmPayload{
				Agent:        agent,
				Confirmation: delivery.Confirmation,
			}); err != nil {
				return fmt.Errorf(
					"warning: the watch signal printed but could not be confirmed (%w); the next watch may repeat it",
					err,
				)
			}
			return nil
		}
		if wait == 0 {
			return nil
		}
		if !time.Now().Before(deadline) {
			return writeWatchOutput(out, rearm)
		}
	}
}

// writeWatchOutput sends the signal or next command to the listening client.
func writeWatchOutput(out io.Writer, text string) error {
	if _, err := fmt.Fprintln(out, text); err != nil {
		return fmt.Errorf("write watch output: %w", err)
	}
	return nil
}

// formatWatchRearmCommand renders the exact "chorus watch" command string an
// agent should run to re-arm its background watcher after a one-shot wakeup.
func formatWatchRearmCommand(
	agent, from, addr string, wait time.Duration, limit int, mentionsOnly bool,
) string {
	var b strings.Builder
	b.WriteString("chorus watch ")
	b.WriteString(agent)
	if addr != "" {
		b.WriteString(" -addr '")
		b.WriteString(strings.ReplaceAll(addr, "'", "'\\''"))
		b.WriteByte('\'')
	}
	if from != "" {
		b.WriteString(" -from '")
		b.WriteString(from)
		b.WriteByte('\'')
	}
	if !mentionsOnly {
		b.WriteString(" -mentions=false")
	}
	if limit != 20 {
		b.WriteString(" -limit ")
		b.WriteString(strconv.Itoa(limit))
	}
	if wait != defaultWatchWait {
		waitStr := wait.String()
		if wait >= time.Minute && wait%time.Minute == 0 {
			waitStr = strings.TrimSuffix(waitStr, "0s")
		}
		if wait >= time.Hour && wait%time.Hour == 0 {
			waitStr = strings.TrimSuffix(waitStr, "0m")
		}
		b.WriteString(" -wait ")
		b.WriteString(waitStr)
	}
	return b.String()
}

// startBackgroundService uses a reachable user service manager when it can
// start Chorus without storing a password. An unavailable manager selects
// detached startup before any service registration is written.
func startBackgroundService(homeDir, exePath string, cfg serverConfig) error {
	stateDir := filepath.Join(homeDir, ".chorus")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return fmt.Errorf("create %s: %w", stateDir, err)
	}

	if cfg.redisPassword == "" {
		ctx, cancel := context.WithTimeout(context.Background(), serviceStopTimeout)
		defer cancel()
		switch runtime.GOOS {
		case "darwin":
			job := fmt.Sprintf("gui/%d/%s", os.Getuid(), launchdLabel)
			if err := exec.CommandContext(ctx, "launchctl", "print", job).Run(); err == nil || launchdAbsent(err) {
				return startLaunchdService(ctx, homeDir, stateDir, exePath, cfg)
			}
		case "linux":
			if err := exec.CommandContext(ctx, "systemctl", "--user", "show", "--property=Version").Run(); err == nil {
				return startSystemdService(ctx, homeDir, exePath, cfg)
			}
		}
	}
	return startDetachedProcess(stateDir, exePath, cfg)
}

// saveServeArgs records the flags of the server that runUp just started in
// ~/.chorus/chorus.args, so later "chorus up" and "chorus update" runs restart
// Chorus with the same flags. The Redis password is never recorded.
func saveServeArgs(homeDir string, cfg serverConfig) error {
	raw, err := json.Marshal(buildServeArgs(cfg)[1:])
	if err != nil {
		return fmt.Errorf("encode server flags: %w", err)
	}
	path := filepath.Join(homeDir, ".chorus", serveArgsFile)
	if err := writeBackgroundState(path, append(raw, '\n')); err != nil {
		return fmt.Errorf("save server flags to %s: %w", path, err)
	}
	return nil
}

// loadServeArgs returns the server flags saveServeArgs recorded (for example
// ["-addr", "127.0.0.1:9440", "-redis-addr", "127.0.0.1:6379", ...]), or nil
// when Chorus was never started by "chorus up" or "chorus down" cleared them.
// A file that is not a JSON array of strings is reported with its path.
func loadServeArgs(homeDir string) ([]string, error) {
	path := filepath.Join(homeDir, ".chorus", serveArgsFile)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read saved server flags %s: %w", path, err)
	}
	var args []string
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, fmt.Errorf("read saved server flags %s: %w (repair the file to recover the managed address)", path, err)
	}
	if args == nil {
		return nil, fmt.Errorf("read saved server flags %s: expected an array of strings (repair the file to recover the managed address)", path)
	}
	return args, nil
}

// serviceExecutable returns the path runUp records in the launchd plist,
// systemd unit, or detached command line for the binary at exePath. For a
// Homebrew install it is Homebrew's stable bin/chorus link (such as
// /home/linuxbrew/.linuxbrew/bin/chorus) instead of the versioned Cellar path
// os.Executable resolves to on Linux, which "brew upgrade" deletes. A server
// updated in place by POST /update keeps its service file, so the file must
// keep naming a binary that exists after the next crash or reboot.
func serviceExecutable(exePath string) string {
	realExe, err := filepath.EvalSymlinks(exePath)
	if err != nil {
		return exePath
	}
	if prefix, ok := homebrewPrefix(realExe); ok {
		return filepath.Join(prefix, "bin", "chorus")
	}
	return exePath
}

// buildServeArgs constructs the CLI argument list for "chorus serve" from cfg,
// excluding redisPassword so credentials are never exposed in process tables or
// service unit files. Every other setting is listed, even when empty (such as
// "-origins=", one argument so a systemd unit never needs an empty quoted
// argument), so the list fully overrides flags saved by an earlier
// "chorus up": a restart through "up" with these arguments never brings back
// a saved -origins the server no longer uses.
func buildServeArgs(cfg serverConfig) []string {
	return []string{
		"serve",
		"-addr", cfg.addr,
		"-redis-addr", cfg.redisAddr,
		"-redis-db", strconv.Itoa(cfg.redisDB),
		"-swarm-ttl", cfg.swarmTTL.String(),
		"-stream-max-len", strconv.Itoa(cfg.streamMaxLen),
		"-online-window", cfg.onlineWindow.String(),
		"-origins=" + cfg.origins,
	}
}

// daemonPathEnv returns a PATH string that includes standard package-manager
// binary directories so auto-started redis-server or docker binaries are found.
func daemonPathEnv() string {
	pathEnv := os.Getenv("PATH")
	if pathEnv == "" {
		return "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"
	}
	if !strings.Contains(pathEnv, "/opt/homebrew/bin") {
		pathEnv = pathEnv + ":/opt/homebrew/bin:/usr/local/bin"
	}
	return pathEnv
}

// xmlEscape returns the XML-escaped representation of s for plist generation.
func xmlEscape(s string) string {
	var buf bytes.Buffer
	_ = xml.EscapeText(&buf, []byte(s))
	return buf.String()
}

// startLaunchdService writes and loads a macOS LaunchAgent plist for Chorus.
func startLaunchdService(ctx context.Context, homeDir, stateDir, exePath string, cfg serverConfig) error {
	agentsDir := filepath.Join(homeDir, "Library", "LaunchAgents")
	if err := os.MkdirAll(agentsDir, 0o755); err != nil {
		return err
	}
	plistPath := filepath.Join(agentsDir, launchdLabel+".plist")
	logPath := filepath.Join(stateDir, "chorus.log")

	var argItems strings.Builder
	argItems.WriteString("\t\t<string>" + xmlEscape(exePath) + "</string>\n")
	for _, arg := range buildServeArgs(cfg) {
		argItems.WriteString("\t\t<string>" + xmlEscape(arg) + "</string>\n")
	}

	plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>%s</string>
	<key>ProgramArguments</key>
	<array>
%s	</array>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PATH</key>
		<string>%s</string>
	</dict>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>StandardOutPath</key>
	<string>%s</string>
	<key>StandardErrorPath</key>
	<string>%s</string>
</dict>
</plist>
`, xmlEscape(launchdLabel), argItems.String(), xmlEscape(daemonPathEnv()), xmlEscape(logPath), xmlEscape(logPath))

	if err := os.WriteFile(plistPath, []byte(plist), 0o644); err != nil {
		return err
	}
	if out, err := exec.CommandContext(ctx, "launchctl", "load", "-w", plistPath).CombinedOutput(); err != nil {
		return fmt.Errorf("launchctl load: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// startSystemdService writes and enables a Linux systemd user unit for Chorus.
func startSystemdService(ctx context.Context, homeDir, exePath string, cfg serverConfig) error {
	unitDir := filepath.Join(homeDir, ".config", "systemd", "user")
	if err := os.MkdirAll(unitDir, 0o755); err != nil {
		return err
	}
	unitPath := filepath.Join(unitDir, systemdUnitName)

	quotedArgs := make([]string, 0, 12)
	quotedArgs = append(quotedArgs, strconv.Quote(exePath))
	for _, arg := range buildServeArgs(cfg) {
		quotedArgs = append(quotedArgs, strconv.Quote(arg))
	}

	unit := fmt.Sprintf(`[Unit]
Description=Chorus Multi-Agent Coordination MCP Server
After=network.target

[Service]
Environment="PATH=%s"
ExecStart=%s
Restart=on-failure
RestartSec=2

[Install]
WantedBy=default.target
`, daemonPathEnv(), strings.Join(quotedArgs, " "))

	if err := os.WriteFile(unitPath, []byte(unit), 0o644); err != nil {
		return err
	}
	if err := exec.CommandContext(ctx, "systemctl", "--user", "daemon-reload").Run(); err != nil {
		return err
	}
	if err := exec.CommandContext(ctx, "systemctl", "--user", "enable", "--now", systemdUnitName).Run(); err != nil {
		return err
	}
	return nil
}

// startDetachedProcess spawns "chorus serve" in a new process group in the
// background and records its PID in ~/.chorus/chorus.pid.
func startDetachedProcess(stateDir, exePath string, cfg serverConfig) error {
	logPath := filepath.Join(stateDir, "chorus.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open log file %s: %w", logPath, err)
	}
	defer func() {
		_ = logFile.Close()
	}()

	cmd := exec.Command(exePath, buildServeArgs(cfg)...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	env := os.Environ()
	if cfg.redisPassword != "" {
		env = append(env, "REDIS_PASSWORD="+cfg.redisPassword)
	}
	cmd.Env = env
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start background chorus process: %w", err)
	}
	process := detachedProcess{
		Address:  cfg.addr,
		PID:      cmd.Process.Pid,
		Identity: processIdentity(cmd.Process.Pid),
	}
	if err := writeDetachedProcess(stateDir, process); err != nil {
		// This command still owns the child handle. Stop the child and reap
		// it before returning so it cannot serve without a stop record.
		killErr := cmd.Process.Kill()
		waitErr := cmd.Wait()
		if errors.Is(killErr, os.ErrProcessDone) {
			killErr = nil
		}
		var exited *exec.ExitError
		if errors.As(waitErr, &exited) {
			waitErr = nil
		}
		return errors.Join(err, killErr, waitErr)
	}
	return cmd.Process.Release()
}

// callMCPTool invokes a Chorus MCP tool over HTTP JSON-RPC at baseURL/mcp and
// returns its plain-text wire result.
func callMCPTool(
	ctx context.Context,
	baseURL *url.URL,
	name string,
	toolArgs map[string]any,
	timeout time.Duration,
) (string, error) {
	rawArgs, err := json.Marshal(toolArgs)
	if err != nil {
		return "", fmt.Errorf("marshal %s arguments: %w", name, err)
	}

	httpClient := &http.Client{Timeout: timeout}
	mcpClient := genmcpchorusclient.NewClient(
		baseURL.Scheme,
		baseURL.Host,
		httpClient,
		goahttp.RequestEncoder,
		goahttp.ResponseDecoder,
		false,
	)
	resAny, err := mcpClient.ToolsCall()(ctx, &genmcpchorus.ToolsCallPayload{
		Name:      name,
		Arguments: rawArgs,
	})
	if err != nil {
		return "", fmt.Errorf("call chorus %s at %s/mcp: %w", name, baseURL.String(), err)
	}
	res := resAny.(*genmcpchorus.ToolsCallResult)
	complete, ok := res.Outcome.AsComplete()
	if !ok {
		return "", fmt.Errorf("unexpected streaming outcome from chorus %s", name)
	}
	if complete.IsError != nil && *complete.IsError {
		errText := "tool call failed"
		if len(complete.Content) > 0 && complete.Content[0].Text != nil {
			errText = *complete.Content[0].Text
		}
		if strings.Contains(errText, context.Canceled.Error()) {
			return "", errors.New(errText)
		}
		return "", fmt.Errorf("tool error: %s", errText)
	}
	if len(complete.Content) == 0 || complete.Content[0].Text == nil {
		return "", nil
	}
	return *complete.Content[0].Text, nil
}

// localBaseURL normalizes a listen address (such as ":9440" or "127.0.0.1:9440")
// into an HTTP base URL ("http://localhost:9440"). An address without a host/port
// separator or port is an error; it never selects another server instead.
func localBaseURL(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("parse Chorus listen address: %w", err)
	}
	if port == "" {
		return "", errors.New("Chorus listen address requires a port")
	}
	if host == "" || host == "0.0.0.0" || host == "::" || host == "127.0.0.1" || host == "::1" {
		host = "localhost"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}

// probeServer checks readiness using the same HTTP routing as ordinary CLI
// requests. Stop decisions use probeManagedDaemon to identify a listener directly.
func probeServer(baseURL string) (bool, string) {
	health := readDaemonHealth(&http.Client{Timeout: healthProbeTimeout}, baseURL)
	if !health.ready {
		return false, ""
	}
	return true, health.version
}

// directDaemonProbeClient bounds version and identity requests to the
// endpoint being considered for replacement, without a proxy or redirect.
func directDaemonProbeClient() *http.Client {
	return &http.Client{
		Timeout:       daemonProbeTimeout,
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// legacyDaemonResponds identifies the older Chorus server releases whose
// health response had no version header. A generic HTTP health response is
// insufficient to identify a Chorus daemon.
func legacyDaemonResponds(baseURL string) bool {
	origin, err := url.Parse(baseURL)
	if err != nil {
		return false
	}
	client := genmcpchorusclient.NewClient(origin.Scheme, origin.Host, directDaemonProbeClient(),
		goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
	result, err := client.ServerDiscover()(context.Background(), &genmcpchorus.DiscoverPayload{})
	if err != nil {
		return false
	}
	var metadata struct {
		ServerInfo struct {
			Name string `json:"name"`
		} `json:"io.modelcontextprotocol/serverInfo"`
	}
	return json.Unmarshal(result.(*genmcpchorus.DiscoverResult).Meta, &metadata) == nil &&
		metadata.ServerInfo.Name == "chorus"
}

// writeEndpoints writes the running Chorus version and the two addresses a
// user needs: the dashboard to open in a browser and the MCP endpoint that
// agents use. An unknown version (an older server without the version
// header) is omitted. The dashboard answers only requests addressed to a
// loopback host, so for any other host it says the dashboard is unavailable
// there instead of printing an address that would be rejected.
func writeEndpoints(out io.Writer, version, baseURL string) {
	if version != "" {
		fmt.Fprintf(out, "Chorus v%s is running\n", version)
	} else {
		fmt.Fprintln(out, "Chorus is running")
	}
	if dashboard, err := dashboardURL(baseURL); err == nil {
		fmt.Fprintf(out, "  Dashboard: %s\n", dashboard)
	} else {
		fmt.Fprintf(out, "  Dashboard: unavailable (%v)\n", err)
	}
	fmt.Fprintf(out, "  MCP:       %s/mcp\n", baseURL)
}

// dashboardURL returns the dashboard address for a Chorus base URL built by
// localBaseURL. It returns an error when the host is not a loopback host,
// because the dashboard rejects requests addressed to any other host.
func dashboardURL(baseURL string) (string, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return "", fmt.Errorf("parse %s: %w", baseURL, err)
	}
	if !chorus.IsLoopbackHost(u.Host) {
		return "", fmt.Errorf("the dashboard only accepts localhost; it is not reachable at %s", u.Host)
	}
	return baseURL + "/", nil
}

// openBrowser opens url in the default browser with the platform's own opener
// ("open" on macOS, "xdg-open" on Linux). Other platforms return an error so
// the caller can tell the user to open the printed address by hand.
func openBrowser(url string) error {
	var name string
	switch runtime.GOOS {
	case "darwin":
		name = "open"
	case "linux":
		name = "xdg-open"
	default:
		return fmt.Errorf("no browser opener for %s", runtime.GOOS)
	}
	if out, err := exec.Command(name, url).CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w (%s)", name, err, strings.TrimSpace(string(out)))
	}
	return nil
}

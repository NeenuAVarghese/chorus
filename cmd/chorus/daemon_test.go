package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goadesign/chorus/chorus"
	genchorus "github.com/goadesign/chorus/gen/chorus"
	"github.com/goadesign/chorus/skills"
)

// fakeChorus starts an HTTP server that answers GET /healthz like a running
// Chorus of the given version and returns its host:port. It lets "chorus up"
// and "chorus ui" tests find an already-running server without starting a
// launchd or systemd service.
func fakeChorus(t *testing.T, version string) string {
	t.Helper()
	return fakeChorusHealth(t, version, http.StatusOK)
}

// fakeChorusHealth serves the version header even when Redis is unavailable.
func fakeChorusHealth(t *testing.T, version string, status int) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("X-Chorus-Version", version)
		if status == http.StatusServiceUnavailable {
			select {
			case <-time.After(550 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return u.Host
}

// TestRunUpSetsUpAgentsAndPrintsEndpoints verifies that "chorus up" registers
// Chorus with the coding agents found in HOME before confirming the server,
// prints the dashboard and MCP addresses, skips setup when CHORUS_NO_SETUP=1,
// and stops with an actionable error when a configuration cannot be updated.
// Every case finds an already-running server of the current version, so no OS
// service is started.
func TestRunUpSetsUpAgentsAndPrintsEndpoints(t *testing.T) {
	host := fakeChorus(t, genchorus.APIVersion)
	port := host[strings.LastIndex(host, ":")+1:]
	endpoints := fmt.Sprintf("Chorus v%s is running\n  Dashboard: http://localhost:%s/\n  MCP:       http://localhost:%s/mcp\n", genchorus.APIVersion, port, port)

	cases := []struct {
		name      string
		noSetup   bool
		claudeCfg string
		wantErr   string
		wantSetup bool
		// herdr detects a Herdr installation inside the temporary home.
		herdr bool
		// herdrBlocked makes the install destination a file to exercise recovery.
		herdrBlocked bool
		// newerAtSavedAddress leaves a different healthy server at the saved address.
		newerAtSavedAddress bool
	}{
		{name: "setup then endpoints", wantSetup: true},
		{name: "setup includes Herdr launcher", wantSetup: true, herdr: true},
		{name: "Herdr install failure stops up", herdr: true, herdrBlocked: true, wantErr: "install Chorus launcher in Herdr"},
		{name: "CHORUS_NO_SETUP skips setup", noSetup: true},
		{name: "reuse running version without replacing saved service", newerAtSavedAddress: true, wantSetup: true},
		{name: "unreadable config stops up", claudeCfg: "{not json", wantErr: "CHORUS_NO_SETUP=1"},
		{name: "null config stops up", claudeCfg: "null", wantErr: "CHORUS_NO_SETUP=1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("CLAUDE_CONFIG_DIR", "")
			t.Setenv("COPILOT_HOME", "")
			t.Setenv("HERDR_APP_HOME", "")
			t.Setenv("PATH", t.TempDir())
			if tc.noSetup {
				t.Setenv("CHORUS_NO_SETUP", "1")
			} else {
				t.Setenv("CHORUS_NO_SETUP", "")
			}
			require.NoError(t, os.MkdirAll(filepath.Join(home, ".claude"), 0o755))
			if tc.herdr {
				require.NoError(t, os.MkdirAll(filepath.Join(home, ".config", "herdr-app"), 0o755))
				if tc.herdrBlocked {
					require.NoError(t, os.MkdirAll(filepath.Join(home, ".config", "herdr-app", "mods"), 0o755))
					require.NoError(t, os.WriteFile(filepath.Join(home, ".config", "herdr-app", "mods", "chorus-launcher"), []byte("blocked"), 0o600))
				}
			}
			if tc.claudeCfg != "" {
				require.NoError(t, os.WriteFile(filepath.Join(home, ".claude.json"), []byte(tc.claudeCfg), 0o644))
			}
			if tc.newerAtSavedAddress {
				newerAddr := fakeChorus(t, "999.0.0")
				require.NoError(t, os.Mkdir(filepath.Join(home, ".chorus"), 0o700))
				require.NoError(t, saveServeArgs(home, serverConfig{addr: newerAddr}))
			}

			var out bytes.Buffer
			err := runUp([]string{"-addr", host}, &out)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				assert.NotContains(t, out.String(), "Dashboard:")
				if tc.herdrBlocked {
					assert.Contains(t, err.Error(), filepath.Join(home, ".config", "herdr-app", "mods", "chorus-launcher"))
					assert.Contains(t, err.Error(), "rerun chorus up")
					assert.NotContains(t, err.Error(), "register Chorus with your coding agents:")
				}
				return
			}
			require.NoError(t, err)
			skill := filepath.Join(home, ".claude", "skills", "chorus", "SKILL.md")
			if tc.wantSetup {
				var launcherHint string
				if tc.herdr {
					launcherHint = fmt.Sprintf("Installed Chorus launcher in %s\nOpen it from a project terminal: herdr-app do mod.open --name chorus-launcher\n", filepath.Join(home, ".config", "herdr-app", "mods", "chorus-launcher"))
					if runtime.GOOS == "darwin" {
						launcherHint = "Herdr keyboard file is missing; open Herdr and rerun chorus setup -global to add the shortcut.\n" + launcherHint
					}
					assert.FileExists(t, filepath.Join(home, ".config", "herdr-app", "mods", "chorus-launcher", "main.js"))
					assert.NoFileExists(t, filepath.Join(home, ".config", "herdr-app", "keys.json"))
				}
				assert.Regexp(t, `^Registered Chorus with your coding agents \(\d+ files\)\n`+regexp.QuoteMeta(launcherHint+endpoints)+`$`, out.String())
				raw, readErr := os.ReadFile(skill)
				require.NoError(t, readErr)
				assert.Equal(t, skills.ChorusSkillMD, raw)
				return
			}
			assert.Equal(t, endpoints, out.String())
			assert.NoFileExists(t, skill)
		})
	}
}

// TestRunUpKeepsNewerDaemon ensures neither client setup nor the service
// manager is invoked when up would replace a newer daemon.
func TestRunUpKeepsNewerDaemon(t *testing.T) {
	version, err := parseVersion(genchorus.APIVersion)
	require.NoError(t, err)
	newerVersion := fmt.Sprintf("%d.%d.%d", version[0], version[1], version[2]+1)

	for _, tc := range []struct {
		name     string
		status   int
		alias    bool
		moving   bool
		detached bool
		noSetup  string
	}{
		{name: "saved address", status: http.StatusOK},
		{name: "loopback alias", status: http.StatusOK, alias: true, noSetup: "1"},
		{name: "moving a saved service", status: http.StatusOK, moving: true},
		{name: "moving a detached service", status: http.StatusOK, moving: true, detached: true},
		{name: "unready at the saved address", status: http.StatusServiceUnavailable},
		{name: "unready at the previous address", status: http.StatusServiceUnavailable, moving: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newerAddr := fakeChorusHealth(t, newerVersion, tc.status)
			var args []string
			switch {
			case tc.alias:
				_, port, err := net.SplitHostPort(newerAddr)
				require.NoError(t, err)
				args = []string{"-addr", net.JoinHostPort("localhost", port)}
			case tc.moving:
				args = []string{"-addr", unusedAddr(t)}
			}
			home, bin := t.TempDir(), t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("PATH", bin)
			t.Setenv("CLAUDE_CONFIG_DIR", "")
			t.Setenv("COPILOT_HOME", "")
			t.Setenv("HERDR_APP_HOME", "")
			t.Setenv("CHORUS_NO_SETUP", tc.noSetup)
			for _, program := range []string{"launchctl", "systemctl"} {
				writeExecutable(t, filepath.Join(bin, program), []byte("#!/bin/sh\n: > \"$HOME/manager-called\"\nexit 1\n"))
			}
			require.NoError(t, os.Mkdir(filepath.Join(home, ".claude"), 0o700))
			const clientConfig = `{"mcpServers":{}}`
			configPath := filepath.Join(home, ".claude.json")
			require.NoError(t, os.WriteFile(configPath, []byte(clientConfig), 0o600))
			stateDir := filepath.Join(home, ".chorus")
			require.NoError(t, os.Mkdir(stateDir, 0o700))
			savedAddr := newerAddr
			var child detachedProcess
			if tc.detached {
				savedAddr = unusedAddr(t)
				child = detachedProcess{Address: newerAddr, PID: 2147483647, Identity: "test identity"}
				require.NoError(t, writeDetachedProcess(stateDir, child))
			}
			require.NoError(t, saveServeArgs(home, serverConfig{addr: savedAddr}))
			savedArgs, err := loadServeArgs(home)
			require.NoError(t, err)

			var out bytes.Buffer
			err = runUp(args, &out)
			assert.ErrorContains(t, err, "Chorus v"+newerVersion+" is running at http://"+newerAddr)
			assert.ErrorContains(t, err, "this executable is v"+genchorus.APIVersion)
			assert.Empty(t, out.String())
			assert.NoFileExists(t, filepath.Join(home, "manager-called"))
			config, err := os.ReadFile(configPath)
			require.NoError(t, err)
			assert.Equal(t, clientConfig, string(config))
			currentArgs, err := loadServeArgs(home)
			require.NoError(t, err)
			assert.Equal(t, savedArgs, currentArgs)
			process, err := readDetachedProcess(home)
			require.NoError(t, err)
			assert.Equal(t, child, process)
		})
	}
}

// TestRunUpProbesManagedLoopbackFamily binds separate HTTP stand-ins to the
// same IPv4 and IPv6 port. The managed address determines the version that
// can authorize replacement, while localhost must consider both families.
func TestRunUpProbesManagedLoopbackFamily(t *testing.T) {
	version, err := parseVersion(genchorus.APIVersion)
	require.NoError(t, err)
	newer := fmt.Sprintf("%d.%d.%d", version[0], version[1], version[2]+1)
	for _, family := range []string{"tcp4", "tcp6"} {
		t.Run(family, func(t *testing.T) {
			ipv4, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			port := strconv.Itoa(ipv4.Addr().(*net.TCPAddr).Port)
			ipv6, err := net.Listen("tcp6", net.JoinHostPort("::1", port))
			if err != nil {
				assert.NoError(t, ipv4.Close())
				t.Skipf("a separate IPv6 listener is unavailable: %v", err)
			}
			var managed string
			for _, listener := range []net.Listener{ipv4, ipv6} {
				serverVersion := genchorus.APIVersion
				if (listener == ipv4) == (family == "tcp4") {
					managed, serverVersion = listener.Addr().String(), newer
				}
				server := &httptest.Server{
					Listener: listener,
					Config: &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("X-Chorus-Version", serverVersion)
						w.WriteHeader(http.StatusOK)
					})},
				}
				server.Start()
				t.Cleanup(server.Close)
			}
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("PATH", t.TempDir())
			t.Setenv("CHORUS_NO_SETUP", "1")
			require.NoError(t, os.Mkdir(filepath.Join(home, ".chorus"), 0o700))
			require.NoError(t, saveServeArgs(home, serverConfig{addr: managed}))
			for _, args := range [][]string{nil, {"-addr", net.JoinHostPort("localhost", port)}} {
				var out bytes.Buffer
				assert.ErrorContains(t, runUp(args, &out), "Chorus v"+newer+" is running")
				assert.Empty(t, out.String())
			}
		})
	}
}

// TestDownRequiresFreeAddress uses real sockets because an open TCP listener
// may speak HTTP, answer unhealthy, or accept no requests at all. No system
// service is loaded by these tests.
func TestDownRequiresFreeAddress(t *testing.T) {
	for _, name := range []string{"foreign TCP listener", "Chorus with Redis unavailable"} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("PATH", t.TempDir())
			stateDir := filepath.Join(home, ".chorus")
			require.NoError(t, os.Mkdir(stateDir, 0o700))
			var addr string
			var stop func()
			if name == "Chorus with Redis unavailable" {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("X-Chorus-Version", genchorus.APIVersion)
					w.WriteHeader(http.StatusServiceUnavailable)
				}))
				addr, stop = srv.Listener.Addr().String(), srv.Close
			} else {
				listener, err := net.Listen("tcp4", "127.0.0.1:0")
				require.NoError(t, err)
				addr = listener.Addr().String()
				stop = func() { assert.NoError(t, listener.Close()) }
			}
			t.Cleanup(func() {
				if stop != nil {
					stop()
				}
			})
			require.NoError(t, saveServeArgs(home, serverConfig{addr: addr}))
			settings := filepath.Join(stateDir, "chorus.args")
			before := mustReadFile(t, settings)
			var out bytes.Buffer
			err := dispatch([]string{"down"}, &out)
			require.ErrorContains(t, err, addr)
			assert.NotContains(t, out.String(), "Chorus stopped")
			assert.Equal(t, before, mustReadFile(t, settings))

			stop()
			stop = nil
			require.NoError(t, dispatch([]string{"down"}, &out))
			assert.Equal(t, "Chorus stopped\n", out.String())
			assert.NoFileExists(t, settings)
		})
	}
}

// TestDownKeepsSettingsWhenManagerFails exercises an installed job without
// calling the real service manager or changing a user registration.
func TestDownKeepsSettingsWhenManagerFails(t *testing.T) {
	home, commands := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", commands)
	var manager, registration string
	switch runtime.GOOS {
	case "darwin":
		manager = "launchctl"
		registration = filepath.Join(home, "Library", "LaunchAgents", "design.goa.chorus.plist")
	case "linux":
		manager = "systemctl"
		registration = filepath.Join(home, ".config", "systemd", "user", "chorus.service")
	default:
		t.Skip("platform has no user service manager")
	}
	writeExecutable(t, filepath.Join(commands, manager), []byte("#!/bin/sh\necho 'manager unavailable' >&2\nexit 1\n"))
	require.NoError(t, os.MkdirAll(filepath.Dir(registration), 0o700))
	require.NoError(t, os.WriteFile(registration, []byte("registered"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(home, ".chorus"), 0o700))
	addr := unusedAddr(t)
	require.NoError(t, saveServeArgs(home, serverConfig{addr: addr}))
	var out bytes.Buffer
	err := dispatch([]string{"down"}, &out)
	require.ErrorContains(t, err, "manager unavailable")
	assert.ErrorContains(t, err, addr)
	assert.Empty(t, out.String())
	assert.FileExists(t, registration)
	assert.FileExists(t, filepath.Join(home, ".chorus", "chorus.args"))
}

// TestStopWithoutReachableManager covers a host where the service manager
// cannot be queried and Chorus registered no job with it, such as Linux
// without a systemd user session. Only an identity record, or no record and
// no saved flags, show that no manager owns the server.
func TestStopWithoutReachableManager(t *testing.T) {
	const recovery = "Retry from a session that can query your user service manager"
	cases := []struct {
		name string
		// record is "identity" for a record that up writes for a running
		// child, "running" or "exited" for a bare PID record of such a
		// process, "dangling link" for a record link whose target is
		// missing, or "" for no record.
		record string
		// saved is "file" for saved server flags, as an earlier up writes,
		// "dangling link" for a settings link whose target is missing, or ""
		// for none.
		saved string
		// inUse starts a server at the address.
		inUse bool
		// want is the expected error text, or "" when the stop succeeds.
		want string
	}{
		{name: "identity record", record: "identity", saved: "file"},
		{name: "bare PID of a running process", record: "running", saved: "file", want: recovery},
		{name: "bare PID of an exited process", record: "exited", saved: "file", want: recovery},
		{name: "bare PID of an exited process without saved flags", record: "exited", want: recovery},
		{name: "saved flags only, as for a loaded job whose file was removed", saved: "file", want: recovery},
		{name: "dangling settings link only", saved: "dangling link", want: recovery},
		{name: "dangling record link only", record: "dangling link", want: recovery},
		{name: "first start at a free address"},
		{name: "first start at an address in use", inUse: true, want: "still in use"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := unreachableManagerHome(t)
			stateDir := filepath.Join(home, ".chorus")
			addr := unusedAddr(t)
			if tc.inUse {
				addr = fakeChorus(t, genchorus.APIVersion)
			}
			switch tc.saved {
			case "file":
				require.NoError(t, saveServeArgs(home, serverConfig{addr: addr}))
			case "dangling link":
				missing := filepath.Join(t.TempDir(), "chorus.args")
				require.NoError(t, os.Symlink(missing, filepath.Join(stateDir, "chorus.args")))
			}
			record := filepath.Join(stateDir, "chorus.pid")
			switch tc.record {
			case "identity":
				pid := sleepingProcess(t, true)
				child := detachedProcess{Address: addr, PID: pid, Identity: processIdentity(pid)}
				require.NoError(t, writeDetachedProcess(stateDir, child))
			case "running", "exited":
				pid := sleepingProcess(t, tc.record == "running")
				require.NoError(t, os.WriteFile(record, fmt.Appendf(nil, "%d\n", pid), 0o600))
			case "dangling link":
				require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "chorus.pid"), record))
			}
			child, err := readDetachedProcess(home)
			require.NoError(t, err)
			err = stopBackgroundService(home, addr, child)
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
				assert.ErrorContains(t, err, addr)
				if tc.record != "" {
					_, statErr := os.Lstat(record)
					assert.NoError(t, statErr)
				}
				if tc.want == recovery {
					// A supervised 1.6.x server also wrote a bare PID, and
					// killing it by hand would only make its manager restart it.
					assert.NotContains(t, err.Error(), "stop it with kill")
					if child.PID != 0 {
						assert.ErrorContains(t, err, fmt.Sprintf("check PID %d", child.PID))
					}
				}
				return
			}
			require.NoError(t, err)
			assert.NoFileExists(t, record)
			if tc.record == "identity" {
				assert.ErrorIs(t, syscall.Kill(child.PID, 0), syscall.ESRCH)
			}
		})
	}
}

// TestUpAndDownWithoutReachableManager checks that both commands refuse
// through the shared stop and keep the saved flags.
func TestUpAndDownWithoutReachableManager(t *testing.T) {
	for _, tc := range []struct {
		// command is the chorus subcommand under test.
		command string
		// record writes a bare PID record of a running process.
		record bool
		// want is the expected error text.
		want string
	}{
		{command: "down", record: true, want: "Retry from a session that can query your user service manager"},
		{command: "up", want: "Retry from a session that can query your user service manager"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			home := unreachableManagerHome(t)
			stateDir := filepath.Join(home, ".chorus")
			addr := unusedAddr(t)
			require.NoError(t, saveServeArgs(home, serverConfig{addr: addr}))
			if tc.record {
				pid := sleepingProcess(t, true)
				require.NoError(t, os.WriteFile(filepath.Join(stateDir, "chorus.pid"), fmt.Appendf(nil, "%d\n", pid), 0o600))
			}
			var out bytes.Buffer
			err := dispatch([]string{tc.command}, &out)
			require.ErrorContains(t, err, tc.want)
			assert.ErrorContains(t, err, addr)
			assert.Empty(t, out.String())
			assert.FileExists(t, filepath.Join(stateDir, "chorus.args"))
		})
	}
}

// TestRunUpCanReplaceOlderDaemon covers both a versioned daemon and the
// older release that identifies itself through MCP. The stand-in manager
// ends the command before any service can stop or start.
func TestRunUpCanReplaceOlderDaemon(t *testing.T) {
	for _, tc := range []struct {
		name string
		addr func(*testing.T) string
	}{
		{name: "older release", addr: func(t *testing.T) string { return fakeChorus(t, "0.0.0") }},
		{name: "legacy release without a version header", addr: fakeLegacyChorus},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := unreachableManagerHome(t)
			addr := tc.addr(t)
			require.NoError(t, saveServeArgs(home, serverConfig{addr: addr}))
			var out bytes.Buffer
			err := runUp([]string{"-addr", unusedAddr(t)}, &out)
			assert.ErrorContains(t, err, "Retry from a session that can query your user service manager")
			assert.ErrorContains(t, err, addr)
			assert.Empty(t, out.String())
		})
	}
}

// fakeLegacyChorus answers health and server/discover with the contracts of
// the headerless v0.2.0 release.
func fakeLegacyChorus(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
			if _, err := fmt.Fprintln(w, "ok"); err != nil {
				t.Error(err)
			}
			return
		}
		var request struct{ ID, Method string }
		if r.Method != http.MethodPost || r.URL.Path != "/mcp" ||
			json.NewDecoder(r.Body).Decode(&request) != nil || request.Method != "server/discover" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":{"resultType":"complete","supportedVersions":["2026-07-28","2025-11-25"],"capabilities":{"tools":{}},"ttlMs":0,"cacheScope":"private","_meta":{"io.modelcontextprotocol/serverInfo":{"name":"chorus","version":"1.0.0"}}}}`, request.ID); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	return server.Listener.Addr().String()
}

// unreachableManagerHome returns a home with a state directory and a PATH
// whose launchctl or systemctl fails every query, as when the manager runs
// but this session cannot reach it. It skips platforms without a manager.
func unreachableManagerHome(t *testing.T) string {
	t.Helper()
	var manager string
	switch runtime.GOOS {
	case "darwin":
		manager = "launchctl"
	case "linux":
		manager = "systemctl"
	default:
		t.Skip("platform has no user service manager")
	}
	home, commands := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", commands)
	t.Setenv("CHORUS_NO_SETUP", "1")
	writeExecutable(t, filepath.Join(commands, manager), []byte("#!/bin/sh\necho 'Failed to connect to bus' >&2\nexit 1\n"))
	require.NoError(t, os.Mkdir(filepath.Join(home, ".chorus"), 0o700))
	return home
}

// sleepingProcess starts a child and returns its PID. A running child is
// reaped as soon as it exits and stopped when the test ends; otherwise it has
// already exited and been reaped.
func sleepingProcess(t *testing.T, running bool) int {
	t.Helper()
	cmd := exec.Command("/bin/sleep", "60")
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	stop := func() {
		if err := cmd.Process.Kill(); err != nil {
			assert.ErrorIs(t, err, os.ErrProcessDone)
		}
		var exit *exec.ExitError
		assert.ErrorAs(t, <-done, &exit)
	}
	if running {
		t.Cleanup(stop)
	} else {
		stop()
	}
	return cmd.Process.Pid
}

// TestLaunchdStopWaitsForJobRemoval models bootout returning before the job
// finishes draining. Its plist stays available until print reports no job.
func TestLaunchdStopWaitsForJobRemoval(t *testing.T) {
	commands := t.TempDir()
	t.Setenv("PATH", commands)
	state := filepath.Join(t.TempDir(), "polls")
	t.Setenv("CHORUS_TEST_LAUNCHD_POLLS", state)
	const manager = `#!/bin/sh
case "$1" in
bootout) printf '3\n' > "$CHORUS_TEST_LAUNCHD_POLLS" ;;
print)
  if [ ! -f "$CHORUS_TEST_LAUNCHD_POLLS" ]; then exit 0; fi
  IFS= read -r polls < "$CHORUS_TEST_LAUNCHD_POLLS"
  if [ "$polls" -eq 0 ]; then exit 113; fi
  printf '%s\n' "$((polls - 1))" > "$CHORUS_TEST_LAUNCHD_POLLS"
  ;;
*) exit 1 ;;
esac
`
	writeExecutable(t, filepath.Join(commands, "launchctl"), []byte(manager))
	plist := filepath.Join(t.TempDir(), "chorus.plist")
	require.NoError(t, os.WriteFile(plist, []byte("registered"), 0o600))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, stopLaunchd(ctx, plist, true))
	assert.NoFileExists(t, plist)
	assert.Equal(t, "0\n", string(mustReadFile(t, state)))
}

// TestDownRequiresDetachedProcessIdentity starts one owned child per case.
// It checks both the stop through a listener gap and that an old PID alone
// cannot authorize a signal, which a fake HTTP server cannot prove.
func TestDownRequiresDetachedProcessIdentity(t *testing.T) {
	for _, name := range []string{"verified child without a listener", "legacy PID without a listener", "legacy PID at an occupied address"} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("PATH", t.TempDir())
			stateDir := filepath.Join(home, ".chorus")
			require.NoError(t, os.Mkdir(stateDir, 0o700))
			ctx, cancel := context.WithCancel(t.Context())
			cmd := exec.CommandContext(ctx, "/bin/sleep", "60")
			require.NoError(t, cmd.Start())
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			t.Cleanup(func() {
				cancel()
				if done != nil {
					select {
					case <-done:
					case <-time.After(time.Second):
						t.Error("test child did not exit")
					}
				}
			})
			pid := cmd.Process.Pid
			identity := processIdentity(pid)
			require.NotEmpty(t, identity)
			var out bytes.Buffer
			if strings.HasPrefix(name, "legacy PID") {
				addr := unusedAddr(t)
				if name == "legacy PID at an occupied address" {
					addr = fakeChorus(t, genchorus.APIVersion)
				}
				require.NoError(t, saveServeArgs(home, serverConfig{addr: addr}))
				path := filepath.Join(stateDir, "chorus.pid")
				require.NoError(t, os.WriteFile(path, fmt.Appendf(nil, "%d\n", pid), 0o600))
				err := dispatch([]string{"down"}, &out)
				assert.Equal(t, identity, processIdentity(pid))
				require.ErrorContains(t, err, "without a process identity")
				assert.ErrorContains(t, err, addr)
				assert.ErrorContains(t, err, path)
				assert.ErrorContains(t, err, "remove")
				assert.Empty(t, out.String())
				assert.FileExists(t, path)
				return
			}
			// A verified process stays owned while its listener is closed for
			// an update. Its exit is required even if the address is already free.
			addr := unusedAddr(t)
			child := detachedProcess{Address: addr, PID: pid, Identity: identity}
			require.NoError(t, writeDetachedProcess(stateDir, child))
			settings := filepath.Join(stateDir, "chorus.args")
			require.NoError(t, os.WriteFile(settings, []byte("invalid settings"), 0o600))
			require.NoError(t, dispatch([]string{"down"}, &out))
			assert.Equal(t, "Chorus stopped\n", out.String())
			select {
			case err := <-done:
				var exit *exec.ExitError
				assert.ErrorAs(t, err, &exit)
				done = nil
			case <-time.After(time.Second):
				t.Fatal("down succeeded while the detached process was alive")
			}
			assert.NoFileExists(t, filepath.Join(stateDir, "chorus.pid"))
			assert.NoFileExists(t, settings)
		})
	}
}

// TestDetachedLaunchRecordsItsChild starts a stand-in with the real detached
// launcher. The record must identify that child before the launcher returns.
func TestDetachedLaunchRecordsItsChild(t *testing.T) {
	if home := os.Getenv("CHORUS_TEST_DETACHED_HOME"); home != "" {
		cfg := serverConfig{addr: os.Getenv("CHORUS_TEST_DETACHED_ADDR")}
		require.NoError(t, startDetachedProcess(filepath.Join(home, ".chorus"), filepath.Join(home, "chorus"), cfg))
		return
	}
	home := t.TempDir()
	stateDir := filepath.Join(home, ".chorus")
	require.NoError(t, os.Mkdir(stateDir, 0o700))
	program := filepath.Join(home, "chorus")
	writeExecutable(t, program, []byte("#!/bin/sh\nexec /bin/sleep 10\n"))
	addr := unusedAddr(t)
	// Like the real up command, the launcher exits before a different
	// process checks the record and stops its detached child.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	launcher := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDetachedLaunchRecordsItsChild$")
	launcher.Env = append(os.Environ(), "CHORUS_TEST_DETACHED_HOME="+home, "CHORUS_TEST_DETACHED_ADDR="+addr)
	output, err := launcher.CombinedOutput()
	require.NoError(t, err, "%s", output)
	child, err := readDetachedProcess(home)
	require.NoError(t, err)
	require.Positive(t, child.PID)
	t.Cleanup(func() { assert.NoError(t, stopDetachedProcess(child)) })
	assert.Equal(t, addr, child.Address)
	assert.NotEmpty(t, child.Identity)
	assert.Equal(t, processIdentity(child.PID), child.Identity)
}

// TestServiceAddressRespectsIPFamily checks that a listener on one loopback
// address does not occupy the other.
func TestServiceAddressRespectsIPFamily(t *testing.T) {
	ipv6, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	t.Cleanup(func() { assert.NoError(t, ipv6.Close()) })
	_, port, err := net.SplitHostPort(ipv6.Addr().String())
	require.NoError(t, err)
	assert.NoError(t, checkServiceAddress(net.JoinHostPort("127.0.0.1", port)))
	assert.ErrorContains(t, checkServiceAddress(ipv6.Addr().String()), "still in use")
}

// TestServiceAddressDetectsReachableWildcard exercises systems that allow a
// specific bind even though an IPv6 wildcard socket accepts traffic there.
func TestServiceAddressDetectsReachableWildcard(t *testing.T) {
	wildcard, err := net.Listen("tcp", "[::]:0")
	if err != nil {
		t.Skipf("IPv6 wildcard unavailable: %v", err)
	}
	t.Cleanup(func() { assert.NoError(t, wildcard.Close()) })
	_, port, err := net.SplitHostPort(wildcard.Addr().String())
	require.NoError(t, err)
	addr := net.JoinHostPort("127.0.0.1", port)
	connection, err := net.DialTimeout("tcp4", addr, time.Second)
	if err != nil {
		t.Skipf("IPv6 wildcard does not accept IPv4 on this host: %v", err)
	}
	require.NoError(t, connection.Close())
	specific, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("a wildcard listener already prevents a specific bind: %v", err)
	}
	require.NoError(t, specific.Close())
	assert.ErrorContains(t, checkServiceAddress(addr), "still in use")
}

// TestRunUI verifies that "chorus ui" opens the dashboard address of a running
// Chorus, tells the user to run "chorus up" without opening anything when no
// server answers, and still prints the address when the browser cannot open.
func TestRunUI(t *testing.T) {
	host := fakeChorus(t, genchorus.APIVersion)
	home := t.TempDir()
	t.Setenv("HOME", home)
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".chorus"), 0o755))
	require.NoError(t, saveServeArgs(home, serverConfig{addr: host}))
	port := host[strings.LastIndex(host, ":")+1:]
	dashboard := fmt.Sprintf("http://localhost:%s/", port)

	var opened []string
	open := func(u string) error {
		opened = append(opened, u)
		return nil
	}
	var out bytes.Buffer
	require.NoError(t, runUI(nil, &out, open))
	assert.Equal(t, []string{dashboard}, opened)
	assert.Equal(t, "Dashboard: "+dashboard+"\n", out.String())

	opened = nil
	err := runUI([]string{"-addr", "127.0.0.1:1"}, &bytes.Buffer{}, open)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "run 'chorus up'")
	assert.Empty(t, opened)

	out.Reset()
	err = runUI([]string{"-addr", host}, &out, func(string) error { return errors.New("no display") })
	require.Error(t, err)
	assert.Contains(t, err.Error(), dashboard)
	assert.Contains(t, out.String(), dashboard)

	err = runUI([]string{"-addr", host, "extra"}, &bytes.Buffer{}, open)
	require.Error(t, err)

	opened = nil
	err = runUI([]string{"-addr", "192.0.2.10:9440"}, &bytes.Buffer{}, open)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "only accepts localhost")
	assert.Empty(t, opened)
}

// TestRunStatusJSON checks the actual health boundary and exact JSON output
// using a local HTTP fixture; it needs no Redis server or service process.
func TestRunStatusJSON(t *testing.T) {
	const daemonVersion = "1.7.0"
	host := fakeChorus(t, daemonVersion)
	home := t.TempDir()
	t.Setenv("HOME", home)
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".chorus"), 0o755))
	require.NoError(t, saveServeArgs(home, serverConfig{addr: host}))
	port := host[strings.LastIndex(host, ":")+1:]
	var out bytes.Buffer
	require.NoError(t, runStatus([]string{"-json"}, &out))
	assert.Equal(t, fmt.Sprintf("{\"base_url\":\"http://localhost:%s\",\"version\":\"%s\"}\n", port, daemonVersion), out.String())
	out.Reset()
	assert.Error(t, runStatus([]string{"-json", "-addr", "127.0.0.1:1"}, &out))
	assert.Empty(t, out.String())
}

// TestWriteEndpoints verifies that the dashboard address is printed only for
// hosts the dashboard accepts (localhost and loopback IPs, which is where a
// wildcard listener such as ":9440" is reached) and reported unavailable for
// any other host, while the MCP address is always printed.
func TestWriteEndpoints(t *testing.T) {
	cases := []struct {
		addr, wantDashboard string
	}{
		{addr: ":9550", wantDashboard: "http://localhost:9550/"},
		{addr: "0.0.0.0:9550", wantDashboard: "http://localhost:9550/"},
		{addr: "127.0.0.2:9550", wantDashboard: "http://127.0.0.2:9550/"},
		{addr: "192.0.2.10:9550", wantDashboard: "unavailable (the dashboard only accepts localhost; it is not reachable at 192.0.2.10:9550)"},
	}
	for _, tc := range cases {
		t.Run(tc.addr, func(t *testing.T) {
			var out bytes.Buffer
			baseURL, err := localBaseURL(tc.addr)
			require.NoError(t, err)
			writeEndpoints(&out, "1.2.3", baseURL)
			assert.Equal(t, "Chorus v1.2.3 is running\n  Dashboard: "+tc.wantDashboard+"\n  MCP:       "+baseURL+"/mcp\n", out.String())
		})
	}
}

// TestLoopbackListenOriginReachesDashboardAndMCP verifies that a dashboard
// page served from a loopback listen host other than 127.0.0.1 (such as
// 127.0.0.2) can call both the dashboard API and POST /mcp, the requests a
// browser makes to join and send, with the origins runServe builds, while an
// external origin is still rejected.
func TestLoopbackListenOriginReachesDashboardAndMCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	redisPort := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	redisAddr := fmt.Sprintf("127.0.0.1:%d", redisPort)
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() {
		stopTestRedis(t, rdb, redisPort)
		_ = rdb.Close()
	})
	require.NoError(t, connectOrStartRedis(context.Background(), rdb, redisAddr, t.TempDir()))
	svc, err := chorus.New(rdb)
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })

	srv := httptest.NewUnstartedServer(nil)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)
	listenHost := net.JoinHostPort("127.0.0.2", port)
	srv.Config.Handler = chorus.NewHTTPHandler(svc, loopbackOrigins(listenHost)...)
	srv.Start()
	t.Cleanup(srv.Close)

	initialize := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2026-07-28","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`
	for _, tc := range []struct {
		origin string
		want   int
	}{
		{origin: "http://" + listenHost, want: http.StatusOK},
		{origin: "http://evil.example", want: http.StatusForbidden},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			view, err := http.NewRequest(http.MethodGet, srv.URL+"/swarms", nil)
			require.NoError(t, err)
			view.Host = listenHost
			view.Header.Set("Origin", tc.origin)
			resp, err := http.DefaultClient.Do(view)
			require.NoError(t, err)
			_ = resp.Body.Close()
			assert.Equal(t, tc.want, resp.StatusCode, "GET /swarms")

			mcp, err := http.NewRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(initialize))
			require.NoError(t, err)
			mcp.Host = listenHost
			mcp.Header.Set("Origin", tc.origin)
			mcp.Header.Set("Content-Type", "application/json")
			mcp.Header.Set("Accept", "application/json, text/event-stream")
			resp, err = http.DefaultClient.Do(mcp)
			require.NoError(t, err)
			_ = resp.Body.Close()
			assert.Equal(t, tc.want, resp.StatusCode, "POST /mcp")
		})
	}
}

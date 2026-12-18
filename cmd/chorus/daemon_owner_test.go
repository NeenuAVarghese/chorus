// This file verifies how up distinguishes a stopping or starting Chorus from
// an inactive user service that can be recovered.
package main

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSupervisorActivity covers active and inactive launchctl print and
// systemctl show output. Unknown and transitional states cannot justify a stop.
func TestSupervisorActivity(t *testing.T) {
	for _, tc := range []struct {
		name, output string
		active       func(string) bool
		want         bool
	}{
		{"launchd running", "gui/501/design.goa.chorus = {\n\tstate = running\n\tpid = 225\n}\n", launchdMayBeRunning, true},
		{"launchd scheduled", "gui/501/design.goa.chorus = {\n\tstate = spawn scheduled\n}\n", launchdMayBeRunning, true},
		{"launchd stopped", "gui/501/design.goa.chorus = {\n\tstate = not running\n\tlast exit code = 0\n}\n", launchdMayBeRunning, false},
		{"launchd unknown", "gui/501/design.goa.chorus = {\n}\n", launchdMayBeRunning, true},
		{"systemd running", "MainPID=225\nLoadState=loaded\nActiveState=active\n", systemdMayBeRunning, true},
		{"systemd activating", "MainPID=0\nLoadState=loaded\nActiveState=activating\n", systemdMayBeRunning, true},
		{"systemd inactive", "MainPID=0\nLoadState=loaded\nActiveState=inactive\n", systemdMayBeRunning, false},
		{"systemd failed", "MainPID=0\nLoadState=loaded\nActiveState=failed\n", systemdMayBeRunning, false},
		{"systemd missing", "LoadState=not-found\nActiveState=inactive\n", systemdMayBeRunning, false},
		{"systemd incomplete", "LoadState=loaded\nActiveState=inactive\n", systemdMayBeRunning, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.active(tc.output))
		})
	}
}

// TestRunUpKeepsUnidentifiedManagedDaemon uses an unversioned health
// endpoint, fake service manager and detached identity to verify that up
// leaves a live owner alone before it writes client settings.
func TestRunUpKeepsUnidentifiedManagedDaemon(t *testing.T) {
	var manager, running, inactive string
	switch runtime.GOOS {
	case "darwin":
		manager, running = "launchctl", "gui/501/design.goa.chorus = {\n\tstate = running\n\tpid = 225\n}\n"
		inactive = "gui/501/design.goa.chorus = {\n\tstate = not running\n}\n"
	case "linux":
		manager, running = "systemctl", "MainPID=225\nLoadState=loaded\nActiveState=active\n"
		inactive = "MainPID=0\nLoadState=loaded\nActiveState=inactive\n"
	default:
		t.Skip("platform has no user service manager")
	}
	for _, name := range []string{"supervisor during restart", "detached during restart", "named service", "arbitrary health response", "inactive service can recover"} {
		t.Run(name, func(t *testing.T) {
			home, bin := t.TempDir(), t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("PATH", bin)
			t.Setenv("CHORUS_NO_SETUP", "")
			t.Setenv("CLAUDE_CONFIG_DIR", "")
			t.Setenv("COPILOT_HOME", "")
			t.Setenv("HERDR_APP_HOME", "")
			require.NoError(t, os.Mkdir(filepath.Join(home, ".claude"), 0o700))
			stateDir := filepath.Join(home, ".chorus")
			require.NoError(t, os.Mkdir(stateDir, 0o700))
			addr := unusedAddr(t)
			want := "cannot verify the version of managed Chorus at "
			output := running
			switch name {
			case "detached during restart":
				// Even the old stop path will not signal the current process.
				output = inactive
				child := detachedProcess{Address: addr, PID: os.Getpid(), Identity: processIdentity(os.Getpid())}
				require.NoError(t, writeDetachedProcess(stateDir, child))
			case "named service":
				_, port, err := net.SplitHostPort(addr)
				require.NoError(t, err)
				addr = net.JoinHostPort("chorus.invalid", port)
			case "arbitrary health response":
				addr = fakeChorus(t, "")
				output = inactive
				want = "Chorus address "
			case "inactive service can recover":
				output = inactive
				want = "stop Chorus at "
			}
			program := fmt.Sprintf("#!/bin/sh\ncase \"$*\" in\n  *ActiveState,MainPID,LoadState*|print*) printf '%%s' '%s';;\n  *) : > \"$HOME/manager-mutated\"; exit 1;;\nesac\n", output)
			writeExecutable(t, filepath.Join(bin, manager), []byte(program))
			require.NoError(t, saveServeArgs(home, serverConfig{addr: addr}))

			var out bytes.Buffer
			assert.ErrorContains(t, runUp(nil, &out), want+addr)
			if name == "inactive service can recover" {
				assert.Contains(t, out.String(), "Registered Chorus")
				assert.FileExists(t, filepath.Join(home, "manager-mutated"))
			} else {
				assert.Empty(t, out.String())
				assert.NoFileExists(t, filepath.Join(home, "manager-mutated"))
				assert.NoFileExists(t, filepath.Join(home, ".claude.json"))
			}
		})
	}
}

// TestDaemonProbeUsesDirectTransport verifies the health and legacy discovery
// client never uses an environment proxy, including for a non-loopback bind.
func TestDaemonProbeUsesDirectTransport(t *testing.T) {
	transport, ok := directDaemonProbeClient().Transport.(*http.Transport)
	require.True(t, ok, "version checks must use a dedicated HTTP transport")
	assert.Nil(t, transport.Proxy)
}

// TestProbeServerPreservesClientRoute keeps CLI discovery on the same HTTP
// route as the following request. Only managed replacement requires a probe
// that cannot redirect to a different listener.
func TestProbeServerPreservesClientRoute(t *testing.T) {
	const version = "1.2.3"
	addr := fakeChorus(t, version)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://"+addr+"/healthz", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirect.Close)
	ready, got := probeServer(redirect.URL)
	assert.True(t, ready)
	assert.Equal(t, version, got)
	managed, err := probeManagedDaemon([]string{redirect.URL})
	require.NoError(t, err)
	assert.False(t, managed.ready)
	assert.Empty(t, managed.version)
}

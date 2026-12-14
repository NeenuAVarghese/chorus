// This file tests the Chorus CLI helpers, local Redis auto-start, MCP
// configuration file merging, and the background "chorus watch" listener.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
	genchorus "github.com/goadesign/chorus/gen/chorus"
	genwatchserver "github.com/goadesign/chorus/gen/http/watch/server"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/goadesign/chorus/internal/watchhint"
	"github.com/goadesign/chorus/skills"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goahttp "goa.design/goa/v3/http"
)

// TestWatchFreshFlagAcrossCollections exercises the actual CLI's request
// sequence. An interrupted first attempt stays fresh until a result arrives.
// Later quiet chunks and transport reconnects keep their announced position.
func TestWatchFreshFlagAcrossCollections(t *testing.T) {
	var calls atomic.Int32
	requests := make(chan genwatchserver.CollectRequestBody, 6)
	encode := genwatchserver.EncodeCollectResponse(goahttp.ResponseEncoder)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body genwatchserver.CollectRequestBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			http.Error(w, "decode failure", http.StatusBadRequest)
			return
		}
		requests <- body
		switch calls.Add(1) {
		case 1, 4:
			conn, _, err := w.(http.Hijacker).Hijack()
			if assert.NoError(t, err) {
				assert.NoError(t, conn.Close())
			}
		case 2, 3:
			result := &genwatch.CollectResult{Outcome: genwatch.NewOutcomeNoMessages("none")}
			assert.NoError(t, encode(r.Context(), w, result))
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("goa-error", "invalid_caller")
			w.WriteHeader(http.StatusConflict)
			_, err := io.WriteString(w, `{"name":"invalid_caller","id":"watch-finished","message":"agent left"}`)
			assert.NoError(t, err)
		}
	}))
	defer server.Close()
	base, err := url.Parse(server.URL)
	require.NoError(t, err)
	var output bytes.Buffer
	require.NoError(t, runWatch([]string{"api", "-addr", base.Host, "-wait", "24h"}, &output))
	assert.Empty(t, output.String(), "quiet collections and reconnects cannot print a signal")
	require.Len(t, requests, 5)
	for i, wantFresh := range []bool{true, true, false, false, false} {
		body := <-requests
		assert.Equal(t, wantFresh, body.Fresh != nil && *body.Fresh, "collection %d", i+1)
		require.NotNil(t, body.WaitSec)
		assert.Equal(t, maxReadWaitSec, *body.WaitSec, "collection %d still fits a quiet chunk", i+1)
	}
}

// stalledTerminalLabels accepts a label request and waits without answering.
type stalledTerminalLabels struct {
	hcdriver.LabelClient
}

// TestCheckDeparturesRepeatsUntilStopped verifies the server's timer for
// announcing members that dropped out: it calls the check again and again, and
// returns once its context ends.
func TestCheckDeparturesRepeatsUntilStopped(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	calls := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		checkDepartures(ctx, time.Millisecond, func(ctx context.Context) {
			select {
			case calls <- struct{}{}:
			case <-ctx.Done():
			}
		})
	}()
	for range 2 {
		select {
		case <-calls:
		case <-time.After(5 * time.Second):
			t.Fatal("the check was not called again")
		}
	}
	stop()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the timer kept running after its context ended")
	}
}

// TestLoopbackPort verifies detection of loopback host:port addresses.
func TestLoopbackPort(t *testing.T) {
	cases := []struct {
		addr string
		port string
		ok   bool
	}{
		{addr: "localhost:6379", port: "6379", ok: true},
		{addr: "127.0.0.1:6380", port: "6380", ok: true},
		{addr: "[::1]:6381", port: "6381", ok: true},
		{addr: ":6379", port: "6379", ok: true},
		{addr: "redis.internal:6379", port: "", ok: false},
		{addr: "10.0.0.5:6379", port: "", ok: false},
		{addr: "invalid", port: "", ok: false},
	}
	for _, tc := range cases {
		port, ok := loopbackPort(tc.addr)
		if ok != tc.ok || port != tc.port {
			t.Fatalf("loopbackPort(%q) = (%q, %v), want (%q, %v)", tc.addr, port, ok, tc.port, tc.ok)
		}
	}
}

// TestConnectOrStartRedis verifies that connectOrStartRedis automatically boots
// a detached, persistent local Redis instance backed by dataDir when targeting
// an unused loopback port, and preserves persisted state across restarts.
func TestConnectOrStartRedis(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer func() {
		stopTestRedis(t, rdb, port)
		_ = rdb.Close()
	}()

	dataDir := t.TempDir()
	if err := connectOrStartRedis(context.Background(), rdb, addr, dataDir); err != nil {
		t.Fatalf("connectOrStartRedis(%q) failed: %v", addr, err)
	}
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("expected auto-started Redis at %s to respond to PING: %v", addr, err)
	}

	// Verify durability: write a key, stop Redis, and restart against the same dataDir.
	if err := rdb.Set(context.Background(), "test-durability-key", "preserved-value", 0).Err(); err != nil {
		t.Fatalf("set test key: %v", err)
	}
	stopTestRedis(t, rdb, port)

	if err := pingRedis(context.Background(), rdb, initialPingTimeout); err == nil {
		t.Fatalf("expected Redis at %s to be stopped", addr)
	}

	// Re-connect/restart against same dataDir.
	if err := connectOrStartRedis(context.Background(), rdb, addr, dataDir); err != nil {
		t.Fatalf("restart connectOrStartRedis(%q) failed: %v", addr, err)
	}
	got, err := rdb.Get(context.Background(), "test-durability-key").Result()
	if err != nil {
		t.Fatalf("get preserved key after restart: %v", err)
	}
	if got != "preserved-value" {
		t.Fatalf("got key value %q, want %q", got, "preserved-value")
	}
}

// stopTestRedis shuts down the Redis server instance listening on port.
func stopTestRedis(t *testing.T, rdb *redis.Client, port int) {
	t.Helper()
	_ = rdb.ShutdownNoSave(context.Background()).Err()
	for _, runtimeName := range []string{"docker", "podman"} {
		if containerBin, err := exec.LookPath(runtimeName); err == nil {
			_ = exec.Command(containerBin, "rm", "-f", fmt.Sprintf("%s-%d", dockerContainerName, port)).Run()
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if pingRedis(context.Background(), rdb, 100*time.Millisecond) != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestSetupMCPConfigs verifies that setupMCPConfigs creates and idempotently
// merges the Chorus MCP server entry into project and global MCP JSON files
// while preserving existing settings and peer MCP servers.
func TestSetupMCPConfigs(t *testing.T) {
	cwd := t.TempDir()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("COPILOT_HOME", "")
	t.Setenv("PATH", t.TempDir())

	// Pre-populate ~/.cursor/mcp.json with an existing server entry and top-level setting.
	cursorDir := filepath.Join(home, ".cursor")
	if err := os.MkdirAll(cursorDir, 0o755); err != nil {
		t.Fatalf("mkdir .cursor: %v", err)
	}
	existingJSON := `{
  "customKey": "keep-me",
  "mcpServers": {
    "other": {
      "type": "http",
      "url": "http://localhost:9000/mcp"
    }
  }
}`
	cursorConfig := filepath.Join(cursorDir, "mcp.json")
	if err := os.WriteFile(cursorConfig, []byte(existingJSON), 0o600); err != nil {
		t.Fatalf("write cursor mcp.json: %v", err)
	}

	// Pre-populate ~/.gemini/config/mcp_config.json with existing Antigravity servers.
	agyDir := filepath.Join(home, ".gemini", "config")
	if err := os.MkdirAll(agyDir, 0o755); err != nil {
		t.Fatalf("mkdir .gemini/config: %v", err)
	}
	existingAgyJSON := `{
  "mcpServers": {
    "slack": {
      "disabled": false,
      "serverUrl": "https://mcp.slack.com/mcp"
    }
  }
}`
	agyConfig := filepath.Join(agyDir, "mcp_config.json")
	if err := os.WriteFile(agyConfig, []byte(existingAgyJSON), 0o600); err != nil {
		t.Fatalf("write agy mcp_config.json: %v", err)
	}

	// Pre-populate ~/.codex/config.toml with existing model settings and another MCP server.
	codexDir := filepath.Join(home, ".codex")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	existingTOML := "model = \"o3\"\n\n[mcp_servers.other]\nurl = \"http://localhost:9000/mcp\"\n"
	codexConfig := filepath.Join(codexDir, "config.toml")
	if err := os.WriteFile(codexConfig, []byte(existingTOML), 0o600); err != nil {
		t.Fatalf("write codex config.toml: %v", err)
	}

	// 1. Project-local setup (.mcp.json and .agents/skills/chorus/SKILL.md).
	projPaths, err := setupMCPConfigs(cwd, home, "http://localhost:9440/mcp", false)
	if err != nil {
		t.Fatalf("setupMCPConfigs(project) failed: %v", err)
	}
	projSkill := filepath.Join(cwd, ".agents", "skills", "chorus", "SKILL.md")
	if len(projPaths) != 2 || projPaths[0] != filepath.Join(cwd, ".mcp.json") || projPaths[1] != projSkill {
		t.Fatalf("unexpected project paths: %v", projPaths)
	}
	if skillRaw, err := os.ReadFile(projSkill); err != nil || !bytes.Equal(skillRaw, skills.ChorusSkillMD) {
		t.Fatalf("expected project SKILL.md to match embedded ChorusSkillMD, err=%v", err)
	}

	// 2. Global setup (preserves existing keys and servers in ~/.cursor/mcp.json, ~/.gemini/config/mcp_config.json, and ~/.codex/config.toml, and installs SKILL.md into all detected skill directories).
	globalPaths, err := setupMCPConfigs(cwd, home, "http://localhost:9440/mcp", true)
	if err != nil {
		t.Fatalf("setupMCPConfigs(global) failed: %v", err)
	}
	wantGlobal := []string{
		cursorConfig,
		agyConfig,
		codexConfig,
		filepath.Join(home, ".agents", "skills", "chorus", "SKILL.md"),
		filepath.Join(home, ".cursor", "skills", "chorus", "SKILL.md"),
		filepath.Join(home, ".gemini", "config", "skills", "chorus", "SKILL.md"),
		filepath.Join(home, ".codex", "skills", "chorus", "SKILL.md"),
	}
	if len(globalPaths) != len(wantGlobal) {
		t.Fatalf("globalPaths = %v, want %v", globalPaths, wantGlobal)
	}
	for i, wantPath := range wantGlobal {
		if globalPaths[i] != wantPath {
			t.Fatalf("globalPaths[%d] = %q, want %q", i, globalPaths[i], wantPath)
		}
	}

	agyRaw, err := os.ReadFile(agyConfig)
	if err != nil {
		t.Fatalf("read updated agy mcp_config.json: %v", err)
	}
	var agyParsed map[string]any
	if err := json.Unmarshal(agyRaw, &agyParsed); err != nil {
		t.Fatalf("unmarshal updated agy mcp_config.json: %v", err)
	}
	agyServers := agyParsed["mcpServers"].(map[string]any)
	if _, ok := agyServers["slack"]; !ok {
		t.Fatalf("expected peer server 'slack' to be preserved in mcp_config.json, got %v", agyServers)
	}
	agyChorus := agyServers["chorus"].(map[string]any)
	if agyChorus["url"] != "http://localhost:9440/mcp" || len(agyChorus) != 1 {
		t.Fatalf("expected Antigravity chorus entry {\"url\": \"http://localhost:9440/mcp\"}, got %v", agyChorus)
	}

	raw, err := os.ReadFile(cursorConfig)
	if err != nil {
		t.Fatalf("read updated cursor mcp.json: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal updated cursor mcp.json: %v", err)
	}
	if parsed["customKey"] != "keep-me" {
		t.Fatalf("expected customKey to be preserved, got %v", parsed["customKey"])
	}
	servers := parsed["mcpServers"].(map[string]any)
	if _, ok := servers["other"]; !ok {
		t.Fatalf("expected peer server 'other' to be preserved, got %v", servers)
	}
	chorusEntry := servers["chorus"].(map[string]any)
	if chorusEntry["url"] != "http://localhost:9440/mcp" || chorusEntry["type"] != "http" {
		t.Fatalf("unexpected chorus MCP entry: %v", chorusEntry)
	}

	codexRaw, err := os.ReadFile(codexConfig)
	if err != nil {
		t.Fatalf("read updated codex config.toml: %v", err)
	}
	codexStr := string(codexRaw)
	if !strings.Contains(codexStr, "model = \"o3\"") || !strings.Contains(codexStr, "[mcp_servers.other]") {
		t.Fatalf("expected existing TOML settings to be preserved, got:\n%s", codexStr)
	}
	if !strings.Contains(codexStr, "[mcp_servers.chorus]\nurl = \"http://localhost:9440/mcp\"") {
		t.Fatalf("expected chorus section in codex config.toml, got:\n%s", codexStr)
	}

	// 3. Re-running with a new port updates the existing [mcp_servers.chorus] section in place without duplication.
	if _, err := setupMCPConfigs(cwd, home, "http://localhost:9550/mcp", true); err != nil {
		t.Fatalf("setupMCPConfigs(global update) failed: %v", err)
	}
	codexUpdatedRaw, err := os.ReadFile(codexConfig)
	if err != nil {
		t.Fatalf("read re-updated codex config.toml: %v", err)
	}
	codexUpdated := string(codexUpdatedRaw)
	if strings.Count(codexUpdated, "[mcp_servers.chorus]") != 1 {
		t.Fatalf("expected exactly one [mcp_servers.chorus] section, got:\n%s", codexUpdated)
	}
	if !strings.Contains(codexUpdated, "url = \"http://localhost:9550/mcp\"") {
		t.Fatalf("expected updated chorus URL in codex config.toml, got:\n%s", codexUpdated)
	}
}

// TestLocalBaseURL verifies normalization of listen addresses to local HTTP URLs.
func TestLocalBaseURL(t *testing.T) {
	for _, test := range []struct {
		addr, want string
	}{
		{":9440", "http://localhost:9440"},
		{"127.0.0.1:9090", "http://localhost:9090"},
		{"[::1]:9550", "http://localhost:9550"},
		{"[2001:db8::1]:9550", "http://[2001:db8::1]:9550"},
		{"0.0.0.0:9550", "http://localhost:9550"},
		{"", ""},
		{"bad", ""},
		{"localhost:", ""},
	} {
		t.Run(test.addr, func(t *testing.T) {
			got, err := localBaseURL(test.addr)
			if test.want == "" {
				if err == nil || got != "" {
					t.Fatalf("invalid address returned %q, %v", got, err)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("localBaseURL(%q) = %q, %v; want %q", test.addr, got, err, test.want)
			}
		})
	}
}

// TestLoopbackOrigins verifies the browser origins allowed for a page served
// by this server on its listen port.
func TestLoopbackOrigins(t *testing.T) {
	got := loopbackOrigins("127.0.0.1:9440")
	want := []string{"http://localhost:9440", "http://127.0.0.1:9440", "http://[::1]:9440"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("loopbackOrigins(127.0.0.1:9440) = %v, want %v", got, want)
	}
	if got := loopbackOrigins(":7000"); len(got) != 3 || got[0] != "http://localhost:7000" {
		t.Fatalf("loopbackOrigins(:7000) = %v", got)
	}
	if got := loopbackOrigins("127.0.0.2:9440"); len(got) != 4 || got[3] != "http://127.0.0.2:9440" {
		t.Fatalf("loopbackOrigins(127.0.0.2:9440) = %v, want the listen origin added", got)
	}
	if got := loopbackOrigins("192.0.2.10:9440"); len(got) != 3 {
		t.Fatalf("loopbackOrigins(192.0.2.10:9440) = %v, want only the three loopback origins", got)
	}
	if got := loopbackOrigins("bad"); got != nil {
		t.Fatalf("loopbackOrigins(bad) = %v, want nil", got)
	}
}

// TestDefaultListenAddrIsLoopback verifies that chorus serve and chorus up
// listen only on the loopback interface unless -addr is passed, and that the
// background service is started with that loopback address.
func TestDefaultListenAddrIsLoopback(t *testing.T) {
	t.Setenv("REDIS_ADDR", "")
	cfg, err := parseServerFlags(nil)
	if err != nil {
		t.Fatalf("parseServerFlags failed: %v", err)
	}
	if cfg.addr != "127.0.0.1:9440" {
		t.Fatalf("default addr = %q, want 127.0.0.1:9440", cfg.addr)
	}
	if cfg.redisAddr != "127.0.0.1:6379" {
		t.Fatalf("default redis addr = %q, want 127.0.0.1:6379", cfg.redisAddr)
	}
	args := buildServeArgs(cfg)
	found := false
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "-addr" && args[i+1] == "127.0.0.1:9440" {
			found = true
		}
	}
	if !found {
		t.Fatalf("buildServeArgs(default) does not pass -addr 127.0.0.1:9440: %v", args)
	}
	if got, err := localBaseURL(cfg.addr); err != nil || got != "http://localhost:9440" {
		t.Fatalf("localBaseURL(default) = %q, %v; want http://localhost:9440", got, err)
	}
}

// TestBuildServeArgs verifies that buildServeArgs forwards all non-secret
// serverConfig fields and never leaks redisPassword onto the command line.
func TestBuildServeArgs(t *testing.T) {
	cfg, err := parseServerFlags([]string{
		"-addr", "127.0.0.1:9091",
		"-redis-addr", "127.0.0.1:6380",
		"-redis-password", "super-secret",
		"-redis-db", "2",
		"-origins", "https://example.com",
	})
	if err != nil {
		t.Fatalf("parseServerFlags failed: %v", err)
	}
	args := buildServeArgs(cfg)
	for _, a := range args {
		if a == "super-secret" || a == "-redis-password" {
			t.Fatalf("buildServeArgs leaked redisPassword in argv: %v", args)
		}
	}
	wantPairs := map[string]string{
		"-addr":       "127.0.0.1:9091",
		"-redis-addr": "127.0.0.1:6380",
		"-redis-db":   "2",
	}
	for flagName, wantVal := range wantPairs {
		found := false
		for i := 0; i+1 < len(args); i++ {
			if args[i] == flagName && args[i+1] == wantVal {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected %s %s in buildServeArgs output %v", flagName, wantVal, args)
		}
	}
	if !slices.Contains(args, "-origins=https://example.com") {
		t.Fatalf("expected -origins=https://example.com in buildServeArgs output %v", args)
	}
	empty, err := parseServerFlags(nil)
	if err != nil {
		t.Fatalf("parseServerFlags failed: %v", err)
	}
	if !slices.Contains(buildServeArgs(empty), "-origins=") {
		t.Fatalf("expected an explicit empty -origins= in buildServeArgs output %v", buildServeArgs(empty))
	}
}

// TestRunWatch verifies that "chorus watch" exits silently (0 bytes on stdout)
// when no unread messages exist under -wait 0s, and blocks until a matching
// mention arrives when -wait > 0 and -mentions are passed.
func TestRunWatch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("HC_TERMINAL_ID", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	redisAddr := fmt.Sprintf("127.0.0.1:%d", port)
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() {
		stopTestRedis(t, rdb, port)
		_ = rdb.Close()
	}()
	if err := connectOrStartRedis(context.Background(), rdb, redisAddr, t.TempDir()); err != nil {
		t.Fatalf("connectOrStartRedis: %v", err)
	}

	bindings := hcdriver.NewBindings(stalledTerminalLabels{}, "zsh", func(int) bool { return true }, processIdentity)
	svc, err := chorus.New(rdb, chorus.WithTerminalBindings(bindings))
	if err != nil {
		t.Fatalf("chorus.New: %v", err)
	}
	defer func() {
		_ = svc.Close()
	}()

	httpSrv := httptest.NewServer(chorus.NewHTTPHandler(svc))
	defer httpSrv.Close()
	parsedURL, err := url.Parse(httpSrv.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".chorus"), 0o755))
	require.NoError(t, saveServeArgs(home, serverConfig{addr: parsedURL.Host}))

	ctx := context.Background()
	for _, agent := range []string{"api", "db", "qa"} {
		if _, err := svc.Join(ctx, &genchorus.JoinPayload{
			Agent:    agent,
			Swarm:    "default",
			Channels: []string{"#auth"},
			Model:    "test-model",
			Tail:     5,
		}); err != nil {
			t.Fatalf("Join(#auth) as %s: %v", agent, err)
		}
	}

	// 0. Unregistered handle in chorus watch must fail immediately naming registered handles.
	var typoOut bytes.Buffer
	typoErr := runWatch([]string{
		"-addr", parsedURL.Host,
		"-agent", "api-typo",
		"-wait", "5s",
	}, &typoOut)
	if typoErr == nil || !strings.Contains(typoErr.Error(), `unknown agent "api-typo"`) || !strings.Contains(typoErr.Error(), "@api") {
		t.Fatalf("expected unregistered agent error listing @api, got: %v", typoErr)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "invalid filter", args: []string{"api", "-from", "auth"}, want: "from"},
		{name: "invalid handle", args: []string{"bad.handle"}, want: "agent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var collectCalls atomic.Int32
			handler := chorus.NewHTTPHandler(svc)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				collectCalls.Add(1)
				handler.ServeHTTP(w, req)
			}))
			defer server.Close()
			base, err := url.Parse(server.URL)
			require.NoError(t, err)
			err = runWatch(append(tc.args, "-addr", base.Host, "-wait", "450ms"), io.Discard)
			require.ErrorContains(t, err, tc.want)
			assert.NotContains(t, err.Error(), "invalid response code")
			assert.EqualValues(t, 1, collectCalls.Load(), "a refused request is not retried")
		})
	}

	// 1. Instant hook check (-wait 0s) with no unread messages must write 0 bytes.
	var emptyOut bytes.Buffer
	if err := runWatch([]string{
		"-agent", "@api",
		"-wait", "0s",
	}, &emptyOut); err != nil {
		t.Fatalf("runWatch(-wait 0s) failed: %v", err)
	}
	if emptyOut.Len() != 0 {
		t.Fatalf("expected 0 bytes from caught-up -wait 0s watch, got %q", emptyOut.String())
	}

	// 2. Blocking watch with positional agent (default -mentions=true) ignores
	// unrelated messages and wakes immediately when @api is mentioned, printing
	// the full unread delta.
	var watchOut bytes.Buffer
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runWatch([]string{
			"api",
			"-addr", parsedURL.Host,
			"-wait", "20s",
		}, &watchOut)
	}()

	require.Eventually(t, func() bool {
		owner, err := rdb.HGet(ctx, "chorus:default:watch:api", "owner").Result()
		return err == nil && owner != ""
	}, 2*time.Second, 10*time.Millisecond)

	// A second watcher waits a full lease period, then reports the collision
	// because the original command keeps renewing its lease.
	var dupOut bytes.Buffer
	duplicateStarted := time.Now()
	dupErr := runWatch([]string{
		"api",
		"-addr", parsedURL.Host,
		"-wait", "18s",
	}, &dupOut)
	if dupErr == nil || !strings.Contains(dupErr.Error(), `agent "api" already has an active watch`) {
		t.Fatalf("expected duplicate active watch error for @api, got: %v", dupErr)
	}
	assert.GreaterOrEqual(t, time.Since(duplicateStarted), chorus.WatchLeaseTime)
	assert.Empty(t, dupOut.String())

	if _, err := svc.Send(ctx, &genchorus.SendPayload{
		Agent: "db",
		To:    "#auth",
		Text:  "starting passkey schema check",
	}); err != nil {
		t.Fatalf("Send(#auth#1): %v", err)
	}
	if _, err := svc.Send(ctx, &genchorus.SendPayload{
		Agent: "qa",
		To:    "#auth",
		Text:  "hey @api 500 on expired challenge",
	}); err != nil {
		t.Fatalf("Send(#auth#2): %v", err)
	}

	select {
	case watchErr := <-doneCh:
		if watchErr != nil {
			t.Fatalf("runWatch(api) failed: %v", watchErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for chorus watch to wake on @api mention")
	}

	got := watchOut.String()
	want := "#auth: 2 new, 1 mentions you. Call read.\n! watch: " +
		watchhint.Instruction("chorus watch api -addr '"+parsedURL.Host+"' -wait 20s") + "\n"
	if got != want {
		t.Fatalf("runWatch output = %q, want %q", got, want)
	}
	if defaultWatchWait != 24*time.Hour {
		t.Fatalf("defaultWatchWait = %v, want 24h", defaultWatchWait)
	}
	if rearm := formatWatchRearmCommand("api", "", "", defaultWatchWait, 20, true); rearm != "chorus watch api" {
		t.Fatalf("formatWatchRearmCommand(defaultWatchWait) = %q, want %q", rearm, "chorus watch api")
	}

	t.Run("fresh process waits out a dead watch", func(t *testing.T) {
		// The old request can lose its process before its Redis lease ends.
		// Give the new command only the remaining portion of that lease.
		_, err := svc.Send(ctx, &genchorus.SendPayload{
			Agent: "db", To: "@qa", Text: "Check the replacement.",
		})
		require.NoError(t, err)
		var oldSignal bytes.Buffer
		require.NoError(t, runWatch([]string{"qa", "-wait", "0s"}, &oldSignal))
		assert.Contains(t, oldSignal.String(), "@qa: 1 new. Call read.")
		now, err := rdb.Time(ctx).Result()
		require.NoError(t, err)
		require.NoError(t, rdb.HSet(ctx, "chorus:default:watch:qa",
			"owner", "dead-watch", "until", now.Add(750*time.Millisecond).UnixMilli()).Err())
		var replaced bytes.Buffer
		require.NoError(t, runWatch([]string{"qa", "-wait", "5s"}, &replaced))
		assert.Contains(t, replaced.String(), "@qa: 1 new. Call read.")
		assert.Contains(t, replaced.String(), "chorus watch qa -wait 5s")
	})

	t.Run("failed stdout preserves unread messages", func(t *testing.T) {
		_, err := svc.Send(ctx, &genchorus.SendPayload{
			Agent: "db",
			To:    "#auth",
			Text:  "@api the review is ready",
		})
		require.NoError(t, err)

		readOnly, err := os.Open(os.DevNull)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, readOnly.Close()) })

		args := []string{"api", "-addr", parsedURL.Host, "-wait", "0s"}
		require.ErrorContains(t, runWatch(args, readOnly), "write watch output")

		var retryOut bytes.Buffer
		require.NoError(t, runWatch(args, &retryOut))
		assert.Equal(t, "#auth: 1 new. Call read.\n", retryOut.String())

		var caughtUp bytes.Buffer
		require.NoError(t, runWatch(args, &caughtUp))
		assert.Empty(t, caughtUp.String())
	})

	t.Run("interrupted_response_preserves_unread_messages", func(t *testing.T) {
		const channel = "#retry"
		for _, agent := range []string{"api", "db"} {
			_, err := svc.Join(ctx, &genchorus.JoinPayload{
				Agent: agent, Swarm: "default", Channels: []string{channel}, Model: "test-model",
			})
			require.NoError(t, err)
		}
		_, err := svc.Send(ctx, &genchorus.SendPayload{
			Agent: "db",
			To:    channel,
			Text:  "@api the review is ready",
		})
		require.NoError(t, err)

		handler := chorus.NewHTTPHandler(svc)
		reply := make(chan string, 1)
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			reply <- response.Body.String()
			panic(http.ErrAbortHandler)
		}))
		defer proxy.Close()
		proxyURL, err := url.Parse(proxy.URL)
		require.NoError(t, err)
		args := []string{"api", "-from", channel, "-wait", "0s"}

		var interrupted bytes.Buffer
		require.Error(t, runWatch(append(args, "-addr", proxyURL.Host), &interrupted))
		assert.Empty(t, interrupted.String())
		select {
		case response := <-reply:
			require.Contains(t, response, "#retry: 1 new. Call read.")
			require.NotContains(t, response, "the review is ready")
		default:
			t.Fatal("watch request did not reach the server")
		}

		var retryOut bytes.Buffer
		retryArgs := append(args, "-addr", parsedURL.Host)
		require.NoError(t, runWatch(retryArgs, &retryOut))
		assert.Equal(t, "#retry: 1 new. Call read.\n", retryOut.String())

		var caughtUp bytes.Buffer
		require.NoError(t, runWatch(retryArgs, &caughtUp))
		assert.Empty(t, caughtUp.String())
	})

	t.Run("lost_confirmation_response_retries_without_reprinting", func(t *testing.T) {
		const channel = "#confirm"
		for _, agent := range []string{"api", "db"} {
			_, err := svc.Join(ctx, &genchorus.JoinPayload{
				Agent: agent, Swarm: "default", Channels: []string{channel}, Model: "test-model",
			})
			require.NoError(t, err)
		}
		_, err := svc.Send(ctx, &genchorus.SendPayload{
			Agent: "db", To: channel, Text: "@api the check passed",
		})
		require.NoError(t, err)

		handler := chorus.NewHTTPHandler(svc)
		var calls atomic.Int32
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/watch/signal/confirm" && calls.Add(1) == 1 {
				handler.ServeHTTP(httptest.NewRecorder(), req)
				panic(http.ErrAbortHandler)
			}
			handler.ServeHTTP(w, req)
		}))
		defer proxy.Close()
		proxyURL, err := url.Parse(proxy.URL)
		require.NoError(t, err)

		var output bytes.Buffer
		args := []string{"api", "-addr", proxyURL.Host, "-from", channel, "-wait", "0s"}
		require.NoError(t, runWatch(args, &output))
		assert.Equal(t, "#confirm: 1 new. Call read.\n", output.String())
		assert.EqualValues(t, 2, calls.Load())
	})

	t.Run("old daemon refuses both signal requests", func(t *testing.T) {
		var legacyCalls atomic.Int32
		legacy := http.NewServeMux()
		for _, path := range []string{"/watch/collect", "/watch/confirm"} {
			legacy.HandleFunc("POST "+path, func(w http.ResponseWriter, _ *http.Request) {
				legacyCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			})
		}
		oldDaemon := httptest.NewServer(legacy)
		defer oldDaemon.Close()
		oldURL, err := url.Parse(oldDaemon.URL)
		require.NoError(t, err)
		var output bytes.Buffer
		err = runWatch([]string{"api", "-addr", oldURL.Host, "-wait", "0s"}, &output)
		require.ErrorIs(t, err, errWatchUnsupported)
		assert.ErrorContains(t, err, "requires a matching Chorus server version")
		assert.Empty(t, output.String())
		err = confirmWatch(t.Context(), oldURL, &genwatch.ConfirmPayload{
			Agent: "api",
			Confirmation: &genwatch.WatchConfirmation{Swarm: "default", Positions: []*genwatch.WatchPosition{{
				Target: "#auth", After: 0, Through: 1, Generation: "1",
			}}},
		})
		require.ErrorIs(t, err, errWatchUnsupported)
		assert.ErrorContains(t, err, "requires a matching Chorus server version")
		assert.Zero(t, legacyCalls.Load(), "a signal must not reach a read confirmation route")
	})
	t.Run("a stuck terminal service does not block watch", func(t *testing.T) {
		const channel = "#stalled-terminal"
		for _, agent := range []string{"api", "db"} {
			_, err := svc.Join(ctx, &genchorus.JoinPayload{
				Agent: agent, Swarm: "default", Channels: []string{channel}, Model: "test-model",
			})
			require.NoError(t, err)
		}
		_, err := svc.Send(ctx, &genchorus.SendPayload{Agent: "db", To: channel, Text: "@api review complete"})
		require.NoError(t, err)
		t.Setenv("HC_TERMINAL_ID", "t9")
		var out bytes.Buffer
		require.NoError(t, runWatch([]string{"api", "-addr", parsedURL.Host, "-from", channel, "-wait", "0s"}, &out))
		assert.Equal(t, "#stalled-terminal: 1 new. Call read.\n", out.String())
	})

	// 3. When the server is unreachable and stays down, runWatch must fail
	// bounded by watchReconnectWindow (or -wait when shorter) rather than hanging.
	lnDead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate dead port: %v", err)
	}
	deadAddr := lnDead.Addr().String()
	_ = lnDead.Close()

	var deadOut bytes.Buffer
	deadStart := time.Now()
	if err := runWatch([]string{
		"-addr", deadAddr,
		"-agent", "api",
		"-wait", "450ms",
	}, &deadOut); err == nil {
		t.Fatal("expected runWatch against unreachable server to return an error")
	}
	if elapsed := time.Since(deadStart); elapsed < 200*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("expected unreachable runWatch to retry briefly and fail within 450ms..2s, took %v", elapsed)
	}
}

// Terminal accepts the request but never answers before the caller gives up.
func (stalledTerminalLabels) Terminal(ctx context.Context, _ string) (hcdriver.Terminal, bool, error) {
	<-ctx.Done()
	return hcdriver.Terminal{}, false, ctx.Err()
}

// TestRedisHandover verifies the fixed handover behavior:
//  1. Server A auto-starts persistent Redis and serves an open long-poll read.
//  2. Server A begins graceful shutdown with BaseContext tied to shutdown context,
//     canceling the in-flight long-poll read immediately instead of hanging.
//  3. Server A exits without killing Redis.
//  4. Server B starts, connects to the existing Redis, and successfully serves tool calls.
//  5. When Redis is subsequently stopped, Server B's /healthz truthfully reports unhealthy (503).
func TestRedisHandover(t *testing.T) {
	lnRedis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate redis port: %v", err)
	}
	redisPort := lnRedis.Addr().(*net.TCPAddr).Port
	_ = lnRedis.Close()
	redisAddr := fmt.Sprintf("127.0.0.1:%d", redisPort)

	rdbA := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() {
		stopTestRedis(t, rdbA, redisPort)
		_ = rdbA.Close()
	}()

	dataDir := t.TempDir()

	// 1. Server A auto-starts Redis.
	if err := connectOrStartRedis(context.Background(), rdbA, redisAddr, dataDir); err != nil {
		t.Fatalf("Server A connectOrStartRedis: %v", err)
	}

	svcA, err := chorus.New(rdbA)
	if err != nil {
		t.Fatalf("Server A chorus.New: %v", err)
	}
	defer func() { _ = svcA.Close() }()

	sigCtxA, stopSignalsA := context.WithCancel(context.Background())
	defer stopSignalsA()

	lnA, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Server A listen: %v", err)
	}
	httpServerA := &http.Server{
		Handler: chorus.NewHTTPHandler(svcA),
		BaseContext: func(net.Listener) context.Context {
			return sigCtxA
		},
	}
	go func() { _ = httpServerA.Serve(lnA) }()
	baseA, _ := url.Parse("http://" + lnA.Addr().String())

	// Populate initial channel state on Server A.
	for _, agent := range []string{"lead", "watcher", "reviewer"} {
		if _, err := svcA.Join(context.Background(), &genchorus.JoinPayload{
			Agent:    agent,
			Swarm:    "default",
			Channels: []string{"#foundry"},
			Model:    "test-model",
			Tail:     5,
		}); err != nil {
			t.Fatalf("Server A Join(#foundry) as %s: %v", agent, err)
		}
	}

	// 2. Server A serves an in-flight long-poll request AND a background runWatch
	// that must survive the daemon restart without crashing.
	serverAddr := lnA.Addr().String()
	longPollStarted := make(chan struct{})
	longPollDone := make(chan error, 1)
	go func() {
		close(longPollStarted)
		_, readErr := callMCPTool(context.Background(), baseA, "read", map[string]any{
			"agent": "lead", "wait_sec": 10, "limit": 10,
		}, 20*time.Second)
		longPollDone <- readErr
	}()

	var surviveWatchOut bytes.Buffer
	surviveWatchDone := make(chan error, 1)
	go func() {
		surviveWatchDone <- runWatch([]string{
			"watcher",
			"-addr", serverAddr,
			"-mentions=false",
			"-wait", "5s",
		}, &surviveWatchOut)
	}()
	<-longPollStarted
	time.Sleep(100 * time.Millisecond)

	// 3. Server A begins shutdown: canceling sigCtxA cancels in-flight requests immediately.
	shutStart := time.Now()
	stopSignalsA() // trigger BaseContext cancellation

	shutCtx, cancelShut := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShut()
	if err := httpServerA.Shutdown(shutCtx); err != nil {
		t.Fatalf("httpServerA.Shutdown: %v", err)
	}
	shutDuration := time.Since(shutStart)
	if shutDuration > 2*time.Second {
		t.Fatalf("expected graceful shutdown to complete promptly via BaseContext cancellation, took %v", shutDuration)
	}

	// Verify raw single-request long-poll returned without hanging for 10s.
	select {
	case <-longPollDone:
	case <-time.After(time.Second):
		t.Fatal("long-poll request did not return after server shutdown")
	}

	// 4. Server B starts on the same address against the same Redis and dataDir.
	rdbB := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() { _ = rdbB.Close() }()
	if err := connectOrStartRedis(context.Background(), rdbB, redisAddr, dataDir); err != nil {
		t.Fatalf("Server B connectOrStartRedis: %v", err)
	}

	svcB, err := chorus.New(rdbB)
	if err != nil {
		t.Fatalf("Server B chorus.New: %v", err)
	}
	defer func() { _ = svcB.Close() }()

	// Model the final Redis deadline left when an old daemon lost its
	// connection before it could release the watch. A reconnecting command
	// must wait for this lease without accepting another owner's watch.
	oldDeadline, err := rdbB.Time(t.Context()).Result()
	require.NoError(t, err)
	require.NoError(t, rdbB.HSet(t.Context(), "chorus:default:watch:watcher",
		"owner", "previous-daemon", "until", oldDeadline.Add(1500*time.Millisecond).UnixMilli()).Err())
	var watchRetry atomic.Bool
	watchHandler := chorus.NewHTTPHandler(svcB)
	lnB, err := net.Listen("tcp", serverAddr)
	if err != nil {
		t.Fatalf("Server B listen on %s: %v", serverAddr, err)
	}
	httpServerB := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		watchHandler.ServeHTTP(w, req)
		if req.URL.Path == "/watch/signal/collect" && w.Header().Get("goa-error") == "watch_in_use" {
			watchRetry.Store(true)
		}
	})}
	go func() { _ = httpServerB.Serve(lnB) }()
	defer func() { _ = httpServerB.Close() }()
	baseB, _ := url.Parse("http://" + lnB.Addr().String())

	// Publish a message on Server B and verify the surviving runWatch reconnects and delivers it.
	if _, err := svcB.Send(context.Background(), &genchorus.SendPayload{
		Agent: "reviewer",
		To:    "#foundry",
		Text:  "LGTM on max_tokens fix",
	}); err != nil {
		t.Fatalf("Server B Send(#foundry): %v", err)
	}
	select {
	case watchErr := <-surviveWatchDone:
		if watchErr != nil {
			t.Fatalf("expected runWatch to survive Server A -> Server B restart, got error: %v", watchErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for surviving runWatch to wake on Server B message")
	}
	require.True(t, watchRetry.Load(), "the reconnect encountered the old daemon's shared lease")
	wantSurvive := "#foundry: 1 new. Call read.\n! watch: " +
		watchhint.Instruction("chorus watch watcher -addr '"+serverAddr+"' -mentions=false -wait 5s") + "\n"
	if got := surviveWatchOut.String(); got != wantSurvive {
		t.Fatalf("surviving runWatch output = %q, want %q", got, wantSurvive)
	}
	watcherRead, err := svcB.Read(t.Context(), &genchorus.ReadPayload{Agent: "watcher", Limit: 20})
	require.NoError(t, err)
	require.Len(t, watcherRead.Content, 1)
	text, ok := watcherRead.Content[0].Content.AsText()
	require.True(t, ok)
	assert.Contains(t, text.Text, "#foundry#1 @reviewer: LGTM on max_tokens fix")

	// 5. Server B tool calls succeed and access pre-existing swarm state.
	whoRes, err := svcB.Who(context.Background(), &genchorus.WhoPayload{
		Agent: "lead",
		Swarm: "default",
		Model: "test-model",
	})
	if err != nil {
		t.Fatalf("Server B Who tool call failed: %v", err)
	}
	if len(whoRes.Content) == 0 {
		t.Fatalf("Server B Who returned empty content")
	}
	whoBranch, ok := whoRes.Content[0].Content.AsText()
	if !ok || whoBranch == nil {
		t.Fatalf("expected text content branch in who response")
	}
	if !strings.Contains(whoBranch.Text, "#foundry") {
		t.Fatalf("expected Server B directory to contain #foundry, got: %q", whoBranch.Text)
	}
	if !strings.Contains(whoBranch.Text, "@lead") {
		t.Fatalf("expected Server B directory to contain @lead, got: %q", whoBranch.Text)
	}

	if _, err := callMCPTool(context.Background(), baseB, "read", map[string]any{
		"agent": "lead", "limit": 10,
	}, 10*time.Second); err != nil {
		t.Fatalf("Server B read tool call failed: %v", err)
	}

	// 6. /healthz on Server B reports healthy and returns X-Chorus-Version.
	if healthy, ver := probeServer("http://" + lnB.Addr().String()); !healthy || ver != genchorus.APIVersion {
		t.Fatalf("expected Server B to be healthy with version %q, got (%v, %q)", genchorus.APIVersion, healthy, ver)
	}

	// 7. When Redis is stopped, /healthz truthfully reports unhealthy.
	stopTestRedis(t, rdbB, redisPort)
	if healthy, _ := probeServer("http://" + lnB.Addr().String()); healthy {
		t.Fatal("expected Server B to report unhealthy after Redis stopped")
	}
}

// TestStatusAndVersion verifies that runStatus reports the live server version
// from GET /healthz when reachable (and fails when unreachable or Redis is down),
// that dispatch handles version flags and the version subcommand, and that
// invoking an MCP tool name on the CLI returns a self-correcting error.
func TestStatusAndVersion(t *testing.T) {
	lnRedis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate redis port: %v", err)
	}
	redisPort := lnRedis.Addr().(*net.TCPAddr).Port
	_ = lnRedis.Close()
	redisAddr := fmt.Sprintf("127.0.0.1:%d", redisPort)

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() {
		stopTestRedis(t, rdb, redisPort)
		_ = rdb.Close()
	}()
	if err := connectOrStartRedis(context.Background(), rdb, redisAddr, t.TempDir()); err != nil {
		t.Fatalf("connectOrStartRedis: %v", err)
	}
	svc, err := chorus.New(rdb)
	if err != nil {
		t.Fatalf("chorus.New: %v", err)
	}
	defer func() {
		_ = svc.Close()
	}()

	srv := httptest.NewServer(chorus.NewHTTPHandler(svc))
	defer srv.Close()

	parsedURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}

	var statusOut bytes.Buffer
	if err := runStatus([]string{"-addr", parsedURL.Host}, &statusOut); err != nil {
		t.Fatalf("runStatus(running) failed: %v", err)
	}
	wantStatus := fmt.Sprintf("Chorus v%s is running\n  Dashboard: http://localhost:%s/\n  MCP:       http://localhost:%s/mcp\n", genchorus.APIVersion, parsedURL.Port(), parsedURL.Port())
	if statusOut.String() != wantStatus {
		t.Fatalf("runStatus(running) = %q, want %q", statusOut.String(), wantStatus)
	}

	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}))
	defer legacySrv.Close()
	legacyURL, err := url.Parse(legacySrv.URL)
	if err != nil {
		t.Fatalf("parse legacy server URL: %v", err)
	}
	var legacyOut bytes.Buffer
	if err := runStatus([]string{"-addr", legacyURL.Host}, &legacyOut); err != nil {
		t.Fatalf("runStatus(legacy) failed: %v", err)
	}
	wantLegacy := fmt.Sprintf("Chorus is running\n  Dashboard: http://localhost:%s/\n  MCP:       http://localhost:%s/mcp\n", legacyURL.Port(), legacyURL.Port())
	if legacyOut.String() != wantLegacy {
		t.Fatalf("runStatus(legacy) = %q, want %q", legacyOut.String(), wantLegacy)
	}

	if err := runStatus([]string{"-addr", "127.0.0.1:1"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected runStatus(stopped) to return an error")
	}

	wantVer := fmt.Sprintf("chorus v%s\n", genchorus.APIVersion)
	for _, arg := range []string{"version", "-version", "--version", "-v"} {
		var verOut bytes.Buffer
		if err := dispatch([]string{arg}, &verOut); err != nil {
			t.Fatalf("dispatch(%q) failed: %v", arg, err)
		}
		if verOut.String() != wantVer {
			t.Fatalf("dispatch(%q) = %q, want %q", arg, verOut.String(), wantVer)
		}
	}

	for _, toolName := range []string{"who", "join", "leave", "send", "read"} {
		err := dispatch([]string{toolName}, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "is a Chorus MCP tool, not a CLI subcommand") {
			t.Fatalf("expected MCP guidance error from dispatch(%q), got %v", toolName, err)
		}
	}

	repoSkill, err := os.ReadFile(filepath.Join("..", "..", ".agents", "skills", "chorus", "SKILL.md"))
	if err != nil {
		t.Fatalf("read .agents/skills/chorus/SKILL.md: %v", err)
	}
	if !bytes.Equal(repoSkill, skills.ChorusSkillMD) {
		t.Fatal(".agents/skills/chorus/SKILL.md and skills/chorus/SKILL.md are out of sync")
	}
	skillText := string(repoSkill)
	assert.Contains(t, strings.Join(strings.Fields(skillText), " "),
		watchhint.Instruction("chorus watch <handle>"))
	if !strings.Contains(skillText, `"type":"turn_context"`) || strings.Contains(skillText, `"type": "turn_context"`) {
		t.Fatal("SKILL.md must match compact Codex rollout JSON (\"type\":\"turn_context\") without space")
	}
	if !strings.Contains(skillText, `${CODEX_HOME:-$HOME/.codex}`) || strings.Contains(skillText, `${CODEX_HOME:-~`) {
		t.Fatal("SKILL.md must use ${CODEX_HOME:-$HOME/.codex} rather than unexpanded tilde inside parameter expansion")
	}
}

// TestStartLocalRedisFallbacks verifies that startLocalRedis falls back cleanly
// from redis-server to valkey-server, docker, and podman, exercises podman run
// with the fully qualified docker.io/library/redis:7-alpine image and SELinux
// bind-mount rules when no existing container starts, and reports a clear error
// when none are installed.
func TestStartLocalRedisFallbacks(t *testing.T) {
	t.Run("missing all runtimes", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		err := startLocalRedis("16399", t.TempDir())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "valkey-server")
		assert.Contains(t, err.Error(), "podman")
	})

	t.Run("valkey-server fallback", func(t *testing.T) {
		bin := t.TempDir()
		argsFile := filepath.Join(t.TempDir(), "valkey-args.txt")
		script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > %q\n", argsFile)
		require.NoError(t, os.WriteFile(filepath.Join(bin, "valkey-server"), []byte(script), 0o755))
		t.Setenv("PATH", bin)

		dataDir := t.TempDir()
		require.NoError(t, startLocalRedis("16398", dataDir))
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if raw, err := os.ReadFile(argsFile); err == nil && strings.Contains(string(raw), "16398") {
				assert.Contains(t, string(raw), "--appendonly")
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("expected valkey-server stub to record startup arguments")
	})

	t.Run("podman run fallback", func(t *testing.T) {
		bin := t.TempDir()
		argsFile := filepath.Join(t.TempDir(), "podman-args.txt")
		// Fail "start" so startRedisDocker proceeds through "rm -f" and "run -d".
		script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$*\" >> %q\nif [ \"$1\" = \"start\" ]; then exit 1; fi\nexit 0\n", argsFile)
		require.NoError(t, os.WriteFile(filepath.Join(bin, "podman"), []byte(script), 0o755))
		t.Setenv("PATH", bin)

		dataDir := t.TempDir()
		require.NoError(t, startLocalRedis("16397", dataDir))
		raw, err := os.ReadFile(argsFile)
		require.NoError(t, err)
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.Len(t, lines, 3)
		assert.Equal(t, "start chorus-redis-16397", lines[0])
		assert.Equal(t, "rm -f chorus-redis-16397", lines[1])
		wantMount := containerDataMount(runtime.GOOS, "podman", dataDir)
		assert.Equal(
			t,
			fmt.Sprintf("run -d --name chorus-redis-16397 -p 127.0.0.1:16397:6379 -v %s docker.io/library/redis:7-alpine redis-server --appendonly yes --save 60 1", wantMount),
			lines[2],
		)
	})

	t.Run("SELinux container mount rules", func(t *testing.T) {
		assert.Equal(t, "/var/data:/data:Z", containerDataMount("linux", "/usr/bin/podman", "/var/data"))
		assert.Equal(t, "/var/data:/data", containerDataMount("darwin", "/opt/homebrew/bin/podman", "/var/data"))
		assert.Equal(t, "/var/data:/data", containerDataMount("linux", "/usr/bin/docker", "/var/data"))
	})
}

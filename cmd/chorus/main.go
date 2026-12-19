// Command chorus runs and manages the Chorus multi-agent coordination MCP
// server backed by Pulse and Redis.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/goadesign/chorus/chorus"
	genchorus "github.com/goadesign/chorus/gen/chorus"
	"github.com/redis/go-redis/v9"
)

type (
	// serverConfig holds the CLI configuration for the Chorus HTTP server.
	serverConfig struct {
		// addr is the TCP listen address for the MCP HTTP server.
		addr string
		// redisAddr is the host:port of the backing Redis instance.
		redisAddr string
		// redisPassword is the optional password used to authenticate with Redis.
		redisPassword string
		// redisDB is the Redis database index.
		redisDB int
		// swarmTTL is the sliding TTL applied to swarm replicated maps and streams.
		swarmTTL time.Duration
		// streamMaxLen is the maximum number of messages retained per stream.
		streamMaxLen int
		// onlineWindow is the inactivity duration after which an idle agent is no longer reachable.
		onlineWindow time.Duration
		// origins is a comma-separated list of allowed Origin header values.
		origins string
	}

	// restartTarget is the binary a successful POST /update installed, which
	// serve replaces this process with after runServe shuts down, and the
	// release of the install and background service locks. The locks end when
	// the process replaces itself or when unlock is called after a failure.
	restartTarget struct {
		// exe is the installed binary to restart on.
		exe string
		// unlock releases both update locks.
		unlock func() error
	}
)

const (
	// defaultListenAddr is the default HTTP listen address. It accepts
	// connections only from the same machine, because Chorus has no
	// authentication: any client that can reach the port can join under any
	// handle and read every swarm. Operators who need network access pass
	// -addr explicitly (for example -addr :9440). The port 9440 references
	// A440, the 440 Hz concert pitch standard used to tune an ensemble.
	defaultListenAddr = "127.0.0.1:9440"
	// defaultRedisAddr matches the IPv4 listener used when Chorus starts Redis.
	defaultRedisAddr = "127.0.0.1:6379"
	// defaultSwarmTTL is the default sliding TTL for swarm state and streams.
	defaultSwarmTTL = 24 * time.Hour
	// defaultStreamMaxLen is the default maximum retained messages per stream.
	defaultStreamMaxLen = 500
	// defaultOnlineWindow is the default agent inactivity expiration window.
	defaultOnlineWindow = 5 * time.Minute
	// initialPingTimeout bounds the fast check for an already-running Redis instance.
	initialPingTimeout = 500 * time.Millisecond
	// autoStartTimeout bounds waiting for an auto-started local Redis or Docker container.
	autoStartTimeout = 15 * time.Second
	// shutdownTimeout bounds graceful HTTP and Pulse shutdown.
	shutdownTimeout = 10 * time.Second
	// departureCheckInterval is how often the server starts looking for
	// registrations that ran out, so a channel normally learns that a member
	// dropped out within this long of the member's online window ending. It
	// is not a bound: recording a departure waits for leases and storage like
	// any other write. A check reads only this server's memory unless there
	// is a departure to record.
	departureCheckInterval = 15 * time.Second
	// dockerContainerName is the container name prefix used when auto-starting Redis via Docker.
	dockerContainerName = "chorus-redis"
	// dockerRedisImage is the fully qualified Redis image used when auto-starting Redis via Docker or Podman.
	dockerRedisImage = "docker.io/library/redis:7-alpine"
)

// main is the CLI entrypoint for the chorus command.
func main() {
	if err := dispatch(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "chorus: %v\n", err)
		os.Exit(1)
	}
}

// dispatch routes CLI subcommands ("up", "down", "status", "ui", "demo", "stdio",
// "setup", "watch", "team", "update", "version", "serve") or defaults to running
// the foreground server when invoked with server flags or no arguments.
func dispatch(args []string, out io.Writer) error {
	if len(args) > 0 {
		if args[0] == "version" || args[0] == "-version" || args[0] == "--version" || args[0] == "-v" {
			fmt.Fprintf(out, "chorus v%s\n", genchorus.APIVersion)
			return nil
		}
		if !strings.HasPrefix(args[0], "-") {
			switch args[0] {
			case "up":
				return runUp(args[1:], out)
			case "down":
				return runDown(args[1:], out)
			case "status":
				return runStatus(args[1:], out)
			case "ui":
				return runUI(args[1:], out, openBrowser)
			case "demo":
				return runDemo(args[1:], out, openBrowser)
			case "stdio":
				return runStdio(args[1:], os.Stdin, out)
			case "setup":
				return runSetup(args[1:], out)
			case "watch":
				return runWatch(args[1:], out)
			case "team":
				return runTeam(args[1:], os.Stdin, out)
			case "update":
				exe, err := os.Executable()
				if err != nil {
					return fmt.Errorf("resolve chorus executable path: %w", err)
				}
				return runUpdate(args[1:], os.Stdin, out, defaultReleaseSource(), exe)
			case "serve":
				return serve(args[1:])
			case "who", "join", "leave", "send", "read":
				return fmt.Errorf("%q is a Chorus MCP tool, not a CLI subcommand; call the %q Chorus MCP tool directly and follow the wake instructions in the join result", args[0], args[0])
			default:
				return fmt.Errorf("unknown subcommand %q (expected: up, down, status, ui, demo, stdio, setup, watch, team, update, version, serve)", args[0])
			}
		}
	}
	return serve(args)
}

// serve runs the server with args until it stops. When it stopped because
// POST /update installed a new binary, serve replaces this process with that
// binary, keeping the process ID, the original command-line arguments
// (os.Args), and the environment, so the server comes back with exactly the
// same flags and Redis password under the same terminal, launchd job, or
// systemd unit. An exec failure is returned, so the process exits nonzero
// and a service manager restarts it.
func serve(args []string) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve chorus executable path: %w", err)
	}
	target, err := runServe(args, defaultReleaseSource(), exe)
	if err != nil || target == nil {
		return err
	}
	slog.Info("restarting chorus on the updated binary", "exe", target.exe)
	if err := restartProcess(target.exe); err != nil {
		releaseInstallLock(target.unlock)
		return err
	}
	return nil
}

// runServe parses server flags, connects to (or auto-starts) Redis, and serves
// the Chorus MCP endpoint and dashboard until interrupted. It also serves
// GET and POST /update, which let the dashboard and "chorus update" update
// this server, started from exe, to a release from releases. After a
// successful POST /update, runServe shuts down exactly as on SIGTERM and
// returns the binary to restart on, with its update locks still held;
// otherwise it returns nil.
func runServe(args []string, releases releaseSource, exe string) (*restartTarget, error) {
	cfg, err := parseServerFlags(args)
	if err != nil {
		return nil, err
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.redisAddr,
		Password: cfg.redisPassword,
		DB:       cfg.redisDB,
	})
	defer func() {
		_ = rdb.Close()
	}()

	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("resolve home directory: %w", err)
	}
	redisDataDir := filepath.Join(homeDir, ".chorus", "redis")

	if err := connectOrStartRedis(context.Background(), rdb, cfg.redisAddr, redisDataDir); err != nil {
		return nil, err
	}

	hc, bindings := localHCDriver()
	serviceOptions := []chorus.Option{
		chorus.WithSwarmTTL(cfg.swarmTTL),
		chorus.WithStreamMaxLen(cfg.streamMaxLen),
		chorus.WithOnlineWindow(cfg.onlineWindow),
		chorus.WithTerminalBindings(bindings),
	}
	if bindings != nil && chorus.IsLoopbackHost(cfg.addr) {
		serviceOptions = append(serviceOptions, chorus.WithTerminalObservation(hc.observeConnection))
		if launcher := localHerdrAgentLauncher(homeDir, cfg.addr); launcher != nil {
			serviceOptions = append(serviceOptions, chorus.WithAgentLauncher(launcher))
		}
	}
	svc, err := chorus.New(rdb, serviceOptions...)
	if err != nil {
		return nil, fmt.Errorf("create chorus service: %w", err)
	}
	defer func() {
		_ = svc.Close()
	}()

	// The dashboard submits messages from the server's own
	// origin, and browsers always send Origin on POST, so the loopback origins
	// for the listen port are always allowed alongside -origins.
	origins := loopbackOrigins(cfg.addr)
	for _, o := range strings.Split(cfg.origins, ",") {
		trimmed := strings.TrimSpace(o)
		if trimmed != "" {
			origins = append(origins, trimmed)
		}
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	// serveCtx ends on SIGINT, SIGTERM, or a restart requested by
	// POST /update, which first records the binary to restart on in next.
	serveCtx, stopServing := context.WithCancel(sigCtx)
	defer stopServing()
	stopDriver := startHCDriver(serveCtx, hc, bindings, svc, cfg.onlineWindow)
	defer stopDriver()
	go checkDepartures(serveCtx, departureCheckInterval, svc.CheckDepartures)
	var next atomic.Pointer[restartTarget]

	updates := chorus.LocalOnly(origins...)(loopbackPeer(&updateHandler{
		releases: releases,
		exe:      exe,
		addr:     cfg.addr,
		homeDir:  homeDir,
		restart: func(exe string, unlock func() error) {
			next.Store(&restartTarget{exe: exe, unlock: unlock})
			stopServing()
		},
	}))
	routes := chorus.NewHTTPHandler(svc, origins...)
	requestCtx, stopRequests := context.WithCancelCause(context.Background())
	defer stopRequests(nil)

	httpServer := &http.Server{
		Addr: cfg.addr,
		// /update belongs to this command, not to the embeddable chorus
		// handler, because it replaces this executable and restarts it.
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/update" {
				updates.ServeHTTP(w, r)
				return
			}
			routes.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return requestCtx
		},
	}
	// Let active requests report shutdown after the server stops accepting
	// connections. A watcher can then reconnect without racing a dying listener.
	httpServer.RegisterOnShutdown(func() { stopRequests(chorus.ErrServerStopping) })

	errCh := make(chan error, 1)
	go func() {
		slog.Info("chorus MCP server listening", "version", genchorus.APIVersion, "addr", cfg.addr, "endpoint", "/mcp", "redis", cfg.redisAddr)
		if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
			return
		}
		errCh <- nil
	}()

	select {
	case serveErr := <-errCh:
		return nil, serveErr
	case <-serveCtx.Done():
		slog.Info("shutting down chorus MCP server")
		shutCtx, cancelShut := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancelShut()
		restart := next.Load()
		shutErr := httpServer.Shutdown(shutCtx)
		if shutErr == nil {
			shutErr = <-errCh
		}
		if shutErr != nil {
			if restart != nil {
				releaseInstallLock(restart.unlock)
			}
			return nil, fmt.Errorf("shutdown http server: %w", shutErr)
		}
		return restart, nil
	}
}

// checkDepartures calls check once per interval until ctx ends. The server
// passes chorus.Service.CheckDepartures, which announces the members whose
// registration ran out; this timer is what tells a channel that a member
// dropped out while every other agent is idle.
func checkDepartures(ctx context.Context, interval time.Duration, check func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check(ctx)
		}
	}
}

// restartProcess replaces this process with the binary at next, passing it
// this process's command-line arguments (os.Args[1:]) and environment
// unchanged, so the process ID, flags, and Redis password stay the same. It
// returns only when the replacement fails.
func restartProcess(next string) error {
	if err := syscall.Exec(next, append([]string{next}, os.Args[1:]...), os.Environ()); err != nil {
		return fmt.Errorf("restart chorus on %s: %w", next, err)
	}
	return nil
}

// parseServerFlags parses CLI flags and environment variable defaults into serverConfig.
func parseServerFlags(args []string) (serverConfig, error) {
	var cfg serverConfig
	defaultRedis := os.Getenv("REDIS_ADDR")
	if defaultRedis == "" {
		defaultRedis = defaultRedisAddr
	}
	fs := flag.NewFlagSet("chorus", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: chorus [up|down|status|ui|demo|stdio|setup|watch|team|update|version|serve] [flags]\n\nFlags:\n  -version, --version, -v\n    \tPrint Chorus version and exit\n")
		fs.PrintDefaults()
	}
	fs.StringVar(&cfg.addr, "addr", defaultListenAddr, "HTTP listen address")
	fs.StringVar(&cfg.redisAddr, "redis-addr", defaultRedis, "Redis server address (host:port)")
	fs.StringVar(&cfg.redisPassword, "redis-password", os.Getenv("REDIS_PASSWORD"), "Redis password")
	fs.IntVar(&cfg.redisDB, "redis-db", 0, "Redis database index")
	fs.DurationVar(&cfg.swarmTTL, "swarm-ttl", defaultSwarmTTL, "Sliding TTL for swarm state and streams")
	fs.IntVar(&cfg.streamMaxLen, "stream-max-len", defaultStreamMaxLen, "Maximum retained messages per channel or DM stream")
	fs.DurationVar(&cfg.onlineWindow, "online-window", defaultOnlineWindow, "Inactivity window before an idle agent is no longer reachable")
	fs.StringVar(&cfg.origins, "origins", "", "Comma-separated list of allowed HTTP Origin header values")
	if err := fs.Parse(args); err != nil {
		return serverConfig{}, err
	}
	if fs.NArg() > 0 {
		return serverConfig{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return cfg, nil
}

// connectOrStartRedis verifies connectivity to rdb at redisAddr. When redisAddr
// targets a local loopback port and no server is listening, it automatically
// launches a persistent, detached redis-server subprocess or Docker container
// backed by dataDir so swarms and channel histories outlive individual server runs.
func connectOrStartRedis(ctx context.Context, rdb *redis.Client, redisAddr, dataDir string) error {
	if err := pingRedis(ctx, rdb, initialPingTimeout); err == nil {
		return nil
	}

	port, ok := loopbackPort(redisAddr)
	if !ok {
		return fmt.Errorf("connect to redis at %s: server unreachable", redisAddr)
	}

	if err := startLocalRedis(port, dataDir); err != nil {
		return fmt.Errorf(
			"redis is not running at %s and could not be auto-started (%w); install Redis or Valkey ('brew install redis', 'sudo apt-get install -y redis-server', 'sudo dnf install -y valkey'), or start Docker/Podman",
			redisAddr,
			err,
		)
	}

	deadline := time.Now().Add(autoStartTimeout)
	for time.Now().Before(deadline) {
		if err := pingRedis(ctx, rdb, initialPingTimeout); err == nil {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for auto-started redis at %s", redisAddr)
}

// pingRedis pings rdb with a bounded timeout.
func pingRedis(ctx context.Context, rdb *redis.Client, timeout time.Duration) error {
	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return rdb.Ping(pingCtx).Err()
}

// loopbackPort extracts the TCP port if addr is a local loopback address
// (localhost, 127.0.0.1, or ::1).
func loopbackPort(addr string) (string, bool) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" {
		return "", false
	}
	if host == "" || strings.EqualFold(host, "localhost") {
		return port, true
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return "", false
	}
	return port, true
}

// startLocalRedis starts a detached, persistent local Redis-compatible server
// on port backed by dataDir using a local redis-server or valkey-server binary
// or a Docker/Podman container.
func startLocalRedis(port, dataDir string) error {
	for _, name := range []string{"redis-server", "valkey-server"} {
		if serverBin, err := exec.LookPath(name); err == nil {
			return startRedisSubprocess(serverBin, port, dataDir)
		}
	}
	for _, runtimeBin := range []string{"docker", "podman"} {
		if containerBin, err := exec.LookPath(runtimeBin); err == nil {
			return startRedisDocker(containerBin, port, dataDir)
		}
	}
	return errors.New("none of redis-server, valkey-server, docker, or podman found in PATH")
}

// startRedisSubprocess launches a persistent redis-server or valkey-server
// process bound to 127.0.0.1:port in its own session, persisting data to
// dataDir with appendonly yes.
func startRedisSubprocess(serverBin, port, dataDir string) error {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("create redis data dir %s: %w", dataDir, err)
	}
	logPath := filepath.Join(dataDir, "redis.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open redis log file %s: %w", logPath, err)
	}
	defer func() {
		_ = logFile.Close()
	}()

	binName := filepath.Base(serverBin)
	cmd := exec.Command(
		serverBin,
		"--bind", "127.0.0.1",
		"--port", port,
		"--dir", dataDir,
		"--appendonly", "yes",
		"--save", "60", "1",
		"--loglevel", "warning",
	)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", binName, err)
	}
	slog.Info(
		"auto-started detached local Redis-compatible subprocess",
		"binary", binName,
		"addr", "127.0.0.1:"+port,
		"dir", dataDir,
		"pid", cmd.Process.Pid,
	)
	_ = cmd.Process.Release()
	return nil
}

// startRedisDocker launches a persistent redis container bound to
// 127.0.0.1:port via Docker or Podman, mounting dataDir into /data.
func startRedisDocker(containerBin, port, dataDir string) error {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("create redis data dir %s: %w", dataDir, err)
	}
	runtimeName := filepath.Base(containerBin)
	container := fmt.Sprintf("%s-%s", dockerContainerName, port)
	if err := exec.Command(containerBin, "start", container).Run(); err == nil {
		slog.Info("re-started existing redis container", "runtime", runtimeName, "container", container, "addr", "127.0.0.1:"+port)
		return nil
	}
	_ = exec.Command(containerBin, "rm", "-f", container).Run()
	mountSpec := containerDataMount(runtime.GOOS, containerBin, dataDir)
	out, err := exec.Command(
		containerBin,
		"run", "-d",
		"--name", container,
		"-p", fmt.Sprintf("127.0.0.1:%s:6379", port),
		"-v", mountSpec,
		dockerRedisImage,
		"redis-server",
		"--appendonly", "yes",
		"--save", "60", "1",
	).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s run %s: %w (%s)", runtimeName, dockerRedisImage, err, strings.TrimSpace(string(out)))
	}
	slog.Info(
		"auto-started persistent redis container",
		"runtime", runtimeName,
		"container", container,
		"addr", "127.0.0.1:"+port,
		"dir", dataDir,
	)
	return nil
}

// containerDataMount formats the host-to-container /data bind-mount argument,
// appending the SELinux private relabel suffix (:Z) when Podman runs on Linux
// so rootless containers on Fedora/RHEL can write AOF files into dataDir.
func containerDataMount(goos, containerBin, dataDir string) string {
	mountSpec := fmt.Sprintf("%s:/data", dataDir)
	if goos == "linux" && filepath.Base(containerBin) == "podman" {
		return mountSpec + ":Z"
	}
	return mountSpec
}

// loopbackOrigins returns the browser Origin values of a page served by this
// server on the port in addr: http://localhost:<port>, http://127.0.0.1:<port>,
// and http://[::1]:<port>, plus the listen host's own origin when it is
// another loopback IP (such as 127.0.0.2), which is where the dashboard is
// reached when Chorus listens only there. It returns nil when addr has no port.
func loopbackOrigins(addr string) []string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" {
		return nil
	}
	origins := []string{
		"http://localhost:" + port,
		"http://127.0.0.1:" + port,
		"http://[::1]:" + port,
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() && !ip.Equal(net.IPv4(127, 0, 0, 1)) && !ip.Equal(net.IPv6loopback) {
		origins = append(origins, "http://"+net.JoinHostPort(host, port))
	}
	return origins
}

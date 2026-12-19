// This file checks how text and Codex watches end and resume when their HTTP server stops.
package chorus_test

import (
	"context"
	"errors"
	"net"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goa "goa.design/goa/v3/pkg"
)

// watchShutdownHook pauses one Redis lookup before it runs, or a watch start
// after Redis records the lease but before the HTTP request receives its reply.
type watchShutdownHook struct {
	redis.Hook
	worker    string
	lease     string
	started   chan struct{}
	fired     atomic.Bool
	afterSave bool
}

// TestWatchRecoversAfterDaemonShutdown checks the lease and the public error for
// each phase of a blocking request, then accepts a new directed message on a
// replacement server.
func TestWatchRecoversAfterDaemonShutdown(t *testing.T) {
	for _, mode := range []struct {
		name string
		wait func(context.Context, *genwatchclient.Client, string) (any, error)
	}{
		{
			name: "plain",
			wait: func(ctx context.Context, client *genwatchclient.Client, agent string) (any, error) {
				return client.Collect()(ctx, &genwatch.CollectPayload{
					Agent: agent, WaitSec: 10, Limit: 20, MentionsOnly: true, Fresh: true,
				})
			},
		},
		{
			name: "codex",
			wait: func(ctx context.Context, client *genwatchclient.Client, agent string) (any, error) {
				return client.ClaimWake()(ctx, &genwatch.ClaimWakePayload{
					Agent: agent, ThreadID: codexRoot, WaitSec: 10,
				})
			},
		},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, phase := range []struct {
				name            string
				stopDaemon      bool
				pauseAdmission  bool
				watchMayBeSaved bool
				failCleanup     bool
			}{
				{name: "daemon stops during registration lookup", stopDaemon: true, pauseAdmission: true},
				{name: "daemon stops after saving the lease", stopDaemon: true, pauseAdmission: true, watchMayBeSaved: true},
				{name: "daemon stops with failed lease cleanup", stopDaemon: true, pauseAdmission: true, watchMayBeSaved: true, failCleanup: true},
				{name: "daemon stops during wait", stopDaemon: true, watchMayBeSaved: true},
				{name: "caller cancels during registration lookup", pauseAdmission: true},
				{name: "caller cancels during wait", watchMayBeSaved: true},
			} {
				t.Run(phase.name, func(t *testing.T) {
					const swarm, worker = "watch-daemon-shutdown", "worker"
					c := newTestCluster(t, 2, nil)
					lead := c.newAgent(1, swarm, "lead")
					agent := c.newAgent(1, swarm, worker)
					join := map[string]any{"channels": []string{"#work"}}
					lead.call("join", join)
					codexCall(t, agent, codexRoot, "join", join, false)

					requestRoot, stopRequests := context.WithCancelCause(t.Context())
					defer stopRequests(nil)
					server := httptest.NewUnstartedServer(chorus.NewHTTPHandler(c.replicas[0].svc))
					server.Config.BaseContext = func(net.Listener) context.Context { return requestRoot }
					server.Config.RegisterOnShutdown(func() { stopRequests(chorus.ErrServerStopping) })
					server.Start()
					t.Cleanup(server.Close)

					client := nativeWatchClient(t, server)
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					lease := "chorus:" + swarm + ":watch:" + worker
					var hook *watchShutdownHook
					if phase.pauseAdmission {
						hook = &watchShutdownHook{
							Hook: &redisFault{}, worker: worker, lease: lease,
							started: make(chan struct{}), afterSave: phase.watchMayBeSaved,
						}
						c.rdb.AddHook(hook)
					}
					if phase.failCleanup {
						failNextRedisCommand(c, "close")
					}
					done := make(chan error, 1)
					go func() {
						_, err := mode.wait(ctx, client, worker)
						done <- err
					}()
					if hook != nil {
						select {
						case <-hook.started:
						case err := <-done:
							t.Fatalf("watch ended before the selected Redis operation: %v", err)
						case <-time.After(2 * time.Second):
							t.Fatal("watch did not reach the selected Redis operation")
						}
						if !phase.watchMayBeSaved {
							require.Zero(t, c.rdb.Exists(t.Context(), lease).Val())
						}
					}
					if phase.watchMayBeSaved {
						require.Eventually(t, func() bool {
							return c.rdb.Exists(t.Context(), lease).Val() == 1
						}, 2*time.Second, 10*time.Millisecond)
					}

					if phase.stopDaemon {
						shutdownCtx, stop := context.WithTimeout(t.Context(), 3*time.Second)
						defer stop()
						require.NoError(t, server.Config.Shutdown(shutdownCtx))
						err := <-done
						var serviceErr *goa.ServiceError
						if phase.failCleanup {
							require.ErrorContains(t, err, "close watch state")
							assert.False(t, errors.As(err, &serviceErr), "cleanup failure must stay visible")
							assert.EqualValues(t, 1, c.rdb.Exists(t.Context(), lease).Val())
							return
						}
						require.ErrorAs(t, err, &serviceErr)
						assert.Equal(t, "watch_lease_lost", serviceErr.Name)
						assert.True(t, serviceErr.Temporary)
					} else {
						cancel()
						require.ErrorIs(t, <-done, context.Canceled)
						assert.NoError(t, requestRoot.Err())
					}
					require.Eventually(t, func() bool {
						return c.rdb.Exists(t.Context(), lease).Val() == 0
					}, 2*time.Second, 10*time.Millisecond)

					lead.send("@"+worker, "A new message after the wait ended.", 0)
					replacement := nativeWatchClient(t, c.replicas[1].httpServer)
					result, err := mode.wait(t.Context(), replacement, worker)
					require.NoError(t, err)
					switch wake := result.(type) {
					case *genwatch.CollectResult:
						_, delivered := wake.Outcome.AsDelivery()
						assert.True(t, delivered)
					case *genwatch.ClaimWakeResult:
						assert.True(t, wake.Granted)
					default:
						t.Fatalf("unexpected watch result %T", result)
					}
					assert.Contains(t, codexCall(t, agent, codexRoot, "read", nil, false), "A new message after the wait ended.")
				})
			}
		})
	}
}

// ProcessHook leaves all other Redis commands, including cleanup and recovery,
// on the real client. An unloaded Redis script can retry before the pause.
func (h *watchShutdownHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		lookup := len(args) == 3 && args[0] == "hget" && args[1] == "chorus:agents" && args[2] == h.worker
		start := slices.Contains(args, any(h.lease)) && slices.Contains(args, any("start"))
		if h.fired.Load() || h.afterSave && !start || !h.afterSave && !lookup {
			return next(ctx, cmd)
		}
		if h.afterSave {
			if err := next(ctx, cmd); err != nil {
				return err
			}
		}
		if !h.fired.CompareAndSwap(false, true) {
			if h.afterSave {
				return nil
			}
			return next(ctx, cmd)
		}
		close(h.started)
		<-ctx.Done()
		err := ctx.Err()
		cmd.SetErr(err)
		return err
	}
}

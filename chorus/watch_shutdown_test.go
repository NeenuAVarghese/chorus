// This file checks how text and Codex watches end and resume when their HTTP server stops.
package chorus_test

import (
	"context"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/goadesign/chorus/chorus"
	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goa "goa.design/goa/v3/pkg"
)

// TestWatchRecoversAfterDaemonShutdown checks the lease and the public error for
// an in-flight wait, then accepts a new directed message on a replacement server.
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
			for _, stopDaemon := range []bool{true, false} {
				name := "caller cancels"
				if stopDaemon {
					name = "daemon stops"
				}
				t.Run(name, func(t *testing.T) {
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
					done := make(chan error, 1)
					go func() {
						_, err := mode.wait(ctx, client, worker)
						done <- err
					}()
					lease := "chorus:" + swarm + ":watch:" + worker
					require.Eventually(t, func() bool {
						return c.rdb.Exists(t.Context(), lease).Val() == 1
					}, 2*time.Second, 10*time.Millisecond)

					if stopDaemon {
						shutdownCtx, stop := context.WithTimeout(t.Context(), 3*time.Second)
						defer stop()
						require.NoError(t, server.Config.Shutdown(shutdownCtx))
						var serviceErr *goa.ServiceError
						require.ErrorAs(t, <-done, &serviceErr)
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

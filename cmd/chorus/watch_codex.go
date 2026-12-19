// This file offers one fixed notification to the local Codex conversation
// after Chorus records that the idle watch may attempt it.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"time"

	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
	"github.com/google/uuid"
	goahttp "goa.design/goa/v3/http"
)

const (
	// codexWakeCue tells the intended conversation to fetch its own unread messages.
	codexWakeCue = "[Chorus notification] Check your unread messages with Chorus read."
	// codexQueueTimeout bounds startup and the single queue submission.
	codexQueueTimeout = 30 * time.Second
)

// runCodexWatch claims one notification for the invoking conversation, then
// exits after attempting to queue the fixed cue. It never retries an uncertain
// grant or queue result. An empty wait neither offers a cue nor reads messages.
func runCodexWatch(
	ctx context.Context, baseURL *url.URL, agent, from string, wait time.Duration,
	rearmCommand string, out io.Writer,
) error {
	host := baseURL.Hostname()
	if !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
		return errors.New("chorus watch -codex requires a local Chorus server")
	}
	thread := os.Getenv("CODEX_THREAD_ID")
	id, err := uuid.Parse(thread)
	if err != nil || id == uuid.Nil || id.String() != thread {
		return errors.New("chorus watch -codex requires a valid CODEX_THREAD_ID from the local Codex session")
	}
	codex, err := exec.LookPath("codex")
	if err != nil {
		return fmt.Errorf("find Codex for chorus watch -codex: %w", err)
	}

	// A local grant must come directly from the configured server.
	client := genwatchclient.NewClient(
		baseURL.Scheme,
		baseURL.Host,
		watchHTTPClient{&http.Client{
			Transport: terminalClaimTransport{http.DefaultTransport},
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}},
		goahttp.RequestEncoder,
		goahttp.ResponseDecoder,
		false,
	)
	claim := client.ClaimWake()
	payload := &genwatch.ClaimWakePayload{Agent: agent, ThreadID: thread}
	if from != "" {
		payload.From = &from
	}
	deadline := time.Now().Add(wait)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return writeWatchOutput(out, fmt.Sprintf(
				"No notification offered. Before ending another turn, run `%s`.", rearmCommand,
			))
		}
		payload.WaitSec = min(maxReadWaitSec, max(1, int(remaining.Round(time.Second).Seconds())))
		claimCtx, cancel := context.WithTimeout(ctx, time.Duration(payload.WaitSec)*time.Second+watchRequestGrace)
		raw, err := claim(claimCtx, payload)
		cancel()
		if err != nil {
			return fmt.Errorf("Chorus did not return a Codex wake grant. Use Chorus read to recover messages: %w", err)
		}
		if raw.(*genwatch.ClaimWakeResult).Granted {
			break
		}
	}

	// The grant may already be durable even if the subprocess or its reply fails.
	queueCtx, cancel := context.WithTimeout(ctx, codexQueueTimeout)
	defer cancel()
	if err := exec.CommandContext(queueCtx, codex, "queue", "--thread", thread, "--message", codexWakeCue).Run(); err != nil {
		if queueCtx.Err() != nil {
			err = errors.Join(err, queueCtx.Err())
		}
		return fmt.Errorf("Codex queue acceptance could not be confirmed. Use Chorus read to recover messages: %w", err)
	}
	return writeWatchOutput(out, "Codex accepted a Chorus notification. Messages stay unread until Chorus read.")
}

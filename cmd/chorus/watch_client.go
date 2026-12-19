// This file calls the watch HTTP service and confirms only printed deliveries.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/goadesign/chorus/chorus"
	genwatchclient "github.com/goadesign/chorus/gen/http/watch/client"
	genwatch "github.com/goadesign/chorus/gen/watch"
	goahttp "goa.design/goa/v3/http"
	goa "goa.design/goa/v3/pkg"
)

// watchHTTPClient detects a daemon without the signal-only watch service.
type watchHTTPClient struct {
	// Client performs the HTTP request with the timeout for the current wait.
	*http.Client
}

// watchReconnect bounds one interruption while the command is waiting for work.
type watchReconnect struct {
	deadline time.Time
}

// watchRequestGrace covers network time in addition to the server's wait.
const watchRequestGrace = 10 * time.Second

// errWatchUnsupported stops reconnection to an incompatible daemon.
var errWatchUnsupported = errors.New("missing signal-only watch route")

// Do preserves normal HTTP errors and identifies an absent collect endpoint.
func (c watchHTTPClient) Do(req *http.Request) (*http.Response, error) {
	response, err := c.Client.Do(req)
	if err != nil || response.StatusCode != http.StatusNotFound {
		return response, err
	}
	versionError := fmt.Errorf(
		"chorus watch requires a matching Chorus server version (server at %s: %w); restart with 'chorus up' or upgrade with 'chorus update'",
		req.URL.Host, errWatchUnsupported,
	)
	return nil, errors.Join(versionError, response.Body.Close())
}

// watchWaitSeconds fits the remaining command wait into a single server wait.
func watchWaitSeconds(remaining time.Duration) int {
	return min(maxReadWaitSec, max(1, int(remaining.Round(time.Second).Seconds())))
}

// wait gives an eligible failure time to resolve before the watch tries again.
// A lost lease already ended the old wait, so a new request can start at once.
func (r *watchReconnect) wait(ctx context.Context, deadline time.Time, err error) bool {
	if watchLeaseLost(err) {
		*r = watchReconnect{}
		return true
	}
	if r.deadline.IsZero() {
		retryFor := watchReconnectWindow
		if watchInUse(err) {
			// Allow a disconnected predecessor's lease to expire.
			retryFor = chorus.WatchLeaseTime
		}
		r.deadline = time.Now().Add(retryFor)
	}
	delay := min(watchReconnectBackoff, time.Until(deadline), time.Until(r.deadline))
	if delay <= 0 {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return time.Now().Before(deadline)
	}
}

// collectWatch waits for one batch and returns no delivery when nothing arrived.
func collectWatch(
	ctx context.Context,
	baseURL *url.URL,
	agent, from string,
	waitSec, limit int,
	mentionsOnly, fresh bool,
) (*genwatch.OutcomeBranchDelivery, error) {
	client := genwatchclient.NewClient(
		baseURL.Scheme,
		baseURL.Host,
		watchHTTPClient{&http.Client{
			Timeout:   time.Duration(waitSec)*time.Second + watchRequestGrace,
			Transport: terminalClaimTransport{http.DefaultTransport},
		}},
		goahttp.RequestEncoder,
		goahttp.ResponseDecoder,
		false,
	)
	payload := &genwatch.CollectPayload{Agent: agent, WaitSec: waitSec, Limit: limit, MentionsOnly: mentionsOnly}
	payload.Fresh = fresh
	if from != "" {
		payload.From = &from
	}
	raw, err := client.Collect()(ctx, payload)
	if err != nil {
		return nil, err
	}
	delivery, _ := raw.(*genwatch.CollectResult).Outcome.AsDelivery()
	return delivery, nil
}

// confirmWatch retries an idempotent confirmation for briefly unavailable
// servers. It never collects or prints the delivery a second time.
func confirmWatch(ctx context.Context, baseURL *url.URL, payload *genwatch.ConfirmPayload) error {
	ctx, cancel := context.WithTimeout(ctx, watchReconnectWindow)
	defer cancel()
	client := genwatchclient.NewClient(
		baseURL.Scheme,
		baseURL.Host,
		watchHTTPClient{&http.Client{
			Timeout:   watchRequestGrace,
			Transport: terminalClaimTransport{http.DefaultTransport},
		}},
		goahttp.RequestEncoder,
		goahttp.ResponseDecoder,
		false,
	)
	confirm := client.Confirm()
	for {
		_, err := confirm(ctx, payload)
		var transportErr *goahttp.ClientError
		if !errors.As(err, &transportErr) || !transportErr.Temporary {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(watchReconnectBackoff):
		}
	}
}

// isWatchCallerError distinguishes bad arguments or membership from a daemon
// failure that can be retried after reconnecting.
func isWatchCallerError(err error) bool {
	var serviceErr *goa.ServiceError
	return errors.As(err, &serviceErr) && !serviceErr.Fault && !serviceErr.Temporary && !serviceErr.Timeout
}

// watchInUse distinguishes an occupied wait from an invalid registration.
// A replacement that starts before the previous lease expires can retry.
func watchInUse(err error) bool {
	var serviceErr *goa.ServiceError
	return errors.As(err, &serviceErr) && serviceErr.Name == "watch_in_use"
}

// watchLeaseLost identifies a wait the server ended because its lease lapsed
// or was removed while no other wait held it. The server refreshed the
// registration, so the command starts a new wait.
func watchLeaseLost(err error) bool {
	var serviceErr *goa.ServiceError
	return errors.As(err, &serviceErr) && serviceErr.Name == "watch_lease_lost"
}

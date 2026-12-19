// This file binds a local dashboard launch chooser to a channel and Herdr team.
package chorus

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/goadesign/chorus/chorus/hcdriver"
	genview "github.com/goadesign/chorus/gen/view"
)

type (
	// AgentLauncher finds teams in the local desktop and opens its native chooser.
	// It never starts an agent on the dashboard's behalf.
	AgentLauncher interface {
		Teams(context.Context, []hcdriver.Terminal) ([]HerdrTeam, error)
		OpenChooser(context.Context, HerdrTeam, string, ChannelLifetime) error
	}

	// HerdrTeam describes the exact local space and tab that host a subscribed agent.
	HerdrTeam struct {
		// Space identifies the app's local space.
		Space string
		// Name is the space's display name.
		Name string
		// Tab identifies the existing team tab in Space.
		Tab string
		// Folder is the team's checkout from its terminal labels.
		Folder string
		// Terminal is the subscribed member's verified terminal.
		Terminal string
		// Member is the handle whose subscription authorized Terminal.
		Member string
		// Process identifies the lifetime of the program holding that subscription.
		Process string
	}
)

// WithAgentLauncher enables the local desktop chooser for this daemon.
func WithAgentLauncher(launcher AgentLauncher) Option {
	return func(s *Service) {
		s.agentLauncher = launcher
	}
}

// HerdrTeams lists verified local targets in the selected channel.
func (v *viewService) HerdrTeams(
	ctx context.Context, p *genview.HerdrTeamsPayload,
) (*genview.HerdrTeamsResult, error) {
	if !v.agentLaunchAvailable() {
		return nil, genview.MakeUnavailable(errors.New("The local Herdr launcher is unavailable."))
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	expected := ""
	if p.Generation != nil {
		expected = *p.Generation
	}
	teams, generation, err := v.herdrTeams(ctx, p.Swarm, "#"+p.Channel, expected)
	if err != nil {
		return nil, err
	}
	result := &genview.HerdrTeamsResult{Generation: generation, Teams: make([]*genview.HerdrTeam, 0, len(teams))}
	for _, team := range teams {
		result.Teams = append(result.Teams, &genview.HerdrTeam{
			ID: team.ID(), Space: team.Name, Folder: team.Folder,
		})
	}
	return result, nil
}

// OpenAgentChooser verifies the same team again before opening Herdr.
func (v *viewService) OpenAgentChooser(ctx context.Context, p *genview.OpenAgentChooserPayload) error {
	if !v.agentLaunchAvailable() {
		return genview.MakeUnavailable(errors.New("The local Herdr launcher is unavailable."))
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	channel := ChannelLifetime{Name: "#" + p.Channel, Generation: p.Generation}
	teams, _, err := v.herdrTeams(ctx, p.Swarm, channel.Name, channel.Generation)
	if err != nil {
		return err
	}
	for _, team := range teams {
		if team.ID() != p.Team {
			continue
		}
		if err := v.svc.agentLauncher.OpenChooser(ctx, team, p.Swarm, channel); err != nil {
			return genview.MakeUnavailable(err)
		}
		return nil
	}
	return genview.MakeConflict(errors.New("The selected Herdr team changed. Choose a team in this channel again."))
}

// PrepareAgentJoin accepts the choice only from the new local terminal, while
// it still belongs to a live assigned program. It writes no participant profile.
func (v *viewService) PrepareAgentJoin(ctx context.Context, p *genview.PrepareAgentJoinPayload) error {
	address := requestTerminal(ctx)
	if !v.agentLaunchAvailable() || address == "" {
		return genview.MakeUnavailable(errors.New("Chorus could not verify the new local Herdr terminal."))
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx, release, err := acquireHandleLease(ctx, v.svc.rdb, p.Agent)
	if err != nil {
		return err
	}
	defer release()
	sw, err := v.openBoundSwarm(ctx, p.Swarm)
	if err != nil {
		return err
	}
	if sw == nil {
		return genview.MakeNotFound(errors.New("This channel is no longer available."))
	}

	// The new terminal already carries the launcher's assigned swarm and
	// handle. Only this call binds it before the chosen client is executed.
	claim, err := v.svc.bindTerminal(ctx, p.Swarm, p.Agent)
	if err != nil {
		return genview.MakeConflict(err)
	}
	if claim.assigned == nil {
		return genview.MakeUnavailable(errors.New("Chorus could not verify the new assigned Herdr terminal."))
	}
	process, matched, err := v.svc.ownerIdentity(ctx, address, p.Swarm, p.Agent)
	if err != nil {
		return genview.MakeUnavailable(err)
	}
	if !matched || process == "" {
		return genview.MakeUnavailable(errors.New("Chorus could not verify the new process lifetime."))
	}
	channel := ChannelLifetime{Name: "#" + p.Channel, Generation: p.Generation}
	ctx, releaseChannel, err := sw.acquireTargetLease(ctx, channel.Name)
	if err != nil {
		return err
	}
	defer releaseChannel()
	if _, _, err := sw.launchChannelState(ctx, channel.Name, channel.Generation); err != nil {
		return err
	}
	origin := registrationOrigin{Terminal: address, Owner: process, AssignedLaunch: true}
	bound, err := agentBinding(ctx, v.svc.rdb, p.Agent)
	if err != nil {
		return err
	}
	if bound != "" && bound != p.Swarm {
		return genview.MakeConflict(errors.New("This agent handle already belongs to a different swarm."))
	}
	if raw, exists := sw.state.Get(agentMapKey(p.Agent)); exists {
		record, _ := parseAgentRecord(raw)
		if record.InitialChannel != nil && *record.InitialChannel == channel && !record.Forgetting && record.Origin != nil &&
			record.Origin.AssignedLaunch && record.Origin.Terminal == address && record.Origin.Owner == process {
			if bound == p.Swarm {
				return nil
			}
			// The earlier preparation saved the selection but did not bind it.
			return v.svc.recordAgentSwarm(ctx, p.Agent, p.Swarm)
		}
		return genview.MakeConflict(errors.New("This agent handle already has a registration."))
	}
	if bound != "" {
		return genview.MakeConflict(errors.New("This agent handle already has a registration."))
	}
	record, err := encodeAgentRecord(agentRecord{
		LastSeenUnix: sw.clock().Unix(), Gone: goneLeft, InitialChannel: &channel, Origin: &origin,
	})
	if err != nil {
		return err
	}
	if _, err := sw.state.SetAndWait(ctx, agentMapKey(p.Agent), record); err != nil {
		return fmt.Errorf("save the agent's first channel: %w", err)
	}
	return v.svc.recordAgentSwarm(ctx, p.Agent, p.Swarm)
}

// checkLaunchedTerminal relies on Chorus's existing loopback caller trust
// boundary. It verifies that the terminal named by the caller still holds
// the process prepared by the launcher.
func (s *Service) checkLaunchedTerminal(
	ctx context.Context, swarm, handle string, origin *registrationOrigin,
) error {
	if !localPeer(ctx) || !localTerminalRequest(ctx) || s.terminalBindings == nil {
		return fmt.Errorf("%w: reconnect this terminal to its local Chorus server, then retry",
			errInvalidCallerState)
	}
	if requestTerminal(ctx) != origin.Terminal {
		return fmt.Errorf("%w: retry from the Herdr terminal opened for @%s", errInvalidCallerState, handle)
	}
	owner, matched, err := s.ownerIdentity(ctx, origin.Terminal, swarm, handle)
	if err != nil {
		return fmt.Errorf("%w: Chorus could not verify the Herdr terminal. Retry when Herdr is available",
			errInvalidCallerState)
	}
	if !matched || owner != origin.Owner {
		return fmt.Errorf("%w: the Herdr launch for @%s ended. Reopen Add agent to start a new terminal",
			errInvalidCallerState, handle)
	}
	return nil
}

// completeInitialJoin makes the agent visible only after the selected
// subscription is saved. The caller holds the agent's registration lease.
func (s *swarmHandle) completeInitialJoin(ctx context.Context, agent string) error {
	key := agentMapKey(agent)
	raw, _ := s.state.Get(key)
	record, valid := parseAgentRecord(raw)
	if !valid || record.InitialChannel == nil {
		return fmt.Errorf("complete initial join for %q: pending registration missing", agent)
	}
	record.InitialChannel, record.Gone = nil, ""
	encoded, err := encodeAgentRecord(record)
	if err != nil {
		return err
	}
	if _, err := s.state.SetAndWait(ctx, key, encoded); err != nil {
		return fmt.Errorf("complete initial join for %q: %w", agent, err)
	}
	return nil
}

// initialChannelClosed directs the agent to a new consent step after the
// original channel disappeared or was replaced.
func initialChannelClosed(channel string) error {
	return fmt.Errorf("%w: %s closed after this launch was prepared. Reopen Add agent in the current channel",
		errInvalidCallerState, channel)
}

// localAgentLauncher rejects servers and peers that do not both use loopback.
func localAgentLauncher(next http.Handler) http.Handler {
	return localDashboardPeer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		if !localTerminalRequest(r.Context()) {
			http.Error(w, "forbidden: the agent chooser requires a loopback listener", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	}))
}

// agentLaunchAvailable requires both the native chooser and terminal proof.
func (v *viewService) agentLaunchAvailable() bool {
	return v.svc.agentLauncher != nil && v.svc.terminalBindings != nil
}

// herdrTeams intersects real channel subscriptions, verified running programs,
// and Herdr's local desktop layout without retaining a copy of any of them.
func (v *viewService) herdrTeams(
	ctx context.Context, swarm, channel, expected string,
) ([]HerdrTeam, string, error) {
	sw, err := v.openBoundSwarm(ctx, swarm)
	if err != nil {
		return nil, "", err
	}
	if sw == nil {
		return nil, "", genview.MakeNotFound(errors.New("This channel is no longer available."))
	}
	leaseCtx, release, err := sw.acquireTargetLease(ctx, channel)
	if err != nil {
		return nil, "", err
	}
	snap, generation, err := sw.launchChannelState(leaseCtx, channel, expected)
	release()
	if err != nil {
		return nil, "", err
	}
	bindings, err := sw.rosterBindings(ctx, snap)
	if err != nil {
		return nil, "", err
	}
	subs := sw.channelSubscriptions(snap, sw.clock(), bindings)
	members := make(map[string]bool)
	for handle, channels := range subs {
		if slices.Contains(channels, channel) {
			members[handle] = true
		}
	}
	terms, err := v.svc.terminalBindings.VerifiedLaunchTerminals(ctx, swarm, members)
	if err != nil {
		return nil, "", genview.MakeUnavailable(err)
	}
	teams, err := v.svc.agentLauncher.Teams(ctx, terms)
	if err != nil {
		return nil, "", genview.MakeUnavailable(err)
	}
	return teams, generation, nil
}

// launchChannelState reads the channel under its lease. A new selection may
// establish the stream for an empty channel. A confirmation only reads its
// existing generation and rejects a different lifetime.
func (s *swarmHandle) launchChannelState(
	ctx context.Context, channel, expected string,
) (map[string]string, string, error) {
	if err := s.state.Sync(ctx); err != nil {
		return nil, "", fmt.Errorf("read selected channel: %w", err)
	}
	snap := s.state.Map()
	if _, exists := snap[channelMapKey(channel)]; !exists {
		return nil, "", genview.MakeNotFound(errors.New("This channel is no longer available."))
	}
	if expected == "" {
		generation, err := s.openChannelGeneration(ctx, channel)
		return snap, generation, err
	}
	generation, err := s.currentChannelGeneration(ctx, channel)
	if err != nil {
		return nil, "", err
	}
	if generation != expected {
		return nil, "", genview.MakeConflict(errors.New("This channel closed after Add agent opened. Choose Add agent from the current channel."))
	}
	return snap, generation, nil
}

// ID binds the listed desktop tab and checkout to its verified subscribed process.
func (t HerdrTeam) ID() string {
	return fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%q %q %q %q %q %q",
		t.Space, t.Tab, t.Folder, t.Terminal, t.Member, t.Process,
	)))
}

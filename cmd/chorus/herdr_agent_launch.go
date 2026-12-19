// This file opens the Chorus chooser in an explicitly selected local Herdr space.
package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/goadesign/chorus/chorus"
	"github.com/goadesign/chorus/chorus/hcdriver"
)

type (
	// herdrAgentLauncher calls only the installed desktop command.
	herdrAgentLauncher struct {
		command string
		origin  string
	}

	// herdrLayout is the part of the live app listing needed to locate a team.
	herdrLayout struct {
		Spaces []struct {
			ID      string  `json:"id"`
			Name    string  `json:"name"`
			Machine *string `json:"machine"`
			Tabs    []struct {
				ID        string      `json:"id"`
				Terminals []herdrPane `json:"terminals"`
			} `json:"tabs"`
		} `json:"spaces"`
	}

	// herdrPane identifies a terminal that the desktop displays in a team tab.
	herdrPane struct {
		Address string `json:"terminal"`
	}

	// herdrChooser carries the channel and proven workspace into the native mod.
	herdrChooser struct {
		Space      string `json:"space"`
		Tab        string `json:"tab"`
		Root       string `json:"root"`
		Terminal   string `json:"terminal"`
		Member     string `json:"member"`
		Process    string `json:"process"`
		Swarm      string `json:"swarm"`
		Channel    string `json:"channel"`
		Generation string `json:"generation"`
		Team       string `json:"team"`
		Origin     string `json:"origin"`
		Attempt    string `json:"attempt"`
	}
)

// localHerdrAgentLauncher enables the chooser only for a loopback daemon with
// the desktop command and the bundled, channel-aware launcher installed.
func localHerdrAgentLauncher(home, addr string) *herdrAgentLauncher {
	if !chorus.IsLoopbackHost(addr) {
		return nil
	}
	app, err := exec.LookPath("herdr-app")
	if err != nil {
		return nil
	}
	herdrHome := cmp.Or(os.Getenv("HERDR_APP_HOME"), filepath.Join(home, ".config", "herdr-app"))
	info, err := os.Stat(filepath.Join(herdrHome, "mods", "chorus-launcher", "add_agent.py"))
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	return &herdrAgentLauncher{command: app, origin: "http://" + addr}
}

// Teams intersects a verified terminal list with the app's live local layout.
// The same tab appears once even when several members are subscribed.
func (h *herdrAgentLauncher) Teams(
	ctx context.Context, terminals []hcdriver.Terminal,
) ([]chorus.HerdrTeam, error) {
	if len(terminals) == 0 {
		return nil, nil
	}
	raw, err := exec.CommandContext(ctx, h.command, "ls").Output()
	if err != nil {
		return nil, fmt.Errorf("open Herdr to choose a local team: %w", err)
	}
	var layout herdrLayout
	if err := json.Unmarshal(raw, &layout); err != nil {
		return nil, fmt.Errorf("read local Herdr spaces: %w", err)
	}
	var teams []chorus.HerdrTeam
	for _, space := range layout.Spaces {
		if space.ID == "" || space.Machine != nil {
			continue
		}
		for _, tab := range space.Tabs {
			if tab.ID == "" {
				continue
			}
			checkouts := make(map[string]bool)
			for _, term := range terminals {
				folder := cmp.Or(term.Labels["chorus.project"], term.CWD)
				member := term.Labels["chorus.handle"]
				if !filepath.IsAbs(folder) || member == "" || checkouts[folder] ||
					!slices.Contains(tab.Terminals, herdrPane{Address: term.Address}) {
					continue
				}
				teams = append(teams, chorus.HerdrTeam{
					Space: space.ID, Name: space.Name, Tab: tab.ID,
					Folder: folder, Terminal: term.Address, Member: member,
					Process: term.Labels["chorus.process-start"],
				})
				checkouts[folder] = true
			}
		}
	}
	return teams, nil
}

// OpenChooser opens a mod-only tab in the verified space. It passes no
// executable, launch options or credentials to the desktop.
func (h *herdrAgentLauncher) OpenChooser(
	ctx context.Context, team chorus.HerdrTeam, swarm string, channel chorus.ChannelLifetime,
) error {
	data := struct {
		Space string                  `json:"space"`
		Name  string                  `json:"name"`
		Mod   string                  `json:"mod"`
		Props map[string]herdrChooser `json:"props"`
	}{
		Space: team.Space,
		Name:  "Add agent to " + channel.Name,
		Mod:   "chorus-launcher",
		Props: map[string]herdrChooser{"chorus_add_agent": {
			Space: team.Space, Tab: team.Tab, Root: team.Folder,
			Terminal: team.Terminal, Member: team.Member, Swarm: swarm, Channel: channel.Name, Generation: channel.Generation,
			Process: team.Process, Team: team.ID(), Origin: h.origin, Attempt: strings.ToLower(rand.Text()),
		}},
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	out, err := exec.CommandContext(ctx, h.command, "do", "tab.new", string(raw)).Output()
	if err != nil {
		return fmt.Errorf("Herdr did not confirm opening the chooser: %w", err)
	}
	var opened struct {
		Tab string `json:"tab"`
	}
	if err := json.Unmarshal(out, &opened); err != nil {
		return fmt.Errorf("read the opened Herdr chooser: %w", err)
	}
	if opened.Tab == "" || opened.Tab == team.Tab {
		return errors.New("Herdr did not identify a new chooser tab")
	}
	return nil
}

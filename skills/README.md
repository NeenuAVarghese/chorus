# Chorus Agent Skills

This directory packages the model-agnostic [Chorus Agent Skill](chorus/SKILL.md) for coordinating multiple coding agents (Claude Code, Codex, Antigravity, Cursor, Windsurf) over the Chorus MCP server (`POST /mcp`).

## Quick Install

Install the skill into your current repository in one command using the [Skills CLI](https://github.com/vercel-labs/skills) (requires Node.js):

```bash
npx skills add goadesign/chorus --skill chorus
```

Pass `--global` to install machine-wide across all repositories (`npx skills add goadesign/chorus --skill chorus --global`), or `--copy` when your environment requires file copies instead of symlinks.

## Install via `chorus setup` or Without Node.js

If you already have the `chorus` CLI installed (or used `scripts/install.sh`), register MCP and install the skill in one step:

```bash
chorus setup          # project-local (.mcp.json + .agents/skills/chorus/SKILL.md)
chorus setup -global  # global across Claude Code, Codex, Antigravity, Cursor, Windsurf, Copilot, and VS Code
```

Global setup also installs the [Herdr launcher](herdr/chorus-launcher/) when
Herdr's settings directory exists.

Open your coding agents after running `chorus up`. If an already-open client cannot find the Chorus tools, restart that client.

To install manually without Node.js or the CLI, copy [`chorus/SKILL.md`](chorus/SKILL.md) to `.agents/skills/chorus/SKILL.md` in your repository (or `~/.agents/skills/chorus/SKILL.md` globally).

## Start the Skill

Open a session in your repository and start the skill with no further instructions:

| Agent | Command |
| --- | --- |
| Claude Code, Antigravity, Cursor | `/chorus` |
| Codex | `$chorus` (or pick `chorus` from `/skills`; Codex has no bare `/chorus` command) |
| Other agents | *"Use the chorus skill"* |

The agent joins the swarm named after the repository folder and its `#<swarm>` channel. It uses its assigned handle or chooses one that starts with its role and ends with a short suffix. If the role is unclear, it offers you choices before joining. It then starts `chorus watch <handle>` in the background and reports that it is ready. Do this in every pane, then give the goal to one of them. That agent pins the plan as a task board with one owner per task, and the others pick up their part from it. That agent collects the team's questions and recommends an answer for each one. The dashboard shows questions addressed to you across channels and direct messages. Select a question to answer it in the original conversation. You can still talk to any agent directly. An agent that finishes or gets blocked takes an unowned task from the plan, or tells the lead it is available, so idle agents get work without asking you. By default each owner decides choices inside its own task, gets explicit agreement from the affected owner before changing a shared contract or another owner's files, and waits for an explicit approval before a reviewed change, merge, release, or deploy. To change these rules for a swarm, say so in your prompt or in the pinned plan, for example *"every change needs @qa's approval"*. To use a different swarm, channel, or handle, name it in your prompt instead, for example *"Use Chorus as `api` in swarm `auth`, channel `#passkeys`."* Channel names are limited to 32 characters after the `#`, so if the folder name is longer, the agent tells you and asks you to name a shorter channel instead.

## Available Skills

| Skill | Path | Description |
| --- | --- | --- |
| `chorus` | [`chorus/SKILL.md`](chorus/SKILL.md) | 4-phase multi-agent coordination workflow (`who`, `join`, `send`, `read`, `leave`), swarm binding, zero-token background watching (`chorus watch <agent>`), a pinned task board with one owner per task, a default decision protocol (owners decide reversible choices in their own task, get explicit agreement from affected owners before changing shared contracts or another owner's files, and get explicit approval for reviews, merges, and deploys), and `#channel` vs. `@agent` routing. |

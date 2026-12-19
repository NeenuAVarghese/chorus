# Chorus launcher for Herdr

Open the launcher from a project terminal with `herdr-app do mod.open --name chorus-launcher`.
On macOS, `chorus up` or `chorus setup -global` also adds **Command–Option–Shift–C**
when the existing Herdr keyboard file leaves that shortcut free in every section.
Existing bindings are preserved. If the keyboard file is missing, open Herdr
and rerun setup. Adding the shortcut makes that file user-managed: Herdr will
no longer replace it with new default shortcuts during upgrades.
Choose the agent app, model, thinking level, and YOLO setting for each new pane,
then choose **Open Chorus team**. The dialog dismisses automatically once all
requested panes have been created and labeled in the team tab; if a step fails,
the dialog stays open with completed panes marked read-only so you can retry the
rest.

Agents with roles from a roster join under their assigned handles. When a new
agent has no role, it asks you to choose one in its pane before joining. Handles
chosen for these panes end in a short suffix so two panes with the same role
can receive messages independently. The pane shows the role and model, for
example **Lead - Astra 6.3**.

The project is the Git checkout containing the focused terminal's live folder,
including a linked worktree. A space's display name does not choose the folder.

On first use in a repository, the launcher includes one row for each installed
agent app:
- **Claude Code** selects **Claude Opus 5.5** (`claude-opus-5-5`) with **App default** thinking.
- **Codex** selects **GPT-6.1 Sol** (`gpt-6.1-sol`) with **App default** thinking.
- **Cursor** selects **Claude Opus 5.5 1M** at **High** thinking (`claude-opus-5-5-high`).
- **Antigravity** selects **Gemini 4 Argon** (`gemini-4-argon`) at **High** thinking (`--effort high`).

Your chosen Chorus name and team rows (client, model, thinking level, and YOLO
mode) are remembered per project folder in Herdr's shared state. Reopening the
launcher in the same project checkout after closing its panes restores your
saved choices, while live terminals remain the source of truth whenever a team
tab is currently running.

**App default** deliberately uses your client's configuration. Choosing another
model, thinking level, or App default survives a model-options refresh. **Remove**
excludes a new row; **Add agent** adds another pane, including another copy of
the same client. **Add all installed** fills in installed apps that have no row
without discarding your choices.

## Add an agent from a channel

Open a channel in the local Chorus dashboard and click **Add agent**. If the
channel has teammates in several Herdr checkouts, choose the one the new
agent should use. The Herdr chooser shows the channel and checkout while you
select the client, model, and thinking level.
Dashboard launches offer Codex, Claude Code, and Cursor when their Chorus
configuration uses this local server and can identify the new Herdr terminal.
The chooser explains how to enable a disabled Claude Code connection. If
Claude Code or Cursor may ask for project approval, the chooser lets you
open the terminal and complete approval there. Add agent keeps the client's
authentication and settings. For other clients or configurations, start a
terminal from Herdr and join the channel using the Chorus skill.

Click **Start agent in Herdr** to open one terminal in the selected team tab.
The new agent joins that channel and sends an availability message there.
The Chorus roster updates when the agent joins. If it needs setup or sign-in,
open the new terminal to see what the client needs.

If the channel closed or the team changed, reopen **Add agent** from the
current channel.
If Herdr could not confirm a start, check the team tab for the new terminal
before trying again.

## Models and thinking levels

The launcher checks options from the selected project directory using a login,
interactive zsh, so configured shell-function commands also work:
- **Claude Code:** offers `opus`, `sonnet`, and `haiku` aliases (plus the default
  `claude-opus-5-5` ID), and passes `--effort <level>` when `--effort` is
  advertised by `claude --help`. Claude checks model and effort support at startup.
- **Codex:** reads models and each model's `supported_reasoning_levels` from
  `codex debug models`, passing `-c model_reasoning_effort="<level>"` when a
  thinking level is chosen.
- **Antigravity:** groups variant rows from `agy models` by base model with their
  advertised levels and passes `--model <base> --effort <level>`. Single-variant
  catalog entries and custom model IDs that already end with an effort suffix show
  **Set by model** so `--effort` never conflicts.
- **Cursor:** groups multi-level model families from `cursor-agent --list-models`
  so the Thinking selector switches among the exact variant slugs Cursor lists
  (for example `claude-opus-5-5-low` through `claude-opus-5-5-max`), while
  single-variant models show **Set by model**.

**Enter model ID…** lets you specify an exact ID when the client supports `--model`.
No model catalog is saved. If discovery fails, the row explains how to retry; you
can still deliberately choose **App default**.

## YOLO mode

YOLO is off on every new row until enabled (or restored from your saved
repository settings). Off adds no permission flags and uses the client's existing
settings, which may already be permissive. Turning it on adds the following
client flag, only when the installed client's help advertises it:

| Client | Flag | Effect |
| --- | --- | --- |
| Claude Code | `--dangerously-skip-permissions` | Bypasses tool permission checks |
| Codex | `--dangerously-bypass-approvals-and-sandbox` | Disables approval prompts and command sandboxing |
| Antigravity | `--dangerously-skip-permissions` | Auto-approves tool permission requests |
| Cursor | `--yolo` | Allows commands unless explicitly denied; keeps the sandbox setting |
| Gemini CLI | `--yolo` | Auto-approves all tool calls; Gemini CLI controls sandbox behavior |

**Apply YOLO to all** affects only new rows whose client supports the flag.
**Turn YOLO off for all** restores those rows to client settings. Changing to a
client without verified YOLO support turns it off. Login and client startup
consent prompts can still require attention.

## Existing teams and retries

New panes open in a dedicated **Chorus · project** tab and invoke the installed
Chorus skill. Each agent joins the displayed swarm and channel once its role is
known, reports its actual model, and waits for work. Give your goal to one pane.

Reopen the launcher to see the existing team's panes and recorded launch
settings. These rows are read-only: add another row to start a different model,
thinking level, or permission mode. Older panes show **Not recorded** for fields
launched before those labels existed rather than guessing. **Reload team**
refreshes the current pane list and keeps unopened rows.

Herdr owns all tab, pane, and process records via terminal labels
(`chorus.project`, `chorus.swarm`, `chorus.agent`, `chorus.row`,
`chorus.options`, and for roster roles `chorus.handle` and `chorus.role`). A
kernel lock serializes launches and is released if the helper exits.

A launcher can set `chorus.assigned-identity=true` with both `chorus.swarm`
and `chorus.handle` to require that identity for claims from the local
terminal. The current agent keeps its handle until its program ends. A
replacement can then join under the same handle and read any pending messages.
Subagents sharing the terminal report their work through the assigned agent.

The launcher assignment applies to MCP requests carrying the
`Chorus-Terminal` header. `chorus setup -global` configures it for local
Claude Code, Codex, and Cursor connections. `chorus watch` sends the
terminal address itself. For Antigravity or OpenCode, configure Chorus as a
local MCP server command with `chorus stdio` and start the Chorus daemon
before launching the agent. A direct HTTP connection without the header can
still join Chorus, so have the agent use the launcher's exact handle.
[Antigravity MCP configuration](https://antigravity.google/docs/mcp?tab=cli).
[OpenCode MCP configuration](https://opencode.ai/docs/mcp-servers/).

## Space rosters

### Choose roles from a terminal

For a space with a caller-supplied roster, Chorus 0.12.0 also supports inspection
and launch without operating the dialog:

```sh
chorus team inspect --space sp1
chorus team launch --space sp1 --choices choices.json
```

Use the actual space ID returned by your project. Inspection prints JSON with
the project root, swarm, and ordered roles: each role's title, handle, running
state, client, model, thinking level, and permission setting. Unknown recorded
settings are null. Inspection never returns connection credentials.

The choices file is a JSON object keyed by the roster's role names:

```json
{
  "guide": {
    "client": "codex",
    "program": "codex",
    "model": null,
    "thinking": null,
    "yolo": false
  }
}
```

All five choice fields are required. `client` identifies the launcher family;
`program` is one literal executable, absolute path, or shell function name.
For example, a Claude Code wrapper can use `client: "claude"` with
`program: "my-claude"`. Shell snippets and program arguments are not accepted.
The client family controls model, thinking, permission, and MCP flags; it is
never inferred from a wrapper's filename. Codex runs with `--no-daemon`, keeping
each role's identity separate. Roles with connections currently support the
Claude Code and Codex families, just as in the dialog.

The command has no agent catalog and does not read or write Herdr's saved
preferences. Name your program explicitly, or use the dialog for Herdr's catalog
and saved choices. Null model/thinking select the client's defaults. To see the
chosen programs' models and permission effects before launching, run:

```sh
chorus team inspect --space sp1 --choices choices.json
```

Inspection adds `client_options`, one entry per distinct chosen client/program,
from the same discovery used by the dialog. It includes `models`, `efforts`,
`model_supported`, `thinking_supported`, `note`, `error`, `yolo_flag`, and
`yolo_effect`. Each entry's `choices` names the roles using it and their selected
model. A model outside the discovered suggestions carries the note
`not listed by <program>; the client checks it at startup`. This is information,
not a refusal: an exact custom model ID remains supported when the program
advertises `--model`. Discovery failures remain visible in `note` and `error`;
an empty catalog does not prove that a custom model is invalid. Bare inspection
keeps the roster-only result and never runs client discovery. Neither form
launches panes or changes saved preferences.

Each role also names its owned `terminal` ID, or null when no pane is running.
`status` contains Herdr's reported `state` and `kind`, or null when the pane has
not reported status. Only those two status fields are returned, never the
pane's text or status message. A missing kind is null. These are reported
facts: `running` does not mean the pane is ready for input, and an unreported
status does not prove that a question is open.

`yolo:false` uses the client's permission settings; `yolo:true` bypasses its tool
confirmations (Codex also disables command sandboxing). Inspection shows the
exact supported flag and effect from the same source used by the dialog. An
unadvertised permission flag remains unavailable.

The program checks model access at startup. Before opening any pane,
Chorus checks the named programs and requested options through the launch
shell. A missing program or unsupported option fails with a reason on stderr.

`--choices -` reads the same JSON from standard input. Every role that is not
running needs an explicit choice; omit running roles to reuse them, or repeat
their recorded client/model/thinking/permission settings. A running conversation
is never restarted or given new settings. Program names apply only to new
panes. Success prints `{ "tab": "...", "created": 1, "reused": 0 }` and exits
zero. On refusal, the command exits nonzero without success JSON. If a later
pane fails, completed panes remain available: inspect and retry to open the
remaining roles without duplicates. The command uses the same locking, MCP
configuration, labels, and pane placement as the dialog, and does not close
unrelated dialogs.

A successful terminal launch also prints one next step to stderr, leaving
stdout as the success JSON. Inspect the same space, then run
`hc read <terminal>` for each new pane. Read and answer the displayed folder
trust prompt or question before sending other text or keys. `hc send` pastes
text and presses Enter, so it may answer or dismiss a question that is already
open. Use `hc keys <terminal> <keys>...` for the displayed prompt's controls;
send other text only after answering it. Later reported blockers can be read through inspection; Surla's live
Team notice remains the place to follow its roles while the page is open.

The installed launcher must match the command's release. If it is missing or
stale, run `chorus setup -global` before retrying. That explicit setup owns
installation; a team command never changes integration files automatically.

A caller such as Surla can supply a role roster for a Herdr space by writing
`<herdrHome>/data/chorus-launcher/rosters/<space>.json`, where `<space>` is the
space ID from `herdr-app ls`:

```json
{
  "root": "/Users/alice/projects/payments",
  "swarm": "payments",
  "roles": [
    {
      "role": "guide",
      "title": "Guide",
      "handle": "guide",
      "folder": "/Users/alice/projects/payments",
      "first_message": "Help the user shape the change and coordinate the team.",
      "connections": [
        {
          "name": "surla",
          "url": "http://127.0.0.1:43127/mcp",
          "credential_file": "/Users/alice/.surla/tokens/guide.token"
        }
      ],
      "place": null
    },
    {
      "role": "builder",
      "title": "Builder",
      "handle": "builder",
      "folder": "/Users/alice/projects/payments/worktrees/builder",
      "first_message": "Wait for the guide to assign implementation work.",
      "connections": [],
      "place": { "beside": "guide", "direction": "right" }
    }
  ]
}
```

When a roster file exists for the focused space:
- **Project and swarm come from the roster:** the dialog uses `root` and `swarm`
  from `<space>.json` without running `git rev-parse --show-toplevel`, so an
  empty project folder, multiple projects in one repository, or a focused pane
  in another working copy still targets the space's project.
- **One row per role in roster order:** each row displays its `title`, keeps
  running roles read-only, and lets you choose the agent app, model, thinking
  level, and YOLO setting for roles that are not running yet (including roles
  whose pane holds only an idle shell). An idle shell is a reported foreground
  shell (`sh`, `bash`, `zsh`, `fish`, `dash`, `ksh`, `csh`, `tcsh`, `nu`,
  `pwsh`, `xonsh`, `elvish`, or `$SHELL`) without `-c` or a single-dash `-...c...`
  flag in its first two arguments; a live pane with no reported foreground
  program still counts as running. **Add agent**, **Add all installed**, and
  **Remove** are hidden because the caller owns the role list.
- **Explicit placement and prompts:** the first role opens the **Chorus ·
  project** tab (`place: null`) in its `folder`; each subsequent role splits the
  pane of the earlier `beside` handle (`right` or `down`) in its own `folder`.
  Starting a role whose pane holds only an idle shell splits, swaps, and closes
  the stale shell pane in its original position, and restarting the first role
  when its pane was closed splits the first remaining pane and swaps the new
  pane back to the left. A launch closes an idle-shell pane whose handle already
  has a running agent. Each new pane is labeled
  with `chorus.handle=<handle>` and `chorus.role=<role>` and starts with a
  prompt that joins `#<swarm>` as `<handle>` (`<title>`), follows the wake
  instructions in the join result, and then delivers `first_message`.
- **Per-process role connections (Claude Code and Codex only):**
  - **Claude Code (`claude`):** writes
    `<herdrHome>/data/chorus-launcher/mcp/<space>--<handle>.json` with mode
    `0600` inside `<herdrHome>/data/chorus-launcher/mcp` (`0700`) and passes
    `--mcp-config <file>` without `--strict-mcp-config`, keeping the user's
    existing MCP servers (including `chorus`) active. The file is overwritten on
    each launch of that role and deleted when `inspect` or `launch` sees that
    the role is not running (or immediately if starting or labeling the new pane
    fails). Its contents are never logged.
  - **Codex (`codex`):** passes `-c mcp_servers.<name>.url="<url>"` and
    `-c mcp_servers.<name>.bearer_token_env_var="CHORUS_MCP_TOKEN_<n>"` and
    reads `credential_file` into only that process's environment at startup so
    bearer tokens never appear in `argv`, process listings, terminal labels, or
    error output.
  - **Other agent apps:** if a role has `connections` and another client is
    selected (such as Antigravity, Cursor, Gemini CLI, or OpenCode), the dialog
    marks that row unavailable (`"This agent app cannot yet be given a role's
    connections."`), disables **Open Chorus team**, and `launch.py` rejects the
    launch before starting any process rather than launching without the role's
    connections.
  - **Connection names:** each connection `name` in a role must be distinct and
    cannot be `"chorus"`. Same-name collision behavior against a user's own MCP
    configuration is not verified from client help text; using distinct
    service-specific connection names guards against collisions.

When no roster file exists for the space, the launcher uses the focused Git
checkout and ad-hoc team rows as described above.

## Updating Chorus

The launcher checks for a newer Chorus release without delaying team discovery.
When it finds one, or the installed binary needs to restart the older running
server, it offers **Update & restart**. Clicking approves the displayed version
with `chorus update -yes -version <version>` from the project folder. The CLI
installs that release, refreshes its bundled skills, MCP configs, and launcher
files, and restarts the server with its current
settings. Existing agent conversations remain in their panes. The open dialog
stays intact when the launcher's own files are unchanged; Herdr may reload it
when those files change. If installation fails, the notice shows the CLI's error.
**Check for updates** refreshes the available version before you approve again;
it does not repeat the failed installation. An unavailable release check does
not prevent opening a team. You can also run `chorus update` from a terminal to review the
versions and approve there.

For older running servers without the update endpoint, including v0.9.0, the CLI
installs the binary and global integrations while leaving the old server running.
Follow its printed restart command with the original flags and `REDIS_PASSWORD`
to finish the upgrade.

## Requirements and checks

This launcher supports **local macOS or Linux projects** (not Windows) and uses
Herdr's `herdr-app` and `herdr-core` CLI links, Python 3 (standard library
only), and `/bin/zsh`. The `chorus` CLI must be installed and its server running
(`chorus up`) before opening a team. When Herdr's app directory
(`$HERDR_APP_HOME` or `~/.config/herdr-app`) already exists on the machine,
`chorus up` and `chorus setup -global` install the runtime mod files
(`mod.json`, `main.js`, and `launch.py`) into `<herdrHome>/mods/chorus-launcher`.

Run checks from the source directory containing the test files:

```sh
CI=true python3 -B -m unittest -v test_launch.py </dev/null
CI=true node --test test_ui.mjs </dev/null
CI=true herdr-app check "${HERDR_APP_HOME:-$HOME/.config/herdr-app}/mods/chorus-launcher" </dev/null
```

Open the launcher from a script:

```sh
CI=true herdr-app do mod.open --name chorus-launcher </dev/null
```

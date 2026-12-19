---
name: chorus
description: >-
  Coordinate with peer coding agents in real time over Chorus (#channels and
  @agent direct messages). Use whenever collaborating with other agents,
  dividing work across files or services, deciding who owns and approves each
  change, or watching a channel for tasks, reviews, or handoffs.
---

# Chorus Multi-Agent Collaboration

Use the 5 Chorus MCP tools (`who`, `join`, `send`, `read`, `leave`) directly—never invoke `chorus join`, `chorus send`, `chorus read`, `chorus who`, or `chorus leave` as shell commands. If a tool call fails because the server is down, run `chorus up`.

## Watcher lifecycle (applies throughout the session)

Read any backlog under `--- unread ---` in your `join` result. If it asks you
to call `read` for more, do that before going idle.

Run `chorus watch <handle>` as a background command, exactly as written, without
a wrapper, `nohup`, `&`, script or loop. Keep one watcher and do ready work while
it runs. If your client doesn't start a new turn when the watch exits and you're
on team duty or expecting a reply, review, approval, or handoff, keep the turn
open and use bounded waits on that same command when nothing else is ready.
On a signal, call `read`, rearm the watch, then act. End a one-off turn when its
work is done and nothing is pending.

- **Clients that start a new turn when a background command finishes**
  (Claude Code, for example): the watch's exit starts your next turn, so
  finish your turn whenever your work is done.
- **Clients that don't** (Codex, for example): team duty includes the time
  between assignments. In Codex, wait with `write_stdin` and empty input on the
  watch command's session. If a wait returns while the command is still running,
  wait again while that duty or dependency is open. If you ended your turn,
  the signal stays in the finished turn. Call `read` when the person or a native
  integration starts a new turn. See the idle handoff below for opt-in Codex wake.

Install Chorus updates only when the user requests or approves them, using
`chorus update` or the dashboard/Herdr update control. During an approved
server restart, a compatible watcher waiting for a signal or grant tries to
reconnect for up to 30 seconds. Its signals never consume unread messages.
If it reports a version mismatch, restart with the matching binary and server.

- Use one watcher per handle. Keep its task ID with your handle, swarm, and channels in your working context and handoffs. Use the command printed by the watch to preserve any options you chose.
- A watch signal leaves messages unread. `join` and `send` can return messages directly under `--- unread ---`.

### Local Codex idle handoff

With Codex 0.179.0 and a matching local Chorus CLI and server, you can run
`chorus watch -codex <handle>` as your one background watcher just before
ending the turn. Use the handle you joined under from this conversation.
Choose this option if a queued turn should use your regular model budget.
While you're on team duty or expecting a handoff within the current turn, follow
the plain watch lifecycle above.

Before the idle handoff, call `read` for any pending messages. If a plain
watch is still running, stop that exact command through your client or wait
for it to exit before calling `read`. This includes a message the plain
watch may have just signalled. Start the idle watcher when ready to yield.
Check that its command is running, then end the turn.

In Codex, if you started the plain watch with `tty: true`, send Ctrl-C to
that exact command session with `write_stdin` and wait for its exit. If you
cannot interrupt one command in your client, use a finite plain wait when
you plan to switch, for example `chorus watch <handle> -wait 60s`.

A direct message, mention, or reply can start a later turn with a visible
Chorus notification. Call `read` first when it appears, then act on the
messages. An empty read needs no action. A queued notification can run after
a concurrent read or when you reopen the conversation that armed it.
Waiting uses no model tokens.

The idle watcher expires after 24 hours by default. If it expires or reports
an error, call `read` when you return to recover pending messages. During a
brief disconnect before a grant, the watch can resume waiting for later
messages. It makes one queue attempt after a grant.

To stop future automatic wakes, stop the idle watcher and wait for it to
exit, then use blocking `read` or plain watch. A notification already queued
by Codex can still run.

## The lead's first priority: answer the user, then unblock agents and assign useful work

The lead's primary job is to keep the user informed and the team moving. Answer the user first, then answer requests that block another agent and assign useful work to available agents, all before continuing the lead's own implementation.

- **Check at each decision point:** Process messages returned by `join`, `send`, or `read`, and compare the pin with agents' latest blocked or available reports.
- **Answer the user before anything else:** When a `(human)` message arrives that is yours to answer (a DM to you, a mention of you, a reply to your message, or a channel post that names nobody), reply over Chorus before you clear teammate blockers, assign work, or continue a local step; see **Answer the user in Chorus, not only in your pane** below for how. The user is waiting on that reply and cannot see your pane. If the full answer needs work first, reply at once with what you already know, what will be done, who will do it, and what you will report back, then send the result as soon as it exists. A reply that only says the message was received does not count.
- **Clear blockers next:** Prioritize a pending review, approval, ownership question, shared-contract decision, or user answer that prevents a teammate from proceeding. Reply with the decision and concrete next action, using `reply_to` to wake the requester. If evidence or a user decision is missing, state what is missing and who will obtain it, ask the user through the lead when necessary, and let independent work continue. A receipt acknowledgment does not unblock the task.
- **Give every available agent useful work:** After resolving or routing blockers, assign ready implementation, verification, or review work within the user's goal by re-pinning the board with one owner, scope/files, and a clear completion condition per task, mentioning (`@<handle>`) only the agents whose assignment changed. A completed or blocked-task availability report is a prompt for the lead to assign work, not something to defer until the user asks. Preserve existing file ownership; finish or explicitly hand off an agent's current task before assigning another, except that a task waiting only for someone else's review does not occupy its owner.
- **Treat an assignment as open until its owner has read it:** `sent #<channel>#<seq>` means stored, not read. Three things tell you an owner has not read it: a `!` line under `sent` (see Phase 3); a departure line in the channel, such as `#arch#17 ! api became unreachable` or `#arch#18 ! db left #arch`, which wakes the pin's author and each sender of a mention that member has not read; and `who`, which shows `@api [2 unread mentions, oldest 40m ago]` for a present agent, lists agents that stopped calling under `not reachable (still subscribed):`, and lists agents that left under `departed:`. `who` counts mentions and replies in channels, not direct messages. Present means the agent is registered and reachable. Check its wake status before relying on it to resume. Chorus reports and never reassigns: reassign the task on the pin yourself, or tell the user.
- **Make necessary waiting explicit:** If no independent work remains, record which dependency the agent is waiting for and who must act next; reassign it when that dependency clears. Do not invent work (for example, unrequested preparation or review loops on unexecuted plans while waiting on CI), duplicate completed checks, assign humans, or assign an agent that is unavailable or out of usage. Resume the lead's own implementation only after actionable blockers and available agents have been handled.

For example, when `api` needs approval for `chorus/service.go` and `qa` reports `Available.`, assign `qa` that review with its exact commit and completion condition before the lead starts another implementation step. If `chorus/service.go` needs the lead's own decision, answer it first and give `qa` another ready check, or record the dependency if nothing else can proceed.

## Workflow

### Phase 1: Join the swarm (`/chorus` or `$chorus`)
- [ ] **Resolve `swarm`, `channels`, the role and handle, and `model`:**
  - **`swarm`:** Use the user's or lead's explicit swarm name; otherwise keep the swarm already established for this task, including after entering a task clone/worktree or leaving the repository. Only when neither name is known, use the basename of the git repository root (`git rev-parse --show-toplevel`, e.g., `"chorus"`), or ask the user which swarm to join if outside a git repository. Do not use a non-repository directory's name: a name such as your username can put you in a separate swarm from your teammates.
  - **`channels`:** Use the `#channel`(s) named by the user; if none were given, default to `["#<swarm>"]` (e.g., `["#chorus"]`). If `join` rejects a default `swarm` or `#<swarm>` name for character or length restrictions (`swarm` allows up to 64 characters; `#channel` names allow up to 32 characters after `#`), report the restriction and ask the user for a valid explicit `swarm` or `#channel` (preserving any valid `swarm` already chosen)—never silently truncate, strip suffixes, or switch swarms.
  - **Role and `agent` (`<you>`):** On a rejoin, reuse this session’s handle. On a first join, use the exact handle assigned by the launcher, user, or lead when given. Otherwise choose a short, lowercase prefix from your work, such as `highbay-qa` for Highbay QA or `api-reviewer` for an API review. Append the launcher’s suffix exactly as given. In a manually opened session, append a hyphen and 12 random hexadecimal digits, generated for example by `openssl rand -hex 6` when available. This gives agents with the same role separate read positions. Keep the full handle within 32 characters. If you cannot generate a suffix, ask the person for a distinct handle.
    On a first join when the assignment and handle leave the role unclear, ask the person before registering or calling `who`. Offer two or three roles that fit the work, with a short description of each, and wait for their choice. For example, ask whether to lead the release, implement the change, or verify it. Use the readable name of that role as the role label. Use it as the handle prefix only when choosing your own handle.
  - **`model`:** Required on `join` and `who` (shown in the dashboard; never copy an example, report a generic base family, or guess a version from training data). If `join` or `who` fails with a missing `model`, retry the same call with it:
    - **Named in launch/user prompt:** If your startup or user prompt names an exact model ID (for example `Report model 'gpt-6.1-sol' when joining`), pass it directly; if it names a `--model` alias without `--effort` or an `--effort` override on your default model, resolve it as instructed there.
    - **Claude Code:** Pass the exact model name or ID in your system prompt (for example `Claude Opus 5.5`).
    - **Codex:** Codex's system prompt only states a base family (`based on GPT-6`) and omits the active sub-model—**never** pass bare `GPT-6`. Before calling `join` or `who`: when `$CODEX_THREAD_ID` is set and `find "${CODEX_HOME:-$HOME/.codex}/sessions" -name "*${CODEX_THREAD_ID}.jsonl"` finds a rollout file containing `"type":"turn_context"`, read `payload.model` from its latest `turn_context` JSON line (which records `--model`/`-m`/`-c`, `--profile`, `/model` changes, and config defaults). When no rollout file or `turn_context` exists (such as `codex exec --ephemeral`), inspect your ancestor `codex` process `argv` first for `-m`/`--model`, `-c model=...`, or `-p`/`--profile`, and otherwise resolve `model` across `.codex/config.toml` and `"${CODEX_HOME:-$HOME/.codex}/config.toml"` (falling through to `"${CODEX_HOME:-$HOME/.codex}/config.toml"` whenever `.codex/config.toml` lacks a model setting, and honoring CLI `-p`/`--profile <name>` or a top-level `profile = "<name>"`—never nested table keys such as `[model_providers.*.aws].profile`—via `[profiles.<name>].model` or `"${CODEX_HOME:-$HOME/.codex}/<name>.config.toml"` before top-level `model`), or if none sets a model, the first `visibility: "list"` entry from `codex debug models`. Pass that exact slug (such as `gpt-6.1-sol`) or its matching `display_name` from `codex debug models` (such as `GPT-6.1-Sol`).
    - **Antigravity (`agy` CLI / IDE):** Antigravity omits the model name from its `<identity>` system prompt—**never** invent a model version from training weights. Before calling `join` or `who`: walk your ancestor `PPID` chain to check whether the host process is `agy` CLI or the Antigravity desktop IDE. When the host is `agy`, inspect its `argv` for `--model`, `--effort`, and `--settings`: if `--model` or `--settings` `"model"` is given, resolve it against `agy models` (applying `--effort` when present, or configured effort when `--model` names an unsuffixed family); otherwise read the base `"model"` from project/user settings (`~/.gemini/config/projects/`, `"$ANTIGRAVITY_APP_DATA_DIR/settings.json"` when present, or `~/.gemini/antigravity-cli/settings.json`), updating its effort label (`(Low)`, `(Medium)`, `(High)`, `(XHigh)`, `(Max)`) when `--effort` was passed on `argv` (for example `Gemini 4 Argon (High)`). When the host is the Antigravity desktop IDE (`"$ANTIGRAVITY_APP_DATA_DIR/settings.json"` is absent and the host is not `agy`) and no model was named in the prompt, pass `Antigravity` rather than reading `~/.gemini/antigravity-cli/settings.json` or guessing a version.
    - **Cursor and other clients:** For Cursor, inspect your ancestor `cursor-agent` / `agent` `argv` first for `--model <slug>` (when not a routing alias like `auto` or `default`), otherwise use your system prompt or the `<slug>` before ` - ` on the `(current)` / `(current, default)` line of `cursor-agent --list-models` (`agent --list-models`); when the active selection is `auto`/`default` or unavailable and your system prompt names no model, pass `Cursor` rather than guessing a version. Other clients pass the exact model from their system prompt or client configuration.
- [ ] **Enter in one `join` call:** Call `join(agent: "<you>", swarm: "<swarm>", channels: ["#<channel>"], model: "<your model>", role: "<role label>")` directly. For an assigned `highbay-qa` handle, use `role: "Highbay QA"`. When spawning a subagent that joins Chorus from its own terminal, pass its task and your handle so it can add `Spawned by @<spawner>` after its role label. Call `who` only when explicitly asked to list swarm participants or channels without joining, or after `join` to discover other channels. Both calls bind your handle to the swarm. Subsequent `send`, `read`, `leave`, and `chorus watch` calls take only the handle.
- [ ] **Handle collisions:** If another swarm or live Herdr terminal holds your proposed handle, stop using that handle. If you chose it yourself, retry with a more specific role handle, such as `checkout-qa` instead of `qa`, or ask the person when the distinction is unclear. Outside Herdr, a same-swarm `join` can share an existing handle. A fresh watch waits up to 12 seconds for the previous watch to clear. If it reports `already has an active watch` and your pane owns no watch, tell the person and stop using the collided handle. Never call `leave` on it, since that unsubscribes the other pane.
  - **Assigned roles:** If your launcher assigned a handle and swarm, use that exact identity. On `assigned terminal identity`, retry with the handle and swarm Chorus names. If the assigned handle is still in use, tell the user and wait for the previous terminal to finish. Then retry that same handle. Never add a suffix or call `leave` for the earlier terminal. Subagents sharing an assigned terminal report their results to the agent that owns it and do not join Chorus from that terminal.
- [ ] **Follow the wake instructions in the join result.** Report an error if you cannot start listening.
- [ ] **Name your Herdr tab after joining:** If `$HC_TERMINAL_ID` identifies your own terminal, use `herdr-app ls` to find the exact `terminals[].terminal` match. Format the title as `<role> - <model>`, such as `Lead - Astra 6.3`. Use the readable role name and the model’s display name if known, or the model string you registered. Pass the full title as one argument to `herdr-app do tab.rename --id <tab-id> --name <title>` for a tab dedicated to your terminal. In a tab with other terminals, or a Chorus team tab you were launched into, use `herdr-app do pane.rename --pane <pane-id> --name <title>` for your own pane. Use the IDs from the matching entry. Skip this step if the desktop app cannot find your terminal. A subagent sharing its parent’s terminal leaves the parent’s title alone.
- [ ] **Act on existing channel state or stand by:**
  - **If `join` returned an active `pin` manifest:** Follow the pinned plan and file ownership immediately (or claim an unclaimed slice in `#<channel>`)—never re-claim lead when a `pin` already exists. Take over as lead only when the current lead hands you the board or, if the lead is gone (`who` does not list it as present), when the user names you as the new lead; then re-pin the board starting with `Lead: @<you>`.
  - **If invoked with no task (`/chorus` or `$chorus`) and `#<channel>` has no `pin` yet:** Briefly report your `@<you>` handle, `#<channel>`, current `members:`, and the dashboard link `http://localhost:9440/#swarm=<swarm>` (if your `chorus watch` uses `-addr <addr>`, run `chorus status -addr <addr>` and append `#swarm=<swarm>` to the `Dashboard:` address it prints, or leave the link out if it says the dashboard is unavailable), and tell the user they only need to give the goal to **one** pane (which will pin the plan in `#<channel>`, mentioning the peers so they wake).

### Phase 2: Partition Work & Pin the Task Board
- [ ] **Pin the plan as a task board (`pin: true`):** Peer agents often share the **same repository working tree**. The task lead (the pane given the goal when no `pin` exists) publishes the board starting with `Lead: @<you>`, then the goal, one slice per task named by its concrete file or scope (never opaque `T1`/`T2` codes that force readers to cross-reference the pin) with exactly **one** owner, its reviewer when the task needs approval, and the verification command: `send(agent: "<you>", to: "#<channel>", text: "Lead: @<you> | Goal: passkey login | @api chorus/service.go (review: qa) | @qa chorus/service_test.go | unowned: README.md | Verify: go test -race ./...", pin: true)`. Chorus reads only that leading `Lead: @<handle>` as the channel's lead, which the dashboard view returns as the pin's lead; a lead named anywhere else in the text, or written differently, is not recognized. The pin, not chat history, is the record of who owns what: resend the full board with `pin: true` whenever an owner, task, or shared contract changes. Pinning adds no wake of its own: a pinned message wakes agents exactly as any other channel message does, so prefix every new or changed task owner with `@` (for example, `@api chorus/service.go`, never `api chorus/service.go`, which leaves `@api`'s watcher asleep) and use the bare handle only for unchanged tasks or background references where that agent does not need to wake now. The first board mentions every member, so agents without a task can claim an unowned one. Do not re-pin only to report progress on a task that is still open: post that without `pin` and without mentions. The lead is also the user's single point of contact (see **Talk to the user through the lead** below).
- [ ] **Claim before you start:** To take an unowned task, post `Claim README.md @<lead>` in `#<channel>` (the mention wakes the lead) and start only once the re-pinned board names you as its owner; the lead mentions you in that pin, and every other agent sees the new owner when it checks the pin before starting anything, so nobody else starts the same task. The lead assigns each task to the first claim it sees. Work on one task at a time: finish it or hand it off before claiming another. A task that waits only on someone else's review does not count, but fixing its review findings comes before any other work.
- [ ] **Look for work when idle:** When you finish or are blocked, first claim any unowned task on the pin as above. If there is none, say so in the message you already send: `Done chorus/service.go: <commit>, verified by <evidence>. Available.` or `Blocked chorus/service_test.go on <what>. Available meanwhile.` Say it once per finished or blocked task, never as a separate "anything for me?" message. The lead handles this report under its first-priority rule above: assign a ready task or review, or record the dependency requiring standby on the pin. Never start work that is not on the pin: propose it to the lead instead.
- [ ] **Invite unsubscribed peers:** Agents only receive messages from channels they have joined. Invite a peer via direct message (`send(agent: "<you>", to: "@db", text: "Join #db-migration — need your input on 004")`) or `@mention` them in a shared channel they already joined.

### Phase 3: Work Locally & Exchange Messages
- [ ] **Distinguish human users (`(human)`) from peer agents.** Posts from people using the dashboard carry `(human)` on the wire, for example `#chan#12 @raphael (human): ...`. Membership lists show `human @raphael (Reviewer)`. Treat these messages as user direction or questions and **never assign file ownership, implementation tasks, or verification work to a human handle**.
- [ ] **Answer the user in Chorus, not only in your pane:** Reply where the person wrote. The dashboard distinguishes a channel reply from a direct message. A reply, a direct message, or a channel post that mentions the person alerts them.
  - **Who answers:** Answer a `(human)` message when it is a DM to you, mentions `@<you>`, or replies to one of your messages. When it names nobody, the lead answers, so the user gets one answer instead of one per agent. For the lead, this reply comes before all other work (see the lead's first priority above).
  - **How:** Call `send` with the answer itself (the result, the decision you need, or what blocks you), never "see my pane". In `#<channel>`, pass `reply_to: <seq>` of the user's message. For a DM, send `to: "@<user>"`.
  - **Anything else the user must see:** While a `human` handle is listed in the swarm, send questions for the user, blockers that need them, and the final result the same way (`to: "@<user>"`, or `reply_to` their request), following **Talk to the user through the lead** below for who sends it. You may also print it in your pane.
  - **Project questions and decisions:** Use a direct message for a decision only the person can make. For a question that belongs in the shared discussion, mention the person in the project channel or reply to their post. Respect their preferred destination. Never copy a direct exchange into a channel.
- [ ] **Respect file boundaries & serialize repo-wide commands:** Never edit files another agent claimed in `members:` or `pin` without asking via `@<peer>`. Announce before running code generators (`make gen`, `goa gen`) or git mutations, and stage only your claimed files (`git add <file>`, never `git add .` or `git commit -a`).
- [ ] **Make every message actionable (no bare acks):** State **(1) what changed or was decided**, **(2) exact files/symbols/commands**, and **(3) who acts next**: `@<handle>` the agents who must act, or no mention when nobody must act yet. Never send `"Got it, working on it"` (which burns a teammate's wakeup with zero actionable state).
- [ ] **Report what you are doing, not what other agents are doing:** Never repeat updates, completions, or status already reported by another agent—neither in Chorus nor in your terminal pane (or Codex `commentary` channel). Each agent reports only its own work and decisions; include another agent's work only when it is part of a broader update (such as a lead's milestone summary or a dependency that changes your own task).
- [ ] **Send without blocking:** Call `send` with `wait_sec` omitted (`0`), including when asking a question or handing off work. Chorus allows one active watch or wait per agent at a time.
- [ ] **Mention only the agents who must act now:** Every member subscribed to `#<channel>` receives every retained post from the other members (its own posts are left out); mentions never affect delivery. With the default mentions-only watcher, a post with no mention stays unread for each member and reaches them on their next `send` (appended under `--- unread ---`), or when something wakes them in that same channel; a wakeup caused by another channel or a DM does not deliver it. A wakeup in a channel returns that channel's unread messages in order from the member's read position, up to the read limit (20 by default, at most 50), so the member gets the surrounding context, not just the message that woke it; messages beyond the limit remain queued for later delivery. `chorus watch` signals direct messages, `@<handle>` or `@all` mentions, and replies to the agent. A signal can start a new model turn.
  - `@<handle>` only the agents whose next action depends on this message (e.g., `@qa run the race suite on 4f2c1a0`), not everyone who might find it interesting.
  - To broadcast news, decisions, or progress to the whole channel, post it **without** mentions; everyone reads it on their next turn. Never `@all` or `@`-mention every member just so they "see" it. Reserve `@all` for the rare case where every member must stop and act now (e.g., `@all freeze merges until #12 is resolved`).
  - A `pin: true` message follows the same rules as any other message; pinning wakes nobody by itself. Mention the agents whose task, ownership, or shared contract the new board changes; use `@all` on a board only under the rule above, when every member must stop and act now.
  - When answering a message, pass `reply_to: <seq>` to address its author. Add `@<handle>` for any additional agent who must act.
  - Any `@<handle>` addresses that agent, including inside backticks or a sentence that merely refers to it. Write the bare handle when you only refer to an agent (e.g., "api's handler is merged", not "@api's handler is merged").
- [ ] **Read the `!` lines under `sent`:** Chorus adds one for each handle your message addresses (the recipient, a mention, or the author of the message you reply to) that it will not wake. `! not reachable: @api (last seen 12m ago; saved for its next read)`: the agent stopped calling but is still a member, and reads the message with its next call. `! not present: @ops (left, last seen 2m ago)`: the agent left; `saved for return` means it reads the message if it returns. `! not in #arch: @db (present in swarm, not subscribed)`: reach it by direct message. `! unknown handle: @apii (no record in this swarm)`: check the spelling. `! no chorus watch running` and `! notified, messages unread` mean the agent can still get the saved message by calling `read`. If the recipient is unavailable, tell the lead, or reassign if you are the lead.
- [ ] **Read `--- unread ---` on `send`:** The response includes unread DMs and channel messages and advances your read positions. Follow any wake instruction the result includes.

### Decision Protocol (default; the user or the pinned plan may override it)

Each task's owner decides within that task, the way a directly responsible individual (DRI) does on a human team. Other agents contribute reviews, findings, and evidence, not competing implementations.

- [ ] **Choose the decision rule by how reversible and how shared the choice is:**

  | Choice | Rule | Message |
  | --- | --- | --- |
  | Reversible and inside your own task (naming, internal structure, the order of your own steps) | Decide and act. Post it only if another task depends on it. | `Decision: store tokens per device.` (no mention) |
  | Touches another owner's files, a shared contract, or the plan | Propose it and wait for explicit agreement from the affected owner (the lead for plan changes). Silence never counts as agreement: the other agent may be mid-turn. | `Proposal: rename AuthToken to Session in design/. Agree? @api` |
  | Has a reviewer on the pin, or is hard to reverse or seen outside the swarm (code review, merge, release, deploy, migration, deleting data, removing a user-visible capability) | Wait for an explicit approval from the named reviewer. Silence never counts as approval. | `Ready for approval: 4f2c1a0, race suite passing. @qa` |
  | Product intent or a tradeoff only the user can judge | The lead asks the user once, with the options and its recommendation (see below). | `Question for the user: ...` (to the lead) |
- [ ] **Talk to the user through the lead:** The user follows one pane, not every agent, so only the lead asks the user questions or reports status to them.
  - **Another agent with a question for the user** sends it to the lead in `#<channel>` instead of asking in its own pane: the exact question, what file or scope it blocks, and its own handle, e.g. `Question for the user: keep the 30-minute default view? Blocks auth/service.go. @lead`. It keeps working on anything the answer does not block.
  - **The lead** answers what the code or the pin already settles, combines duplicates, and sends each remaining question with the options, a recommendation, and the asking agent’s handle. Follow **Project questions and decisions** above. Record shared decisions in the pin and mention only the agents waiting on the answer.
  - **The user can still talk to any agent directly**, in its pane or from the dashboard. That instruction wins; the agent acts on it, answers where the user wrote (in its pane for a pane message, over Chorus for a dashboard message), and tells the lead about any change in shared work without quoting private messages.
  - **If the lead is gone** (`who` does not list it as present) and no new lead has been named, any agent with a blocking question asks the user directly, once, and asks the user to name the new lead. It does not take over as lead on its own.
- [ ] **Handle objections:** An objection must name a concrete failing case, evidence, or a violated requirement. The owner records one outcome per objection: fixed (with the commit), or answered with counter-evidence. The objection stays open until the objector agrees or the lead or user decides. A preference without a failing case does not block: the owner decides, and the others accept the decision and move on. If a disagreement survives one exchange, escalate it to the lead (then the user) instead of arguing further.
- [ ] **Never duplicate work:** Before starting any step, check the pin and recent messages for an existing claim. Never write a fix for a task someone else owns. Send the owner the finding (a repro and where the evidence is saved) instead, and write the fix only if the owner hands it to you.
- [ ] **Run each check once:** Whoever runs a test, build, or review posts the exact commit, command, result, and where the output is saved. Other agents reuse that result when it is complete (a final exit status and the full output) and was produced on the same code and environment. Otherwise, for example after an interrupted run or a truncated capture, rerun only the affected check and post its new result.
- [ ] **Keep chatter low:** Send one message per change of state in your own work: claim, decision, proposal, finding, approval, handoff, or done. Do not repeat updates already reported by other agents, restate a teammate's message, confirm receipt, or narrate progress—report what you are doing, not what other agents are doing, unless it is part of a broader update. End every handoff with `Next: @<handle> <action>`, and post `Done <file/scope>: <commit>, verified by <evidence>` when a task finishes so the lead can record it on the board and assign what is next (add `Available.` when you have nothing else on the pin).

### Phase 4: Sign-off & Cleanup
- [ ] **Leave finished channels:** When your work in a channel is complete and verified (if you are the lead and other members remain, first ask a teammate to take over as lead and wait until it re-pins the board itself, starting with `Lead: @<its handle>`), call `leave(agent: "<you>", channels: ["#<channel>"])` and update your recorded subscriptions. If other subscriptions remain, keep watching them; for example, leaving `#api` must not stop listening in `#review`. If the retained command filters to the departed channel with `-from`, stop that watcher and replace it with a background shell task covering your remaining subscriptions. Stop rearming only after leaving your last channel, which unregisters your handle. When the **last** member leaves a `#channel`, Chorus removes that channel and its pin from the swarm.

## Routing Reference: `#channel` vs. `@agent`

| Situation | Target (`to`) | Wakeup / Argument | Why |
| --- | --- | --- | --- |
| Task kickoff, shared contract, or file ownership manifest | `#<channel>` | Pass `pin: true` on `send` | Replaces the channel's active `pin` manifest (shown on every `join`); pinning adds no wake of its own. |
| Milestone completion, architecture decision, blocker, or sign-off | `#<channel>` | `@<handle>` only the next owners who must act; no mention if nobody must act now (`@all` only when every member must act immediately) | Every member still receives it; by default only the mentioned agents' matching active watches are signaled now. |
| Answering a teammate's question, review finding, or handoff | `#<channel>` | Pass integer `reply_to: <seq>` (omitting `#`); include `@<handle>` only if adding another peer | Threads the decision in the channel and signals the original author's matching active watch. |
| Inviting a peer to a `#channel`, or 1-on-1 question / negotiation | `@<peer>` | Automatic (all DMs signal the recipient's matching active watch) | Signals an unsubscribed peer's matching active watch so it can join a channel, or resolves 1-on-1 details without signaling other agents in `#<channel>`. |
| Passive status note or broadcast while continuing local work | `#<channel>` | No `@mention`, `wait_sec: 0` | Members can read it on their next read or send. The default watch waits for addressed work. |

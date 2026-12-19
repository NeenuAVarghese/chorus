"""Start one ordinary peer from the channel-scoped Herdr chooser."""

import http.client
import ipaddress
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import quote, urlsplit

from launch import agent_command, app_command, client_argv, launch_model_instruction, validate


PEER_CLIENTS = {"codex", "claude", "cursor"}


class SetupRequired(ValueError):
    """An installed client has a known, user-facing setup step."""


def inspect_target(target, app, core):
    """Verify the selected channel and local checkout independent of the focused window."""
    fields = {
        "space", "tab", "root", "terminal", "member", "process", "swarm", "channel", "team", "origin",
        "attempt", "generation",
    }
    if not isinstance(target, dict) or set(target) != fields or any(
        not isinstance(value, str) or not value or any(ord(char) < 32 for char in value)
        for value in target.values()
    ):
        raise ValueError("Reopen Add agent from your Chorus channel.")
    if (
        not Path(target["root"]).is_absolute()
        or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", target["swarm"])
        or not re.fullmatch(r"#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}", target["channel"])
        or not re.fullmatch(r"[1-9][0-9]*", target["generation"])
        or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}", target["member"])
        or not re.fullmatch(r"[1-9][0-9]*:[a-f0-9]{64}", target["process"])
        or not re.fullmatch(r"[a-f0-9]{64}", target["team"])
        or not re.fullmatch(r"[a-z2-7]{26}", target["attempt"])
        or not re.fullmatch(r"t[1-9][0-9bcdfghjkmnpqrstvwxyz]{0,6}", target["terminal"])
    ):
        raise ValueError("The selected channel or Herdr team is invalid. Reopen Add agent in Chorus.")
    verify_subscription(target)
    layout = app(["ls"])
    space = next((s for s in layout["spaces"] if s["id"] == target["space"] and s["machine"] is None), None)
    tab = next((t for t in space["tabs"] if t["id"] == target["tab"]), None) if space else None
    anchor = next((p for p in tab["terminals"] if p["terminal"] == target["terminal"]), None) if tab else None
    if anchor is None:
        raise RuntimeError("The selected local team tab moved or closed. Reopen Add agent in Chorus.")
    terminal = core(["get", target["terminal"], "--json"])
    labels = terminal.get("labels", {})
    if (
        terminal.get("state") != "live"
        or labels.get("chorus.swarm") != target["swarm"]
        or labels.get("chorus.handle") != target["member"]
        or labels.get("chorus.process-start") != target["process"]
        or (labels.get("chorus.project") or terminal.get("cwd")) != target["root"]
        or not Path(target["root"]).is_dir()
    ):
        raise RuntimeError("The selected agent's local checkout changed. Reopen Add agent in Chorus.")
    return tab, anchor


def local_chorus(url):
    """Open only the loopback endpoint supplied by the Chorus dashboard."""
    origin = urlsplit(url)
    if (
        origin.scheme != "http" or not origin.hostname or origin.username or origin.password
        or origin.path or origin.query or origin.fragment
        or (origin.hostname != "localhost" and not ipaddress.ip_address(origin.hostname).is_loopback)
    ):
        raise ValueError("Add agent requires the local Chorus dashboard.")
    return http.client.HTTPConnection(origin.hostname, origin.port, timeout=6)


def verify_subscription(target):
    """Ask the same loopback Chorus server for the current channel's verified teams."""
    swarm, channel = quote(target["swarm"], safe=""), quote(target["channel"][1:], safe="")
    generation = quote(target["generation"], safe="")
    conn = local_chorus(target["origin"])
    try:
        conn.request("GET", f"/swarms/{swarm}/channels/{channel}/herdr-teams?generation={generation}",
                     headers={"Accept": "application/json"})
        reply = conn.getresponse()
        if reply.status in (404, 409):
            raise RuntimeError("The selected channel closed. Reopen Add agent in the current channel.")
        if reply.status != 200:
            raise RuntimeError("Chorus could not verify this channel's local team. Reopen Add agent in Chorus.")
        selection = json.load(reply)
        if selection["generation"] != target["generation"] or not any(
            team["id"] == target["team"] and team["folder"] == target["root"] for team in selection["teams"]
        ):
            raise RuntimeError("This Herdr team is no longer available in the channel. Reopen Add agent in Chorus.")
    finally:
        conn.close()


def inspect_clients(request, app, core):
    """Report installed clients that can keep their local Chorus connection."""
    target = request["target"]
    inspect_target(target, app, core)
    eligible, blocked, approval = [], [], []
    for agent in request["agents"]:
        if agent["key"] not in PEER_CLIENTS:
            continue
        try:
            _, may_require_approval = connection_options(agent, target)
        except SetupRequired as error:
            blocked.append(str(error))
        except (OSError, ValueError, TimeoutError, subprocess.TimeoutExpired):
            blocked.append(connection_help(agent))
        else:
            eligible.append(agent["key"])
            if may_require_approval:
                approval.append(agent["key"])
    return {"eligible": eligible, "blocked": blocked, "approval": approval}


def connection_help(agent):
    """Explain how to recover without including private client configuration."""
    return (
        f"Connect {agent['name']} to this local Chorus server, then reopen Add agent. "
        "For a new connection, run `chorus setup --global`."
    )


def connection_options(agent, target):
    """Return launch arguments and whether the client may ask for project approval."""
    agent_command(agent)
    client = agent["key"]
    if client not in PEER_CLIENTS:
        raise ValueError("Start this client from Herdr and join the channel using the Chorus skill.")
    root = Path(target["root"])
    error = connection_help(agent)
    if client == "codex":
        result = subprocess.run(
            [*agent["run"], "mcp", "get", "chorus", "--json"], cwd=root,
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=6,
        )
        if result.returncode:
            raise ValueError(error)
        try:
            resolved = json.loads(result.stdout)
        except ValueError:
            raise ValueError(error) from None
        if not isinstance(resolved, dict) or not isinstance(resolved.get("transport"), dict):
            raise ValueError(error)
        server = resolved["transport"]
        if (not resolved.get("enabled") or server.get("type") != "streamable_http"
                or not same_chorus_endpoint(server.get("url"), target["origin"])
                or server.get("http_headers_helper") or terminal_header(server.get("http_headers")) is not None):
            raise ValueError(error)
        header = terminal_header(server.get("env_http_headers"))
        if header == "HC_TERMINAL_ID":
            return [], False
        if header is None:
            return ["-c", 'mcp_servers.chorus.env_http_headers.Chorus-Terminal="HC_TERMINAL_ID"'], False
        raise ValueError(error)

    if len(agent["run"]) != 1:
        raise ValueError(f"Select the installed {agent['name']} client directly in Herdr, then reopen Add agent.")
    try:
        server, may_require_approval = configured_json_server(client, root)
    except SetupRequired:
        raise
    except (OSError, ValueError):
        raise ValueError(error) from None
    if not server or (
        server.get("type", "http") != "http" or server.get("headersHelper")
        or not same_chorus_endpoint(server.get("url"), target["origin"])
    ):
        raise ValueError(error)
    forms = {"${HC_TERMINAL_ID}", "${HC_TERMINAL_ID:-}"} if client == "claude" else {"${env:HC_TERMINAL_ID}"}
    if terminal_header(server.get("headers")) in forms:
        return [], may_require_approval
    raise ValueError(error)


def configured_json_server(client, root):
    """Read the highest-priority Chorus entry and any saved project approval."""
    def object_value(value):
        if not isinstance(value, dict):
            raise ValueError("The client MCP configuration must use JSON objects.")
        return value

    def read(path):
        try:
            with path.open() as source:
                return object_value(json.load(source))
        except FileNotFoundError:
            return {}

    def chorus_entry(profile):
        servers = object_value(profile.get("mcpServers", {}))
        return object_value(servers["chorus"]) if "chorus" in servers else None

    if client == "claude":
        config = os.environ.get("CLAUDE_CONFIG_DIR")
        settings_dir = Path(config) if config else Path.home() / ".claude"
        user = read(Path(config) / ".claude.json" if config else Path.home() / ".claude.json")
        managed = (Path("/Library/Application Support/ClaudeCode"), Path("/etc/claude-code"))
        if any((folder / name).is_file() for folder in managed for name in ("managed-mcp.json", "managed-settings.json")):
            raise SetupRequired("Ask your Claude Code administrator to verify the Chorus connection, then start Claude Code from Herdr.")
        root = root.resolve()
        projects = object_value(user.get("projects", {}))
        local = object_value(projects.get(str(root), {}))
        if claude_lists_chorus(local, "disabledMcpServers"):
            raise SetupRequired("Enable Chorus from /mcp in Claude Code for this checkout, then reopen Add agent.")
        entry = chorus_entry(local)
        if entry is not None:
            return entry, False
        entry = chorus_entry(read(root / ".mcp.json"))
        if entry is None:
            return chorus_entry(user), False
        settings = (
            read(settings_dir / "settings.json"),
            read(root / ".claude" / "settings.json"),
            read(root / ".claude" / "settings.local.json"),
        )
        return entry, not claude_project_approved(root, local, settings)

    managed = (Path("/Library/Application Support/Cursor"), Path("/etc/cursor"))
    if any((folder / "private-inference.toml").is_file() for folder in managed):
        raise ValueError("Managed Cursor settings require an administrator to verify this connection.")
    # Cursor decides project approval in its own terminal. The project
    # entry takes precedence even if a user entry points at the same server.
    entry = chorus_entry(read(root / ".cursor" / "mcp.json"))
    if entry is not None:
        return entry, True
    return chorus_entry(read(Path.home() / ".cursor" / "mcp.json")), False


def claude_project_approved(root, workspace, settings):
    """Honor known refusals and Claude's documented saved project approvals."""
    if any(claude_lists_chorus(profile, "disabledMcpjsonServers") for profile in (workspace, *settings)):
        raise SetupRequired("Claude Code settings reject the Chorus connection for this checkout. "
                            "Review disabledMcpjsonServers in Claude Code settings, then reopen Add agent.")
    user, shared, local = settings
    enabled = "enabledMcpjsonServers"
    enable_all = "enableAllProjectMcpServers"
    sources = [user]
    if workspace.get("hasTrustDialogAccepted") is True:
        sources.append(shared)
        if enabled in local or enable_all in local:
            index = subprocess.run(
                ["git", "ls-files", "-z", "--", ".claude/settings.local.json"], cwd=root,
                stdin=subprocess.DEVNULL, capture_output=True, timeout=6,
            )
            if index.returncode:
                return False
            if not index.stdout:
                sources.append(local)
    approve_all = next((profile[enable_all] for profile in reversed(sources) if enable_all in profile), False)
    return approve_all is True or any(claude_lists_chorus(profile, enabled) for profile in sources)


def claude_lists_chorus(profile, field):
    """Read a saved Claude approval or disable list without interpreting other settings."""
    names = profile.get(field, [])
    if not isinstance(names, list):
        raise ValueError("Claude Code's saved server decisions must be a list.")
    return "chorus" in names


def terminal_header(headers):
    """Read the one terminal header, treating a case-folded duplicate as invalid."""
    if headers is None:
        return None
    if not isinstance(headers, dict):
        raise ValueError("The client MCP headers must use a JSON object.")
    values = [value for name, value in headers.items() if name.casefold() == "chorus-terminal"]
    if not values:
        return None
    return values[0] if len(values) == 1 and isinstance(values[0], str) else ""


def same_chorus_endpoint(url, origin):
    """Allow local setup's localhost spelling without redirecting credentials."""
    if not isinstance(url, str):
        return False
    actual, expected = urlsplit(url), urlsplit(origin)
    same_host = actual.hostname == expected.hostname or {actual.hostname, expected.hostname} <= {"localhost", "127.0.0.1"}
    return (same_host and actual.scheme == "http" and actual.path == "/mcp" and actual.port == expected.port
            and not (actual.username or actual.password or actual.query or actual.fragment))


def start(request, app, core, directory):
    """Start one peer in the verified existing tab and remember an uncertain attempt."""
    if not isinstance(request, dict) or set(request) != {"target", "agent"}:
        raise ValueError("Select one installed agent in Herdr.")
    target, candidate = request["target"], request["agent"]
    tab, anchor = inspect_target(target, app, core)
    handle = "peer-" + target["attempt"]
    agent = {**candidate, "id": handle}
    # Team launches use a swarm name as their new channel name. Reuse their
    # client validation with the existing channel name, which has that length.
    validate({"space": target["space"], "root": target["root"], "swarm": target["channel"][1:], "agents": [agent]})
    pending = directory / f"{handle}.starting"
    # The child removes the attempt file only after labeling its terminal.
    # Check the file before the inventory so a completing child cannot
    # disappear from both checks.
    uncertain = pending.exists()
    existing = core(["ls", "--all", "--json", "--label", f"chorus.row={handle}"])["terminals"]
    if existing:
        if len(existing) != 1 or not any(row["terminal"] == existing[0]["address"] for row in tab["terminals"]):
            raise RuntimeError("Herdr could not verify the agent from the earlier start. Check the team tab.")
        if existing[0]["state"] != "live":
            raise RuntimeError("The earlier terminal finished. Check its output in the team tab before trying again.")
        return {"terminal": existing[0]["address"], "handle": handle}
    if uncertain:
        raise RuntimeError("Herdr could not confirm the earlier start. Check the team tab before starting another agent.")
    options, _ = connection_options(agent, target)

    # The desktop split cannot set labels at creation. Give the terminal
    # process a short entry point that claims its own address before it
    # executes the agent, so even an immediate join gets the right binding.
    labels = [
        f"chorus.project={target['root']}", f"chorus.swarm={target['swarm']}",
        f"chorus.handle={handle}", "chorus.assigned-identity=true",
        f"chorus.agent={agent['key']}", f"chorus.row={handle}",
        "chorus.options=" + json.dumps({key: agent[key] for key in ("model", "thinking", "yolo")}),
    ]
    client = client_argv(agent, peer_prompt(target, agent, handle))
    if options:
        client = [*client[:-1], *options, "--", client[-1]]
    argv = [
        sys.executable, "-B", str(Path(__file__).resolve()), str(pending), json.dumps(labels),
        target["origin"], target["swarm"], target["channel"], target["generation"], handle, *client,
    ]
    try:
        with pending.open("x"):
            pass
    except FileExistsError:
        raise RuntimeError("Herdr could not confirm the earlier start. Check the team tab before starting another agent.") from None
    # Until Herdr identifies the terminal, a transport error cannot tell us
    # whether the split succeeded. Keep the attempt and leave every pane alone.
    # Replace the starting shell so the proof covers the terminal's root
    # process, which is preserved again when Python executes the client.
    command = ["/bin/zsh", "-lic", 'cd -- "$1" || exit; shift; exec "$@"', "/bin/zsh", target["root"], *argv]
    result = app_command(app, "pane.split", pane=anchor["pane"], direction="right", argv=command)
    return {"terminal": result["terminal"], "handle": handle}


def run_peer(pending, labels, origin, swarm, channel, generation, handle, argv):
    """Prepare the confirmed first join before this terminal executes the client."""
    terminal = os.environ.get("HC_TERMINAL_ID", "")
    if not re.fullmatch(r"t[1-9][0-9bcdfghjkmnpqrstvwxyz]{0,6}", terminal):
        raise RuntimeError("Herdr did not identify the new local terminal. The agent was not started.")
    subprocess.run(
        ["herdr-core", "label", terminal, *labels],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, check=True, timeout=10,
    )
    # The labeled terminal now proves this attempt happened, even if Chorus
    # refuses the launch before the client starts.
    Path(pending).unlink()
    prepare_join(origin, swarm, channel, generation, handle, terminal)
    os.execvp(argv[0], argv)


def prepare_join(origin, swarm, channel, generation, handle, terminal):
    """Save the chosen channel with Chorus before giving the terminal to the agent."""
    path = f"/swarms/{quote(swarm, safe='')}/channels/{quote(channel[1:], safe='')}/prepare-agent-join"
    conn = local_chorus(origin)
    try:
        conn.request("POST", path, body=json.dumps({"agent": handle, "generation": generation}), headers={
            "Content-Type": "application/json", "Chorus-Terminal": terminal,
        })
        reply = conn.getresponse()
        if reply.status in (404, 409):
            raise RuntimeError("Chorus could not confirm the launch in the selected channel. Reopen Add agent.")
        if reply.status != 204:
            raise RuntimeError("Chorus could not prepare the first join. Reopen Add agent to try again.")
    finally:
        conn.close()


def peer_prompt(target, agent, handle):
    """Give the new peer its exact Chorus identity and the actions it can take."""
    return (
        "Use the installed chorus skill now. "
        f"Join swarm {target['swarm']!r} as {handle!r}, role 'Peer engineer'. "
        f"Use {target['channel']!r} for channels. Chorus uses the person's selected channel on this first join. "
        f"{launch_model_instruction(agent)}"
        f"After the join succeeds, send one short message to {target['channel']!r} saying you are available for work. "
        "Keep listening for an assignment. If the Chorus tools are unavailable, report that in this terminal."
    )


if __name__ == "__main__":
    run_peer(sys.argv[1], json.loads(sys.argv[2]), *sys.argv[3:8], sys.argv[8:])

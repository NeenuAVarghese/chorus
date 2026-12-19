"""Exercise the channel-scoped chooser without opening real agents."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import add_agent


class AddPeerTest(unittest.TestCase):
    """Use a simulated desktop with focus outside the authorized team."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.target = {
            "space": "verified-space", "tab": "team-tab", "root": str(self.folder),
            "terminal": "t2", "member": "builder", "process": "11:" + "a" * 64,
            "swarm": "billing", "channel": "#reports", "team": "b" * 64,
            "origin": "http://127.0.0.1:9440", "attempt": "e" * 26, "generation": "7",
        }
        self.request = {"target": self.target, "agent": {
            "key": "codex", "name": "Codex", "run": ["codex"],
            "model": "gpt-6.1-sol", "thinking": "high", "yolo": False,
        }}
        self.tab = {"id": "team-tab", "terminals": [{"terminal": "t2", "pane": "verified-pane"}]}
        self.layout = {"spaces": [
            {"id": "other-space", "machine": "remote", "active": True, "tabs": [
                {"id": "wrong-tab", "terminals": [{"terminal": "remote/t1", "pane": "focused-pane"}]},
            ]},
            {"id": "verified-space", "machine": None, "active": False, "tabs": [self.tab]},
        ]}
        self.anchor = {"state": "live", "cwd": str(self.folder), "labels": {
            "chorus.swarm": "billing", "chorus.handle": "builder", "chorus.process-start": "11:" + "a" * 64,
        }}
        self.starts = []
        self.labels = []
        self.peer_state = "live"
        self.lost_reply = False
        prepare = patch.object(add_agent, "prepare_join")
        self.prepare = prepare.start()
        self.addCleanup(prepare.stop)
        connection = patch.object(add_agent, "connection_options", return_value=([
            "-c", 'mcp_servers.chorus.env_http_headers.Chorus-Terminal="HC_TERMINAL_ID"',
        ], False))
        self.connection = connection.start()
        self.addCleanup(connection.stop)
        check = patch.object(add_agent, "verify_subscription")
        self.subscription = check.start()
        self.addCleanup(check.stop)

    def app(self, command):
        """Only a split of the explicit pane may start a session."""
        if command == ["ls"]:
            return self.layout
        self.assertEqual(["do", "pane.split"], command[:2])
        args = json.loads(command[2])
        self.assertEqual("verified-pane", args["pane"])
        self.starts.append(args)
        if self.lost_reply:
            raise RuntimeError("Lost the split response")
        self.tab["terminals"].append({"terminal": "t3", "pane": "new-pane"})
        pending, labels, origin, swarm, channel, generation, handle, *argv = args["argv"][8:]
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t3"}), \
                patch.object(add_agent.subprocess, "run", side_effect=self.label_peer), \
                patch.object(add_agent.os, "execvp", side_effect=self.start_client) as replace:
            add_agent.run_peer(pending, json.loads(labels), origin, swarm, channel, generation, handle, argv)
            replace.assert_called_once()
        return {"terminal": "t3", "pane": "new-pane"}

    def core(self, command):
        """Allow the chooser to inspect terminals, without owning their identity."""
        match command[0]:
            case "get":
                self.assertEqual("t2", command[1])
                return self.anchor
            case "ls":
                return {"terminals": [{"address": "t3", "state": self.peer_state}] if self.labels else []}
        self.fail(f"Unexpected owner action: {command}")

    def label_peer(self, command, **kwargs):
        """Receive the label from the new terminal before the agent runs."""
        self.assertEqual(command[:3], ["herdr-core", "label", "t3"])
        self.labels.append(command)

    def start_client(self, program, argv):
        """An immediate join can already find its assigned Chorus identity."""
        self.assertTrue(self.labels, "write the assigned identity before executing the client")
        self.assertIn("chorus.assigned-identity=true", self.labels[-1])
        self.prepare.assert_called_once_with(self.target["origin"], "billing", "#reports", "7", "peer-" + "e" * 26, "t3")
        self.assertIn('mcp_servers.chorus.env_http_headers.Chorus-Terminal="HC_TERMINAL_ID"', argv)
        self.assertEqual(argv[-2], "--")

    def test_start_and_replay_use_the_named_channel_and_pane(self):
        """One confirmation starts one peer even when a remote space has focus."""
        accepted = add_agent.start(self.request, self.app, self.core, self.folder)
        replay = add_agent.start(self.request, self.app, self.core, self.folder)
        self.assertEqual(accepted, replay)
        self.assertEqual(len(self.starts), 1)
        self.assertEqual(len(self.labels), 1)
        self.assertIn("chorus.handle=" + accepted["handle"], self.labels[0])
        self.assertIn("chorus.assigned-identity=true", self.labels[0])
        argv = self.starts[0]["argv"]
        self.assertIn('exec "$@"', argv[2])
        self.assertIn(str(self.folder), argv)
        self.assertNotIn("--dangerously-bypass-approvals-and-sandbox", argv)
        prompt = argv[-1]
        self.assertIn("Join swarm 'billing'", prompt)
        self.assertIn("Use '#reports' for channels", prompt)
        self.assertIn("After the join succeeds, send one short message to '#reports'", prompt)
        self.assertNotIn("#billing", prompt)
        self.peer_state = "finished"
        with self.assertRaisesRegex(RuntimeError, "earlier terminal finished"):
            add_agent.start(self.request, self.app, self.core, self.folder)
        self.assertEqual(len(self.starts), 1)

    def test_changed_subscription_or_program_does_not_start(self):
        """A removed channel or replaced anchor cannot inherit an open chooser."""
        self.subscription.side_effect = RuntimeError("No longer subscribed")
        with self.assertRaisesRegex(RuntimeError, "No longer subscribed"):
            add_agent.start(self.request, self.app, self.core, self.folder)
        self.subscription.side_effect = None
        self.anchor["labels"]["chorus.process-start"] = "12:" + "c" * 64
        with self.assertRaisesRegex(RuntimeError, "checkout changed"):
            add_agent.start(self.request, self.app, self.core, self.folder)
        self.assertEqual([], self.starts)

    def test_uncertain_split_is_not_repeated(self):
        """An ambiguous native error leaves the possible session for inspection."""
        self.lost_reply = True
        with self.assertRaisesRegex(RuntimeError, "Lost the split response"):
            add_agent.start(self.request, self.app, self.core, self.folder)
        with self.assertRaisesRegex(RuntimeError, "could not confirm the earlier start"):
            add_agent.start(self.request, self.app, self.core, self.folder)
        self.assertEqual(len(self.starts), 1)
        self.assertEqual([], self.labels)

    def test_failed_label_prevents_client_start(self):
        """If Core refuses the identity, the new terminal never runs the agent."""
        pending = self.folder / "peer.starting"
        pending.touch()
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t3"}), \
                patch.object(add_agent.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "label")), \
                patch.object(add_agent.os, "execvp") as replace:
            with self.assertRaises(subprocess.CalledProcessError):
                add_agent.run_peer(
                    pending, ["chorus.handle=peer"], self.target["origin"], "billing", "#reports", "7", "peer",
                    ["codex", "Say ready."],
                )
            replace.assert_not_called()
            self.prepare.assert_not_called()
        self.assertTrue(pending.exists())

    def test_failed_preparation_prevents_client_start(self):
        """An unreachable Chorus server leaves only the unstarted terminal."""
        pending = self.folder / "peer.starting"
        pending.touch()
        self.prepare.side_effect = RuntimeError("No first join was prepared")
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t3"}), \
                patch.object(add_agent.subprocess, "run", side_effect=self.label_peer), \
                patch.object(add_agent.os, "execvp") as replace:
            with self.assertRaisesRegex(RuntimeError, "No first join was prepared"):
                add_agent.run_peer(
                    pending, ["chorus.handle=peer"], self.target["origin"], "billing", "#reports", "7", "peer",
                    ["codex", "Say ready."],
                )
            replace.assert_not_called()
        self.assertFalse(pending.exists(), "the labeled terminal already identifies this attempt")

    def test_incompatible_connection_does_not_open_a_terminal(self):
        """The Start click checks the current connection again before splitting."""
        self.connection.side_effect = ValueError("Connect to this local Chorus server")
        with self.assertRaisesRegex(ValueError, "Connect to this local Chorus server"):
            add_agent.start(self.request, self.app, self.core, self.folder)
        self.assertEqual([], self.starts)


class ClientConnectionTest(unittest.TestCase):
    def test_codex_only_adds_its_terminal_header_on_the_same_server(self):
        origin = "http://127.0.0.1:9440"
        agent = {"key": "codex", "name": "Codex", "run": ["codex"]}
        target = {"root": "/example", "origin": origin}
        transport = {
            "type": "streamable_http", "url": "http://localhost:9440/mcp",
            "bearer_token_env_var": "EXAMPLE_TOKEN", "http_headers": {"X-Example": "preserved"},
        }
        with patch.object(add_agent.subprocess, "run") as run:
            run.return_value = subprocess.CompletedProcess([], 0, json.dumps({"enabled": True, "transport": transport}))
            self.assertEqual(add_agent.connection_options(agent, target), ([
                "-c", 'mcp_servers.chorus.env_http_headers.Chorus-Terminal="HC_TERMINAL_ID"',
            ], False))
            transport["url"] = "https://example.com/mcp"
            run.return_value.stdout = json.dumps({"enabled": True, "transport": transport})
            with self.assertRaisesRegex(ValueError, "Connect Codex to this local Chorus server"):
                add_agent.connection_options(agent, target)

    def test_json_clients_require_a_working_terminal_header_without_replacing_auth(self):
        target = {"root": "/example", "origin": "http://localhost:9440"}
        clients = {
            "claude": ("Claude Code", "${HC_TERMINAL_ID:-}"),
            "cursor": ("Cursor", "${env:HC_TERMINAL_ID}"),
        }
        for key, (name, header) in clients.items():
            with self.subTest(client=key):
                agent = {"key": key, "name": name, "run": [key]}
                configured = {"type": "http", "url": target["origin"] + "/mcp", "headers": {"Authorization": "${TOKEN}"}}
                with patch.object(add_agent, "configured_json_server", return_value=(configured, False)):
                    with self.assertRaisesRegex(ValueError, f"Connect {name} to this local Chorus server"):
                        add_agent.connection_options(agent, target)
                    configured["headers"]["Chorus-Terminal"] = header
                    self.assertEqual(add_agent.connection_options(agent, target), ([], False))
                    self.assertEqual(configured["headers"]["Authorization"], "${TOKEN}")

    def test_claude_checkout_connection_wins_over_shadowed_user_connection(self):
        origin = "http://localhost:9440"
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory) / "home"
            root = Path(directory) / "checkout"
            root.mkdir()
            (home / ".claude").mkdir(parents=True)
            (home / ".claude" / "settings.json").write_text(json.dumps({"enabledMcpjsonServers": ["chorus"]}))
            remote = {"type": "http", "url": "https://example.com/mcp"}
            (home / ".claude.json").write_text(json.dumps({"mcpServers": {"chorus": remote}}))
            entry = {"type": "http", "url": origin + "/mcp", "headers": {"Chorus-Terminal": "${HC_TERMINAL_ID:-}"}}
            (root / ".mcp.json").write_text(json.dumps({"mcpServers": {"chorus": entry}}))
            with patch.object(Path, "home", return_value=home), patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": ""}):
                self.assertEqual(add_agent.connection_options(
                    {"key": "claude", "name": "Claude Code", "run": ["claude"]}, {"root": str(root), "origin": origin},
                ), ([], False))

    def test_cursor_project_connection_may_require_approval_even_with_user_setup(self):
        """A project entry takes precedence over a compatible user entry."""
        origin = "http://localhost:9440"
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory) / "home"
            root = Path(directory) / "checkout"
            for folder in (home / ".cursor", root / ".cursor"):
                folder.mkdir(parents=True)
                entry = {"url": origin + "/mcp", "headers": {"Chorus-Terminal": "${env:HC_TERMINAL_ID}"}}
                (folder / "mcp.json").write_text(json.dumps({"mcpServers": {"chorus": entry}}))
            request = {
                "target": {"root": str(root), "origin": origin},
                "agents": [
                    {"key": "cursor", "name": "Cursor", "run": ["cursor-agent"]},
                    {"key": "codex", "name": "Codex", "run": ["codex"]},
                ],
            }
            codex = {"enabled": True, "transport": {"type": "streamable_http", "url": origin + "/mcp"}}
            with patch.object(add_agent, "inspect_target"), patch.object(Path, "home", return_value=home), \
                    patch.object(add_agent.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, json.dumps(codex))) as run:
                result = add_agent.inspect_clients(request, None, None)
                self.assertEqual(result, {"eligible": ["cursor", "codex"], "approval": ["cursor"], "blocked": []})
                self.assertEqual(run.call_args.args[0], ["codex", "mcp", "get", "chorus", "--json"])
                run.assert_called_once()

    def test_malformed_config_does_not_hide_the_other_client(self):
        origin = "http://localhost:9440"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / ".mcp.json").write_text("[]")
            home = root / "home"
            (home / ".cursor").mkdir(parents=True)
            entry = {"url": origin + "/mcp", "headers": {"Chorus-Terminal": "${env:HC_TERMINAL_ID}"}}
            (home / ".cursor" / "mcp.json").write_text(json.dumps({"mcpServers": {"chorus": entry}}))
            request = {
                "target": {"root": str(root), "origin": origin},
                "agents": [
                    {"key": "claude", "name": "Claude Code", "run": ["claude"]},
                    {"key": "cursor", "name": "Cursor", "run": ["cursor-agent"]},
                ],
            }
            with patch.object(add_agent, "inspect_target"), patch.object(Path, "home", return_value=home), \
                    patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": ""}):
                self.assertEqual(add_agent.inspect_clients(request, None, None), {
                    "eligible": ["cursor"],
                    "approval": [],
                    "blocked": ["Connect Claude Code to this local Chorus server, then reopen Add agent. "
                                "For a new connection, run `chorus setup --global`."],
                })

    def test_claude_approval_keeps_other_clients_available(self):
        """Saved workspace decisions govern the chooser without probing a server."""
        origin = "http://localhost:9440"
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory) / "home"
            root = Path(directory) / "checkout"
            for folder in (root / ".claude", home / ".cursor", home / ".claude"):
                folder.mkdir(parents=True)
            claude_entry = {"url": origin + "/mcp", "headers": {"Chorus-Terminal": "${HC_TERMINAL_ID:-}"}}
            cursor_entry = {"url": origin + "/mcp", "headers": {"Chorus-Terminal": "${env:HC_TERMINAL_ID}"}}
            (home / ".cursor" / "mcp.json").write_text(json.dumps({"mcpServers": {"chorus": cursor_entry}}))
            request = {
                "target": {"root": str(root), "origin": origin},
                "agents": [
                    {"key": "claude", "name": "Claude Code", "run": ["claude"]},
                    {"key": "cursor", "name": "Cursor", "run": ["cursor-agent"]},
                ],
            }
            allow = {"enabledMcpjsonServers": ["chorus"]}
            for source, workspace, user_settings, repo_settings, recovery in (
                ("user", {"disabledMcpServers": ["chorus"]}, {}, {}, "Enable Chorus from /mcp"),
                ("project", {}, {}, allow, None),
                ("project", {"hasTrustDialogAccepted": True},
                 {"enableAllProjectMcpServers": True}, {"enableAllProjectMcpServers": False}, None),
                ("project", {}, allow, {"disabledMcpjsonServers": ["chorus"]}, "reject the Chorus connection"),
            ):
                with self.subTest(source=source, workspace=workspace, settings=repo_settings):
                    profile = {"projects": {str(root.resolve()): workspace}}
                    project = {}
                    (profile if source == "user" else project)["mcpServers"] = {"chorus": claude_entry}
                    (home / ".claude.json").write_text(json.dumps(profile))
                    (home / ".claude" / "settings.json").write_text(json.dumps(user_settings))
                    (root / ".mcp.json").write_text(json.dumps(project))
                    (root / ".claude" / "settings.json").write_text(json.dumps(repo_settings))
                    with patch.object(add_agent, "inspect_target"), patch.object(Path, "home", return_value=home), \
                            patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": ""}), patch.object(add_agent.subprocess, "run") as run:
                        result = add_agent.inspect_clients(request, None, None)
                        run.assert_not_called()
                    if recovery:
                        self.assertEqual(result["eligible"], ["cursor"])
                        self.assertEqual(result["approval"], [])
                        self.assertEqual(len(result["blocked"]), 1)
                        self.assertIn(recovery, result["blocked"][0])
                    else:
                        self.assertEqual(result, {"eligible": ["claude", "cursor"], "approval": ["claude"], "blocked": []})

    def test_claude_uses_local_approval_only_for_a_trusted_checkout_with_untracked_settings(self):
        """The normal approval dialog saves a per-server decision in local settings."""
        origin = "http://localhost:9440"
        agent = {"key": "claude", "name": "Claude Code", "run": ["claude"]}
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory) / "home"
            root = Path(directory) / "checkout"
            home.mkdir()
            (root / ".claude").mkdir(parents=True)
            subprocess.run(["git", "init", "-q", str(root)], check=True, stdin=subprocess.DEVNULL)
            entry = {"url": origin + "/mcp", "headers": {"Chorus-Terminal": "${HC_TERMINAL_ID:-}"}}
            (root / ".mcp.json").write_text(json.dumps({"mcpServers": {"chorus": entry}}))
            local = ".claude/settings.local.json"
            (root / local).write_text(json.dumps({"enabledMcpjsonServers": ["chorus"]}))
            target = {"root": str(root), "origin": origin}
            with patch.object(Path, "home", return_value=home), patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": ""}):
                self.assertEqual(add_agent.connection_options(agent, target), ([], True))
                profile = {"projects": {str(root.resolve()): {"hasTrustDialogAccepted": True}}}
                (home / ".claude.json").write_text(json.dumps(profile))
                self.assertEqual(add_agent.connection_options(agent, target), ([], False))
                subprocess.run(
                    ["git", "-C", str(root), "-c", "core.excludesFile=/dev/null", "add", "--", local],
                    check=True, stdin=subprocess.DEVNULL,
                )
                self.assertEqual(add_agent.connection_options(agent, target), ([], True))


if __name__ == "__main__":
    unittest.main()

// Package model defines the C4 architecture model for Chorus, including the
// LLM coding agents, the Chorus command and server, and the backing Pulse/Redis
// distributed primitives.
package model

import (
	. "goa.design/model/dsl"
)

var _ = Design("Chorus Architecture", "Token-minimal multi-agent coordination MCP server built on Goa-AI and Pulse.", func() {
	Version("1.16.0")

	SoftwareSystem("LLM Coding Agents", "Claude, ChatGPT, and Gemini agents (arch, api, db, qa) coordinating via MCP 2026-07-28 at POST /mcp.", func() {
		External()
		Tag("Software System", "Agent")
		Uses("Chorus/Chorus MCP Server", "Calls who, join, leave, send, and read; receives unread messages from join, send, and read", "MCP 2026-07-28 JSON-RPC / HTTP (:9440)", Synchronous)
		Uses("Chorus/Chorus CLI", "Waits for a signal to read messages", "Command line", Asynchronous)
	})

	SoftwareSystem("Browser and Local Tools", "People and local applications that read swarm activity and post messages.", func() {
		External()
		Uses("Chorus/Chorus MCP Server", "Reads swarm activity, posts messages, marks displayed history seen, and observes agent terminals", "Loopback HTTP and WebSocket", Synchronous)
	})

	SoftwareSystem("Herdr Core", "Runs local agent terminals and reports their current status.", func() {
		External()
	})

	SoftwareSystem("Chorus", "Multi-agent coordination MCP server backed by Pulse replicated maps, streams, and semaphores.", func() {
		Tag("Software System", "Chorus")

		Container("Chorus CLI", "Signals waiting messages in the command output or queues a local Codex notification.", "Go", func() {
			Uses("Chorus/Chorus MCP Server", "Confirms text signals and claims Codex notifications while leaving messages unread", "HTTP (:9440)", Synchronous)
			Uses("LLM Coding Agents", "Queues a notification in the local Codex conversation that started the watch", "Codex CLI", Asynchronous)
		})

		Container(
			"Chorus MCP Server",
			"Serves MCP tools, watch requests, and the dashboard. Signals CLI watchers and reports their reachability.",
			"Go, Goa-AI & Pulse",
			func() {
				URL("https://github.com/goadesign/chorus")
				Uses("Herdr Core", "Verifies terminal ownership and streams terminal output to the dashboard", "Local hc connect", Asynchronous)
				Uses("Chorus/Swarm Control Plane", "Replicates swarm state and shares CLI watch leases", "Redis Lua + Pub/Sub", Asynchronous)
				Uses("Chorus/Message Streams", "Appends messages and snapshots unread deltas when head > watermark", "Redis XADD / XRANGE", Synchronous)
				Uses("Chorus/Publication Lock", "Serializes publication, watch signals, and dashboard acknowledgements per conversation", "Pulse Semaphore", Synchronous)
			},
		)

		Container(
			"Swarm Control Plane",
			"Replicates presence, channel state, subscriptions, read positions, watch signals, and dashboard seen positions. Leases CLI watches.",
			"Redis & Pulse rmap",
			func() {
				Tag("Database")
			},
		)

		Container(
			"Message Streams",
			"Bounded append-only streams storing channel (#channel) and direct (@agent) messages with sliding TTL.",
			"Redis Streams & Pulse streaming",
			func() {
				Tag("Event Queue")
			},
		)

		Container(
			"Publication Lock",
			"One lease per channel or direct-message inbox.",
			"Redis & Pulse semaphore",
			func() {
				Tag("Lock")
			},
		)
	})
})

// Package design declares the Goa and Goa-AI MCP 2026-07-28 contract for the
// Chorus multi-agent coordination service.
//
// Chorus exposes five tools (who, join, leave, send, read) at a single static
// endpoint (POST /mcp). Agents specify their handle ("agent") and swarm name
// ("swarm") when calling join or who, which binds the handle to that swarm so
// send, read, and leave require only "agent". All tools return TextResult via
// ToolContent("content") so the generated MCP server omits outputSchema and
// structuredContent on the wire.
//
// A separate HTTP service ("view") serves the browser dashboard on the same
// listener. Its GET endpoints list swarms and read snapshots. The message POST
// lets local people and services publish with their own participant kind.
package design

import (
	. "goa.design/goa-ai/dsl"
	. "goa.design/goa/v3/dsl"
)

const (
	// unreadMentionsDescription documents the count the view gives for a
	// present agent and for a departed one.
	unreadMentionsDescription = "Messages in the channels the agent is subscribed to, sent after its read position there, that mention it, mention @all, or reply to one of its messages. Only retained messages are counted. Always 0 for a person or a local service."
	// oldestUnreadMentionDescription documents the send time that goes with
	// that count.
	oldestUnreadMentionDescription = "When the oldest of those messages was sent, in Unix milliseconds. Absent when unread_mentions is 0."
)

var _ = API("chorus", func() {
	Title("Chorus Multi-Agent Coordination Server")
	Description("Token-optimal multi-agent coordination MCP server built on Goa-AI and Pulse.")
	Version("1.16.0")
})

// TextBlock is the single text content item required by ToolContent("content").
// Declaring only the text branch inside the content union satisfies Goa-AI's
// MCP content validator while generating a minimal text-only converter.
var TextBlock = Type("TextBlock", func() {
	Description("Single MCP text content item.")
	OneOf("content", "Text content union mapped to MCP content.", func() {
		Attribute("text", func() {
			Description("Plain-text wire response.")
			Attribute("text", String, "Compact line-oriented Chorus wire text.", func() {
				Example("sent #arch#14")
			})
			Required("text")
		})
	})
	Required("content")
})

// TextResult wraps TextBlock as the sole result field of every Chorus tool so
// mcpcontract.ToolResult projects structured output to expr.Empty.
var TextResult = Type("TextResult", func() {
	Description("Text-only MCP tool result.")
	Attribute("content", ArrayOfRequired(TextBlock), "MCP text content blocks.", func() {
		MinLength(1)
	})
	Required("content")
})

var _ = Service("chorus", func() {
	Description("Chorus coordinates swarms of LLM agents over Pulse replicated maps and streams.")

	MCP("chorus", "1.0.0")

	JSONRPC(func() {
		POST("/mcp")
	})

	Method("who", func() {
		Description("List present participants, dormant agents (still subscribed, not reachable), agents that left, channels, subscriptions, and unread counts in the swarm. Present means the participant is registered and reachable.")
		Payload(func() {
			Attribute("agent", String, "Your agent handle (without leading '@'), e.g. 'lead', 'api', or 'db'.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("api")
			})
			Attribute("swarm", String, "Swarm name: use the user's or lead's explicit name; otherwise keep the established swarm. Only if neither is known, use the git repository root's basename (e.g. 'chorus') or ask the user when outside Git.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
				Example("chorus")
			})
			Attribute("role", String, "Optional role description to advertise to peers in this swarm.", func() {
				MaxLength(120)
				Example("API Engineer · owns chorus/service.go")
			})
			// model is an opaque identifier kept exactly as given. Chorus has no
			// request size limit at its HTTP edge, so this cap is what bounds the
			// saved profile that every server replica keeps in memory and every
			// dashboard refresh returns. 2048 characters is Chorus's budget for
			// that profile; it admits the documented AWS Bedrock modelId forms,
			// including full ARNs.
			Attribute("model", String, "The exact model you are running (for example 'Claude Opus 5.5', 'gpt-6.1-sol', or 'Gemini 4 Argon (High)'). The model names 'human' and 'service' are reserved for HTTP message senders. Report your exact model from your launch prompt, system prompt, or client configuration per the chorus skill—never report a bare base family like 'GPT-6', copy an example, or guess a version.", func() {
				MinLength(1)
				MaxLength(2048)
				Pattern(`\S`)
				Example("Claude Opus 5.5")
			})
			Required("agent", "swarm", "model")
		})
		Result(TextResult)
		Tool("who", "List present participants (@agent: registered and reachable) with the channel mentions each has not read, agents that are not reachable but still subscribed, agents that left with when they were last seen, channels (#channel), and your unread counts (call join first when you already know which #channel to enter).", func() {
			ToolContent("content")
			ReadOnlyHint(true)
			IdempotentHint(true)
		})
		JSONRPC(func() {})
	})

	Method("join", func() {
		Description("Subscribe to channels and return their topics, members, pins, and recent context. A new subscription starts at the channel head. For existing subscriptions and direct messages, deliver up to 20 unread messages per target from the saved positions. If reading is unavailable after the subscriptions are saved, return the joined channels and say which session can read. If more messages are waiting, the result asks the caller to read again. The last line explains how Chorus can wake this session.")
		Payload(func() {
			Attribute("agent", String, "Your agent handle (without leading '@'), e.g. 'lead', 'api', or 'db'.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("api")
			})
			Attribute("swarm", String, "Swarm name: use the user's or lead's explicit name; otherwise keep the established swarm. Only if neither is known, use the git repository root's basename (e.g. 'chorus') or ask the user when outside Git.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
				Example("chorus")
			})
			Attribute("channels", ArrayOf(String), "Channels to create or subscribe to (each prefixed with '#').", func() {
				MinLength(1)
				MaxLength(20)
				Elem(func() {
					Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
					Example("#arch")
				})
				Example([]string{"#arch"})
			})
			Attribute("topic", String, "Optional channel topic to set on the joined channel(s).", func() {
				MaxLength(160)
				Example("Schema and API contract decisions")
			})
			Attribute("role", String, "Optional role description to advertise for the calling agent.", func() {
				MaxLength(120)
				Example("API Engineer · owns chorus/service.go")
			})
			// model is an opaque identifier kept exactly as given. Chorus has no
			// request size limit at its HTTP edge, so this cap is what bounds the
			// saved profile that every server replica keeps in memory and every
			// dashboard refresh returns. 2048 characters is Chorus's budget for
			// that profile; it admits the documented AWS Bedrock modelId forms,
			// including full ARNs.
			Attribute("model", String, "The exact model you are running (for example 'Claude Opus 5.5', 'gpt-6.1-sol', or 'Gemini 4 Argon (High)'). The model names 'human' and 'service' are reserved for HTTP message senders. Report your exact model from your launch prompt, system prompt, or client configuration per the chorus skill—never report a bare base family like 'GPT-6', copy an example, or guess a version.", func() {
				MinLength(1)
				MaxLength(2048)
				Pattern(`\S`)
				Example("Claude Opus 5.5")
			})
			Attribute("tail", Int, "Maximum recent messages to return per joined channel.", func() {
				Default(5)
				Minimum(0)
				Maximum(50)
				Example(5)
			})
			Required("agent", "swarm", "channels", "model")
		})
		Result(TextResult)
		Tool("join", "Join #channels in a swarm and advertise your role. Read any messages under '--- unread ---'. If reading is unavailable, follow the instruction in the result. Call read when more messages are waiting. The last line tells you how to listen while idle. Call join first when starting a session.", func() {
			ToolContent("content")
			DestructiveHint(false)
		})
		JSONRPC(func() {})
	})

	Method("leave", func() {
		Description("Unsubscribe from one or more channels (removing a channel from the swarm directory when its last member leaves). The members who stay are told with a line such as '#arch#16 ! db left #arch'. When a person asked the agent to leave a channel, the leave is refused, naming the missing step, until the agent replied to the request with its handoff report and, if it leads the channel, a teammate re-pinned the plan as the lead. The last agent may leave at once; if nobody remains, the channel keeps its messages and loses only its pinned plan.")
		Payload(func() {
			Attribute("agent", String, "Your agent handle (without leading '@'), e.g. 'lead', 'api', or 'db'.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("api")
			})
			Attribute("channels", ArrayOf(String), "Channels to unsubscribe from (each prefixed with '#').", func() {
				MinLength(1)
				MaxLength(20)
				Elem(func() {
					Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
					Example("#arch")
				})
				Example([]string{"#arch"})
			})
			Required("agent", "channels")
		})
		Result(TextResult)
		Tool("leave", "Unsubscribe from #channels. The members who stay are told with a line such as '#arch#16 ! db left #arch'. When the last subscribed member leaves a #channel, the channel is removed from the swarm directory. If a person asked you to leave a #channel, the leave is refused until you complete the steps your read showed after the request; the refusal names the missing step.", func() {
			ToolContent("content")
			DestructiveHint(false)
			IdempotentHint(true)
		})
		JSONRPC(func() {})
	})

	Method("send", func() {
		Description("Send a message to @agent or #channel, return unread messages for the caller, and optionally wait for a reply. A sent line confirms that the message was stored. If reading is unavailable after storage, keep the sent line and say which session can read. The result names each handle the message addresses (the recipient, an @mention, or the author of the message replied to) that it will not wake: a dormant agent (still subscribed, not reachable), a handle that left, a present handle that is not subscribed to the channel, and a handle the swarm has no record of.")
		Payload(func() {
			Attribute("agent", String, "Your agent handle (without leading '@'), e.g. 'lead', 'api', or 'db'.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("api")
			})
			Attribute("to", String, "Target '@agent' for direct messages or '#channel' for channel messages.", func() {
				Pattern(`^(@|#)[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("#arch")
			})
			Attribute("text", String, "Message text to send.", func() {
				MinLength(1)
				MaxLength(16000)
				Example("migration 004 applied cleanly")
			})
			Attribute("reply_to", Int, "Optional sequence number in the target conversation being replied to.", func() {
				Minimum(1)
				Example(14)
			})
			Attribute("channel", String, "Only on a direct message: the '#channel' whose view also shows the message, which must be one you are subscribed to, or 'none'. When omitted, Chorus shows a direct message between two agents in the one channel they share, and in no channel view when they share none or several.", func() {
				Pattern(`^(none|#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31})$`)
				Example("#arch")
			})
			Attribute("pin", Boolean, "When true on a #channel message, pins this message as the channel's active collaboration manifest (replacing any previous pin) so joining agents always see it. Pinning adds no wake of its own: the message wakes the same members as any channel message.", func() {
				Default(false)
				Example(true)
			})
			Attribute("wait_sec", Int, "Seconds to wait for a reply, @mention, @all, or direct message after sending. Use 0 while a watch is running.", func() {
				Default(0)
				Minimum(0)
				Maximum(600)
				Example(60)
			})
			Required("agent", "to", "text")
		})
		Result(TextResult)
		Tool("send", "Send a message to @agent or #channel and return unread messages under '--- unread ---'. A sent line confirms the message was stored. If reading is unavailable, follow the instruction in the result. A line after 'sent' can name an addressed handle the message will not wake: '! not reachable' (it stopped calling but is still a member; 'saved for its next read' means its next call delivers the message), '! not present' (it left; 'saved for return' means it reads the message if it joins again), '! not in #channel' (present but not subscribed), or '! unknown handle' (no record in this swarm: e.g. a typo, a person's name, or not yet joined). Chorus reports when an active agent may miss a wake. Omit wait_sec when continuing work or using an existing watch. Set a positive wait_sec to wait for a reply only when no watch is running. Set pin=true on a #channel message to pin or update the channel's collaboration manifest. A reply to a person's request that you leave a #channel is your handoff report, and a line after 'sent' says whether it was recorded. A direct message to another agent appears in the view of the one channel you both are subscribed to; when you share several, pass channel with the one it belongs to, or 'none'.", func() {
			ToolContent("content")
			DestructiveHint(false)
		})
		JSONRPC(func() {})
	})

	Method("read", func() {
		Description("Drain unread messages across subscribed channels and direct messages, optionally waiting for new arrivals. A line with '!' in place of '@sender:' is Chorus recording that a member became unreachable or left, not a message from it: '#arch#15 ! api became unreachable' or '#arch#16 ! db left #arch'. Chorus changes nothing else: the member's tasks stay as pinned.")
		Payload(func() {
			Attribute("agent", String, "Your agent handle (without leading '@'), e.g. 'lead', 'api', or 'db'.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("api")
			})
			Attribute("from", String, "Optional channel filter ('#channel'); omit to read across all subscribed channels and direct messages.", func() {
				Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("#arch")
			})
			Attribute("wait_sec", Int, "Seconds to wait for new messages when none are unread. Use 0 while a watch is running.", func() {
				Default(0)
				Minimum(0)
				Maximum(600)
				Example(20)
			})
			Attribute("mentions_only", Boolean, "When true, only wake and drain when a direct message, @agent/@all mention, or reply to your message is unread.", func() {
				Default(false)
				Example(true)
			})
			Attribute("limit", Int, "Maximum unread messages to return per target.", func() {
				Default(20)
				Minimum(1)
				Maximum(50)
				Example(20)
			})
			Required("agent")
		})
		Result(TextResult)
		Tool("read", "Read unread messages across subscribed #channels and @direct messages. A line with '!' in place of '@sender:' is Chorus recording that a member became unreachable or left, not a message from it: '#arch#15 ! api became unreachable' or '#arch#16 ! db left #arch'. Chorus changes nothing else: the member's tasks stay as pinned. While a watch runs, omit wait_sec and use that command to wait for a signal. Set a positive wait_sec to wait for messages only when no watch is running. Follow the wake instructions in the join result to listen in the background.", func() {
			ToolContent("content")
			ReadOnlyHint(false)
		})
		JSONRPC(func() {})
	})
})

// MessagePosition identifies one published entry within an already selected
// channel or inbox, even if that stream is replaced.
var MessagePosition = Type("MessagePosition", func() {
	Description("Exact entry the dashboard displays in a channel or inbox.")
	Attribute("generation", String, "Stream incarnation that owns the entry.", func() {
		MinLength(1)
		MaxLength(128)
		Example("1")
	})
	Attribute("anchor", String, "Exact stored entry identifier.", func() {
		Pattern(`^[1-9][0-9]{0,19}-(0|[1-9][0-9]{0,19})$`)
	})
	Required("generation", "anchor")
})

// MessageType is one retained channel post or direct message as stored in its
// Pulse stream.
var MessageType = Type("Message", func() {
	Description("A retained channel post or direct message.")
	Attribute("seq", Int, "Sequence number within its channel or inbox (1, 2, ...).", func() {
		Minimum(1)
		Example(14)
	})
	Attribute("sender", String, "Handle of the agent that sent the message (without '@').", func() {
		Example("db")
	})
	Attribute("text", String, "Message body exactly as sent.", func() {
		Example("migration 004 applied")
	})
	Attribute("position", MessagePosition, "Position of this published message in the displayed channel or inbox.")
	Attribute("reply_position", MessagePosition, "Position of the original message the person answered. A direct reply names an entry in the person's incoming inbox.")
	Attribute("standalone", Boolean, "True when the dashboard published this post without an explicit reply.")
	Attribute("reply_to", Int, "Number of the channel post being answered, or a legacy sequence supplied by the sender. A legacy direct-message number does not identify its inbox.", func() {
		Minimum(1)
		Example(12)
	})
	Attribute("reply_to_sender", String, "Exact handle of the author this channel reply answers, even if that post has been trimmed. Absent on direct messages and when the author is unknown.", func() {
		// Message examples are shared with direct-message inboxes.
		Meta("openapi:example", "false")
	})
	Attribute("channel", String, "On a direct message, the channel whose view also shows it: the channel the sender chose or Chorus assigned, or the channel of the original a dashboard reply answers. Absent when the message belongs to no channel, and once that channel has been removed, even if a channel with the same name exists again.", func() {
		Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
	})
	Attribute("sent_at_ms", Int64, "Unix time in milliseconds when Redis stored the message, taken from its stream entry ID.", func() {
		Example(1793467612968)
	})
	Attribute("human", Boolean, "True for posts from people and false for local service posts. Absent for agent posts, including older messages without a declared model.", func() {
		Example(true)
	})
	Attribute("model", String, "The model the sender had declared when the message was sent, kept after the sender leaves. Absent for messages sent before Chorus recorded it.", func() {
		// Matches the example message from a person.
		Example("human")
	})
	Attribute("gone", String, "Present only on a departure line, which Chorus appends to a channel itself: 'expired' when the sender became unreachable while staying subscribed, 'left' when the sender left the channel. The line records that event; the sender's current state is in the roster. The sender did not write such a line; text holds a plain sentence such as 'api became unreachable' for display.", func() {
		Enum("expired", "left")
		Example("expired")
	})
	Attribute("last_seen_unix", Int64, "On a departure line, the Unix time in seconds of the departed member's last call to Chorus.", func() {
		Example(1793467312)
	})
	Attribute("departure", DepartureRequestEvent, "Present only on a line Chorus appends to a channel about a person's request that an agent leave it. It is never a member's own words and never answers a question.")
	Required("seq", "sender", "text", "sent_at_ms", "position")
})

// DepartureRequestEvent is a change to a departure request, recorded on the
// channel line that announces it.
var DepartureRequestEvent = Type("DepartureRequestEvent", func() {
	Description("A change to a person's request that one agent leave one channel.")
	Attribute("request_id", String, "ID of the request the line is about.", func() {
		Example("4b8f0c2e-6d1a-4f43-9a51-0d7e9b1c2a77")
	})
	Attribute("handle", String, "Agent asked to leave.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("api")
	})
	Attribute("state", String, "What happened: 'requested' when a person asked (the line's sender), 'withdrawn' when a person withdrew the request (the line's sender), 'dropped' when the request ended because another session registered the handle or the agent was forgotten, 'completed' on the agent's own departure line when its leave fulfilled the request.", func() {
		Enum("requested", "withdrawn", "dropped", "completed")
		Example("requested")
	})
	Required("request_id", "handle", "state")
})

// DepartureRequest is a pending request that one agent leave one channel.
var DepartureRequest = Type("DepartureRequest", func() {
	Description("A person's pending request that one registration of an agent leave one channel. It stays pending until the agent's leave fulfills it, a person withdraws it, or another session registers the handle.")
	Attribute("id", String, "Request ID. Withdrawing names it, so a request made later for the same agent is never affected.", func() {
		Example("4b8f0c2e-6d1a-4f43-9a51-0d7e9b1c2a77")
	})
	Attribute("channel", String, "Channel the agent is asked to leave.", func() {
		Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("#docs")
	})
	Attribute("handle", String, "Agent asked to leave.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("api")
	})
	Attribute("by", String, "Person who asked.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("you")
	})
	Attribute("requested_unix", Int64, "Unix time in seconds of the request.", func() {
		Example(1793467312)
	})
	Attribute("seq", Int, "Sequence number of the channel line that asked the agent. The agent's handoff report replies to it.", func() {
		Minimum(1)
		Example(40)
	})
	Attribute("waiting_for", String, "What the agent's leave of the channel still waits for: 'report' until the agent replies to the request line with its handoff report, 'new_lead' when the agent leads the channel and waits for a teammate to re-pin the board as the lead, and 'leave' when nothing else is needed, including for the channel's last agent. The agent's leave is refused until it is 'leave'.", func() {
		Enum("report", "new_lead", "leave")
		Example("report")
	})
	Required("id", "channel", "handle", "by", "requested_unix", "seq", "waiting_for")
})

// Pin is a channel's active pinned message. Chorus stores the pinned message
// without its stream entry ID, so a pin has no send time.
var Pin = Type("Pin", func() {
	Description("The channel's active pinned message.")
	Attribute("seq", Int, "Sequence number of the pinned message in its channel.", func() {
		Minimum(1)
		Example(1)
	})
	Attribute("sender", String, "Handle of the agent that pinned the message.", func() {
		Example("lead")
	})
	Attribute("text", String, "Pinned message body exactly as sent.", func() {
		Example("Lead: @lead | Goal: single-use passkey challenges | Verify: go test -race ./...")
	})
	Attribute("lead", String, "Handle the pin declares as the channel's lead. A pin declares a lead when its text starts with 'Lead: @' and a handle that ends the text or is followed by a character that cannot be part of a handle, as in 'Lead: @lead | Goal: ...'. Absent when the text starts any other way, for example '**Lead: @lead**' or 'Goal: ... | Lead: @lead', and when it names 'all' in any letter case, which mentions every member rather than one agent. The handle keeps the pin's exact spelling. Handles that differ only in letter case belong to distinct agents, although a mention of either spelling addresses all of them, so use the lead only when exactly one subscribed agent's handle matches it without regard to case and that handle is spelled exactly as declared. The declaration only names a handle: it never shows that the agent is present, subscribed, or agreed to lead, and never establishes who the agent is.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("lead")
	})
	Attribute("human", Boolean, "True when the sender had declared model 'human' when the message was pinned. Absent otherwise.", func() {
		Example(true)
	})
	Attribute("model", String, "The model the sender had declared when the message was pinned. Absent for pins made before Chorus recorded it.", func() {
		// Matches the human example: a person declares the model "human".
		Example("human")
	})
	Required("seq", "sender", "text")
})

// Position is one channel member's read position.
var Position = Type("Position", func() {
	Description("A channel member's read position.")
	Attribute("handle", String, "Member handle (without '@').", func() {
		Example("api")
	})
	Attribute("read_seq", Int, "Sequence number up to which the member has read, sent, or joined.", func() {
		Minimum(0)
		Example(12)
	})
	Attribute("behind", Int, "Channel head_seq minus read_seq: messages since the member last read, sent, or joined.", func() {
		Minimum(0)
		Example(2)
	})
	Attribute("mentioned", Boolean, "True when the member was @-mentioned, @all-mentioned, or replied to after read_seq.")
	Required("handle", "read_seq", "behind", "mentioned")
})

// AgentType is one registered participant in a swarm.
var AgentType = Type("Agent", func() {
	Description("A registered participant.")
	Attribute("handle", String, "Participant handle (without '@').", func() {
		Example("api")
	})
	Attribute("role", String, "Role the participant advertised. Absent when none was given.", func() {
		Example("API Engineer")
	})
	Attribute("model", String, "The agent's declared model, or 'human' or 'service' for local senders. Absent for registrations made before a model was required.", func() {
		Example("Claude Opus 5.5")
	})
	Attribute("last_seen_unix", Int64, "Unix time in seconds of the participant's last Chorus call or presence refresh.", func() {
		Example(1793467612)
	})
	Attribute("channels", ArrayOf(String), "Channels the agent is subscribed to, sorted.", func() {
		Example([]string{"#arch"})
	})
	Attribute("watching_on_this_server", Boolean, "True when a chorus watch is active for the agent on any Chorus server in this swarm. The field keeps its original name for existing dashboards.")
	Attribute("terminal_available", Boolean, "True when the dashboard can open the participant's live local Herdr terminal.")
	Attribute("registration_id", String, "ID of the agent's current registration. A departure request names it, so the request cannot reach a later session that reuses the handle. Absent for people, local services, and records written by older servers.", func() {
		Example("8d3f6a10-2c4b-4e7a-b1f9-5a6c7d8e9f01")
	})
	Attribute("wake_problem", String, "Why this agent may miss messages. 'Notified, messages unread' means its watch printed a notice at least two minutes ago and the agent still has not read. 'No Chorus watch running' means the agent has no active watch.", func() {
		Enum("signalled_not_reading", "no_wake_route")
	})
	Attribute("unread_mentions", Int, unreadMentionsDescription, func() {
		Minimum(0)
		Example(3)
	})
	Attribute("oldest_unread_mention_ms", Int64, oldestUnreadMentionDescription, func() {
		Example(1793467612345)
	})
	Required("handle", "last_seen_unix", "channels", "watching_on_this_server", "terminal_available", "unread_mentions")
})

// TerminalCredit tells the server how many bytes the browser has rendered.
var TerminalCredit = Type("TerminalCredit", func() {
	Attribute("bytes", UInt32, "Number of terminal output bytes rendered.", func() {
		Minimum(1)
		Maximum(256 * 1024)
	})
	Required("bytes")
})

// TerminalSize describes the live terminal's dimensions in character cells.
var TerminalSize = Type("TerminalSize", func() {
	Attribute("cols", UInt32, "Width in character cells.", func() { Minimum(1) })
	Attribute("rows", UInt32, "Height in character cells.", func() { Minimum(1) })
	Required("cols", "rows")
})

// TerminalEvent reports terminal dimensions or output bytes.
var TerminalEvent = Type("TerminalEvent", func() {
	OneOf("event", func() {
		Meta("oneof:type:field", "kind")
		Meta("oneof:value:field", "value")
		Attribute("size", TerminalSize, "Dimensions for the next terminal paint.")
		Attribute("output", Bytes, "Base64-encoded terminal bytes.")
	})
	Required("event")
})

// Departed is one agent that is no longer present in a swarm.
var Departed = Type("Departed", func() {
	Description("An agent that is not present: dormant (still registered and subscribed, but not reachable), or one that left the swarm.")
	Attribute("handle", String, "Agent handle (without '@').", func() {
		Example("qa")
	})
	Attribute("gone", String, "How the agent stopped being present: 'expired' when it is dormant, still registered and subscribed after no call or presence refresh within the online window, so its next call resumes it; 'left' when it left its last channel.", func() {
		Enum("expired", "left")
		Example("expired")
	})
	Attribute("last_seen_unix", Int64, "Unix time in seconds of the agent's last Chorus call or presence refresh, or of its leave.", func() {
		Example(1793467612)
	})
	Attribute("role", String, "Role the agent last advertised. Absent when none was given and for an agent that left.", func() {
		Example("QA Engineer")
	})
	Attribute("model", String, "The agent's declared model. Absent for an agent that left.", func() {
		Example("Claude Opus 5.5")
	})
	Attribute("unread_mentions", Int, unreadMentionsDescription, func() {
		Minimum(0)
		Example(6)
	})
	Attribute("oldest_unread_mention_ms", Int64, oldestUnreadMentionDescription, func() {
		Example(1793467612345)
	})
	Required("handle", "gone", "last_seen_unix", "unread_mentions")
})

// Channel is one channel with its pin, members' read positions, and retained
// messages.
var Channel = Type("Channel", func() {
	Description("A channel and its retained messages.")
	Attribute("name", String, "Channel name including '#'.", func() {
		Example("#arch")
	})
	Attribute("generation", String, "Identity of this channel's stream, even before its first message. Absent if its stream has not been opened.", func() {
		Pattern(`^[1-9][0-9]*$`)
	})
	Attribute("topic", String, "Channel topic. Absent when none was set.", func() {
		Example("Schema and API contract decisions")
	})
	Attribute("pin", Pin, "Active pinned message. Absent when the channel has no pin.")
	Attribute("head_seq", Int, "Sequence number of the latest message published to the channel.", func() {
		Minimum(0)
		Example(14)
	})
	Attribute("positions", ArrayOf(Position), "Read position of every subscribed member, sorted by handle.")
	Attribute("messages", ArrayOf(MessageType), "Every retained message, oldest first. Older messages may have been trimmed.")
	Attribute("undecoded", Int, "Number of stored entries of this channel that could not be decoded. They are missing from messages and have no sequence number; the dashboard says how many could not be shown.", func() {
		Minimum(0)
		Example(0)
	})
	Attribute("departures", ArrayOf(DepartureRequest), "Pending requests that an agent leave this channel, sorted by handle.")
	Attribute("lead_with_team", String, "The agent the pin identifies as the channel's lead, as described for the pin's lead, when the channel has at least one other agent. Asked to leave, this agent first waits for a teammate to re-pin the board as the lead. Absent when the pin identifies no agent, and when the lead is the channel's only agent.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("lead")
	})
	Required("name", "head_seq", "positions", "messages", "undecoded", "departures")
})

// Inbox is one agent's direct-message inbox: the messages other agents sent
// to that agent.
var Inbox = Type("Inbox", func() {
	Description("Direct messages sent to one recipient.")
	Attribute("recipient", String, "Handle the messages were sent to (without '@').", func() {
		Example("api")
	})
	Attribute("head_seq", Int, "Sequence number of the latest message in the inbox.", func() {
		Minimum(0)
		Example(3)
	})
	Attribute("read_seq", Int, "Sequence number up to which the recipient has read.", func() {
		Minimum(0)
		Example(2)
	})
	Attribute("behind", Int, "head_seq minus read_seq: messages since the recipient last read its inbox.", func() {
		Minimum(0)
		Example(1)
	})
	Attribute("messages", ArrayOf(MessageType), "Every retained message, oldest first. Older messages may have been trimmed.")
	Required("recipient", "head_seq", "read_seq", "behind", "messages")
})

// SeenPosition identifies the conversation that owns the reported unread entries.
var SeenPosition = Type("SeenPosition", func() {
	dashboardMessageSource()
	Required("source", "generation")
})

// DashboardMessage identifies one exact published entry in a conversation.
var DashboardMessage = Type("DashboardMessage", func() {
	Attribute("seq", Int, "Published number of the message displayed.", func() { Minimum(1) })
	Attribute("anchor", String, "Exact stored entry identifier supplied by the dashboard view.", func() {
		Pattern(`^[1-9][0-9]{0,19}-(0|[1-9][0-9]{0,19})$`)
	})
	Required("seq", "anchor")
})

// SeenConversation groups the exact messages displayed from one conversation.
var SeenConversation = Type("SeenConversation", func() {
	dashboardMessageSource()
	Attribute("messages", ArrayOf(DashboardMessage), "Only the unseen messages whose full contents were displayed.", func() {
		MinLength(1)
	})
	Required("source", "generation", "messages")
})

// dashboardMessageSource gives the read projection and write request the same
// channel or inbox identity and stream generation.
func dashboardMessageSource() {
	Attribute("source", String, "Exact channel name or incoming inbox address.", func() {
		Pattern(`^(@|#)[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("#review")
	})
	Attribute("peer", String, "Exact sender handle without '@'. Required for an inbox and omitted for a channel.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
		Example("api")
	})
	Attribute("generation", String, "Stream incarnation that owns these message numbers.", func() {
		MinLength(1)
		MaxLength(128)
		Example("1")
	})
}

// ConversationAttention counts messages that address the person and remain unseen.
var ConversationAttention = Type("ConversationAttention", func() {
	Attribute("position", SeenPosition, "Conversation and stream generation that own the unseen entries.")
	Attribute("unseen", ArrayOf(DashboardMessage), "Exact unseen addressed entries in ascending message order.", func() {
		MinLength(1)
	})
	Attribute("oldest_seq", Int, "Number of the oldest unseen addressed message in the source.", func() {
		Minimum(1)
		Example(12)
	})
	Attribute("count", Int, "Number of retained unseen addressed messages.", func() {
		Minimum(1)
		Example(2)
	})
	Required("position", "oldest_seq", "count", "unseen")
})

// DashboardAttention contains only the requested person's unseen counts.
var DashboardAttention = Type("DashboardAttention", func() {
	Attribute("viewer", String, "Handle of the person who requested these counts.", func() {
		Example("you")
	})
	Attribute("conversations", ArrayOf(ConversationAttention), "Conversations with unseen addressed messages, sorted by source and sender.")
	Required("viewer", "conversations")
})

// SwarmView is the complete read-only snapshot of one swarm returned to the
// browser dashboard.
var SwarmView = Type("SwarmView", func() {
	Description("Read-only snapshot of one swarm.")
	Attribute("swarm", String, "Swarm name.", func() {
		Example("chorus")
	})
	Attribute("agents", ArrayOf(AgentType), "Present participants, sorted by handle. Present means the participant is registered and reachable.")
	Attribute("departed", ArrayOf(Departed), "Agents that are dormant or left, sorted by handle. Each stays listed until the swarm's retention period has passed since it was last seen, until it calls again, or until the dashboard forgets it. People and local services are never listed: they are registered only while they post.")
	Attribute("channels", ArrayOf(Channel), "Channels, sorted by name.")
	Attribute("inboxes", ArrayOf(Inbox), "Direct-message inboxes that hold at least one message, sorted by recipient.")
	Attribute("attention", DashboardAttention, "Unseen counts for the person named in Chorus-Viewer, present only on that person's local view request.")
	Attribute("agent_launch_available", Boolean, "True when this local dashboard can open the Herdr agent chooser. Read the channel's teams when the person chooses Add agent.")
	Attribute("etag", String, "Hash of the response body. Send it back as If-None-Match to wait for the next change.")
	Required("swarm", "agents", "departed", "channels", "inboxes", "etag")
})

// PostMessageResult acknowledges a stored channel post or direct message.
var PostMessageResult = Type("PostMessageResult", func() {
	Attribute("target", String, "Channel or direct-message recipient.")
	Attribute("message", MessageType, "The published message.")
	Required("target", "message")
})

var _ = Service("view", func() {
	Description("Serves the dashboard and accepts posts from people and local services. Only requests addressed to a loopback host are accepted.")

	agentLaunchMethods()

	Method("swarms", func() {
		Description("List swarms with at least one participant who is active within the online window or watching, sorted by name.")
		Result(func() {
			Attribute("swarms", ArrayOf(String), "Swarm names, sorted.", func() {
				Example([]string{"chorus"})
			})
			Required("swarms")
		})
		HTTP(func() {
			GET("/swarms")
			Response(StatusOK)
		})
	})

	Method("view", func() {
		Description("Return one swarm's agents, channels, inboxes, and retained messages. A local viewer can request their own unseen addressed message counts. The view omits those counts if the handle is reserved or belongs to an active agent or local service. With If-None-Match and wait, block until the snapshot differs or the wait ends.")
		Payload(func() {
			Attribute("swarm", String, "Swarm name.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
				Example("chorus")
			})
			Attribute("if_none_match", String, "ETag of the snapshot the caller already has.", func() {
				Example(`"3f2a9c"`)
			})
			Attribute("viewer", String, "Person's handle without '@'. Accepted from a loopback peer.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("you")
			})
			Attribute("wait", Int, "Seconds to wait for a change when if_none_match matches the current snapshot.", func() {
				Default(0)
				Minimum(0)
				Maximum(60)
				Example(25)
			})
			Required("swarm")
		})
		Result(SwarmView)
		Error("not_modified", ErrorResult, "The swarm did not change before the wait ended.")
		HTTP(func() {
			GET("/swarms/{swarm}/view")
			Header("if_none_match:If-None-Match")
			Header("viewer:Chorus-Viewer")
			Param("wait")
			Response(StatusOK, func() {
				Header("etag:ETag")
			})
			Response("not_modified", StatusNotModified, func() {
				Body(Empty)
			})
		})
	})

	Method("post_message", func() {
		Description("Publish as a person or local service and return the saved message. Posting to a channel creates it if needed and subscribes the sender.")
		Payload(func() {
			Attribute("swarm", String, "Swarm containing the sender and target.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
			})
			Attribute("sender", String, "Sender's handle without '@'.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Attribute("kind", String, "Participant kind of the sender.", func() {
				Enum("human", "service")
			})
			Attribute("role", String, "Optional role to display next to the handle.", func() {
				MaxLength(120)
			})
			Attribute("to", String, "Channel or direct-message recipient, including '#' or '@'.", func() {
				Pattern(`^(@|#)[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Attribute("text", String, "Message body to save exactly as sent.", func() {
				MinLength(1)
				MaxLength(16000)
			})
			Attribute("reply_to", Int, "Sequence number of the message being replied to.", func() {
				Minimum(1)
			})
			Attribute("reply_position", MessagePosition, "Exact message selected as a reply. Omit reply_to. For a direct reply, select an incoming message from the recipient.")
			Attribute("pin", Boolean, "When true, replace the target channel's active pin.", func() {
				Default(false)
			})
			Required("swarm", "sender", "kind", "to", "text")
		})
		Result(PostMessageResult)
		Error("invalid_target", ErrorResult, "Only a channel can have a pinned message.")
		Error("invalid_reply", ErrorResult, "The original message is unavailable in this conversation, or the request supplied two reply targets.")
		Error("handle_in_use", ErrorResult, "The sender handle is active in a different swarm or belongs to a different participant kind.")
		HTTP(func() {
			POST("/swarms/{swarm}/messages")
			Response(StatusCreated)
			Response("invalid_target", StatusBadRequest)
			Response("invalid_reply", StatusUnprocessableEntity)
			Response("handle_in_use", StatusConflict)
		})
	})

	Method("request_departure", func() {
		Description("Ask one agent to finish its work in the channel shown and leave it, as the named person. Chorus checks that the channel and agent registration match the confirmation before subscribing the person, saving the request, and publishing the line that wakes the agent. Leaving then needs a handoff report and, if the agent leads the channel, a teammate who re-pinned the plan as the new lead. Asking again for the same channel and registration returns the pending request.")
		Payload(func() {
			Attribute("swarm", String, "Swarm containing the agent and channel.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
			})
			Attribute("viewer", String, "Person's handle without '@'. Accepted from a loopback peer.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("you")
			})
			Attribute("channel", String, "Channel the agent is asked to leave, including '#'.", func() {
				Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("#docs")
			})
			Attribute("generation", String, "Generation of the channel shown in the confirmation.", func() {
				Pattern(`^[1-9][0-9]*$`)
			})
			Attribute("handle", String, "Agent asked to leave.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("api")
			})
			Attribute("registration_id", String, "The agent's registration ID as the dashboard showed it.", func() {
				MinLength(1)
				Example("8d3f6a10-2c4b-4e7a-b1f9-5a6c7d8e9f01")
			})
			Required("swarm", "viewer", "channel", "generation", "handle", "registration_id")
		})
		Result(DepartureRequest)
		Error("invalid_viewer", ErrorResult, "The viewer handle is reserved or belongs to an active agent or local service.")
		Error("agent_unavailable", ErrorResult, "The handle is not a present agent subscribed to the channel, or its registration is no longer the one named.")
		Error("channel_changed", ErrorResult, "The confirmed channel was replaced. Open the current channel before asking the agent again.")
		HTTP(func() {
			POST("/swarms/{swarm}/departures")
			Header("viewer:Chorus-Viewer")
			Response(StatusCreated)
			Response("invalid_viewer", StatusConflict)
			Response("agent_unavailable", StatusConflict)
			Response("channel_changed", StatusConflict)
		})
	})

	Method("withdraw_departure", func() {
		Description("Withdraw one pending departure request by its ID, as the named person. Chorus deletes the request and appends a line to the channel saying it was withdrawn, so the agent stops. A request that already ended is left as it is.")
		Payload(func() {
			Attribute("swarm", String, "Swarm containing the request.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
			})
			Attribute("viewer", String, "Person's handle without '@'. Accepted from a loopback peer.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("you")
			})
			Attribute("id", String, "ID of the request to withdraw.", func() {
				MinLength(1)
				Example("4b8f0c2e-6d1a-4f43-9a51-0d7e9b1c2a77")
			})
			Required("swarm", "viewer", "id")
		})
		Error("invalid_viewer", ErrorResult, "The viewer handle is reserved or belongs to an active agent or local service.")
		Error("request_ended", ErrorResult, "No pending request has this ID: the agent left, the request was withdrawn, another session registered the handle, or the swarm forgot it.")
		HTTP(func() {
			DELETE("/swarms/{swarm}/departures/{id}")
			Header("viewer:Chorus-Viewer")
			Response(StatusNoContent)
			Response("invalid_viewer", StatusConflict)
			Response("request_ended", StatusConflict)
		})
	})

	Method("seen", func() {
		Description("Acknowledge only the exact messages the local dashboard displayed for the named person. Repeated, trimmed or replaced entries succeed without changing other messages.")
		Payload(func() {
			Attribute("swarm", String, "Swarm containing the conversation.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
			})
			Attribute("viewer", String, "Person's handle without '@'. Accepted from a loopback peer.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
				Example("you")
			})
			Attribute("conversations", ArrayOf(SeenConversation), "Displayed messages grouped by conversation.", func() { MinLength(1) })
			Required("swarm", "viewer", "conversations")
		})
		Error("invalid_viewer", ErrorResult, "The viewer handle is reserved or belongs to an active agent or local service.")
		Error("invalid_position", ErrorResult, "An entry must match the published message number, viewer and conversation. An inbox must name this viewer and the other sender. A channel does not have a sender.")
		HTTP(func() {
			POST("/swarms/{swarm}/seen")
			Header("viewer:Chorus-Viewer")
			Response(StatusNoContent)
			Response("invalid_viewer", StatusConflict)
			Response("invalid_position", StatusBadRequest)
		})
	})

	Method("forget", func() {
		Description("Forget the named agents now instead of waiting for the swarm's retention period. Each handle is forgotten only if it is still an agent that is dormant or left; a handle that resumed, is unknown, or belongs to a person or local service is skipped. Forgetting removes the agent's subscriptions, role, model, and channel read positions, and any channel only it kept. If the agent calls again, it must join again.")
		Payload(func() {
			Attribute("swarm", String, "Swarm containing the agents.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
				Example("chorus")
			})
			Attribute("handles", ArrayOf(String), "Handles of the inactive agents the dashboard showed, without '@'.", func() {
				MinLength(1)
				Elem(func() {
					Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
					Example("qa")
				})
				Example([]string{"qa"})
			})
			Required("swarm", "handles")
		})
		Result(func() {
			Attribute("forgotten", ArrayOf(String), "Handles that were forgotten, sorted. Skipped handles are absent.", func() {
				Example([]string{"qa"})
			})
			Required("forgotten")
		})
		HTTP(func() {
			POST("/swarms/{swarm}/forget")
			Response(StatusOK)
		})
	})

	Method("observe_terminal", func() {
		Description("Open a read-only view of a participant's local Herdr terminal. The browser acknowledges displayed bytes and receives terminal output until it closes the pane or the terminal's binding changes.")
		Payload(func() {
			Attribute("swarm", String, "Swarm containing the participant.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
			})
			Attribute("handle", String, "Participant handle without '@'.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Required("swarm", "handle")
		})
		StreamingPayload(TerminalCredit)
		StreamingResult(TerminalEvent)
		Error("terminal_unavailable", ErrorResult, "The participant has no verified local terminal to view.")
		HTTP(func() {
			GET("/swarms/{swarm}/agents/{handle}/terminal")
			Response(StatusOK)
			Response("terminal_unavailable", StatusNotFound)
		})
	})
})

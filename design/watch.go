// This file defines the HTTP exchange used by the chorus watch command.
package design

import . "goa.design/goa/v3/dsl"

// WatchPosition identifies the last message delivered from one conversation.
var WatchPosition = Type("WatchPosition", func() {
	Attribute("target", String, "Channel or direct-message inbox.", func() {
		Pattern(`^(@|#)[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
	})
	Attribute("after", Int, "Announced and read position from which collection began.", func() {
		Minimum(0)
	})
	Attribute("through", Int, "Last delivered sequence in the target.", func() {
		Minimum(1)
	})
	Attribute("generation", String, "Pulse stream generation used to collect the messages.", func() {
		MinLength(1)
	})
	Required("target", "after", "through", "generation")
})

// WatchConfirmation travels from the collection response to the confirmation
// request after the command writes the output.
var WatchConfirmation = Type("WatchConfirmation", func() {
	Attribute("swarm", String, "Swarm that owns the delivery.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	})
	Attribute("positions", ArrayOfRequired(WatchPosition), "Positions reached in this delivery.", func() {
		MinLength(1)
	})
	Attribute("watch_token", String, "Identifies the completed wait that printed this signal. A nonblocking probe has no wait to rearm.", func() {
		Format(FormatUUID)
	})
	Required("swarm", "positions")
})

var _ = Service("watch", func() {
	Description("Signal unread Chorus messages on the command line without marking them read. A text watch collects a notice and confirms printing. A local Codex watch first claims one attempt to queue a notice. The agent reads the messages with its next read call.")

	Method("collect", func() {
		Description("Wait for matching messages and return the summary lines to print and the announced positions to confirm. Collection leaves every message unread.")
		Payload(func() {
			Attribute("agent", String, "Registered agent to watch for.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Attribute("from", String, "Limit the watch to this subscribed channel.", func() {
				Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Attribute("wait_sec", Int, "Seconds to wait for unread messages.", func() {
				Minimum(0)
				Maximum(600)
			})
			Attribute("limit", Int, "Maximum unread messages per target.", func() {
				Minimum(1)
				Maximum(50)
			})
			Attribute("mentions_only", Boolean, "Wait for a direct message, mention, or reply.")
			Attribute("fresh", Boolean, "Set on a blocking collection until this command receives its first result. It can signal unread addressed messages announced to an earlier command.", func() {
				Default(false)
			})
			Required("agent", "wait_sec", "limit", "mentions_only")
		})
		Result(func() {
			OneOf("outcome", "A delivery to print, or an empty watch.", func() {
				Attribute("delivery", func() {
					Attribute("text", String, "One summary line per target with unread messages, telling the agent to call read.", func() {
						MinLength(1)
					})
					Attribute("confirmation", WatchConfirmation, "Submit after printing the delivery.")
					Required("text", "confirmation")
				})
				Attribute("no_messages", String, "No matching messages arrived.", func() {
					Enum("none")
				})
			})
			Required("outcome")
		})
		Error("invalid_pattern", ErrorResult, "The agent handle or channel filter is malformed.")
		Error("invalid_caller", ErrorResult, "The agent is not registered, is not subscribed to the channel, or already has a blocking watch.")
		Error("watch_in_use", ErrorResult, "A blocking wait already owns the agent's watch.")
		Error("watch_lease_lost", ErrorResult, "The current wait ended. Its lease lapsed, or the server stopped before taking a lease or released this wait's lease. The command can start a new wait and check the registration again.", func() {
			Temporary()
		})
		HTTP(func() {
			POST("/watch/signal/collect")
			Response(StatusOK)
			Response("invalid_pattern", StatusBadRequest)
			Response("invalid_caller", StatusConflict)
			Response("watch_in_use", StatusConflict)
			Response("watch_lease_lost", StatusConflict)
		})
	})

	Method("confirm", func() {
		Description("Advance the agent’s announced positions for signals it printed, so a printed signal does not repeat. Messages stay unread until the agent reads them. Repeating a confirmation does not move a position backward.")
		Payload(func() {
			Attribute("agent", String, "Registered agent that printed the delivery.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Attribute("confirmation", WatchConfirmation, "Delivery returned by collect.")
			Required("agent", "confirmation")
		})
		Error("invalid_caller", ErrorResult, "The agent cannot confirm deliveries in its original swarm.")
		HTTP(func() {
			POST("/watch/signal/confirm")
			Response(StatusNoContent)
			Response("invalid_caller", StatusConflict)
		})
	})

	Method("claim_wake", func() {
		Description("A local Codex watch waits for a direct message, mention or reply to the agent bound to its thread. If a message is still unread and has not been announced, Chorus records one offer before granting one attempt to queue a fixed notice. Only a returned grant allows queueing. If the grant reply is lost, a later wait can claim new work while the offered message remains unread.")
		Payload(func() {
			Attribute("agent", String, "Registered agent to watch for.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Attribute("thread_id", String, "UUID supplied by the local Codex runtime for the executing thread. Chorus checks it against the agent's registration.", func() {
				Pattern(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
			})
			Attribute("from", String, "Limit the watch to this subscribed channel.", func() {
				Pattern(`^#[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Attribute("wait_sec", Int, "Seconds to wait for an offer to claim.", func() {
				Minimum(1)
				Maximum(600)
			})
			Required("agent", "thread_id", "wait_sec")
		})
		Result(func() {
			Attribute("granted", Boolean, "True grants one queue attempt for the local thread. False means the wait ended without an offer.")
			Required("granted")
		})
		Error("invalid_caller", ErrorResult, "The agent's registration, local thread or channel subscription does not match.")
		Error("watch_in_use", ErrorResult, "Another blocking wait owns the agent's watch.")
		Error("watch_lease_lost", ErrorResult, "The current wait ended. Its lease lapsed, or the server stopped before taking a lease or released this wait's lease. The command can wait for later work before receiving a grant. Any message already offered remains available through read.", func() {
			Temporary()
		})
		HTTP(func() {
			POST("/watch/wake/claim")
			Response(StatusOK)
			Response("invalid_caller", StatusConflict)
			Response("watch_in_use", StatusConflict)
			Response("watch_lease_lost", StatusConflict)
		})
	})
})

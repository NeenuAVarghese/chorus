package design

import . "goa.design/goa/v3/dsl"

// HerdrTeam identifies one local checkout and team in the selected channel.
var HerdrTeam = Type("HerdrTeam", func() {
	Description("A local Herdr team with a verified terminal subscribed to the selected channel.")
	Attribute("id", String, "Identifier of this verified Herdr team and checkout.")
	Attribute("space", String, "Name of the team's Herdr space.")
	Attribute("folder", String, "Local checkout the new agent will use.")
	Required("id", "space", "folder")
})

// agentLaunchMethods keeps desktop chooser actions on the local dashboard API.
func agentLaunchMethods() {
	Method("herdr_teams", func() {
		Description("List the local Herdr teams that can add an agent to the selected channel. An empty list means the person must first open a subscribed team in Herdr.")
		Payload(func() {
			launchChannel()
			launchGeneration()
		})
		Result(func() {
			Attribute("teams", ArrayOf(HerdrTeam), "Verified local teams containing a subscribed agent.")
			launchGeneration()
			Required("teams", "generation")
		})
		Error("not_found", ErrorResult, "The channel is no longer available.")
		Error("conflict", ErrorResult, "The channel changed after the person opened Add agent.")
		Error("unavailable", ErrorResult, "The local chooser is unavailable or Herdr could not report its current teams.")
		HTTP(func() {
			GET("/swarms/{swarm}/channels/{channel}/herdr-teams")
			Param("generation")
			Response(StatusOK)
			Response("not_found", StatusNotFound)
			Response("conflict", StatusConflict)
			Response("unavailable", StatusServiceUnavailable)
		})
	})
	Method("open_agent_chooser", func() {
		Description("Open the local Herdr chooser for a subscribed team's checkout. Herdr starts an agent only after the person confirms its settings.")
		Payload(func() {
			launchChannel()
			launchGeneration()
			Attribute("team", String, "Identifier of the Herdr team and checkout the person selected.", func() {
				Pattern(`^[a-f0-9]{64}$`)
			})
			Required("team", "generation")
		})
		Error("not_found", ErrorResult, "The channel is no longer available.")
		Error("conflict", ErrorResult, "The channel or selected local Herdr team changed after Add agent opened.")
		Error("unavailable", ErrorResult, "The local chooser could not open.")
		HTTP(func() {
			POST("/swarms/{swarm}/channels/{channel}/agent-chooser")
			Response(StatusNoContent)
			Response("not_found", StatusNotFound)
			Response("conflict", StatusConflict)
			Response("unavailable", StatusServiceUnavailable)
		})
	})
	Method("prepare_agent_join", func() {
		Description("Record the channel selected in Herdr before starting its new agent. Chorus verifies the new local terminal, then uses this channel for the agent's first join. The agent is listed only after it declares its model and joins.")
		Payload(func() {
			launchChannel()
			launchGeneration()
			Attribute("agent", String, "Handle assigned to the new terminal by the local launcher.", func() {
				Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
			})
			Required("agent", "generation")
		})
		Error("not_found", ErrorResult, "The channel is no longer available.")
		Error("conflict", ErrorResult, "The channel changed or this terminal cannot prepare the requested agent's first join.")
		Error("unavailable", ErrorResult, "Chorus could not verify the launcher or the terminal.")
		HTTP(func() {
			POST("/swarms/{swarm}/channels/{channel}/prepare-agent-join")
			Response(StatusNoContent)
			Response("not_found", StatusNotFound)
			Response("conflict", StatusConflict)
			Response("unavailable", StatusServiceUnavailable)
		})
	})
}

// launchGeneration identifies the exact channel lifetime selected in Add agent.
func launchGeneration() {
	Attribute("generation", String, "Pulse generation of the selected channel. Omit when first listing teams and return it unchanged when opening or confirming the chooser.", func() {
		Pattern(`^[1-9][0-9]*$`)
	})
}

// launchChannel scopes a desktop action to the exact channel the person opened.
func launchChannel() {
	Attribute("swarm", String, "Swarm containing the channel.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	})
	Attribute("channel", String, "Existing channel name without its leading number sign.", func() {
		Pattern(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)
	})
	Required("swarm", "channel")
}

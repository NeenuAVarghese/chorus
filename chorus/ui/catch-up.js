// Catch me up sends an explicit request to one agent in one channel while
// leaving the normal composer and channel reply flow in place.
(() => {
  "use strict";

  const prompt = "Catch me up in plain English, assuming no context. What’s the goal and why? " +
    "Check where we stand, what changed, what’s left or blocked, and what’s next. " +
    "Flag uncertainty and recommend an option for any decision I need to make. Reply here.";

  // Mention delivery ignores case. Exclude names that would address more than
  // one member, including a dormant member, and the reserved all-members tag.
  function addressableAgents(view, channel) {
    const counts = new Map();
    for (const { handle } of channel.positions) {
      const folded = handle.toLowerCase();
      counts.set(folded, (counts.get(folded) ?? 0) + 1);
    }
    return view.agents.filter(agent => {
      const folded = agent.handle.toLowerCase();
      return agent.model !== "human" && agent.model !== "service" &&
        agent.channels.includes(channel.name) && folded !== "all" && counts.get(folded) === 1;
    });
  }

  // mount wires the standalone disclosure to the current dashboard view and
  // to the same human publisher the composer uses. A send outlives the panel:
  // onFailed reports a failure the closed panel can no longer show.
  function mount({ context, publish, onPosted, onFailed, el }) {
    const action = document.getElementById("catch-up-action");
    const trigger = document.getElementById("btn-catch-up");
    const panel = document.getElementById("catch-up-panel");
    const options = document.getElementById("catch-up-options");
    const feedback = document.getElementById("catch-up-feedback");
    const sent = document.getElementById("catch-up-sent");
    let selection = null;
    let sending = false;

    // The All view can offer every real channel. An open channel only offers itself.
    function channelsFor({ view, swarm, scope }) {
      if (view?.swarm !== swarm) return [];
      return scope === "conversations" ? view.channels : view.channels.filter(channel => channel.name === scope);
    }

    function close(restoreFocus) {
      selection = null;
      panel.hidden = true;
      trigger.setAttribute("aria-expanded", "false");
      if (restoreFocus) trigger.focus({ preventScroll: true });
    }

    // Live updates only close a panel whose conversation changed. A person
    // about to press Ask must still see the same recipient they first saw.
    function update() {
      const current = context();
      action.hidden = channelsFor(current).length === 0;
      trigger.disabled = sending;
      if (selection && (action.hidden || selection.swarm !== current.swarm || selection.scope !== current.scope)) {
        close(false);
      }
    }

    function showChoices(message = "") {
      const current = context();
      const channels = channelsFor(current);
      const channel = channels.find(({ name }) => name === selection.channel);
      feedback.textContent = message;
      if (!channel) {
        options.replaceChildren(el("p", {}, "Choose a channel"), ...channels.map(({ name }) =>
          el("button", { type: "button", className: "nav-item", onClick: () => {
            selection.channel = name;
            showChoices();
          } }, name)));
      } else {
        const agents = addressableAgents(current.view, channel);
        const lead = agents.find(agent => agent.handle === channel.pin?.lead);
        const label = lead ? `${channel.name} lead` : `Choose who to ask in ${channel.name}`;
        const choices = lead ? [lead] : agents;
        // An agent without a watch on this server reads the request later. Say
        // so once when every choice shares that, and per choice otherwise.
        const delayedAll = choices.length > 0 && choices.every(agent => !agent.watching_on_this_server);
        options.replaceChildren(el("p", {}, choices.length ? label : `No agent is available in ${channel.name}.`),
          ...(delayedAll ? [el("p", {}, "Replies may be delayed.")] : []),
          ...choices.map(agent => el("button", { type: "button", className: "btn-tonal catch-up-ask", onClick: () =>
            ask(channel.name, agent.handle, Boolean(lead)) },
          `Ask @${agent.handle}`,
          delayedAll || agent.watching_on_this_server ? null : el("small", {}, "Reply may be delayed"))),
          ...(channels.length > 1 ? [el("button", { type: "button", className: "nav-item", onClick: () => {
            selection.channel = "";
            showChoices();
          } }, "Change channel")] : []));
      }
      (options.querySelector("button") ?? trigger).focus({ preventScroll: true });
    }

    // Recheck the exact visible choice at dispatch. A different pin or a
    // departed recipient cannot redirect a previously displayed Ask button.
    async function ask(name, handle, suggested) {
      if (sending) return;
      const shown = selection;
      const current = context();
      const channel = channelsFor(current).find(candidate => candidate.name === name);
      if (!shown || shown.swarm !== current.swarm || shown.scope !== current.scope) return;
      if (!channel || !addressableAgents(current.view, channel).some(agent => agent.handle === handle) ||
          (suggested && channel.pin?.lead !== handle)) {
        showChoices("The channel or recipient changed. Choose who to ask again.");
        return;
      }
      if (!current.live) {
        feedback.textContent = "Reconnect to Chorus before asking.";
        return;
      }
      sending = true;
      update();
      for (const button of options.querySelectorAll("button")) button.disabled = true;
      feedback.textContent = "Posting your request…";
      sent.textContent = "";
      let restoreFocus = false;
      try {
        await publish(shown.swarm, name, `@${handle} ${prompt}`);
        const stillOpen = selection === shown;
        if (stillOpen) {
          close(false);
          restoreFocus = shown.scope !== "conversations";
          sent.textContent = `Request posted in ${name}.`;
        }
        onPosted(shown.swarm, name, stillOpen && shown.scope === "conversations");
      } catch (error) {
        if (selection === shown) {
          showChoices(error.message || "Couldn’t confirm delivery. Check the channel before asking again.");
        } else {
          onFailed(shown.swarm, name, handle);
        }
      } finally {
        sending = false;
        update();
        if (restoreFocus && !action.hidden) trigger.focus({ preventScroll: true });
      }
    }

    trigger.addEventListener("click", () => {
      if (selection) {
        close(true);
        return;
      }
      const current = context();
      const channels = channelsFor(current);
      if (sending || channels.length === 0) return;
      selection = { swarm: current.swarm, scope: current.scope, channel: channels.length === 1 ? channels[0].name : "" };
      panel.hidden = false;
      trigger.setAttribute("aria-expanded", "true");
      showChoices();
    });
    action.addEventListener("keydown", event => {
      if (event.key !== "Escape" || !selection) return;
      event.preventDefault();
      event.stopPropagation();
      close(true);
    });
    document.addEventListener("click", event => {
      // A choice can replace the clicked button before the event bubbles here.
      if (selection && !event.composedPath().includes(action)) close(false);
    });
    return { update };
  }

  window.ChorusCatchUp = { mount };
})();

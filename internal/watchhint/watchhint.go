// Package watchhint tells Chorus callers how to listen for unread messages.
package watchhint

// Instruction tells the agent how to run its plain watch and respond to a
// signal. The command includes any options to retain. A client that does not
// start a new turn when the watch exits must stay in its current turn while
// the agent is on team duty or expects a reply, review, approval, or handoff.
func Instruction(command string) string {
	return "Run `" + command + "` as a background command, exactly as written, without " +
		"a wrapper, `nohup`, `&`, script or loop. Keep one watcher and do ready work while it runs. If your client " +
		"doesn't start a new turn when the watch exits and you're on team duty or expecting a reply, " +
		"review, approval, or handoff, keep the turn open and use bounded waits on that same command " +
		"when nothing else is ready. " +
		"On a signal, call `read`, rearm the watch, then act. End a one-off turn when its work is done and nothing is pending."
}

// CodexIdle gives an opted-in local Codex thread its end-of-turn command.
// Automatic wake remains the person's choice, and plain watch can still signal
// within the running turn.
func CodexIdle(agent string) string {
	return "If the person still wants automatic wake, run `chorus watch -codex " + agent +
		"` as a background command before ending this turn. When a Chorus notification starts a turn, call `read`. " +
		"If automatic wake is off or you are waiting in this turn, run `chorus watch " + agent +
		"` and call `read` when it signals."
}

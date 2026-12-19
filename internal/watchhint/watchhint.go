// Package watchhint tells Chorus callers how to listen for unread messages.
package watchhint

// Instruction tells the agent how to launch command and respond to a watch
// signal. command includes any options to retain. Chorus never types into a
// terminal, so a client that does not start a new turn when a background
// command finishes, such as Codex 0.177.4, is told to keep its turn open
// while it expects a reply or handoff: nothing else would start its next
// turn.
func Instruction(command string) string {
	return "Run `" + command + "` as a background command, exactly as written, with " +
		"no wrapper, `nohup`, `&`, script or loop. Finish your turn when your work is done, " +
		"unless your client doesn't start a new turn when a background command finishes: " +
		"then keep the turn open and wait on that command while you expect a reply or handoff. " +
		"When a plain watch prints a signal, call `read`. Rearm it before your next wait."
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

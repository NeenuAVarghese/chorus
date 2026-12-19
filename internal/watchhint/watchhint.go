// Package watchhint gives the CLI and Chorus tool results one wake instruction.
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

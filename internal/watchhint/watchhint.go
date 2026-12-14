// Package watchhint gives the CLI and Chorus tool results one wake instruction.
package watchhint

// Instruction tells the agent how to launch command and respond to a watch
// signal or a reminder from Chorus. command includes any options to retain.
func Instruction(command string) string {
	return "Run `" + command + "` as a background command, exactly as written, with " +
		"no wrapper, `nohup`, `&`, script or loop. Finish your turn when your work is done. " +
		"When the watch prints a signal or Chorus types `[Chorus] … call read` into your terminal, " +
		"call `read`, run the watch again, then act."
}

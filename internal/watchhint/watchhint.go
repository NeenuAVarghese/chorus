// Package watchhint gives the CLI and Chorus tool results one wake instruction.
package watchhint

// Instruction tells the agent how to launch command and respond to a watch
// signal. command includes any options to retain.
func Instruction(command string) string {
	return "Run `" + command + "` as a background command, exactly as written, with " +
		"no wrapper, `nohup`, `&`, script or loop. Finish your turn when your work is done. " +
		"When the watch prints a signal, call `read`, run the watch again, then act."
}

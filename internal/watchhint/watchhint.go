// Package watchhint gives the CLI and Chorus tool results one rearm instruction.
package watchhint

// Placement tells an agent where its client can resume it when a watch exits.
const Placement = "Keep one watch running in the background if your client resumes you when a background command finishes, otherwise in the foreground of your turn."

// Rearm tells the agent how to handle a signal and gives the exact command.
func Rearm(command string) string {
	return "After a signal, call read, restart the watch at once, then act. Watch: " + command
}

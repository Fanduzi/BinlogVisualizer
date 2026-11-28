// Package binlogviz decides what goes to stderr besides errors and warnings.
package binlogviz

import (
	"io"
	"os"
)

// quietFlag is --quiet: no progress, no info lines. Errors and warnings stay.
var quietFlag bool

// stderrIsTerminal is a variable so tests can stand in for a TTY.
var stderrIsTerminal = func() bool { return isTerminal(os.Stderr) }

// interactiveStderr reports whether stderr may carry a progress bar,
// carriage returns and ANSI erase codes.
func interactiveStderr() bool {
	return !quietFlag && os.Getenv("TERM") != "dumb" && stderrIsTerminal()
}

// infoWriter is where progress-adjacent info lines go ("Finalizing
// analysis...", resolved paths, save confirmations). --quiet drops them, and
// so do JSON errors: a failed run's stderr is then the one JSON line (#268).
func infoWriter(w io.Writer) io.Writer {
	if quietFlag || jsonErrors() {
		return io.Discard
	}
	return w
}

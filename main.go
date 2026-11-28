// Package main is the binlogviz CLI entrypoint.
package main

import (
	"os"

	"binlogviz/cmd/binlogviz"
)

func main() {
	binlogviz.InstallInterruptHandler()
	err := binlogviz.NewRootCommand().Execute()
	if err != nil {
		binlogviz.PrintCommandError(os.Stderr, err)
		os.Exit(binlogviz.ExitCode(err))
	}
}

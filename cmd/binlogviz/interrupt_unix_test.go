//go:build unix

package binlogviz

import "syscall"

func stdinCleanupSignals() []signalCleanupCase {
	return []signalCleanupCase{
		{name: "SIGHUP", sig: syscall.SIGHUP, code: 129},
		{name: "SIGINT", sig: syscall.SIGINT, code: 130},
		{name: "SIGQUIT", sig: syscall.SIGQUIT, code: 131},
		{name: "SIGTERM", sig: syscall.SIGTERM, code: 143},
	}
}

//go:build !unix

package binlogviz

import "syscall"

func stdinCleanupSignals() []signalCleanupCase {
	return []signalCleanupCase{
		{name: "SIGINT", sig: syscall.SIGINT, code: 130},
		{name: "SIGTERM", sig: syscall.SIGTERM, code: 143},
	}
}

//go:build linux

package connectorrunner

import (
	"os"
	"syscall"
)

func drainSignal() os.Signal {
	return syscall.SIGUSR1
}

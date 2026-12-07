//go:build !linux

package connectorrunner

import "os"

func drainSignal() os.Signal {
	return nil
}

//go:build linux

package connectorrunner

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDrainSignalStopsIdleRunner(t *testing.T) {
	if os.Getenv("BATON_DRAIN_TEST_CHILD") == "1" {
		tasks := &drainableIdleTaskManager{newIdleTaskManager(time.Hour)}
		runner := &connectorRunner{tasks: tasks, taskConcurrency: 1}
		go func() {
			<-tasks.firstNext
			fmt.Fprintln(os.Stdout, "ready")
		}()
		if err := runner.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDrainSignalStopsIdleRunner$") //nolint:gosec // Run the current test binary with a fixed test selector.
	cmd.Env = append(os.Environ(), "BATON_DRAIN_TEST_CHILD=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "ready" {
		t.Fatalf("child did not start: %q, %v", line, err)
	}
	if err := cmd.Process.Signal(syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("child did not drain after SIGUSR1: %v", err)
	}
}

type drainableIdleTaskManager struct{ *idleTaskManager }

func (*drainableIdleTaskManager) BeginDrain() {}

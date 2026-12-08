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

func TestDrainSignalFinishesOneShotTask(t *testing.T) {
	if os.Getenv("BATON_ONE_SHOT_DRAIN_TEST_CHILD") == "1" {
		manager := newBlockingTaskManager(1)
		runner := &connectorRunner{
			cw:              noopClientWrapper{},
			oneShot:         true,
			tasks:           manager,
			taskConcurrency: 1,
		}
		go func() {
			<-manager.started
			fmt.Fprintln(os.Stdout, "ready")
			_, _ = os.Stdin.Read(make([]byte, 1))
			manager.releaseAll()
		}()
		if err := runner.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDrainSignalFinishesOneShotTask$") //nolint:gosec // Run the current test binary with a fixed test selector.
	cmd.Env = append(os.Environ(), "BATON_ONE_SHOT_DRAIN_TEST_CHILD=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "ready" {
		t.Fatalf("child did not start its task: %q, %v", line, err)
	}
	if err := cmd.Process.Signal(syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		t.Fatalf("one-shot task exited before it finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if _, err := stdin.Write([]byte{'\n'}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("one-shot task did not finish after SIGUSR1: %v", err)
	}
}

type drainableIdleTaskManager struct{ *idleTaskManager }

func (*drainableIdleTaskManager) BeginDrain() {}

//go:build linux

package connectorrunner

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/conductorone/baton-sdk/pkg/tasks"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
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
			tasks:           nonDrainableManager{Manager: manager},
			taskConcurrency: 1,
		}
		go func() {
			<-manager.started
			fmt.Fprintln(os.Stdout, "ready")
			_, _ = os.Stdin.Read(make([]byte, 1))
			manager.releaseAll()
		}()
		logger := zap.New(zapcore.NewCore(
			zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()),
			zapcore.AddSync(os.Stdout),
			zap.InfoLevel,
		))
		if err := runner.Run(ctxzap.ToContext(context.Background(), logger)); err != nil {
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
	output := bufio.NewReader(stdout)
	line, err := output.ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "ready" {
		t.Fatalf("child did not start its task: %q, %v", line, err)
	}
	if err := cmd.Process.Signal(syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	for {
		line, err = output.ReadString('\n')
		if err != nil {
			t.Fatalf("child did not acknowledge SIGUSR1: %q, %v", line, err)
		}
		if strings.Contains(line, "runner: drain requested") {
			break
		}
	}
	if _, err := stdin.Write([]byte{'\n'}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, output); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("one-shot task did not finish after SIGUSR1: %v", err)
	}
}

func TestOneShotDrainBeforeFirstTask(t *testing.T) {
	manager := newBlockingTaskManager(1)
	runner := &connectorRunner{
		cw:              noopClientWrapper{},
		oneShot:         true,
		tasks:           nonDrainableManager{Manager: manager},
		taskConcurrency: 1,
	}
	drain := make(chan struct{})
	close(drain)
	done := make(chan error, 1)
	go func() { done <- runner.runWithDrain(context.Background(), drain) }()

	select {
	case <-manager.started:
	case err := <-done:
		t.Fatalf("one-shot command exited before running its task: %v", err)
	case <-time.After(time.Second):
		t.Fatal("one-shot command did not start its task")
	}
	manager.releaseAll()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("one-shot command did not finish after its task")
	}
	if calls := manager.nextCalls.Load(); calls != 1 {
		t.Fatalf("one-shot task manager was polled %d times after drain", calls)
	}
}

type nonDrainableManager struct{ tasks.Manager }

type drainableIdleTaskManager struct{ *idleTaskManager }

func (*drainableIdleTaskManager) BeginDrain() {}

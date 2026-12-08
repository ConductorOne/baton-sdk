package connectorrunner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	connectorwrapperV1 "github.com/conductorone/baton-sdk/pb/c1/connector_wrapper/v1"
	v1 "github.com/conductorone/baton-sdk/pb/c1/connectorapi/baton/v1"
	"github.com/conductorone/baton-sdk/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestRun_DoesNotPollAllFreeSlotsWhenNoTasksAvailable(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(ErrSigTerm)

	tm := newIdleTaskManager(time.Hour)
	runner := &connectorRunner{
		tasks:           tm,
		taskConcurrency: 3,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runner.run(ctx)
	}()

	select {
	case <-tm.firstNext:
	case <-time.After(time.Second):
		require.Fail(t, "timed out waiting for first Next call")
	}

	select {
	case <-tm.secondNext:
		require.Fail(t, fmt.Sprintf("expected one Next call before next poll interval, got %d", tm.nextCalls.Load()))
	case <-time.After(50 * time.Millisecond):
	}

	require.Equal(t, int64(1), tm.nextCalls.Load())
	cancel(ErrSigTerm)

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.Fail(t, "timed out waiting for runner to stop")
	}
}

func TestRun_TaskConcurrencyCapsProcessing(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(ErrSigTerm)

	tm := newBlockingTaskManager(5)
	runner := &connectorRunner{
		cw:              noopClientWrapper{},
		tasks:           tm,
		taskConcurrency: 2,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- runner.run(ctx)
	}()

	waitForStartedTasks(t, tm.started, 2)

	select {
	case <-tm.started:
		require.Fail(t, fmt.Sprintf("started more than %d tasks without a free slot", runner.taskConcurrency))
	case <-time.After(50 * time.Millisecond):
	}

	require.Equal(t, int64(2), tm.nextCalls.Load(), "runner should not claim a third task before a slot is free")
	require.LessOrEqual(t, tm.maxActive.Load(), int64(2))

	tm.releaseOne()
	waitForStartedTasks(t, tm.started, 1)

	require.Equal(t, int64(3), tm.nextCalls.Load(), "runner should claim the next task after a slot is free")
	require.LessOrEqual(t, tm.maxActive.Load(), int64(2))

	cancel(ErrSigTerm)
	tm.releaseAll()

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.Fail(t, "timed out waiting for runner to stop")
	}
}

func TestRunDrainWaitsForActiveTasks(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(ErrSigTerm)
	tm := newBlockingTaskManager(5)
	runner := &connectorRunner{cw: noopClientWrapper{}, tasks: tm, taskConcurrency: 2}
	drain := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- runner.runWithDrain(ctx, drain) }()

	waitForStartedTasks(t, tm.started, 2)
	close(drain)
	select {
	case err := <-done:
		t.Fatalf("drained before active tasks completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	tm.releaseOne()
	select {
	case err := <-done:
		t.Fatalf("drained while a task remained active: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	tm.releaseOne()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("runner did not finish draining")
	}
	require.Equal(t, int64(2), tm.nextCalls.Load())
}

func TestRunDrainProcessesTaskReturnedByInFlightFetch(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(ErrSigTerm)
	tm := &inFlightFetchTaskManager{
		fetching:  make(chan struct{}),
		release:   make(chan struct{}),
		processed: make(chan struct{}),
	}
	runner := &connectorRunner{cw: noopClientWrapper{}, tasks: tm, taskConcurrency: 1}
	drain := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- runner.runWithDrain(ctx, drain) }()
	<-tm.fetching
	close(drain)
	close(tm.release)
	select {
	case <-tm.processed:
	case <-time.After(time.Second):
		t.Fatal("fetched task was not processed")
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("runner did not finish draining")
	}
	require.Equal(t, int64(2), tm.nextCalls.Load())
}

func TestRunDrainCancelsBlockedFetchWithoutCancelingTask(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)
	ctx, cancel := context.WithCancelCause(ctxzap.ToContext(context.Background(), zap.New(core)))
	defer cancel(ErrSigTerm)
	tm := &cancelableFetchTaskManager{fetching: make(chan struct{})}
	runner := &connectorRunner{tasks: tm, taskConcurrency: 1}
	drain := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- runner.runWithDrain(ctx, drain) }()

	select {
	case <-tm.fetching:
	case <-time.After(time.Second):
		t.Fatal("runner did not start fetching")
	}
	close(drain)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("runner did not stop a blocked fetch")
	}
	require.NoError(t, ctx.Err())
	require.Empty(t, logs.All())
}

func TestRun_NextErrorHandling(t *testing.T) {
	t.Parallel()

	t.Run("permanent grpc error stops the runner", func(t *testing.T) {
		t.Parallel()
		cause := status.Error(codes.NotFound, "connector not found")
		tm := &errTaskManager{err: fmt.Errorf("wrapped: %w", cause)}
		runner := &connectorRunner{tasks: tm, taskConcurrency: 1}

		err := runner.run(context.Background())
		require.ErrorIs(t, err, cause)
		require.Equal(t, int64(1), tm.nextCalls.Load())
	})

	t.Run("other errors keep polling", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(ErrSigTerm)

		tm := &errTaskManager{err: status.Error(codes.Unavailable, "down")}
		runner := &connectorRunner{tasks: tm, taskConcurrency: 1}

		errCh := make(chan error, 1)
		go func() { errCh <- runner.run(ctx) }()

		// The first retry waits backoff(1) = 1s.
		require.Eventually(t, func() bool { return tm.nextCalls.Load() >= 2 }, 3*time.Second, 10*time.Millisecond)
		select {
		case err := <-errCh:
			require.Fail(t, "runner exited on a retryable error", "%v", err)
		default:
		}

		cancel(ErrSigTerm)
		select {
		case err := <-errCh:
			require.NoError(t, err)
		case <-time.After(time.Second):
			require.Fail(t, "timed out waiting for runner to stop")
		}
	})
}

type errTaskManager struct {
	err       error
	nextCalls atomic.Int64
}

func (m *errTaskManager) Next(ctx context.Context) (*v1.Task, time.Duration, error) {
	m.nextCalls.Add(1)
	return nil, 0, m.err
}

func (m *errTaskManager) Process(ctx context.Context, task *v1.Task, cc types.ConnectorClient) error {
	return errors.New("errTaskManager should not process tasks")
}

func (m *errTaskManager) ShouldDebug() bool { return false }

func (m *errTaskManager) GetTempDir() string { return "" }

func waitForStartedTasks(t *testing.T, started <-chan struct{}, count int) {
	t.Helper()
	for range count {
		select {
		case <-started:
		case <-time.After(time.Second):
			require.Fail(t, fmt.Sprintf("timed out waiting for %d started task(s)", count))
		}
	}
}

type idleTaskManager struct {
	nextPoll   time.Duration
	nextCalls  atomic.Int64
	once       sync.Once
	firstNext  chan struct{}
	secondNext chan struct{}
}

func newIdleTaskManager(nextPoll time.Duration) *idleTaskManager {
	return &idleTaskManager{
		nextPoll:   nextPoll,
		firstNext:  make(chan struct{}),
		secondNext: make(chan struct{}),
	}
}

func (m *idleTaskManager) Next(ctx context.Context) (*v1.Task, time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	calls := m.nextCalls.Add(1)
	m.once.Do(func() {
		close(m.firstNext)
	})
	if calls == 2 {
		close(m.secondNext)
	}

	return nil, m.nextPoll, nil
}

func (m *idleTaskManager) Process(ctx context.Context, task *v1.Task, cc types.ConnectorClient) error {
	return errors.New("idleTaskManager should not process tasks")
}

func (m *idleTaskManager) ShouldDebug() bool {
	return false
}

func (m *idleTaskManager) GetTempDir() string {
	return ""
}

type blockingTaskManager struct {
	totalTasks int
	nextCalls  atomic.Int64
	active     atomic.Int64
	maxActive  atomic.Int64
	draining   atomic.Bool
	started    chan struct{}
	release    chan struct{}
}

func newBlockingTaskManager(totalTasks int) *blockingTaskManager {
	return &blockingTaskManager{
		totalTasks: totalTasks,
		started:    make(chan struct{}, totalTasks),
		release:    make(chan struct{}),
	}
}

func (m *blockingTaskManager) Next(ctx context.Context) (*v1.Task, time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if m.draining.Load() {
		return nil, 0, nil
	}

	call := m.nextCalls.Add(1)
	if int(call) > m.totalTasks {
		return nil, time.Hour, nil
	}

	return v1.Task_builder{
		Id:     fmt.Sprintf("task-%d", call),
		Status: v1.Task_STATUS_PENDING,
		Hello:  &v1.Task_HelloTask{},
	}.Build(), 0, nil
}

func (m *blockingTaskManager) BeginDrain() {
	m.draining.Store(true)
}

type inFlightFetchTaskManager struct {
	fetching  chan struct{}
	release   chan struct{}
	processed chan struct{}
	draining  atomic.Bool
	nextCalls atomic.Int64
}

func (m *inFlightFetchTaskManager) Next(ctx context.Context) (*v1.Task, time.Duration, error) {
	call := m.nextCalls.Add(1)
	if call == 1 {
		close(m.fetching)
		<-m.release
		return v1.Task_builder{Id: "fetched-before-drain", Hello: &v1.Task_HelloTask{}}.Build(), 0, nil
	}
	if m.draining.Load() {
		return nil, 0, nil
	}
	return nil, 0, errors.New("fetch continued after drain")
}

func (m *inFlightFetchTaskManager) BeginDrain() { m.draining.Store(true) }

func (m *inFlightFetchTaskManager) Process(context.Context, *v1.Task, types.ConnectorClient) error {
	close(m.processed)
	return nil
}

func (m *inFlightFetchTaskManager) ShouldDebug() bool { return false }

func (m *inFlightFetchTaskManager) GetTempDir() string { return "" }

type cancelableFetchTaskManager struct {
	fetching chan struct{}
	draining atomic.Bool
}

func (m *cancelableFetchTaskManager) Next(ctx context.Context) (*v1.Task, time.Duration, error) {
	if m.draining.Load() {
		return nil, 0, nil
	}
	close(m.fetching)
	<-ctx.Done()
	return nil, 0, status.Error(codes.Canceled, "poll canceled")
}

func (m *cancelableFetchTaskManager) BeginDrain() { m.draining.Store(true) }

func (m *cancelableFetchTaskManager) Process(context.Context, *v1.Task, types.ConnectorClient) error {
	return errors.New("cancelableFetchTaskManager should not process tasks")
}

func (m *cancelableFetchTaskManager) ShouldDebug() bool { return false }

func (m *cancelableFetchTaskManager) GetTempDir() string { return "" }

func (m *blockingTaskManager) Process(ctx context.Context, task *v1.Task, cc types.ConnectorClient) error {
	active := m.active.Add(1)
	m.updateMaxActive(active)
	defer m.active.Add(-1)

	m.started <- struct{}{}

	select {
	case <-m.release:
		return nil
	case <-ctx.Done():
		return nil
	}
}

func (m *blockingTaskManager) updateMaxActive(active int64) {
	for {
		current := m.maxActive.Load()
		if active <= current {
			return
		}
		if m.maxActive.CompareAndSwap(current, active) {
			return
		}
	}
}

func (m *blockingTaskManager) releaseOne() {
	m.release <- struct{}{}
}

func (m *blockingTaskManager) releaseAll() {
	close(m.release)
}

func (m *blockingTaskManager) ShouldDebug() bool {
	return false
}

func (m *blockingTaskManager) GetTempDir() string {
	return ""
}

type noopClientWrapper struct{}

func (noopClientWrapper) C(ctx context.Context) (types.ConnectorClient, error) {
	return nil, nil
}

func (noopClientWrapper) Run(ctx context.Context, cfg *connectorwrapperV1.ServerConfig) error {
	return nil
}

func (noopClientWrapper) Close() error {
	return nil
}

func TestExtractDefaultCapabilitiesConnectorFactory(t *testing.T) {
	ctx := context.Background()

	t.Run("returns nil when no factory option is set", func(t *testing.T) {
		f, err := ExtractDefaultCapabilitiesConnectorFactory(ctx)
		require.NoError(t, err)
		require.Nil(t, f)
	})

	t.Run("returns the registered factory", func(t *testing.T) {
		sentinel := errors.New("from factory")
		factory := func(ctx context.Context) (types.ConnectorServer, error) {
			return nil, sentinel
		}

		f, err := ExtractDefaultCapabilitiesConnectorFactory(ctx, WithDefaultCapabilitiesConnectorFactory(factory))
		require.NoError(t, err)
		require.NotNil(t, f)

		// Confirm it's the factory we registered by observing its behavior.
		_, gotErr := f(ctx)
		require.ErrorIs(t, gotErr, sentinel)
	})
}

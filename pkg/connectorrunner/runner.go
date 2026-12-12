package connectorrunner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conductorone/baton-sdk/pkg/bid"
	"github.com/conductorone/baton-sdk/pkg/connectorbuilder"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/c1zstore"
	"github.com/conductorone/baton-sdk/pkg/field"
	"github.com/conductorone/baton-sdk/pkg/healthcheck"
	"github.com/conductorone/baton-sdk/pkg/synccompactor"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/types/known/durationpb"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	v1 "github.com/conductorone/baton-sdk/pb/c1/connectorapi/baton/v1"
	ratelimitV1 "github.com/conductorone/baton-sdk/pb/c1/ratelimit/v1"
	"github.com/conductorone/baton-sdk/pkg/tasks"
	"github.com/conductorone/baton-sdk/pkg/tasks/c1api"
	"github.com/conductorone/baton-sdk/pkg/tasks/local"
	"github.com/conductorone/baton-sdk/pkg/types"

	"github.com/conductorone/baton-sdk/internal/connector"
)

type connectorRunner struct {
	cw              types.ClientWrapper
	oneShot         bool
	tasks           tasks.Manager
	taskConcurrency int // concurrent task slots (>= 1)
	debugFile       *os.File
	debugFileMutex  sync.Mutex
	healthServer    *healthcheck.Server
}

var ErrSigTerm = errors.New("context cancelled by process shutdown")

// setupPersistentLog ensures that a log file on disk is created,
// when required by either the stored Manager or by a Task.
// A log file created by a stored Manager persists for our entire run,
// while a log file created for a Task only lasts for that Task.
// (There is currently no good way for a Manager to require this.)
//
// This function always returns a valid context, even if
// a persistent log file could not be created.
func (c *connectorRunner) setupPersistentLog(ctx context.Context, requiredByTask bool) (context.Context, error) {
	var err error

	// We lock around manipulation of the debug file field for safety,
	// but make no attempt to serialize logging of concurrent tasks.
	c.debugFileMutex.Lock()
	defer c.debugFileMutex.Unlock()

	l := ctxzap.Extract(ctx)

	requiredByManager := c.tasks.ShouldDebug()
	if !requiredByTask && !requiredByManager {
		// If we're not being required to create a persistent log by a task
		// and our runner doesn't want one, we have nothing to do.
		return ctx, nil
	} else if c.debugFile != nil && requiredByManager {
		// If a log file already exists from our runner,
		// we also have nothing to do.
		return ctx, nil
	}

	if c.debugFile != nil {
		// A log file already exists from a previous task, and it is time to rotate it.
		// The file is likely already closed, but we attempt to Close() it to be sure
		// and rotate it by calling Create() on it below - this is equivalent to open(O_TRUNC).
		l.Info("Rotating existing log file")
		err = c.debugFile.Close()
		if err != nil {
			l.Warn("cannot close existing log file, continuing to rotate log...", zap.Error(err))
		}

		c.debugFile = nil
	}

	// Create/truncate the log file, and open it.
	tempDir := c.tasks.GetTempDir()
	if tempDir == "" {
		wd, err := os.Getwd()
		if err != nil {
			l.Warn("unable to get the current working directory", zap.Error(err))
		}

		if wd != "" {
			l.Warn("no temporal folder found on this system according to our task manager,"+
				" we may create files in the current working directory by mistake as a result",
				zap.String("current working directory", wd))
		} else {
			l.Warn("no temporal folder found on this system according to our task manager")
		}
	}

	debugFile := filepath.Join(tempDir, "debug.log")
	c.debugFile, err = os.Create(debugFile)
	if err != nil {
		l.Warn("cannot create debug log file", zap.String("file_path", debugFile), zap.Error(err))
		return ctx, err
	}

	// Modify the context to insert a logger directed to that file.
	writeSyncer := zapcore.AddSync(c.debugFile)
	encoder := zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())
	core := zapcore.NewCore(encoder, writeSyncer, zapcore.DebugLevel)

	l = l.WithOptions(zap.WrapCore(func(c zapcore.Core) zapcore.Core {
		return zapcore.NewTee(c, core)
	}))
	return ctxzap.ToContext(ctx, l), nil
}

// Run starts a connector and creates a new C1Z file.
func (c *connectorRunner) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(ErrSigTerm)

	var err error
	ctx, err = c.setupPersistentLog(ctx, false)
	if err != nil {
		l := ctxzap.Extract(ctx)
		l.Warn("Persistent logging could not be set up.", zap.Error(err))
	}

	sigChan := make(chan os.Signal, 1)
	signals := []os.Signal{os.Interrupt}
	var drainRequested chan struct{}
	_, drainable := c.tasks.(tasks.DrainableManager)
	if c.oneShot || drainable {
		if drain := drainSignal(); drain != nil {
			signals = append(signals, drain)
			drainRequested = make(chan struct{})
		}
	}
	signal.Notify(sigChan, signals...)
	defer signal.Stop(sigChan)
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case sig := <-sigChan:
				if sig == os.Interrupt {
					cancel(ErrSigTerm)
					continue
				}
				select {
				case <-drainRequested:
				default:
					ctxzap.Extract(ctx).Info("runner: drain requested", zap.String("signal", sig.String()))
					close(drainRequested)
				}
			case <-done:
				return
			}
		}
	}()

	err = c.runWithDrain(ctx, drainRequested)
	if err != nil {
		return err
	}

	return nil
}

func (c *connectorRunner) handleContextCancel(ctx context.Context) error {
	l := ctxzap.Extract(ctx)

	err := context.Cause(ctx)
	if err == nil {
		return nil
	}

	// The context was cancelled due to an expected end of the process. Swallow the error.
	if errors.Is(err, ErrSigTerm) {
		return nil
	}

	l.Debug("runner: unexpected context cancellation", zap.Error(err))
	return err
}

func (c *connectorRunner) processTask(ctx context.Context, task *v1.Task) error {
	cc, err := c.cw.C(ctx)
	if err != nil {
		return fmt.Errorf("runner: error creating connector client: %w", err)
	}

	// While we may not have already set up a persistent log file,
	// if the task requires one, we set it up here.
	if task.GetDebug() {
		ctx, err = c.setupPersistentLog(ctx, true)
		if err != nil {
			l := ctxzap.Extract(ctx)
			l.Warn("Persistent logging for this Task could not be set up.", zap.Error(err))
		}
	}

	err = c.tasks.Process(ctx, task, cc)
	if err != nil {
		return fmt.Errorf("runner: error processing task: %w", err)
	}

	return nil
}

func (c *connectorRunner) backoff(_ context.Context, errCount int) time.Duration {
	waitDuration := time.Duration(errCount*errCount) * time.Second
	if waitDuration > time.Minute {
		waitDuration = time.Minute
	}
	return waitDuration
}

func (c *connectorRunner) run(ctx context.Context) error {
	return c.runWithDrain(ctx, nil)
}

func (c *connectorRunner) runWithDrain(ctx context.Context, drain <-chan struct{}) error {
	l := ctxzap.Extract(ctx)
	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	if drain != nil {
		drainSignalCh := drain
		pollDone := make(chan struct{})
		defer close(pollDone)
		go func() {
			select {
			case <-drainSignalCh:
				cancelPoll()
			case <-pollDone:
			}
		}()
	}

	if !c.oneShot && c.taskConcurrency != field.TaskConcurrencySchemaDefault {
		l.Info("runner: task concurrency", zap.Int("slots", c.taskConcurrency))
	}

	sem := semaphore.NewWeighted(int64(c.taskConcurrency))

	nextCheckAfter := time.Second * 0
	errCount := 0
	var stopForLoop atomic.Bool
	draining := false
	oneShotTaskStarted := false
	var drainable tasks.DrainableManager
	beginDrain := func() {
		if drain == nil || (c.oneShot && !oneShotTaskStarted) {
			return
		}
		select {
		case <-drain:
			drain = nil
			draining = true
			if !c.oneShot {
				drainable, _ = c.tasks.(tasks.DrainableManager)
				if drainable != nil {
					drainable.BeginDrain()
				}
			}
		default:
		}
	}
	waitForTasks := func() error {
		if err := sem.Acquire(ctx, int64(c.taskConcurrency)); err != nil {
			return c.handleContextCancel(ctx)
		}
		l.Info("runner: drain complete")
		return nil
	}
	var err error
	for !stopForLoop.Load() {
		beginDrain()
		if draining {
			nextCheckAfter = 0
		}
		activeDrain := drain
		if c.oneShot && !oneShotTaskStarted {
			activeDrain = nil
		}
		select {
		case <-ctx.Done():
			return c.handleContextCancel(ctx)
		case <-activeDrain:
			continue
		case <-time.After(nextCheckAfter):
			l.Debug("runner: claiming worker")
			// Acquire a worker slot before we call Next() so we don't claim a task before we can actually process it.
			err = sem.Acquire(ctx, 1)
			if err != nil {
				l.Error("runner: error acquiring semaphore to claim worker", zap.Error(err))
				return c.handleContextCancel(ctx)
			}
			beginDrain()
			if draining && drainable == nil {
				sem.Release(1)
				return waitForTasks()
			}
			l.Debug("runner: worker claimed, checking for next task")

			// Ask the manager for local or remote work. With batched task managers,
			// the manager owns remote poll deadlines while it buffers local tasks.
			polling := !draining && !c.oneShot
			nextCtx := ctx
			if polling {
				nextCtx = pollCtx
			}
			nextTask, nextCheckAfterFromManager, err := c.tasks.Next(nextCtx)
			if c.oneShot && err == nil && nextTask != nil {
				oneShotTaskStarted = true
			}
			beginDrain()
			if err != nil {
				if draining && polling && pollCtx.Err() != nil && ctx.Err() == nil &&
					(errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled) {
					l.Debug("runner: task poll canceled for drain")
					sem.Release(1)
					continue
				}
				// TODO(morgabra) Use a library with jitter for this?
				errCount++
				nextCheckAfter = c.backoff(ctx, errCount)
				l.Error("runner: error getting next task", zap.Error(err), zap.Int("err_count", errCount), zap.Duration("next_check_after", nextCheckAfter))
				sem.Release(1)
				if !c1api.IsRetryableGRPCError(err) {
					return err
				}
				continue
			}

			errCount = 0
			nextCheckAfter = nextCheckAfterFromManager

			// nil tasks mean there are no tasks to process.
			if nextTask == nil {
				sem.Release(1)
				if draining {
					return waitForTasks()
				}
				l.Debug("runner: no tasks to process", zap.Duration("next_check_after", nextCheckAfter))
				if c.oneShot {
					l.Debug("runner: one-shot mode enabled. Exiting.")
					return nil
				}
				continue
			}

			l.Debug("runner: got task", zap.String("task_id", nextTask.GetId()), zap.String("task_type", tasks.GetType(nextTask).String()))

			// If we're in one-shot mode, process the task synchronously.
			if c.oneShot {
				l.Debug("runner: one-shot mode enabled. Performing action synchronously.")
				err := c.processTask(ctx, nextTask)
				sem.Release(1)
				if err != nil {
					l.Error(
						"runner: error processing on-demand task",
						zap.Error(err),
						zap.String("task_id", nextTask.GetId()),
						zap.String("task_type", tasks.GetType(nextTask).String()),
					)
					return err
				}
				continue
			}

			// We got a task, so process it concurrently.
			go func(t *v1.Task) {
				l.Debug("runner: starting processing task", zap.String("task_id", t.GetId()), zap.String("task_type", tasks.GetType(t).String()))
				defer sem.Release(1)
				err := c.processTask(ctx, t)
				if err != nil {
					if strings.Contains(err.Error(), "grpc: the client connection is closing") {
						stopForLoop.Store(true)
					}
					l.Error("runner: error processing task", zap.Error(err), zap.String("task_id", t.GetId()), zap.String("task_type", tasks.GetType(t).String()))
					return
				}
				l.Debug("runner: task processed", zap.String("task_id", t.GetId()), zap.String("task_type", tasks.GetType(t).String()))
			}(nextTask)

			l.Debug("runner: dispatched task, asking manager again after delay", zap.Duration("next_check_after", nextCheckAfter))
		}
	}

	if stopForLoop.Load() {
		return fmt.Errorf("unable to communicate with gRPC server")
	}

	return nil
}

func (c *connectorRunner) Close(ctx context.Context) error {
	var retErr error

	// Stop health check server if running
	if c.healthServer != nil {
		if err := c.healthServer.Stop(ctx); err != nil {
			retErr = errors.Join(retErr, err)
		}
		c.healthServer = nil
	}

	if err := c.cw.Close(); err != nil {
		retErr = errors.Join(retErr, err)
	}

	if c.debugFile != nil {
		if err := c.debugFile.Close(); err != nil {
			retErr = errors.Join(retErr, err)
		}
		c.debugFile = nil
	}

	return retErr
}

type Option func(ctx context.Context, cfg *runnerConfig) error

type getTicketConfig struct {
	ticketID string
}

type listTicketSchemasConfig struct{}

type listEventFeedsConfig struct{}

type createTicketConfig struct {
	templatePath string
}

type bulkCreateTicketConfig struct {
	templatePath string
}

type grantConfig struct {
	entitlementID string
	principalType string
	principalID   string
}

type revokeConfig struct {
	grantID string
}

type createAccountConfig struct {
	login          string
	email          string
	profile        *structpb.Struct
	resourceTypeID string // Optional: if set, creates an account for the specified resource type.
}

type invokeActionConfig struct {
	action            string
	resourceTypeID    string // Optional: if set, invokes a resource-scoped action
	args              *structpb.Struct
	encryptionConfigs []*v2.EncryptionConfig
	printCredentials  bool
}

type listActionSchemasConfig struct {
	resourceTypeID string // Optional: filter by resource type
}

type deleteResourceConfig struct {
	resourceId   string
	resourceType string
}

type rotateCredentialsConfig struct {
	resourceId   string
	resourceType string
}

type eventStreamConfig struct {
	feedId  string
	startAt time.Time
	cursor  string
}

type syncCompactorConfig struct {
	filePaths  []string
	syncIDs    []string
	outputPath string
}

type runnerConfig struct {
	rlCfg                                 *ratelimitV1.RateLimiterConfig
	rlDescriptors                         []*ratelimitV1.RateLimitDescriptors_Entry
	onDemand                              bool
	c1zPath                               string
	clientAuth                            bool
	clientID                              string
	clientSecret                          string
	provisioningEnabled                   bool
	ticketingEnabled                      bool
	actionsEnabled                        bool
	grantConfig                           *grantConfig
	revokeConfig                          *revokeConfig
	eventFeedConfig                       *eventStreamConfig
	eventFeedPageSize                     *uint32 // nil means "use local.EventsPerPageLocally"
	tempDir                               string
	createAccountConfig                   *createAccountConfig
	invokeActionConfig                    *invokeActionConfig
	listActionSchemasConfig               *listActionSchemasConfig
	listEventFeedsConfig                  *listEventFeedsConfig
	deleteResourceConfig                  *deleteResourceConfig
	rotateCredentialsConfig               *rotateCredentialsConfig
	createTicketConfig                    *createTicketConfig
	bulkCreateTicketConfig                *bulkCreateTicketConfig
	listTicketSchemasConfig               *listTicketSchemasConfig
	getTicketConfig                       *getTicketConfig
	syncCompactorConfig                   *syncCompactorConfig
	skipFullSync                          bool
	storageEngine                         c1zstore.Engine
	workerCount                           int
	targetedSyncResourceIDs               []string
	externalResourceC1Z                   string
	externalResourceEntitlementIdFilter   string
	externalResourceTraits                []v2.ResourceType_Trait
	keepPreviousSyncC1ZCapable            bool
	keepPreviousSyncC1ZEnabled            bool
	skipEntitlementsAndGrants             bool
	skipGrants                            bool
	listPageWindow                        uint32
	sessionStoreEnabled                   bool
	syncResourceTypeIDs                   []string
	defaultCapabilitiesConnectorBuilder   connectorbuilder.ConnectorBuilder
	defaultCapabilitiesConnectorBuilderV2 connectorbuilder.ConnectorBuilderV2
	defaultCapabilitiesConnectorFactory   func(ctx context.Context) (types.ConnectorServer, error)
	healthCheckEnabled                    bool
	healthCheckPort                       int
	healthCheckBindAddress                string
	taskConcurrency                       int // effective task slots after applying WithTaskConcurrency
	taskConcurrencySet                    bool
}

func WithSessionStoreEnabled() Option {
	return func(ctx context.Context, w *runnerConfig) error {
		w.sessionStoreEnabled = true
		return nil
	}
}

// WithRateLimiterConfig sets the RateLimiterConfig for a runner.
func WithRateLimiterConfig(cfg *ratelimitV1.RateLimiterConfig) Option {
	return func(ctx context.Context, w *runnerConfig) error {
		if cfg != nil {
			w.rlCfg = cfg
		}

		return nil
	}
}

// WithExternalLimiter configures the connector to use an external rate limiter.
// The `opts` map is injected into the environment in order for the service to be configured.
func WithExternalLimiter(address string, opts map[string]string) Option {
	return func(ctx context.Context, w *runnerConfig) error {
		w.rlCfg = ratelimitV1.RateLimiterConfig_builder{
			External: ratelimitV1.ExternalLimiter_builder{
				Address: address,
				Options: opts,
			}.Build(),
		}.Build()

		return nil
	}
}

// WithSlidingMemoryLimiter configures the connector to use an in-memory rate limiter that adjusts to maintain fairness
// based on request headers.
// `usePercent` is value between 0 and 100.
func WithSlidingMemoryLimiter(usePercent int64) Option {
	return func(ctx context.Context, w *runnerConfig) error {
		if usePercent < 0 || usePercent > 100 {
			return fmt.Errorf("usePercent must be between 0 and 100")
		}
		w.rlCfg = ratelimitV1.RateLimiterConfig_builder{
			SlidingMem: ratelimitV1.SlidingMemoryLimiter_builder{
				UsePercent: float64(usePercent) / 100.0,
			}.Build(),
		}.Build()

		return nil
	}
}

// WithFixedMemoryLimiter configures to use a fixed-memory limiter.
// `rate` is a number on how many times it should be in the given period executed.
// `period` represents the elapsed time between two instants as an int64 nanosecond count.
func WithFixedMemoryLimiter(rate int64, period time.Duration) Option {
	return func(ctx context.Context, w *runnerConfig) error {
		w.rlCfg = ratelimitV1.RateLimiterConfig_builder{
			FixedMem: ratelimitV1.FixedMemoryLimiter_builder{
				Rate:   rate,
				Period: durationpb.New(period),
			}.Build(),
		}.Build()

		return nil
	}
}

// WithRateLimitDescriptor takes a rate limit descriptor and adds it to the list of rate limit descriptors.
func WithRateLimitDescriptor(entry *ratelimitV1.RateLimitDescriptors_Entry) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		if entry != nil {
			cfg.rlDescriptors = append(cfg.rlDescriptors, entry)
		}

		return nil
	}
}

func WithOnDemandGrant(c1zPath string, entitlementID string, principalID string, principalType string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		cfg.grantConfig = &grantConfig{
			entitlementID: entitlementID,
			principalID:   principalID,
			principalType: principalType,
		}

		return nil
	}
}

func WithClientCredentials(clientID string, clientSecret string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.clientID = clientID
		cfg.clientSecret = clientSecret
		cfg.clientAuth = true
		return nil
	}
}

func WithOnDemandRevoke(c1zPath string, grantID string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		cfg.revokeConfig = &revokeConfig{
			grantID: grantID,
		}
		return nil
	}
}

func WithOnDemandCreateAccount(c1zPath string, login string, email string, profile *structpb.Struct, resourceTypeId string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		cfg.createAccountConfig = &createAccountConfig{
			login:          login,
			email:          email,
			profile:        profile,
			resourceTypeID: resourceTypeId,
		}
		return nil
	}
}

// WithOnDemandInvokeAction creates an option for invoking an action.
// If resourceTypeID is provided, it invokes a resource-scoped action.
func WithOnDemandInvokeAction(c1zPath string, action string, resourceTypeID string, args *structpb.Struct) Option {
	return withOnDemandInvokeAction(c1zPath, action, resourceTypeID, args, nil, false)
}

// WithOnDemandInvokeActionWithCredentialPrinting logs decrypted action credentials when printCredentials is true.
func WithOnDemandInvokeActionWithCredentialPrinting(
	c1zPath string,
	action string,
	resourceTypeID string,
	args *structpb.Struct,
	printCredentials bool,
) Option {
	return withOnDemandInvokeAction(c1zPath, action, resourceTypeID, args, nil, printCredentials)
}

// WithOnDemandInvokeActionWithEncryption creates an option for invoking an
// action with recipients for encrypted results.
func WithOnDemandInvokeActionWithEncryption(
	c1zPath string,
	action string,
	resourceTypeID string,
	args *structpb.Struct,
	encryptionConfigs []*v2.EncryptionConfig,
) Option {
	return withOnDemandInvokeAction(c1zPath, action, resourceTypeID, args, encryptionConfigs, false)
}

func withOnDemandInvokeAction(
	c1zPath string,
	action string,
	resourceTypeID string,
	args *structpb.Struct,
	encryptionConfigs []*v2.EncryptionConfig,
	printCredentials bool,
) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		cfg.invokeActionConfig = &invokeActionConfig{
			action:            action,
			resourceTypeID:    resourceTypeID,
			args:              args,
			encryptionConfigs: encryptionConfigs,
			printCredentials:  printCredentials,
		}
		return nil
	}
}

// WithOnDemandListActionSchemas creates an option for listing action schemas.
// If resourceTypeID is provided, it filters schemas for that specific resource type.
func WithOnDemandListActionSchemas(c1zPath string, resourceTypeID string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		cfg.listActionSchemasConfig = &listActionSchemasConfig{
			resourceTypeID: resourceTypeID,
		}
		return nil
	}
}

func WithOnDemandDeleteResource(c1zPath string, resourceId string, resourceType string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		cfg.deleteResourceConfig = &deleteResourceConfig{
			resourceId:   resourceId,
			resourceType: resourceType,
		}
		return nil
	}
}

func WithOnDemandRotateCredentials(c1zPath string, resourceId string, resourceType string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		cfg.rotateCredentialsConfig = &rotateCredentialsConfig{
			resourceId:   resourceId,
			resourceType: resourceType,
		}
		return nil
	}
}

func WithOnDemandSync(c1zPath string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = c1zPath
		return nil
	}
}

func WithOnDemandEventStream(feedId string, startAt time.Time, cursor string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.eventFeedConfig = &eventStreamConfig{
			feedId:  feedId,
			startAt: startAt,
			cursor:  cursor,
		}
		return nil
	}
}

// WithEventFeedPageSize overrides the page size a local event feed run
// requests. When unset, the run uses local.EventsPerPageLocally. A page size
// of 0 is passed through to the connector as-is, letting it fall back to its
// own default. Order-independent with respect to WithOnDemandEventStream.
func WithEventFeedPageSize(pageSize uint32) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.eventFeedPageSize = &pageSize
		return nil
	}
}

func WithProvisioningEnabled() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.provisioningEnabled = true
		return nil
	}
}

func WithActionsEnabled() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.actionsEnabled = true
		return nil
	}
}

func WithFullSyncDisabled() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.skipFullSync = true
		return nil
	}
}

func WithWorkerCount(workerCount int) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.workerCount = workerCount
		return nil
	}
}

func WithStorageEngine(engine c1zstore.Engine) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.storageEngine = engine
		return nil
	}
}

// WithTaskConcurrency sets how many Baton tasks may run concurrently in service mode.
// n uses the same raw sentinels as sync workers: -1 for auto-detect, 0 for sequential,
// and >0 for that many concurrent tasks.
func WithTaskConcurrency(n int) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.taskConcurrency = n
		cfg.taskConcurrencySet = true
		return nil
	}
}

func WithTargetedSyncResources(resourceIDs []string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.targetedSyncResourceIDs = resourceIDs
		return nil
	}
}

func WithSyncResourceTypeIDs(resourceTypeIDs []string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.syncResourceTypeIDs = resourceTypeIDs
		return nil
	}
}

func WithTicketingEnabled() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.ticketingEnabled = true
		return nil
	}
}

func WithCreateTicket(templatePath string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.createTicketConfig = &createTicketConfig{
			templatePath: templatePath,
		}
		return nil
	}
}

func WithBulkCreateTicket(templatePath string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.bulkCreateTicketConfig = &bulkCreateTicketConfig{
			templatePath: templatePath,
		}
		return nil
	}
}

func WithListTicketSchemas() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.listTicketSchemasConfig = &listTicketSchemasConfig{}
		return nil
	}
}

// WithOnDemandListEventFeeds creates an option for listing the event feeds a
// connector registers. Unlike most on-demand options, it requires no c1z file.
func WithOnDemandListEventFeeds() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.listEventFeedsConfig = &listEventFeedsConfig{}
		return nil
	}
}

func WithGetTicket(ticketID string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.getTicketConfig = &getTicketConfig{
			ticketID: ticketID,
		}
		return nil
	}
}

func WithTempDir(tempDir string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.tempDir = tempDir
		return nil
	}
}

func WithExternalResourceC1Z(externalResourceC1Z string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.externalResourceC1Z = externalResourceC1Z
		return nil
	}
}

func WithExternalResourceEntitlementFilter(entitlementId string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.externalResourceEntitlementIdFilter = entitlementId
		return nil
	}
}

// WithExternalResourceTraits sets the resource type traits the External
// Identity Matcher should sync and match against from the external
// resource c1z (see WithExternalResourceC1Z). When not called, the matcher
// falls back to TRAIT_USER/TRAIT_GROUP — the pre-CE-975 default — so
// existing runner callers keep working unchanged. Passing any traits
// replaces the default entirely: a connector matching grants against
// service-principal identities synced by another connector as TRAIT_APP
// that still wants default user/group matching must pass TRAIT_USER,
// TRAIT_GROUP, TRAIT_APP.
func WithExternalResourceTraits(traits ...v2.ResourceType_Trait) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.externalResourceTraits = append(cfg.externalResourceTraits, traits...)
		return nil
	}
}

// WithKeepPreviousSyncC1Z is the connector AUTHOR's build-time
// declaration that this connector supports ETag replay in service
// mode: after each successful upload the runner retains the uploaded
// c1z as a local spare (one file, fixed name, replaced atomically each
// sync) and feeds it to the next full sync as the previous-sync replay
// source.
//
// The capability alone does nothing — the CUSTOMER must also enable it
// at runtime (--keep-previous-sync-c1z / BATON_KEEP_PREVIOUS_SYNC_C1Z,
// which sets WithKeepPreviousSyncC1ZRuntimeOptIn). Both are required:
// the author knows whether the connector emits ETags; the customer
// decides whether to spend a c1z of host disk on the spare. No effect
// in local/on-demand modes, which keep their c1z at a stable path
// already.
func WithKeepPreviousSyncC1Z() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.keepPreviousSyncC1ZCapable = true
		return nil
	}
}

// WithKeepPreviousSyncC1ZRuntimeOptIn is the customer's runtime half of
// the ETag-replay opt-in, set by the --keep-previous-sync-c1z flag /
// BATON_KEEP_PREVIOUS_SYNC_C1Z env var. It only takes effect on
// connectors whose author declared the capability via
// WithKeepPreviousSyncC1Z; on any other connector it is inert (and the
// runner logs a warning so the customer isn't left wondering why ETag
// replay never activates).
func WithKeepPreviousSyncC1ZRuntimeOptIn() Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.keepPreviousSyncC1ZEnabled = true
		return nil
	}
}

func WithSyncCompactor(outputPath string, filePaths []string, syncIDs []string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.onDemand = true
		cfg.c1zPath = "dummy"

		cfg.syncCompactorConfig = &syncCompactorConfig{
			filePaths:  filePaths,
			syncIDs:    syncIDs,
			outputPath: outputPath,
		}
		return nil
	}
}

func WithSkipEntitlementsAndGrants(skip bool) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.skipEntitlementsAndGrants = skip
		return nil
	}
}

func WithSkipGrants(skip bool) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		if skip && len(cfg.targetedSyncResourceIDs) == 0 {
			return fmt.Errorf("skip-grants can only be set within a targeted sync")
		}
		cfg.skipGrants = skip
		return nil
	}
}

func WithListPageWindow(window uint32) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.listPageWindow = window
		return nil
	}
}

// WithDefaultCapabilitiesConnectorBuilder sets the default connector builder for the runner
// This is used by the "capabilities" sub-command to instantiate the connector.
func WithDefaultCapabilitiesConnectorBuilder(t connectorbuilder.ConnectorBuilder) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.defaultCapabilitiesConnectorBuilder = t
		return nil
	}
}

// WithDefaultCapabilitiesConnectorBuilderV2 sets the default connector builder for the runner
// This is used by the "capabilities" sub-command to instantiate the connector.
func WithDefaultCapabilitiesConnectorBuilderV2(t connectorbuilder.ConnectorBuilderV2) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.defaultCapabilitiesConnectorBuilderV2 = t
		return nil
	}
}

// WithDefaultCapabilitiesConnectorFactory sets a factory that supplies the connector
// used by the "capabilities" sub-command. Unlike WithDefaultCapabilitiesConnectorBuilder,
// the factory returns a fully-constructed types.ConnectorServer directly, so the connector
// is not wrapped by connectorbuilder.NewConnector. This lets callers provide a connector
// (such as an embedded connector) whose capabilities are reported via GetMetadata rather
// than via the optional GetCapabilities getter.
//
// The factory is only invoked inside the capabilities command, and its returned connector
// is closed (if it implements Close) once capabilities have been read.
func WithDefaultCapabilitiesConnectorFactory(f func(ctx context.Context) (types.ConnectorServer, error)) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.defaultCapabilitiesConnectorFactory = f
		return nil
	}
}

// WithHealthCheck enables the HTTP health check server.
func WithHealthCheck(enabled bool, port int, bindAddress string) Option {
	return func(ctx context.Context, cfg *runnerConfig) error {
		cfg.healthCheckEnabled = enabled
		cfg.healthCheckPort = port
		cfg.healthCheckBindAddress = bindAddress
		return nil
	}
}

func ExtractDefaultConnector(ctx context.Context, options ...Option) (any, error) {
	cfg := &runnerConfig{}

	for _, o := range options {
		err := o(ctx, cfg)
		if err != nil {
			return nil, err
		}
	}

	if cfg.defaultCapabilitiesConnectorBuilder != nil {
		return cfg.defaultCapabilitiesConnectorBuilder, nil
	}

	if cfg.defaultCapabilitiesConnectorBuilderV2 != nil {
		return cfg.defaultCapabilitiesConnectorBuilderV2, nil
	}

	return nil, nil
}

// ExtractDefaultCapabilitiesConnectorFactory returns the factory registered via
// WithDefaultCapabilitiesConnectorFactory, or nil if none was set.
func ExtractDefaultCapabilitiesConnectorFactory(ctx context.Context, options ...Option) (func(ctx context.Context) (types.ConnectorServer, error), error) {
	cfg := &runnerConfig{}

	for _, o := range options {
		err := o(ctx, cfg)
		if err != nil {
			return nil, err
		}
	}

	return cfg.defaultCapabilitiesConnectorFactory, nil
}

func IsSessionStoreEnabled(ctx context.Context, options ...Option) (bool, error) {
	cfg := &runnerConfig{}

	for _, o := range options {
		err := o(ctx, cfg)
		if err != nil {
			return false, err
		}
	}

	return cfg.sessionStoreEnabled, nil
}

// NewConnectorRunner creates a new connector runner.
func NewConnectorRunner(ctx context.Context, c types.ConnectorServer, opts ...Option) (*connectorRunner, error) {
	runner := &connectorRunner{}
	cfg := &runnerConfig{}

	for _, o := range opts {
		err := o(ctx, cfg)
		if err != nil {
			return nil, err
		}
	}

	var wrapperOpts []connector.Option
	wrapperOpts = append(wrapperOpts, connector.WithRateLimiterConfig(cfg.rlCfg))

	for _, d := range cfg.rlDescriptors {
		wrapperOpts = append(wrapperOpts, connector.WithRateLimitDescriptor(d))
	}

	if cfg.provisioningEnabled {
		wrapperOpts = append(wrapperOpts, connector.WithProvisioningEnabled())
	}

	if cfg.ticketingEnabled {
		wrapperOpts = append(wrapperOpts, connector.WithTicketingEnabled())
	}

	if cfg.skipFullSync {
		wrapperOpts = append(wrapperOpts, connector.WithFullSyncDisabled())
	}

	if len(cfg.targetedSyncResourceIDs) > 0 {
		wrapperOpts = append(wrapperOpts, connector.WithTargetedSyncResources(cfg.targetedSyncResourceIDs))
	}

	if cfg.sessionStoreEnabled {
		wrapperOpts = append(wrapperOpts, connector.WithSessionStoreEnabled())
	}

	if len(cfg.syncResourceTypeIDs) > 0 {
		wrapperOpts = append(wrapperOpts, connector.WithSyncResourceTypeIDs(cfg.syncResourceTypeIDs))
	}

	cw, err := connector.NewWrapper(ctx, c, wrapperOpts...)
	if err != nil {
		return nil, err
	}
	// From here on, any error path that hasn't flipped cwReady leaves the
	// connector wrapper to be closed by the deferred guard so we don't leak
	// its subprocess plugin / pooled resources.
	cwReady := false
	defer func() {
		if !cwReady {
			_ = cw.Close()
		}
	}()

	resources := make([]*v2.Resource, 0, len(cfg.targetedSyncResourceIDs))
	for _, resourceId := range cfg.targetedSyncResourceIDs {
		r, err := bid.ParseResourceBid(resourceId)
		if err != nil {
			return nil, err
		}
		resources = append(resources, r)
	}

	runner.cw = cw

	if cfg.taskConcurrencySet {
		runner.taskConcurrency = cfg.taskConcurrency
	} else {
		runner.taskConcurrency = field.TaskConcurrencySchemaDefault
	}

	if cfg.onDemand {
		if cfg.c1zPath == "" &&
			cfg.eventFeedConfig == nil &&
			cfg.createTicketConfig == nil &&
			cfg.listTicketSchemasConfig == nil &&
			cfg.getTicketConfig == nil &&
			cfg.bulkCreateTicketConfig == nil &&
			cfg.listActionSchemasConfig == nil &&
			cfg.listEventFeedsConfig == nil {
			return nil, errors.New("c1zPath must be set when in on-demand mode")
		}

		var tm tasks.Manager
		switch {
		case cfg.grantConfig != nil:
			tm = local.NewGranter(
				ctx,
				cfg.c1zPath,
				cfg.grantConfig.entitlementID,
				cfg.grantConfig.principalID,
				cfg.grantConfig.principalType,
			)

		case cfg.revokeConfig != nil:
			tm = local.NewRevoker(ctx, cfg.c1zPath, cfg.revokeConfig.grantID)

		case cfg.createAccountConfig != nil:
			tm = local.NewCreateAccountManager(ctx, cfg.c1zPath, cfg.createAccountConfig.login, cfg.createAccountConfig.email, cfg.createAccountConfig.profile, cfg.createAccountConfig.resourceTypeID)

		case cfg.invokeActionConfig != nil:
			if cfg.invokeActionConfig.printCredentials {
				tm = local.NewActionInvokerWithCredentialPrinting(
					ctx,
					cfg.c1zPath,
					cfg.invokeActionConfig.action,
					cfg.invokeActionConfig.resourceTypeID,
					cfg.invokeActionConfig.args,
				)
			} else {
				tm = local.NewActionInvokerWithEncryption(
					ctx,
					cfg.c1zPath,
					cfg.invokeActionConfig.action,
					cfg.invokeActionConfig.resourceTypeID,
					cfg.invokeActionConfig.args,
					cfg.invokeActionConfig.encryptionConfigs,
				)
			}

		case cfg.listActionSchemasConfig != nil:
			tm = local.NewListActionSchemas(ctx, cfg.listActionSchemasConfig.resourceTypeID)

		case cfg.deleteResourceConfig != nil:
			tm = local.NewResourceDeleter(ctx, cfg.c1zPath, cfg.deleteResourceConfig.resourceId, cfg.deleteResourceConfig.resourceType)

		case cfg.rotateCredentialsConfig != nil:
			tm = local.NewCredentialRotator(ctx, cfg.c1zPath, cfg.rotateCredentialsConfig.resourceId, cfg.rotateCredentialsConfig.resourceType)

		case cfg.eventFeedConfig != nil:
			var feedOpts []local.EventFeedOption
			if cfg.eventFeedPageSize != nil {
				feedOpts = append(feedOpts, local.WithEventFeedPageSize(*cfg.eventFeedPageSize))
			}
			tm = local.NewEventFeed(ctx, cfg.eventFeedConfig.feedId, cfg.eventFeedConfig.startAt, cfg.eventFeedConfig.cursor, feedOpts...)
		case cfg.listEventFeedsConfig != nil:
			tm = local.NewListEventFeeds(ctx)
		case cfg.createTicketConfig != nil:
			tm = local.NewTicket(ctx, cfg.createTicketConfig.templatePath)
		case cfg.listTicketSchemasConfig != nil:
			tm = local.NewListTicketSchema(ctx)
		case cfg.getTicketConfig != nil:
			tm = local.NewGetTicket(ctx, cfg.getTicketConfig.ticketID)
		case cfg.bulkCreateTicketConfig != nil:
			tm = local.NewBulkTicket(ctx, cfg.bulkCreateTicketConfig.templatePath)
		case cfg.syncCompactorConfig != nil:
			c := cfg.syncCompactorConfig
			if len(c.filePaths) != len(c.syncIDs) {
				return nil, errors.New("sync-compactor: must include exactly one syncID per file")
			}
			configs := make([]*synccompactor.CompactableSync, 0, len(c.filePaths))
			for i, filePath := range c.filePaths {
				configs = append(configs, &synccompactor.CompactableSync{
					FilePath: filePath,
					SyncID:   c.syncIDs[i],
				})
			}
			tm = local.NewLocalCompactor(ctx, cfg.syncCompactorConfig.outputPath, configs, cfg.tempDir, local.WithCompactorStorageEngine(cfg.storageEngine))
		default:
			tm, err = local.NewSyncer(ctx, cfg.c1zPath,
				local.WithTmpDir(cfg.tempDir),
				local.WithExternalResourceC1Z(cfg.externalResourceC1Z),
				local.WithExternalResourceEntitlementIdFilter(cfg.externalResourceEntitlementIdFilter),
				local.WithExternalResourceTraits(cfg.externalResourceTraits),
				local.WithTargetedSyncResources(resources),
				local.WithSkipEntitlementsAndGrants(cfg.skipEntitlementsAndGrants),
				local.WithSkipGrants(cfg.skipGrants),
				local.WithListPageWindow(cfg.listPageWindow),
				local.WithSyncResourceTypeIDs(cfg.syncResourceTypeIDs),
				local.WithWorkerCount(cfg.workerCount),
				local.WithStorageEngine(cfg.storageEngine),
			)
			if err != nil {
				return nil, err
			}
		}

		runner.tasks = tm

		runner.oneShot = true
		cwReady = true
		return runner, nil
	}

	// At this point we are definitively in service / daemon mode: one-shot
	// (cfg.onDemand) returned above, and Lambda mode never reaches
	// NewConnectorRunner. Only this path sends a startup Hello to Conductor
	// One — local / one-shot managers and Lambda intentionally do not.

	// ETag replay requires BOTH halves of the opt-in: the author's
	// build-time capability declaration AND the customer's runtime flag.
	// A runtime flag on a connector without the capability is inert —
	// warn so the customer isn't left wondering why replay never
	// activates.
	keepPreviousSyncC1Z := cfg.keepPreviousSyncC1ZCapable && cfg.keepPreviousSyncC1ZEnabled
	if cfg.keepPreviousSyncC1ZEnabled && !cfg.keepPreviousSyncC1ZCapable {
		ctxzap.Extract(ctx).Warn("keep-previous-sync-c1z is set, but this connector does not declare ETag-replay support; the flag has no effect")
	}

	tm, err := c1api.NewC1TaskManager(
		ctx,
		cfg.clientID,
		cfg.clientSecret,
		cfg.tempDir,
		cfg.skipFullSync,
		cfg.externalResourceC1Z,
		cfg.externalResourceEntitlementIdFilter,
		cfg.externalResourceTraits,
		resources,
		cfg.syncResourceTypeIDs,
		cfg.workerCount,
		cfg.storageEngine,
		runner.taskConcurrency,
		keepPreviousSyncC1Z,
	)
	if err != nil {
		return nil, err
	}

	// Run the startup Hello handshake before handing control to the task loop.
	// Bootstrap blocks (with exponential backoff up to 5 minutes) on transient
	// failures and returns an error on ctx cancel or non-retryable responses
	// like bad credentials.
	cc, err := cw.C(ctx)
	if err != nil {
		return nil, fmt.Errorf("runner: failed to get connector client for startup Hello: %w", err)
	}
	if err := tm.Bootstrap(ctx, cc); err != nil {
		return nil, fmt.Errorf("runner: startup Hello failed: %w", err)
	}
	runner.tasks = tm

	// Start health check server if enabled (only for daemon mode)
	if cfg.healthCheckEnabled {
		healthCfg := healthcheck.Config{
			Enabled:     true,
			Port:        cfg.healthCheckPort,
			BindAddress: cfg.healthCheckBindAddress,
		}
		healthServer := healthcheck.NewServer(healthCfg, cw.C)
		if err := healthServer.Start(ctx); err != nil {
			return nil, fmt.Errorf("failed to start health check server: %w", err)
		}
		runner.healthServer = healthServer
	}

	cwReady = true
	return runner, nil
}

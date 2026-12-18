package backend

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/helpers"
	"github.com/dapr/durabletask-go/api/protos"
)

var emptyCompleteTaskResponse = &protos.CompleteTaskResponse{}

var errShuttingDown error = status.Error(codes.Canceled, "shutting down")

// streamOutboxSize bounds how many dispatched work items may queue behind a
// stream's in-flight Send before the dispatch loop blocks. It only needs to
// cover the dispatch-to-wire gap of one stream; backpressure past it lands on
// ss.ch and the shared queue as before.
const streamOutboxSize = 64

// defaultHealthPingInterval is how often an idle work item stream is sent a
// HealthPing when the worker advertised WORKER_CAPABILITY_HEALTH_PING. It sits
// below common proxy idle timeouts (60s on AWS ALB and nginx, 5m on Envoy).
const defaultHealthPingInterval = 30 * time.Second

type ExecuteOptions struct {
	PropagatedHistory *protos.PropagatedHistory
}

type Executor interface {
	ExecuteWorkflow(ctx context.Context, iid api.InstanceID, oldEvents []*protos.HistoryEvent, newEvents []*protos.HistoryEvent, opts ExecuteOptions) (*protos.WorkflowResponse, error)
	ExecuteActivity(ctx context.Context, iid api.InstanceID, e *protos.HistoryEvent, opts ExecuteOptions) (*protos.HistoryEvent, error)
	Shutdown(ctx context.Context) error
}

type grpcExecutor struct {
	protos.UnimplementedTaskHubSidecarServiceServer

	workItemQueue chan *protos.WorkItem
	// queueLock guards Shutdown's close of workItemQueue against the stream
	// teardown drains that requeue buffered items onto it: a send racing the
	// close would panic. Producers on the hot path do not take it; their
	// lifecycle is ordered by the callers.
	queueLock                sync.RWMutex
	queueClosed              bool
	pendingWorkflows         *pendingTasks
	pendingActivities        *pendingTasks
	streams                  *sync.Map // map[string]*streamState
	backend                  Backend
	logger                   Logger
	onWorkItemConnection     func(context.Context) error
	onWorkItemDisconnect     func(context.Context) error
	streamShutdownChan       <-chan any
	streamSendTimeout        *time.Duration
	healthPingInterval       time.Duration
	skipWaitForInstanceStart bool
	workflowSchedules        WorkflowScheduleHandler
}

type grpcExecutorOptions func(g *grpcExecutor)

// IsDurableTaskGrpcRequest returns true if the specified gRPC method name represents an operation
// that is compatible with the gRPC executor.
func IsDurableTaskGrpcRequest(fullMethodName string) bool {
	return strings.HasPrefix(fullMethodName, "/TaskHubSidecarService/")
}

// WithOnGetWorkItemsConnectionCallback allows the caller to get a notification when an external process connects over gRPC,
// and invokes the GetWorkItems operation.
// This can be useful for doing things like lazily auto-starting the task hub worker only when necessary.
func WithOnGetWorkItemsConnectionCallback(callback func(context.Context) error) grpcExecutorOptions {
	return func(g *grpcExecutor) {
		g.onWorkItemConnection = callback
	}
}

// WithOnGetWorkItemsDisconnectCallback allows the caller to get a notification when an external process
// disconnects from the GetWorkItems operation.
// This can be useful for doing things like shutting down the task hub worker when the client disconnects.
func WithOnGetWorkItemsDisconnectCallback(callback func(context.Context) error) grpcExecutorOptions {
	return func(g *grpcExecutor) {
		g.onWorkItemDisconnect = callback
	}
}

func WithStreamShutdownChannel(c <-chan any) grpcExecutorOptions {
	return func(g *grpcExecutor) {
		g.streamShutdownChan = c
	}
}

func WithStreamSendTimeout(d time.Duration) grpcExecutorOptions {
	return func(g *grpcExecutor) {
		g.streamSendTimeout = &d
	}
}

// WithHealthPingInterval sets how often a HealthPing is sent on work item
// streams whose worker advertised WORKER_CAPABILITY_HEALTH_PING. Non-positive
// values keep the default.
func WithHealthPingInterval(d time.Duration) grpcExecutorOptions {
	return func(g *grpcExecutor) {
		if d > 0 {
			g.healthPingInterval = d
		}
	}
}

func WithSkipWaitForInstanceStart() grpcExecutorOptions {
	return func(g *grpcExecutor) {
		g.skipWaitForInstanceStart = true
	}
}

func NewGrpcExecutor(be Backend, logger Logger, opts ...grpcExecutorOptions) (executor Executor, registerServerFn func(grpcServer grpc.ServiceRegistrar)) {
	grpcExecutor := &grpcExecutor{
		// Buffered: a turn dispatch must not rendezvous with a stream's
		// synchronous send loop. Unbuffered, every producer (holding its
		// actor turn upstream) parked until some stream finished its
		// in-flight delta rewrite plus gRPC send, capping cluster turn
		// dispatch at the streams' aggregate send rate and convoying
		// thousands of goroutines at high load. Items resting in the
		// buffer across a total stream outage are recovered by the same
		// turn-timeout retry path that covers a mid-send disconnect.
		workItemQueue:      make(chan *protos.WorkItem, 512),
		backend:            be,
		logger:             logger,
		pendingWorkflows:   newPendingTasks(),
		pendingActivities:  newPendingTasks(),
		streams:            &sync.Map{},
		healthPingInterval: defaultHealthPingInterval,
	}

	for _, opt := range opts {
		opt(grpcExecutor)
	}

	return grpcExecutor, func(grpcServer grpc.ServiceRegistrar) {
		protos.RegisterTaskHubSidecarServiceServer(grpcServer, grpcExecutor)
	}
}

// asyncWait arbitrates the single delivery of an asynchronously executed work
// item's result between the backend completion callback, the context watcher,
// and a dispatch failure. Whichever fires first wins; it also stops the
// context watcher and deregisters the backend callback.
type asyncWait struct {
	mu    sync.Mutex
	fired bool
	stop  func() bool
	dereg func()
}

func (a *asyncWait) setStop(stop func() bool) {
	a.mu.Lock()
	if a.fired {
		a.mu.Unlock()
		stop()
		return
	}
	a.stop = stop
	a.mu.Unlock()
}

func (a *asyncWait) setDeregister(dereg func()) {
	a.mu.Lock()
	if a.fired {
		a.mu.Unlock()
		dereg()
		return
	}
	a.dereg = dereg
	a.mu.Unlock()
}

// settle reports whether the caller won the race to deliver the result.
func (a *asyncWait) settle() bool {
	a.mu.Lock()
	if a.fired {
		a.mu.Unlock()
		return false
	}
	a.fired = true
	stop, dereg := a.stop, a.dereg
	a.mu.Unlock()
	if stop != nil {
		stop()
	}
	if dereg != nil {
		dereg()
	}
	return true
}

// canExecuteAsync reports that completions are always deliverable by
// callback: callback registration is part of the Backend contract, so the
// event-driven path is the only execution path.
func (g *grpcExecutor) canExecuteAsync() bool {
	return true
}

// executeWorkflowAsync is the event-driven form of ExecuteWorkflow. Instead of
// blocking until the workflow task completes, it registers done with the
// backend and returns once the work item is dispatched; done is invoked
// exactly once, with the same result ExecuteWorkflow would have returned, on
// the goroutine that delivers the completion, the cancellation, the context
// error, or the dispatch failure.
func (g *grpcExecutor) executeWorkflowAsync(ctx context.Context, iid api.InstanceID, oldEvents []*protos.HistoryEvent, newEvents []*protos.HistoryEvent, opts ExecuteOptions, done func(*protos.WorkflowResponse, string, error)) {

	req := &protos.WorkflowRequest{
		InstanceId:        string(iid),
		ExecutionId:       executionID(oldEvents, newEvents),
		PastEvents:        oldEvents,
		NewEvents:         newEvents,
		PropagatedHistory: opts.PropagatedHistory,
	}
	// The token correlates this dispatch with its response. A completion
	// echoing a different token belongs to a superseded dispatch of the same
	// instance (a duplicate forward delivery, or a response parked by an
	// aborted attempt): adopting it would commit a turn computed from older
	// history and strand the instance (the chaos-campaign janitor-livelock
	// class). Workers that do not echo tokens send an empty one and keep
	// today's behavior.
	token := uuid.NewString()
	workItem := &protos.WorkItem{
		Request: &protos.WorkItem_WorkflowRequest{
			WorkflowRequest: req,
		},
		CompletionToken: token,
	}

	wait := &asyncWait{}
	var untrack func()
	deliver := func(resp *protos.WorkflowResponse, err error) {
		if err == nil && resp.GetCompletionToken() != "" && resp.GetCompletionToken() != token {
			g.logger.Warnf("%s: discarding stale workflow task response (completion token mismatch); waiting for the current dispatch's response", iid)
			// The registration stays armed: the backend must only remove it
			// via the deregister closure (run when a delivery settles), never
			// on delivery itself, so the genuine response cannot race into an
			// unregistered window while a stale one is being discarded.
			return
		}
		if !wait.settle() {
			return
		}
		untrack()
		if err != nil {
			if errors.Is(err, api.ErrTaskCancelled) {
				done(nil, token, errors.New("operation aborted"))
				return
			}
			g.logger.Warnf("%s: failed before receiving workflow result", iid)
			done(nil, token, err)
			return
		}
		done(resp, token, nil)
	}
	untrack = g.pendingWorkflows.add(string(iid), workItem, iid, 0, func() {
		deliver(nil, api.ErrTaskCancelled)
	})

	wait.setStop(context.AfterFunc(ctx, func() {
		deliver(nil, ctx.Err())
	}))
	wait.setDeregister(g.backend.OnWorkflowTaskCompletion(req, deliver))
	if ctx.Err() != nil {
		return
	}

	if err := g.dispatchWorkflowWorkItem(ctx, iid, workItem); err != nil {
		g.logger.Warnf("%s: context canceled before dispatching workflow work item", iid)
		deliver(nil, fmt.Errorf("context canceled before dispatching workflow work item: %w", err))
	}
}

// executeActivityAsync is the event-driven form of ExecuteActivity, with the
// same contract as executeWorkflowAsync.
func (g *grpcExecutor) executeActivityAsync(ctx context.Context, iid api.InstanceID, e *protos.HistoryEvent, opts ExecuteOptions, done func(*protos.HistoryEvent, activityDispatch, error)) {

	key := GetActivityExecutionKey(string(iid), e.EventId)

	task := e.GetTaskScheduled()
	req := &protos.ActivityRequest{
		Name:               task.Name,
		Version:            task.Version,
		Input:              task.Input,
		WorkflowInstance:   &protos.WorkflowInstance{InstanceId: string(iid)},
		TaskId:             e.EventId,
		TaskExecutionId:    task.TaskExecutionId,
		ParentTraceContext: task.ParentTraceContext,
		PropagatedHistory:  opts.PropagatedHistory,
	}
	// Same stale-response guard as executeWorkflowAsync: a mismatched token
	// is another scheduling's response and must not settle this one. The
	// token is the scheduling's identity (see ActivitySchedulingID) followed
	// by a part of its own for this dispatch. A result from an earlier
	// attempt of the same TaskScheduled event (its host died, or its stream
	// dropped, before the response came back) settles the re-dispatch
	// instead of being discarded. A failure from an earlier attempt does
	// not: this dispatch's own execution is running and decides the task.
	scheduling := ActivitySchedulingID(e)
	token := scheduling + "/" + uuid.NewString()
	workItem := &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{
			ActivityRequest: req,
		},
		CompletionToken: token,
	}

	wait := &asyncWait{}
	var untrack func()
	deliver := func(resp *protos.ActivityResponse, err error) {
		if got := resp.GetCompletionToken(); err == nil && got != "" && got != token {
			// An earlier attempt of this scheduling may settle the task with
			// its result. Its failure may not: this attempt's own execution
			// is running and decides the task.
			i := strings.LastIndexByte(got, '/')
			if i < 0 || got[:i] != scheduling || resp.GetFailureDetails() != nil {
				g.logger.Warnf("%s/%s#%d: discarding activity response (completion token mismatch)", iid, task.Name, e.EventId)
				// Registration stays armed; see the workflow deliver above.
				return
			}
		}
		if !wait.settle() {
			return
		}
		// The token of the response the result was taken from, so that the
		// backend matches the result to the worker call that sent it. It is
		// an earlier attempt's token when that attempt settled the task.
		completionToken := token
		if got := resp.GetCompletionToken(); err == nil && got != "" {
			completionToken = got
		}
		dispatch := activityDispatch{
			completionToken:        completionToken,
			completionWaitsForSave: g.pendingActivities.completionWaitsForSave(workItem),
		}
		untrack()
		if err != nil {
			if errors.Is(err, api.ErrTaskCancelled) {
				done(nil, dispatch, errors.New("operation aborted"))
				return
			}
			g.logger.Warnf("%s/%s#%d: failed before receiving activity result", iid, task.Name, e.EventId)
			done(nil, dispatch, err)
			return
		}
		done(activityResponseEvent(e, task, resp), dispatch, nil)
	}
	untrack = g.pendingActivities.add(key, workItem, iid, e.EventId, func() {
		deliver(nil, api.ErrTaskCancelled)
	})

	wait.setStop(context.AfterFunc(ctx, func() {
		deliver(nil, ctx.Err())
	}))
	wait.setDeregister(g.backend.OnActivityCompletion(req, deliver))
	if ctx.Err() != nil {
		return
	}

	select {
	case <-ctx.Done():
		g.logger.Warnf("%s/%s#%d: context canceled before dispatching activity work item", iid, task.Name, e.EventId)
		deliver(nil, fmt.Errorf("context canceled before dispatching activity work item: %w", ctx.Err()))
	case g.workItemQueue <- workItem:
	}
}

// ExecuteWorkflow implements Executor
// executionID returns the execution ID of the run these events belong to,
// taken from the ExecutionStarted event. New events are scanned first so a
// recreated or continued-as-new run reports its own execution rather than a
// stale one. SDKs use this to discriminate schedulings across executions of
// the same instance ID (e.g. the .NET SDK seeds its deterministic
// TaskExecutionId derivation with it); without it, SDKs that derive
// deterministically fall back to the instance ID as the seed, and two
// executions of a recreated instance produce colliding TaskExecutionIds.
func executionID(oldEvents, newEvents []*protos.HistoryEvent) *wrapperspb.StringValue {
	for _, events := range [2][]*protos.HistoryEvent{newEvents, oldEvents} {
		for _, e := range events {
			if id := e.GetExecutionStarted().GetWorkflowInstance().GetExecutionId(); id != nil {
				return id
			}
		}
	}
	return nil
}

// ExecuteWorkflow implements Executor as a blocking wrapper over
// executeWorkflowAsync: the event-driven form is the single implementation
// of workflow dispatch and completion delivery.
func (executor *grpcExecutor) ExecuteWorkflow(ctx context.Context, iid api.InstanceID, oldEvents []*protos.HistoryEvent, newEvents []*protos.HistoryEvent, opts ExecuteOptions) (*protos.WorkflowResponse, error) {
	type result struct {
		resp *protos.WorkflowResponse
		err  error
	}
	resultCh := make(chan result, 1)
	executor.executeWorkflowAsync(ctx, iid, oldEvents, newEvents, opts, func(resp *protos.WorkflowResponse, _ string, err error) {
		resultCh <- result{resp: resp, err: err}
	})
	r := <-resultCh
	return r.resp, r.err
}

// ExecuteActivity implements Executor
func (executor *grpcExecutor) ExecuteActivity(ctx context.Context, iid api.InstanceID, e *protos.HistoryEvent, opts ExecuteOptions) (*protos.HistoryEvent, error) {
	type result struct {
		event *protos.HistoryEvent
		err   error
	}
	resultCh := make(chan result, 1)
	executor.executeActivityAsync(ctx, iid, e, opts, func(event *protos.HistoryEvent, _ activityDispatch, err error) {
		resultCh <- result{event: event, err: err}
	})
	r := <-resultCh
	return r.event, r.err
}

// activityResponseEvent maps an activity response onto the TaskFailed or
// TaskCompleted history event the workflow consumes.
func activityResponseEvent(e *protos.HistoryEvent, task *protos.TaskScheduledEvent, resp *protos.ActivityResponse) *protos.HistoryEvent {
	if failureDetails := resp.GetFailureDetails(); failureDetails != nil {
		return &protos.HistoryEvent{
			EventId:   -1,
			Timestamp: timestamppb.Now(),
			EventType: &protos.HistoryEvent_TaskFailed{
				TaskFailed: &protos.TaskFailedEvent{
					TaskScheduledId: resp.TaskId,
					TaskExecutionId: task.TaskExecutionId,
					FailureDetails:  failureDetails,
				},
			},
			Router: e.Router,
		}
	}
	return &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TaskCompleted{
			TaskCompleted: &protos.TaskCompletedEvent{
				TaskScheduledId: resp.TaskId,
				Result:          resp.Result,
				TaskExecutionId: task.TaskExecutionId,
			},
		},
		Router: e.Router,
	}
}

// ActivitySchedulingID returns the identity of one scheduling of an activity,
// that is, of one TaskScheduled event. The completion token of an activity
// dispatch starts with it, followed by a part of its own for the dispatch. It
// is a function of the scheduling, not of the dispatch attempt: every
// dispatch of one TaskScheduled event (a retry of its run-activity reminder, a
// re-dispatch by the next host after a crash, a janitor re-dispatch) has the
// same scheduling ID, so the result of an earlier attempt settles the task and
// the current attempt's own execution is not waited for. A failure of an
// earlier attempt does not settle the task. A later scheduling that re-uses
// the task ID under the same instance ID (an instance recreated under the same
// ID, a continued-as-new generation) carries another TaskExecutionId, or
// another timestamp when the SDK predates TaskExecutionId, so its scheduling
// ID differs and the stale-response guard discards the earlier scheduling's
// response as before.
//
// When the result of an earlier attempt settles the task, the execution that
// the current attempt started can still be running. The workflow then runs
// its next steps while that execution runs, so the side effects of that
// execution can occur after those of a later activity. Activities run at
// least once, and code that relies on the order of side effects between two
// activities must allow for this.
//
// A rerun copies the source run's execution ID and TaskExecutionId, so the
// timestamp, which the rerun resets, is the field that separates two reruns
// into the same instance ID.
//
// An event without a timestamp gets a new UUID on each call. The
// TaskExecutionId alone does not identify a run, because a rerun copies it.
// The runtime state applier sets a timestamp on every TaskScheduled event
// that it creates.
func ActivitySchedulingID(e *protos.HistoryEvent) string {
	stamp := e.GetTimestamp()
	if stamp == nil {
		return uuid.NewString()
	}
	return e.GetTaskScheduled().GetTaskExecutionId() + "@" + strconv.FormatInt(stamp.GetSeconds(), 10) + "." + strconv.FormatInt(int64(stamp.GetNanos()), 10)
}

// Shutdown implements Executor
func (g *grpcExecutor) Shutdown(ctx context.Context) error {
	// closing the work item queue is a signal for shutdown; the lock fences
	// stream-teardown drains, whose requeue onto a closed queue would panic
	// (they fall back to cancelling the task once queueClosed is set).
	g.queueLock.Lock()
	g.queueClosed = true
	close(g.workItemQueue)
	g.queueLock.Unlock()

	// Iterate through all pending items and close them to unblock the goroutines waiting on this
	for _, p := range g.pendingActivities.all() {
		err := g.backend.CancelActivityTask(ctx, p.instanceID, p.taskID)
		if err != nil {
			g.logger.Warnf("failed to cancel activity task: %v", err)
		}
	}
	for _, p := range g.pendingWorkflows.all() {
		err := g.backend.CancelWorkflowTask(ctx, p.instanceID)
		if err != nil {
			g.logger.Warnf("failed to cancel workflow task: %v", err)
		}
	}

	return nil
}

// cancelStreamTasks cancels the executions sent on streamID, whose
// responses can no longer arrive. Each is cancelled on its own, so another
// execution of the same task on a live stream is unaffected.
func (g *grpcExecutor) cancelStreamTasks(streamID string) {
	for _, cancel := range g.pendingActivities.onStream(streamID) {
		cancel()
	}
	for _, cancel := range g.pendingWorkflows.onStream(streamID) {
		cancel()
	}
}

// Hello implements protos.TaskHubSidecarServiceServer
func (*grpcExecutor) Hello(ctx context.Context, empty *emptypb.Empty) (*emptypb.Empty, error) {
	return empty, nil
}

// GetWorkItems implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) GetWorkItems(req *protos.GetWorkItemsRequest, stream protos.TaskHubSidecarService_GetWorkItemsServer) error {
	if md, ok := metadata.FromIncomingContext(stream.Context()); ok {
		g.logger.Infof("work item stream established by user-agent: %v", md.Get("user-agent"))
	}

	streamID := uuid.NewString()

	// Track per-stream state (advertised capabilities and, for stateful-history
	// workers, which instances this stream is warm for). Discarded on disconnect
	// so the next turn for those instances falls back to a full history send.
	ss := newStreamState(streamID, req)
	g.streams.Store(streamID, ss)
	// Registered before the registry delete so it runs after it (defers run
	// LIFO): by drain time the stream is unroutable, and the drain's send
	// lock waits out any producer that picked this owner before the removal,
	// so a single drain empties the buffer for good. Registered before the
	// connection callback below so a rejected connection also tears the
	// published stream down through the same path. Without the drain, items
	// routed into the affinity buffer but never pulled by the dispatch loop
	// would die with the stream: they carry no streamID yet, so the pending
	// cleanup below cannot cancel them, and the instance stalls with a
	// registered completion waiter that nothing ever settles.
	defer g.drainStreamBuffer(ss)
	defer g.streams.Delete(streamID)

	// There are some cases where the app may need to be notified when a client connects to fetch work items, like
	// for auto-starting the worker. The app also has an opportunity to set itself as unavailable by returning an error.
	if err := g.executeOnWorkItemConnection(stream.Context()); err != nil {
		message := "unable to establish work item stream at this time: " + err.Error()
		g.logger.Warn(message)

		if derr := g.executeOnWorkItemDisconnect(stream.Context()); derr != nil {
			g.logger.Warnf("error while disconnecting work item stream: %v", derr)
		}

		return status.Errorf(codes.Unavailable, "%s", message)
	}

	defer func() {
		g.cancelStreamTasks(streamID)
		if err := g.executeOnWorkItemDisconnect(stream.Context()); err != nil {
			g.logger.Warnf("error while disconnecting work item stream: %v", err)
		}
	}()

	// One writer goroutine per stream keeps gRPC's one-Send-at-a-time rule
	// while the dispatch loop below hands items off without waiting for the
	// send to drain (the outbox bounds how far dispatch runs ahead of the
	// wire). Per-instance ordering is enforced upstream by the actor turn
	// lock (at most one in-flight turn per instance), and the single writer
	// preserves FIFO within the stream regardless. A failed or timed-out
	// send surfaces on sendFailed, tearing the stream down so the disconnect
	// cleanup above recovers every pending item stamped with this stream,
	// exactly as the synchronous send path did.
	outCh := make(chan *protos.WorkItem, streamOutboxSize)
	sendFailed := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stream.Context().Done():
				return
			case wi := <-outCh:
				var timer *time.Timer
				if g.streamSendTimeout != nil {
					timer = time.AfterFunc(*g.streamSendTimeout, func() {
						select {
						case sendFailed <- errors.New("timed out while sending work item"):
						default:
						}
					})
				}
				err := stream.Send(wi)
				if timer != nil {
					timer.Stop()
				}
				if err != nil {
					select {
					case sendFailed <- err:
					default:
					}
					return
				}
			}
		}
	}()

	// The worker client invokes this method, which streams back work-items as they arrive.
	// Items reach this stream either by affinity (its own ss.ch) or off the shared queue
	// (work not pinned to a warm stream, plus all activities).
	var healthPingC <-chan time.Time
	if ss.healthPing {
		ticker := time.NewTicker(g.healthPingInterval)
		defer ticker.Stop()
		healthPingC = ticker.C
	}

	for {
		// Prefer one affinity item per pass: the select below picks randomly
		// among ready cases, which would let the shared queue starve a warm
		// turn parked on ss.ch into spilling to a full-history resend
		// elsewhere. One item, not a full drain: an unbounded drain would let
		// sustained affinity traffic monopolize the loop and starve the
		// shared queue, which is the only path activities travel.
		select {
		case wi := <-ss.ch:
			if err := g.dispatchToStream(stream, streamID, ss, wi, outCh, sendFailed); err != nil {
				return err
			}
		default:
		}

		select {
		case <-stream.Context().Done():
			g.logger.Info("work item stream closed")
			return nil
		case err := <-sendFailed:
			g.logger.Errorf("encountered an error while sending work item: %v", err)
			return err
		case wi := <-ss.ch:
			if err := g.dispatchToStream(stream, streamID, ss, wi, outCh, sendFailed); err != nil {
				return err
			}
		case wi, ok := <-g.workItemQueue:
			if !ok {
				continue
			}
			if err := g.dispatchToStream(stream, streamID, ss, wi, outCh, sendFailed); err != nil {
				return err
			}
		case <-healthPingC:
			// A full outbox means the stream is busy, so the ping is not needed.
			select {
			case outCh <- &protos.WorkItem{Request: &protos.WorkItem_HealthPing{HealthPing: &protos.HealthPing{}}}:
			default:
			}
		case <-g.streamShutdownChan:
			return errShuttingDown
		}
	}
}

// dispatchToStream stamps the owning stream on the pending item, applies the
// stateful-history delta rewrite when the receiving stream is warm for the instance, and
// sends the work item. It runs for items arriving by affinity (ss.ch) or off the shared
// queue, so the same stream that physically sends an item is the one recorded for
// disconnect cleanup and the one whose warm set governs the delta decision.
func (g *grpcExecutor) dispatchToStream(
	stream protos.TaskHubSidecarService_GetWorkItemsServer,
	streamID string,
	ss *streamState,
	wi *protos.WorkItem,
	outCh chan *protos.WorkItem,
	sendFailed chan error,
) error {
	switch x := wi.Request.(type) {
	case *protos.WorkItem_WorkflowRequest:
		g.pendingWorkflows.dispatched(wi, streamID)
		// If this stream retains instance history between turns, omit the
		// committed history prefix it already holds and send only the delta.
		ss.applyStatefulHistory(x.WorkflowRequest)
	case *protos.WorkItem_ActivityRequest:
		// An activity item can settle while it waits in the queue, for
		// example on the response of an earlier attempt of its scheduling, or
		// when its context ends. Nothing waits for its execution any more,
		// so it is not sent.
		if !g.pendingActivities.dispatched(wi, streamID) {
			return nil
		}
		g.pendingActivities.setCompletionWaitsForSave(wi, ss.activityCompletionWaitsForSave)
	}

	if err := g.sendWorkItem(stream, wi, outCh, sendFailed); err != nil {
		g.logger.Errorf("encountered an error while sending work item: %v", err)
		return err
	}
	return nil
}

// sendWorkItem hands the work item to the stream's writer goroutine and
// returns once it is queued: sends are pipelined, so dispatch does not
// rendezvous with the wire.
func (g *grpcExecutor) sendWorkItem(stream protos.TaskHubSidecarService_GetWorkItemsServer, wi *protos.WorkItem,
	outCh chan *protos.WorkItem, sendFailed chan error,
) error {
	select {
	case <-stream.Context().Done():
		return stream.Context().Err()
	case err := <-sendFailed:
		return err
	case outCh <- wi:
		return nil
	}
}

func (g *grpcExecutor) executeOnWorkItemConnection(ctx context.Context) error {
	if callback := g.onWorkItemConnection; callback != nil {
		if err := callback(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (g *grpcExecutor) executeOnWorkItemDisconnect(ctx context.Context) error {
	if callback := g.onWorkItemDisconnect; callback != nil {
		if err := callback(ctx); err != nil {
			return err
		}
	}
	return nil
}

// CompleteWorkflowTask implements protos.TaskHubSidecarServiceServer.
func (g *grpcExecutor) CompleteWorkflowTask(ctx context.Context, res *protos.WorkflowResponse) (*protos.CompleteTaskResponse, error) {
	return emptyCompleteTaskResponse, g.backend.CompleteWorkflowTask(ctx, res)
}

// CompleteOrchestratorTask implements the deprecated protos.TaskHubSidecarServiceServer method.
// Deprecated: Use CompleteWorkflowTask instead.
func (g *grpcExecutor) CompleteOrchestratorTask(ctx context.Context, res *protos.WorkflowResponse) (*protos.CompleteTaskResponse, error) {
	return g.CompleteWorkflowTask(ctx, res)
}

// CompleteActivityTask implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) CompleteActivityTask(ctx context.Context, res *protos.ActivityResponse) (*protos.CompleteTaskResponse, error) {
	return emptyCompleteTaskResponse, g.backend.CompleteActivityTask(ctx, res)
}

func GetActivityExecutionKey(iid string, taskID int32) string {
	return iid + "/" + strconv.FormatInt(int64(taskID), 10)
}

// GetInstance implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) GetInstance(ctx context.Context, req *protos.GetInstanceRequest) (*protos.GetInstanceResponse, error) {
	metadata, err := g.backend.GetWorkflowMetadata(ctx, api.InstanceID(req.InstanceId), req.GetRouter())
	if err != nil {
		if errors.Is(err, api.ErrInstanceNotFound) {
			return &protos.GetInstanceResponse{Exists: false}, nil
		}
		return nil, err
	}

	if metadata == nil {
		return &protos.GetInstanceResponse{Exists: false}, nil
	}

	return createGetInstanceResponse(req, metadata), nil
}

// PurgeInstances implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) PurgeInstances(ctx context.Context, req *protos.PurgeInstancesRequest) (*protos.PurgeInstancesResponse, error) {
	if req.GetPurgeInstanceFilter() != nil {
		return nil, errors.New("multi-instance purge is not implemented")
	}
	count, err := purgeWorkflowState(ctx, g.backend, api.InstanceID(req.GetInstanceId()), req.GetRouter(), req.Recursive, req.GetForce())
	resp := &protos.PurgeInstancesResponse{DeletedInstanceCount: int32(count)}
	if err != nil {
		return resp, fmt.Errorf("failed to purge workflow state: %w", err)
	}

	return resp, nil
}

// RaiseEvent implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) RaiseEvent(ctx context.Context, req *protos.RaiseEventRequest) (*protos.RaiseEventResponse, error) {
	e := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_EventRaised{
			EventRaised: &protos.EventRaisedEvent{Name: req.Name, Input: req.Input},
		},
		Router: req.GetRouter(),
	}
	staged, err := isStaged(g.backend.AddNewWorkflowEvent(ctx, api.InstanceID(req.InstanceId), e))
	if err != nil {
		return nil, err
	}

	return &protos.RaiseEventResponse{Staged: staged}, nil
}

// StartInstance implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) StartInstance(ctx context.Context, req *protos.CreateInstanceRequest) (*protos.CreateInstanceResponse, error) {
	if err := api.ValidatePriority(req.GetPriority()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.ParentTraceContext != nil {
		var err error
		ctx, err = helpers.ContextFromTraceContext(ctx, req.ParentTraceContext)
		if err != nil {
			return nil, err
		}
	}

	instanceID := req.InstanceId
	ctx, span := helpers.StartNewCreateWorkflowSpan(ctx, req.Name, req.Version.GetValue(), instanceID)
	defer span.End()

	e := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name:  req.Name,
				Input: req.Input,
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  instanceID,
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
				ParentTraceContext:      helpers.TraceContextFromSpan(span),
				ScheduledStartTimestamp: req.ScheduledStartTimestamp,
				Priority:                proto.CloneOf(req.GetPriority()),
				Tags:                    maps.Clone(req.GetTags()),
				Ordering:                req.GetOrdering(),
			},
		},
		Router: req.GetRouter(),
	}
	staged, err := isStaged(g.backend.CreateWorkflowInstance(ctx, &CreateWorkflowInstanceRequest{
		StartEvent:              e,
		EnforceUniqueInstanceId: req.EnforceUniqueInstanceId,
	}))
	if err != nil {
		if errors.Is(err, api.ErrDuplicateInstance) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		}
		return nil, fmt.Errorf("failed to create workflow instance: %w", err)
	}

	if req.ScheduledStartTimestamp == nil && req.GetOrdering() == nil && !g.skipWaitForInstanceStart && !staged {
		_, err := g.WaitForInstanceStart(ctx, &protos.GetInstanceRequest{InstanceId: instanceID, Router: req.GetRouter()})
		if err != nil {
			return nil, err
		}
	}

	return &protos.CreateInstanceResponse{InstanceId: instanceID, Staged: staged}, nil
}

// RerunWorkflowFromEvent reruns a workflow from a specific event ID of some
// source instance ID. If not given, a random new instance ID will be
// generated and returned. Can optionally give a new input to the target
// event ID to rerun from.
func (g *grpcExecutor) RerunWorkflowFromEvent(ctx context.Context, req *protos.RerunWorkflowFromEventRequest) (*protos.RerunWorkflowFromEventResponse, error) {
	newInstanceID, err := g.backend.RerunWorkflowFromEvent(ctx, req)
	staged, err := isStaged(err)
	if err != nil {
		return nil, err
	}

	if !staged {
		_, err = g.WaitForInstanceStart(ctx, &protos.GetInstanceRequest{InstanceId: newInstanceID.String(), Router: req.GetRouter()})
		if err != nil {
			return nil, err
		}
	}

	return &protos.RerunWorkflowFromEventResponse{NewInstanceID: newInstanceID.String(), Staged: staged}, nil
}

func (g *grpcExecutor) ListInstanceIDs(ctx context.Context, req *protos.ListInstanceIDsRequest) (*protos.ListInstanceIDsResponse, error) {
	return g.backend.ListInstanceIDs(ctx, req)
}

func (g *grpcExecutor) GetInstanceHistory(ctx context.Context, req *protos.GetInstanceHistoryRequest) (*protos.GetInstanceHistoryResponse, error) {
	return g.backend.GetInstanceHistory(ctx, req)
}

// TerminateInstance implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) TerminateInstance(ctx context.Context, req *protos.TerminateRequest) (*protos.TerminateResponse, error) {
	e := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_ExecutionTerminated{
			ExecutionTerminated: &protos.ExecutionTerminatedEvent{
				Input:   req.Output,
				Recurse: req.Recursive,
			},
		},
		Router: req.GetRouter(),
	}
	staged, err := isStaged(g.backend.AddNewWorkflowEvent(ctx, api.InstanceID(req.InstanceId), e))
	if err != nil {
		return nil, fmt.Errorf("failed to submit termination request: %w", err)
	}
	if staged {
		return &protos.TerminateResponse{Staged: true}, nil
	}

	_, err = g.WaitForInstanceCompletion(ctx, &protos.GetInstanceRequest{InstanceId: req.InstanceId, Router: req.GetRouter()})

	return &protos.TerminateResponse{}, err
}

// SuspendInstance implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) SuspendInstance(ctx context.Context, req *protos.SuspendRequest) (*protos.SuspendResponse, error) {
	var input *wrapperspb.StringValue
	if req.Reason.GetValue() != "" {
		input = wrapperspb.String(req.Reason.GetValue())
	}
	e := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionSuspended{
			ExecutionSuspended: &protos.ExecutionSuspendedEvent{
				Input: input,
			},
		},
		Router: req.GetRouter(),
	}
	staged, err := isStaged(g.backend.AddNewWorkflowEvent(ctx, api.InstanceID(req.InstanceId), e))
	if err != nil {
		return nil, err
	}
	if staged {
		return &protos.SuspendResponse{Staged: true}, nil
	}

	_, err = g.waitForInstance(ctx, &protos.GetInstanceRequest{
		InstanceId: req.InstanceId,
		Router:     req.GetRouter(),
	}, func(metadata *WorkflowMetadata) bool {
		return metadata.RuntimeStatus == protos.OrchestrationStatus_ORCHESTRATION_STATUS_SUSPENDED ||
			api.WorkflowMetadataIsComplete(metadata)
	})

	return &protos.SuspendResponse{}, err
}

// ResumeInstance implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) ResumeInstance(ctx context.Context, req *protos.ResumeRequest) (*protos.ResumeResponse, error) {
	var input *wrapperspb.StringValue
	if req.Reason.GetValue() != "" {
		input = wrapperspb.String(req.Reason.GetValue())
	}
	e := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionResumed{
			ExecutionResumed: &protos.ExecutionResumedEvent{
				Input: input,
			},
		},
		Router: req.GetRouter(),
	}
	staged, err := isStaged(g.backend.AddNewWorkflowEvent(ctx, api.InstanceID(req.InstanceId), e))
	if err != nil {
		return nil, err
	}
	if staged {
		return &protos.ResumeResponse{Staged: true}, nil
	}

	_, err = g.waitForInstance(ctx, &protos.GetInstanceRequest{
		InstanceId: req.InstanceId,
		Router:     req.GetRouter(),
	}, func(metadata *WorkflowMetadata) bool {
		return metadata.RuntimeStatus == protos.OrchestrationStatus_ORCHESTRATION_STATUS_RUNNING ||
			api.WorkflowMetadataIsComplete(metadata)
	})

	return &protos.ResumeResponse{}, err
}

// WaitForInstanceCompletion implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) WaitForInstanceCompletion(ctx context.Context, req *protos.GetInstanceRequest) (*protos.GetInstanceResponse, error) {
	return g.waitForInstance(ctx, req, api.WorkflowMetadataIsComplete)
}

// WaitForInstanceStart implements protos.TaskHubSidecarServiceServer
func (g *grpcExecutor) WaitForInstanceStart(ctx context.Context, req *protos.GetInstanceRequest) (*protos.GetInstanceResponse, error) {
	return g.waitForInstance(ctx, req, func(m *WorkflowMetadata) bool {
		return m.RuntimeStatus != protos.OrchestrationStatus_ORCHESTRATION_STATUS_PENDING
	})
}

func (g *grpcExecutor) waitForInstance(ctx context.Context, req *protos.GetInstanceRequest, condition func(*WorkflowMetadata) bool) (*protos.GetInstanceResponse, error) {
	iid := api.InstanceID(req.InstanceId)

	var metadata *protos.WorkflowMetadata
	err := g.backend.WatchWorkflowRuntimeStatus(ctx, iid, req.GetRouter(), func(m *WorkflowMetadata) bool {
		metadata = m
		return condition(m)
	})
	if err != nil {
		return nil, err
	}

	if metadata == nil {
		return &protos.GetInstanceResponse{Exists: false}, nil
	}

	return createGetInstanceResponse(req, metadata), nil
}

func createGetInstanceResponse(req *protos.GetInstanceRequest, metadata *WorkflowMetadata) *protos.GetInstanceResponse {
	state := &protos.WorkflowState{
		InstanceId:           req.InstanceId,
		Name:                 metadata.Name,
		WorkflowStatus:       metadata.RuntimeStatus,
		CreatedTimestamp:     metadata.CreatedAt,
		LastUpdatedTimestamp: metadata.LastUpdatedAt,
		CompletedTimestamp:   metadata.CompletedAt,
		Version:              metadata.Version,
		StartedAt:            metadata.StartedAt,
	}

	if metadata.ParentInstanceId != "" {
		state.ParentInstanceId = wrapperspb.String(metadata.ParentInstanceId)
		state.ParentAppId = metadata.ParentAppId
	}

	if req.GetInputsAndOutputs {
		state.Input = metadata.Input
		state.CustomStatus = metadata.CustomStatus
		state.Output = metadata.Output
		state.FailureDetails = metadata.FailureDetails
	}

	return &protos.GetInstanceResponse{Exists: true, WorkflowState: state}
}

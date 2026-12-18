package backend

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend/runtimestate"
)

// heldExecutor stands in for the gRPC executor while the worker holds the
// workflow's turn: it never gets a response, and, as the gRPC executor does,
// it delivers the context's error once the context it was given ends.
type heldExecutor struct {
	WorkflowExecutor
	dispatched chan api.InstanceID
}

func (e *heldExecutor) canExecuteAsync() bool { return true }

func (e *heldExecutor) executeWorkflowAsync(ctx context.Context, iid api.InstanceID, _ []*protos.HistoryEvent, _ []*protos.HistoryEvent, _ ExecuteOptions, done func(*protos.WorkflowResponse, error)) {
	context.AfterFunc(ctx, func() {
		done(nil, ctx.Err())
	})
	e.dispatched <- iid
}

func newContextProcessor(executor WorkflowExecutor) *workflowProcessor {
	return &workflowProcessor{
		executor: executor,
		logger:   DefaultLogger(),
		applier:  runtimestate.NewApplier("testapp", ""),
	}
}

func newContextWorkItem(t *testing.T, id string, ctx context.Context) *WorkflowWorkItem {
	t.Helper()
	state := runtimestate.NewWorkflowRuntimeState(id, nil, nil)
	started := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "MyOrch",
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  id,
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
			},
		},
	}
	require.NoError(t, runtimestate.AddEvent(state, started))
	return &WorkflowWorkItem{
		InstanceID: api.InstanceID(id),
		NewEvents:  []*protos.HistoryEvent{started},
		State:      state,
		Context:    ctx,
	}
}

// completingExecutor completes every turn at once.
type completingExecutor struct {
	WorkflowExecutor
}

func (e *completingExecutor) canExecuteAsync() bool { return true }

func (e *completingExecutor) executeWorkflowAsync(_ context.Context, _ api.InstanceID, _ []*protos.HistoryEvent, _ []*protos.HistoryEvent, _ ExecuteOptions, done func(*protos.WorkflowResponse, error)) {
	done(&protos.WorkflowResponse{Actions: []*protos.WorkflowAction{{
		Id: 0,
		WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
			CompleteWorkflow: &protos.CompleteWorkflowAction{WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED},
		},
	}}}, nil)
}

// Test_workItemContextEndsHeldTurn: the backend's turn ends while the worker
// holds the workflow's turn, as when the workflow's key moves to another
// host. The processor stops waiting, and the work item is done, with an error,
// so its slot is freed.
func Test_workItemContextEndsHeldTurn(t *testing.T) {
	t.Parallel()

	executor := &heldExecutor{dispatched: make(chan api.InstanceID, 1)}
	wictx, end := context.WithCancel(context.Background())
	defer end()
	wi := newContextWorkItem(t, "wf-held", wictx)

	done := make(chan error, 1)
	newContextProcessor(executor).ProcessWorkItemAsync(t.Context(), wi, func(err error) { done <- err })
	<-executor.dispatched

	select {
	case err := <-done:
		require.Failf(t, "the work item was done before its turn ended", "%v", err)
	case <-time.After(100 * time.Millisecond):
	}

	end()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, errWorkItemEnded)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the work item was not done once its turn ended")
	}
}

// Test_workItemContextEndedBeforeDispatch: the backend's turn ended before the
// processor took the work item. It is done at once.
func Test_workItemContextEndedBeforeDispatch(t *testing.T) {
	t.Parallel()

	executor := &heldExecutor{dispatched: make(chan api.InstanceID, 1)}
	wictx, end := context.WithCancel(context.Background())
	end()
	wi := newContextWorkItem(t, "wf-ended", wictx)

	done := make(chan error, 1)
	newContextProcessor(executor).ProcessWorkItemAsync(t.Context(), wi, func(err error) { done <- err })
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, errWorkItemEnded)
	case <-time.After(5 * time.Second):
		require.Fail(t, "a work item whose turn had ended was not done")
	}
	select {
	case id := <-executor.dispatched:
		require.Failf(t, "a work item whose turn had ended was sent to the worker", "%s", id)
	case <-time.After(100 * time.Millisecond):
	}
}

// Test_workItemContextKeepsProcessorContext: the processor's own context still
// ends a held turn when the work item's context does not.
func Test_workItemContextKeepsProcessorContext(t *testing.T) {
	t.Parallel()

	executor := &heldExecutor{dispatched: make(chan api.InstanceID, 1)}
	wi := newContextWorkItem(t, "wf-engine", context.Background())
	ctx, stop := context.WithCancel(t.Context())

	done := make(chan error, 1)
	newContextProcessor(executor).ProcessWorkItemAsync(ctx, wi, func(err error) { done <- err })
	<-executor.dispatched
	stop()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, errWorkItemEnded, "the processor's own end was taken for the turn's")
	case <-time.After(5 * time.Second):
		require.Fail(t, "the processor's context no longer ends a held turn")
	}
}

// Test_workItemContextAfterResult: the worker's result arrives first, and the
// backend's turn ends after. The work item is done once, without an error.
func Test_workItemContextAfterResult(t *testing.T) {
	t.Parallel()

	executor := &completingExecutor{}
	wictx, end := context.WithCancel(context.Background())
	wi := newContextWorkItem(t, "wf-result", wictx)

	var calls atomic.Int32
	done := make(chan error, 2)
	newContextProcessor(executor).ProcessWorkItemAsync(t.Context(), wi, func(err error) {
		calls.Add(1)
		done <- err
	})
	require.NoError(t, <-done)

	end()
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load(), "the end of the turn finished the work item again")
}

// heldProcessor serves work items from a channel and processes them with a
// workflow processor whose executor holds every turn, counting the work
// items it abandoned.
type heldProcessor struct {
	*workflowProcessor
	items     chan *WorkflowWorkItem
	lock      sync.Mutex
	abandoned []api.InstanceID
}

func (p *heldProcessor) NextWorkItem(ctx context.Context) (*WorkflowWorkItem, error) {
	select {
	case wi := <-p.items:
		return wi, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *heldProcessor) AbandonWorkItem(_ context.Context, wi *WorkflowWorkItem) error {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.abandoned = append(p.abandoned, wi.InstanceID)
	return nil
}

func (p *heldProcessor) CompleteWorkItem(context.Context, *WorkflowWorkItem) error { return nil }

// Test_workItemContextFreesWorkerSlot: a worker with one slot holds a turn,
// and the backend's turn for it ends, as when its key moves. The slot is
// freed, and the next work item is dispatched, while the worker still holds
// the first turn.
func Test_workItemContextFreesWorkerSlot(t *testing.T) {
	t.Parallel()

	executor := &heldExecutor{dispatched: make(chan api.InstanceID, 2)}
	p := &heldProcessor{
		workflowProcessor: newContextProcessor(executor),
		items:             make(chan *WorkflowWorkItem),
	}
	w := NewTaskWorker[*WorkflowWorkItem](p, DefaultLogger(), WithMaxParallelism(1))
	ctx, stop := context.WithCancel(t.Context())
	w.Start(ctx)
	t.Cleanup(func() {
		stop()
		w.StopAndDrain()
	})

	moved, move := context.WithCancel(context.Background())
	defer move()
	p.items <- newContextWorkItem(t, "wf-moved", moved)
	require.Equal(t, api.InstanceID("wf-moved"), <-executor.dispatched)

	next := newContextWorkItem(t, "wf-next", context.Background())
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		select {
		case p.items <- next:
		case <-ctx.Done():
		}
	}()

	move()
	select {
	case id := <-executor.dispatched:
		assert.Equal(t, api.InstanceID("wf-next"), id)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the slot of a turn that ended was not freed")
	}
	<-sent

	p.lock.Lock()
	defer p.lock.Unlock()
	assert.Equal(t, []api.InstanceID{"wf-moved"}, p.abandoned)
}

// failingExecutor fails every turn with err once the turn's work item
// context ended, as an executor whose own error races the end would.
type failingExecutor struct {
	WorkflowExecutor
	wictx context.Context
	err   error
}

func (e *failingExecutor) canExecuteAsync() bool { return true }

func (e *failingExecutor) executeWorkflowAsync(_ context.Context, _ api.InstanceID, _ []*protos.HistoryEvent, _ []*protos.HistoryEvent, _ ExecuteOptions, done func(*protos.WorkflowResponse, error)) {
	go func() {
		<-e.wictx.Done()
		done(nil, e.err)
	}()
}

// Test_workItemContextKeepsOtherErrors: the turn fails with an error of its
// own just as the backend's turn ends. The error is not taken for the end of
// the turn, and stays a failure.
func Test_workItemContextKeepsOtherErrors(t *testing.T) {
	t.Parallel()

	wictx, end := context.WithCancel(context.Background())
	boom := errors.New("boom")
	wi := newContextWorkItem(t, "wf-boom", wictx)

	done := make(chan error, 1)
	newContextProcessor(&failingExecutor{wictx: wictx, err: boom}).ProcessWorkItemAsync(t.Context(), wi, func(err error) { done <- err })
	end()
	select {
	case err := <-done:
		require.ErrorIs(t, err, boom)
		require.NotErrorIs(t, err, errWorkItemEnded, "a failure was taken for the end of the turn")
	case <-time.After(5 * time.Second):
		require.Fail(t, "the work item was not done")
	}
}

// warnLogger records the warnings logged.
type warnLogger struct {
	Logger
	lock  sync.Mutex
	warns []string
}

func (l *warnLogger) Warnf(format string, v ...any) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.warns = append(l.warns, fmt.Sprintf(format, v...))
}

func (l *warnLogger) warnings() []string {
	l.lock.Lock()
	defer l.lock.Unlock()
	return append([]string(nil), l.warns...)
}

// noopCallbackBackend registers completion callbacks and never calls them.
type noopCallbackBackend struct {
	Backend
}

func (noopCallbackBackend) OnWorkflowTaskCompletion(*protos.WorkflowRequest, func(*protos.WorkflowResponse, error)) func() {
	return func() {}
}

// Test_workItemContextEndLoggedAtDebug: the gRPC executor's turn ends because
// the work item's own context ended, after the dispatch or while the dispatch
// waits for a stream. That is expected: no warning is logged. A turn the
// engine itself stops still logs one.
func Test_workItemContextEndLoggedAtDebug(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		// queue is the room in the work item queue: none keeps the dispatch
		// waiting for a stream.
		queue int
		// engine ends the engine's context rather than the work item's.
		engine bool
		warns  bool
	}{
		"turn ends after the dispatch":  {queue: 1},
		"turn ends during the dispatch": {queue: 0},
		"engine stops":                  {queue: 1, engine: true, warns: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			logger := &warnLogger{Logger: DefaultLogger()}
			g := &grpcExecutor{
				workItemQueue:     make(chan *protos.WorkItem, tc.queue),
				pendingWorkflows:  newPendingTasks(),
				pendingActivities: newPendingTasks(),
				streams:           &sync.Map{},
				backend:           noopCallbackBackend{},
				logger:            logger,
			}
			engine, stopEngine := context.WithCancel(t.Context())
			defer stopEngine()
			wictx, end := context.WithCancel(context.Background())
			defer end()
			ctx, stop := withWorkItemContext(engine, wictx)
			defer stop()

			done := make(chan error, 1)
			go g.executeWorkflowAsync(ctx, "wf-log", nil, nil, ExecuteOptions{}, func(_ *protos.WorkflowResponse, err error) {
				done <- err
			})
			time.Sleep(50 * time.Millisecond)
			if tc.engine {
				stopEngine()
			} else {
				end()
			}
			select {
			case err := <-done:
				require.Error(t, err)
			case <-time.After(5 * time.Second):
				require.Fail(t, "the turn did not end")
			}
			if tc.warns {
				assert.NotEmpty(t, logger.warnings())
			} else {
				assert.Empty(t, logger.warnings(), "an expected end of the turn was logged as a warning")
			}
		})
	}
}

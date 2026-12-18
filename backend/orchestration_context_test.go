package backend

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend/runtimestate"
)

// heldExecutor stands in for the gRPC executor while the worker holds the
// workflow's turn: it never gets a response, and, as the gRPC executor does,
// it delivers the context's error once the context it was given ends.
type heldExecutor struct {
	Executor
	dispatched chan api.InstanceID
}

func (e *heldExecutor) canExecuteAsync() bool { return true }

func (e *heldExecutor) executeWorkflowAsync(ctx context.Context, iid api.InstanceID, _ []*protos.HistoryEvent, _ []*protos.HistoryEvent, _ ExecuteOptions, done func(*protos.WorkflowResponse, string, error)) {
	context.AfterFunc(ctx, func() {
		done(nil, "held", ctx.Err())
	})
	e.dispatched <- iid
}

func newContextProcessor(executor Executor) *workflowProcessor {
	return &workflowProcessor{
		executor: executor,
		logger:   DefaultLogger(),
		applier:  runtimestate.NewApplier("testapp", ""),
	}
}

func newContextWorkItem(t *testing.T, id string, ctx context.Context) *WorkflowWorkItem {
	t.Helper()
	_, wi := newTokenTurn(t, nil, nil)
	wi.InstanceID = api.InstanceID(id)
	wi.Context = ctx
	return wi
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

	completed := &protos.WorkflowResponse{Actions: completeAction(protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED)}
	executor := &dispatchExecutor{async: true, responses: []*protos.WorkflowResponse{completed}}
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
	Executor
	wictx context.Context
	err   error
}

func (e *failingExecutor) canExecuteAsync() bool { return true }

func (e *failingExecutor) executeWorkflowAsync(_ context.Context, _ api.InstanceID, _ []*protos.HistoryEvent, _ []*protos.HistoryEvent, _ ExecuteOptions, done func(*protos.WorkflowResponse, string, error)) {
	go func() {
		<-e.wictx.Done()
		done(nil, "failed", e.err)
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

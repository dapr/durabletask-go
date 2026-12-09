package backend

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dapr/durabletask-go/api/protos"
)

type blockingCallbackBackend struct {
	Backend
	registering chan struct{}
	release     chan struct{}
}

func (b *blockingCallbackBackend) block() func() {
	close(b.registering)
	<-b.release
	return func() {}
}

func (b *blockingCallbackBackend) OnWorkflowTaskCompletion(*protos.WorkflowRequest, func(*protos.WorkflowResponse, error)) func() {
	return b.block()
}

func (b *blockingCallbackBackend) OnActivityCompletion(*protos.ActivityRequest, func(*protos.ActivityResponse, error)) func() {
	return b.block()
}

// A cancelled context must settle the wait while the backend is still
// registering the completion callback, and nothing is dispatched once
// registration returns.
func Test_executeAsync_cancelDuringRegistration(t *testing.T) {
	tests := map[string]func(*grpcExecutor, context.Context, func(error)){
		"workflow": func(g *grpcExecutor, ctx context.Context, done func(error)) {
			g.executeWorkflowAsync(ctx, "wf1", nil, nil, ExecuteOptions{}, func(_ *protos.WorkflowResponse, _ string, err error) {
				done(err)
			})
		},
		"activity": func(g *grpcExecutor, ctx context.Context, done func(error)) {
			e := &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskScheduled{
				TaskScheduled: &protos.TaskScheduledEvent{Name: "act"},
			}}
			g.executeActivityAsync(ctx, "wf1", e, ExecuteOptions{}, func(_ *protos.HistoryEvent, _ activityDispatch, err error) {
				done(err)
			})
		},
	}

	for name, execute := range tests {
		t.Run(name, func(t *testing.T) {
			be := &blockingCallbackBackend{
				registering: make(chan struct{}),
				release:     make(chan struct{}),
			}
			g := &grpcExecutor{
				workItemQueue:     make(chan *protos.WorkItem, 1),
				pendingWorkflows:  newPendingTasks(),
				pendingActivities: newPendingTasks(),
				streams:           &sync.Map{},
				backend:           be,
				logger:            DefaultLogger(),
			}

			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			errCh := make(chan error, 1)
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				execute(g, ctx, func(err error) { errCh <- err })
			}()

			<-be.registering
			cancel()

			select {
			case err := <-errCh:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				require.Fail(t, "the wait did not settle while registration was blocked")
			}

			close(be.release)
			<-returned
			select {
			case wi := <-g.workItemQueue:
				require.Failf(t, "work item dispatched after cancellation", "%v", wi)
			default:
			}
		})
	}
}

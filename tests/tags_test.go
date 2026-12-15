package tests

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/runtimestate"
	"github.com/dapr/durabletask-go/tests/mocks"
)

// scheduled returns the ExecutionStarted event the in-process client hands
// the backend for a start with opts.
func scheduled(t *testing.T, opts ...api.NewWorkflowOptions) *protos.ExecutionStartedEvent {
	t.Helper()
	be := mocks.NewBackend(t)
	var started *protos.ExecutionStartedEvent
	be.EXPECT().CreateWorkflowInstance(mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, req *protos.CreateWorkflowInstanceRequest) error {
			started = req.GetStartEvent().GetExecutionStarted()
			return nil
		}).Once()

	_, err := backend.NewTaskHubClient(be).ScheduleNewWorkflow(context.Background(), "Tagged", opts...)
	require.NoError(t, err)
	require.NotNil(t, started)
	return started
}

func Test_TaskHubClient_StartKeepsTags(t *testing.T) {
	tags := map[string]string{"owner": "user-1", "team": "a"}
	started := scheduled(t, api.WithTags(tags))

	assert.Equal(t, tags, started.GetTags())

	tags["owner"] = "changed"
	assert.Equal(t, "user-1", started.GetTags()["owner"], "the event holds a copy of the caller's tags")
}

func Test_TaskHubClient_StartWithoutTags(t *testing.T) {
	started := scheduled(t)

	assert.Empty(t, started.GetTags())
}

func Test_RuntimeState_ContinueAsNew_KeepsTags(t *testing.T) {
	tags := map[string]string{"owner": "user-1"}
	start := startedWithPriority("abc", nil)
	start.GetExecutionStarted().Tags = tags
	state := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{start})
	actions := []*protos.WorkflowAction{{
		Id: 1,
		WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
			CompleteWorkflow: &protos.CompleteWorkflowAction{
				WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW,
				Result:         wrapperspb.String("next"),
			},
		},
	}}

	result, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)
	require.True(t, result.ContinuedAsNew)
	require.Len(t, state.NewEvents, 2)
	started := state.NewEvents[1].GetExecutionStarted()
	require.NotNil(t, started)

	assert.Equal(t, tags, started.GetTags())
	assert.NotEqual(t, start.GetExecutionStarted().GetWorkflowInstance().GetExecutionId().GetValue(),
		started.GetWorkflowInstance().GetExecutionId().GetValue(), "the next execution has an ID of its own")

	tags["owner"] = "changed"
	assert.Equal(t, "user-1", started.GetTags()["owner"], "the next execution holds a copy")
}

// startChild applies, to a parent started with tags, one action that starts a
// child naming inherited. It returns the child's start event and the parent's
// record of creating it.
func startChild(t *testing.T, tags map[string]string, inherited ...string) (*protos.ExecutionStartedEvent, *protos.ChildWorkflowInstanceCreatedEvent) {
	t.Helper()
	start := startedWithPriority("parent", nil)
	start.GetExecutionStarted().Tags = tags
	state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{start})
	actions := []*protos.WorkflowAction{{
		Id: 1,
		WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{
			CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "child", InheritedTags: inherited},
		},
	}}

	_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)
	require.Len(t, state.PendingMessages, 1)
	var created *protos.ChildWorkflowInstanceCreatedEvent
	for _, e := range state.NewEvents {
		if c := e.GetChildWorkflowInstanceCreated(); c != nil {
			created = c
		}
	}
	require.NotNil(t, created)
	return state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted(), created
}

func Test_RuntimeState_ChildWorkflow_InheritsNamedTags(t *testing.T) {
	tags := map[string]string{"owner": "user-1", "team": "a"}
	started, created := startChild(t, tags, "owner", "tenant")

	want := map[string]string{"owner": "user-1"}
	assert.Equal(t, want, started.GetTags(), "the named tags the parent has, and no others")
	assert.Equal(t, want, created.GetTags(), "recorded for a rerun")

	started.GetTags()["owner"] = "changed"
	assert.Equal(t, "user-1", tags["owner"], "the child holds a copy")
	assert.Equal(t, "user-1", created.GetTags()["owner"], "and so does the record")
}

func Test_RuntimeState_ChildWorkflow_StartsWithoutTags(t *testing.T) {
	started, created := startChild(t, map[string]string{"owner": "user-1"})

	assert.Empty(t, started.GetTags())
	assert.Empty(t, created.GetTags())
}

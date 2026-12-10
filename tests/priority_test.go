package tests

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend/runtimestate"
)

const (
	priorityLow      = protos.PriorityLevel_PRIORITY_LEVEL_LOW
	priorityHigh     = protos.PriorityLevel_PRIORITY_LEVEL_HIGH
	priorityCritical = protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL
)

func startedWithPriority(iid string, priority *protos.Priority) *protos.HistoryEvent {
	return &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "Parent",
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  iid,
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
				Priority: priority,
			},
		},
	}
}

func Test_RuntimeState_ContinueAsNew_KeepsPriority(t *testing.T) {
	for name, priority := range map[string]*protos.Priority{
		"unset":    nil,
		"critical": {PriorityLevel: priorityCritical.Enum()},
	} {
		t.Run(name, func(t *testing.T) {
			state := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{startedWithPriority("abc", priority)})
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
			assert.Equal(t, priority.GetPriorityLevel(), started.GetPriority().GetPriorityLevel())
			assert.Equal(t, priority == nil, started.GetPriority() == nil)
		})
	}
}

func Test_RuntimeState_ChildWorkflow_StartsWithParentPriority(t *testing.T) {
	for name, priority := range map[string]*protos.Priority{
		"unset": nil,
		"high":  {PriorityLevel: priorityHigh.Enum()},
	} {
		t.Run(name, func(t *testing.T) {
			state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{startedWithPriority("parent", priority)})
			actions := []*protos.WorkflowAction{{
				Id: 1,
				WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{
					CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "child"},
				},
			}}

			_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
			require.NoError(t, err)
			require.Len(t, state.PendingMessages, 1)
			started := state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted()
			require.NotNil(t, started)
			assert.Equal(t, "Child", started.GetName())
			assert.Equal(t, priority.GetPriorityLevel(), started.GetPriority().GetPriorityLevel())
			assert.Equal(t, priority == nil, started.GetPriority() == nil)
		})
	}
}

func Test_RuntimeState_ChildPriorityIsACopy(t *testing.T) {
	parent := &protos.Priority{PriorityLevel: priorityHigh.Enum()}
	state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{startedWithPriority("parent", parent)})
	actions := []*protos.WorkflowAction{
		{Id: 1, WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "a"}}},
		{Id: 2, WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "b"}}},
	}
	_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)
	require.Len(t, state.PendingMessages, 2)

	a := state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted().GetPriority()
	b := state.PendingMessages[1].GetHistoryEvent().GetExecutionStarted().GetPriority()
	a.PriorityLevel = priorityLow.Enum()
	assert.Equal(t, priorityHigh, parent.GetPriorityLevel(), "changing a child leaves the parent alone")
	assert.Equal(t, priorityHigh, b.GetPriorityLevel(), "and its sibling")
}

func Test_RuntimeState_ActivityCarriesTheCallPriority(t *testing.T) {
	for name, priority := range map[string]*protos.Priority{
		"unset":    nil,
		"critical": {PriorityLevel: priorityCritical.Enum()},
	} {
		t.Run(name, func(t *testing.T) {
			parent := &protos.Priority{PriorityLevel: priorityHigh.Enum()}
			state := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{startedWithPriority("abc", parent)})
			actions := []*protos.WorkflowAction{{
				Id: 1,
				WorkflowActionType: &protos.WorkflowAction_ScheduleTask{
					ScheduleTask: &protos.ScheduleTaskAction{Name: "Act", TaskExecutionId: "x", Priority: priority},
				},
			}}

			_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
			require.NoError(t, err)
			require.Len(t, state.PendingTasks, 1)
			scheduled := state.PendingTasks[0].GetTaskScheduled()
			require.NotNil(t, scheduled)
			assert.Equal(t, priority == nil, scheduled.GetPriority() == nil)
			assert.Equal(t, priority.GetPriorityLevel(), scheduled.GetPriority().GetPriorityLevel())
			if priority != nil {
				priority.PriorityLevel = priorityHigh.Enum()
				assert.NotEqual(t, priorityHigh, scheduled.GetPriority().GetPriorityLevel(), "the event holds a copy")
			}
		})
	}
}

func Test_RuntimeState_ChildWorkflow_CallPriorityOverParent(t *testing.T) {
	parent := &protos.Priority{PriorityLevel: priorityHigh.Enum()}
	for name, tc := range map[string]struct {
		call  *protos.Priority
		level protos.PriorityLevel
	}{
		"unset keeps the parent's":      {call: nil, level: priorityHigh},
		"a level replaces the parent's": {call: &protos.Priority{PriorityLevel: priorityLow.Enum()}, level: priorityLow},
	} {
		t.Run(name, func(t *testing.T) {
			state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{startedWithPriority("parent", parent)})
			actions := []*protos.WorkflowAction{{
				Id: 1,
				WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{
					CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "child", Priority: tc.call},
				},
			}}

			_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
			require.NoError(t, err)
			require.Len(t, state.PendingMessages, 1)
			started := state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted()
			require.NotNil(t, started.GetPriority())
			assert.Equal(t, tc.level, started.GetPriority().GetPriorityLevel())
			require.Len(t, state.NewEvents, 1)
			created := state.NewEvents[0].GetChildWorkflowInstanceCreated()
			require.NotNil(t, created)
			assert.Equal(t, tc.call == nil, created.GetPriority() == nil)
			assert.Equal(t, tc.call.GetPriorityLevel(), created.GetPriority().GetPriorityLevel())
			assert.Equal(t, priorityHigh, parent.GetPriorityLevel(), "the parent's is untouched")
		})
	}
}

func Test_RuntimeState_ChildWorkflow_CallPriorityWithoutAParentOne(t *testing.T) {
	state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{startedWithPriority("parent", nil)})
	actions := []*protos.WorkflowAction{{
		Id: 1,
		WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{
			CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "child", Priority: &protos.Priority{PriorityLevel: priorityLow.Enum()}},
		},
	}}

	_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)
	require.Len(t, state.PendingMessages, 1)
	started := state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted()
	assert.Equal(t, priorityLow, started.GetPriority().GetPriorityLevel())
}

func Test_RuntimeState_UnknownCallLevelCountsAsUnset(t *testing.T) {
	parent := &protos.Priority{PriorityLevel: priorityHigh.Enum()}
	unknown := &protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}
	state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{startedWithPriority("parent", parent)})
	actions := []*protos.WorkflowAction{
		{Id: 1, WorkflowActionType: &protos.WorkflowAction_ScheduleTask{ScheduleTask: &protos.ScheduleTaskAction{Name: "Act", TaskExecutionId: "x", Priority: unknown}}},
		{Id: 2, WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "child", Priority: unknown}}},
	}

	_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)
	require.Len(t, state.NewEvents, 2)
	scheduled := state.NewEvents[0].GetTaskScheduled()
	require.NotNil(t, scheduled)
	assert.Nil(t, scheduled.GetPriority())
	created := state.NewEvents[1].GetChildWorkflowInstanceCreated()
	require.NotNil(t, created)
	assert.Nil(t, created.GetPriority())
	require.Len(t, state.PendingMessages, 1)
	assert.Equal(t, priorityHigh, state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted().GetPriority().GetPriorityLevel(), "the child takes the parent's")
}

func Test_RuntimeState_DetachedWorkflow_CallPriority(t *testing.T) {
	for name, tc := range map[string]struct {
		call *protos.Priority
		want *protos.Priority
	}{
		"unset inherits nothing": {call: nil, want: nil},
		"a level":                {call: &protos.Priority{PriorityLevel: priorityLow.Enum()}, want: &protos.Priority{PriorityLevel: priorityLow.Enum()}},
		"an unknown level":       {call: &protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}, want: nil},
	} {
		t.Run(name, func(t *testing.T) {
			parent := &protos.Priority{PriorityLevel: priorityHigh.Enum()}
			state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{startedWithPriority("parent", parent)})
			actions := []*protos.WorkflowAction{{
				Id: 1,
				WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
					CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{Name: "Detached", InstanceId: "detached", Priority: tc.call},
				},
			}}

			_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
			require.NoError(t, err)
			require.Len(t, state.NewEvents, 1)
			created := state.NewEvents[0].GetDetachedWorkflowInstanceCreated()
			require.NotNil(t, created)
			assert.Equal(t, tc.want == nil, created.GetPriority() == nil)
			assert.Equal(t, tc.want.GetPriorityLevel(), created.GetPriority().GetPriorityLevel())
			require.Len(t, state.PendingMessages, 1)
			started := state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted()
			assert.Equal(t, tc.want == nil, started.GetPriority() == nil)
			assert.Equal(t, tc.want.GetPriorityLevel(), started.GetPriority().GetPriorityLevel())
			if tc.want != nil {
				assert.NotSame(t, created.GetPriority(), started.GetPriority(), "the start event holds a copy")
			}
		})
	}
}

func Test_RuntimeState_UnknownStartLevelCountsAsUnset(t *testing.T) {
	unknown := &protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}

	t.Run("a child called without a level", func(t *testing.T) {
		state := runtimestate.NewWorkflowRuntimeState("parent", nil, []*protos.HistoryEvent{startedWithPriority("parent", unknown)})
		actions := []*protos.WorkflowAction{{
			Id: 1,
			WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{
				CreateChildWorkflow: &protos.CreateChildWorkflowAction{Name: "Child", InstanceId: "child"},
			},
		}}
		_, err := runtimestate.NewApplier("example", "").Actions(state, nil, actions, nil, nil)
		require.NoError(t, err)
		require.Len(t, state.PendingMessages, 1)
		started := state.PendingMessages[0].GetHistoryEvent().GetExecutionStarted()
		require.NotNil(t, started)
		assert.Nil(t, started.GetPriority())
	})

	t.Run("continue as new", func(t *testing.T) {
		state := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{startedWithPriority("abc", unknown)})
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
		assert.Nil(t, started.GetPriority())
	})
}

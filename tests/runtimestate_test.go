package tests

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/runtimestate"
	"github.com/dapr/durabletask-go/task"
)

// Verifies runtime state created from an ExecutionStarted event
func Test_NewWorkflow(t *testing.T) {
	const iid = "abc"
	const expectedName = "myworkflow"
	createdAt := time.Now().UTC()

	e := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(createdAt),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				WorkflowInstance: &protos.WorkflowInstance{InstanceId: iid},
				Name:             expectedName,
			},
		},
	}

	s := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{e})
	assert.Equal(t, api.InstanceID(iid), api.InstanceID(s.InstanceId))

	actualName, err := runtimestate.Name(s)
	if assert.NoError(t, err) {
		assert.Equal(t, expectedName, actualName)
	}

	actualTime, err := runtimestate.CreatedTime(s)
	if assert.NoError(t, err) {
		assert.WithinDuration(t, createdAt, actualTime, 0)
	}

	_, err = runtimestate.CompletedTime(s)
	if assert.Error(t, err) {
		assert.Equal(t, api.ErrNotCompleted, err)
	}

	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_RUNNING, runtimestate.RuntimeStatus(s))

	oldEvents := s.OldEvents
	if assert.Equal(t, 1, len(oldEvents)) {
		assert.Equal(t, e, oldEvents[0])
	}

	assert.Equal(t, 0, len(s.NewEvents))
}

func Test_CompletedWorkflow(t *testing.T) {
	const iid = "abc"
	const expectedName = "myworkflow"
	createdAt := time.Now().UTC()
	completedAt := createdAt.Add(10 * time.Second)

	events := []*protos.HistoryEvent{{
		EventId:   -1,
		Timestamp: timestamppb.New(createdAt),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				WorkflowInstance: &protos.WorkflowInstance{InstanceId: iid},
				Name:             expectedName,
			},
		},
	}, {
		EventId:   -1,
		Timestamp: timestamppb.New(completedAt),
		EventType: &protos.HistoryEvent_ExecutionCompleted{
			ExecutionCompleted: &protos.ExecutionCompletedEvent{
				WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED,
			},
		},
	}}

	s := runtimestate.NewWorkflowRuntimeState(iid, nil, events)
	assert.Equal(t, api.InstanceID(iid), api.InstanceID(s.InstanceId))

	actualName, err := runtimestate.Name(s)
	if assert.NoError(t, err) {
		assert.Equal(t, expectedName, actualName)
	}

	actualCreatedTime, err := runtimestate.CreatedTime(s)
	if assert.NoError(t, err) {
		assert.WithinDuration(t, createdAt, actualCreatedTime, 0)
	}

	actualCompletedTime, err := runtimestate.CompletedTime(s)
	if assert.NoError(t, err) {
		assert.WithinDuration(t, completedAt, actualCompletedTime, 0)
	}

	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, runtimestate.RuntimeStatus(s))

	assert.Equal(t, events, s.OldEvents)
	assert.Equal(t, 0, len(s.NewEvents))
}

func Test_CompletedChildWorkflow(t *testing.T) {
	expectedOutput := "\"done!\""
	expectedTaskID := int32(3)

	// TODO: Loop through different completion status values
	status := protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED

	s := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Child",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "child_id",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
					ParentInstance: &protos.ParentInstanceInfo{
						TaskScheduledId:  expectedTaskID,
						Name:             wrapperspb.String("Parent"),
						WorkflowInstance: &protos.WorkflowInstance{InstanceId: "parent_id"},
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: expectedTaskID,
			WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
				CompleteWorkflow: &protos.CompleteWorkflowAction{
					WorkflowStatus:  status,
					Result:          wrapperspb.String(expectedOutput),
					CarryoverEvents: []*protos.HistoryEvent{},
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, s.NewEvents, 1) {
			e := s.NewEvents[0]
			assert.NotNil(t, e.Timestamp)
			if ec := e.GetExecutionCompleted(); assert.NotNil(t, ec) {
				assert.Equal(t, expectedTaskID, e.EventId)
				assert.Equal(t, status, ec.WorkflowStatus)
				assert.Equal(t, expectedOutput, ec.Result.GetValue())
				assert.Nil(t, ec.FailureDetails)
			}
		}
		if assert.Len(t, s.PendingMessages, 1) {
			e := s.PendingMessages[0]
			assert.NotNil(t, e.HistoryEvent.Timestamp)
			if soc := e.HistoryEvent.GetChildWorkflowInstanceCompleted(); assert.NotNil(t, soc) {
				assert.Equal(t, expectedTaskID, soc.TaskScheduledId)
				assert.Equal(t, expectedOutput, soc.Result.GetValue())
			}
		}
	}
}

func Test_RuntimeState_ContinueAsNew(t *testing.T) {
	iid := "abc"
	expectedName := "MyWorkflow"
	continueAsNewInput := "\"done!\""
	expectedTaskID := int32(3)
	eventName := "MyRaisedEvent"
	eventPayload := "MyEventPayload"

	state := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: expectedName,
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  iid,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
					Ordering: &protos.WorkflowOrdering{Key: "k"},
				},
			},
		},
	})

	carryoverEvents := []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_EventRaised{
				EventRaised: &protos.EventRaisedEvent{Name: eventName, Input: wrapperspb.String(eventPayload)},
			},
		},
	}
	actions := []*protos.WorkflowAction{
		{
			Id: expectedTaskID,
			WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
				CompleteWorkflow: &protos.CompleteWorkflowAction{
					WorkflowStatus:  protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW,
					Result:          wrapperspb.String(continueAsNewInput),
					CarryoverEvents: carryoverEvents,
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(state, nil, actions, nil, nil)
	if assert.NoError(t, err) && assert.True(t, result.ContinuedAsNew) {
		if assert.Len(t, state.NewEvents, 3) {
			assert.NotNil(t, state.NewEvents[0].Timestamp)
			assert.NotNil(t, state.NewEvents[0].GetWorkflowStarted())
			assert.NotNil(t, state.NewEvents[1].Timestamp)
			if ec := state.NewEvents[1].GetExecutionStarted(); assert.NotNil(t, ec) {
				assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_RUNNING, runtimestate.RuntimeStatus(state))
				assert.Equal(t, state.InstanceId, ec.WorkflowInstance.InstanceId)
				assert.Equal(t, "k", ec.GetOrdering().GetKey(), "ContinueAsNew keeps the ordering")
				if name, err := runtimestate.Name(state); assert.NoError(t, err) {
					assert.Equal(t, expectedName, name)
					assert.Equal(t, expectedName, ec.Name)
				}
				if input, err := runtimestate.Input(state); assert.NoError(t, err) {
					assert.Equal(t, continueAsNewInput, input.GetValue())
				}
			}
			assert.NotNil(t, state.NewEvents[2].Timestamp)
			if er := state.NewEvents[2].GetEventRaised(); assert.NotNil(t, er) {
				assert.Equal(t, eventName, er.Name)
				assert.Equal(t, eventPayload, er.Input.GetValue())
			}
		}
		assert.Empty(t, state.PendingMessages)
		assert.Empty(t, state.PendingTasks)
		assert.Empty(t, state.PendingTimers)
	}
}

// Test_RuntimeState_ContinueAsNew_ResetsParentTraceContext asserts that a
// ContinueAsNew transition resets the ParentTraceContext to a fresh root when
// the prior generation was traced, and leaves it nil when it was not. Copying
// the previous generation's ParentTraceContext caused every generation of an
// eternal ContinueAsNew workflow to re-parent its span off the first
// generation's trace, producing an unbounded single trace (dapr/dapr#10064).
func Test_RuntimeState_ContinueAsNew_ResetsParentTraceContext(t *testing.T) {
	const iid = "abc"
	const expectedName = "MyWorkflow"
	const priorTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	buildState := func(ptc *protos.TraceContext) *protos.WorkflowRuntimeState {
		return runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
			{
				EventId:   -1,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_ExecutionStarted{
					ExecutionStarted: &protos.ExecutionStartedEvent{
						Name: expectedName,
						WorkflowInstance: &protos.WorkflowInstance{
							InstanceId:  iid,
							ExecutionId: wrapperspb.String(uuid.New().String()),
						},
						ParentTraceContext: ptc,
					},
				},
			},
		})
	}

	canActions := []*protos.WorkflowAction{
		{
			Id: 1,
			WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
				CompleteWorkflow: &protos.CompleteWorkflowAction{
					WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW,
					Result:         wrapperspb.String("\"round-2\""),
				},
			},
		},
	}

	t.Run("prior generation was traced -> fresh root trace context", func(t *testing.T) {
		state := buildState(&protos.TraceContext{
			TraceParent: priorTraceParent,
			TraceState:  wrapperspb.String("vendor=value"),
		})

		applier := runtimestate.NewApplier("example", "")
		result, err := applier.Actions(state, nil, canActions, nil, nil)
		require.NoError(t, err)
		require.True(t, result.ContinuedAsNew)
		require.Len(t, state.NewEvents, 2)

		ec := state.NewEvents[1].GetExecutionStarted()
		require.NotNil(t, ec)
		require.NotNil(t, ec.ParentTraceContext,
			"a traced workflow must keep tracing across ContinueAsNew, just rooted fresh")
		assert.NotEqual(t, priorTraceParent, ec.ParentTraceContext.GetTraceParent(),
			"new generation must start a fresh root trace, not inherit the previous generation's TraceParent")
		assert.Nil(t, ec.ParentTraceContext.GetTraceState(),
			"prior TraceState must not be carried over into the fresh root")
	})

	t.Run("prior generation was not traced -> new generation stays untraced", func(t *testing.T) {
		state := buildState(nil)

		applier := runtimestate.NewApplier("example", "")
		result, err := applier.Actions(state, nil, canActions, nil, nil)
		require.NoError(t, err)
		require.True(t, result.ContinuedAsNew)
		require.Len(t, state.NewEvents, 2)

		ec := state.NewEvents[1].GetExecutionStarted()
		require.NotNil(t, ec)
		assert.Nil(t, ec.ParentTraceContext,
			"a workflow that opted out of tracing must not be opted in by ContinueAsNew")
	})
}

func Test_CreateTimer(t *testing.T) {
	const iid = "abc"
	timerName := "foo"
	expectedFireAt := time.Now().UTC().Add(72 * time.Hour)

	s := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyWorkflow",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  iid,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	var actions []*protos.WorkflowAction
	timerCount := 3
	for i := 1; i <= timerCount; i++ {
		actions = append(actions, &protos.WorkflowAction{
			Id: int32(i),
			WorkflowActionType: &protos.WorkflowAction_CreateTimer{
				CreateTimer: &protos.CreateTimerAction{
					FireAt: timestamppb.New(expectedFireAt),
					Name:   &timerName,
					Origin: &protos.CreateTimerAction_CreateTimer{
						CreateTimer: &protos.TimerOriginCreateTimer{},
					},
				},
			},
		})
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, s.NewEvents, timerCount) {
			for _, e := range s.NewEvents {
				assert.NotNil(t, e.Timestamp)
				if timerCreated := e.GetTimerCreated(); assert.NotNil(t, timerCreated) {
					assert.WithinDuration(t, expectedFireAt, timerCreated.FireAt.AsTime(), 0)
					assert.Equal(t, timerName, timerCreated.GetName())
					assert.NotNil(t, timerCreated.GetCreateTimer(), "expected TimerCreatedEvent to carry CreateTimer origin")
				}
			}
		}
		if assert.Len(t, s.PendingTimers, timerCount) {
			for i, e := range s.PendingTimers {
				assert.NotNil(t, e.Timestamp)
				if timerFired := e.GetTimerFired(); assert.NotNil(t, timerFired) {
					expectedTimerID := int32(i + 1)
					assert.WithinDuration(t, expectedFireAt, timerFired.FireAt.AsTime(), 0)
					assert.Equal(t, expectedTimerID, timerFired.TimerId)
				}
			}
		}
	}
}

func Test_CreateTimer_ExternalEventOrigin(t *testing.T) {
	const iid = "abc"
	eventName := "myEvent"
	expectedFireAt := time.Now().UTC().Add(30 * time.Minute)

	s := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyOrchestration",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  iid,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: 1,
			WorkflowActionType: &protos.WorkflowAction_CreateTimer{
				CreateTimer: &protos.CreateTimerAction{
					FireAt: timestamppb.New(expectedFireAt),
					Name:   &eventName,
					Origin: &protos.CreateTimerAction_ExternalEvent{
						ExternalEvent: &protos.TimerOriginExternalEvent{
							Name: eventName,
						},
					},
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, s.NewEvents, 1) {
			timerCreated := s.NewEvents[0].GetTimerCreated()
			if assert.NotNil(t, timerCreated) {
				assert.WithinDuration(t, expectedFireAt, timerCreated.FireAt.AsTime(), 0)
				assert.Equal(t, eventName, timerCreated.GetName())
				externalEvent := timerCreated.GetExternalEvent()
				if assert.NotNil(t, externalEvent, "expected TimerCreatedEvent to carry ExternalEvent origin") {
					assert.Equal(t, eventName, externalEvent.Name)
				}
			}
		}
	}
}

func Test_CreateTimer_ActivityRetryOrigin(t *testing.T) {
	const iid = "abc"
	timerName := "myActivity-retry"
	taskExecutionId := "task-exec-123"
	expectedFireAt := time.Now().UTC().Add(10 * time.Second)

	s := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyOrchestration",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  iid,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: 1,
			WorkflowActionType: &protos.WorkflowAction_CreateTimer{
				CreateTimer: &protos.CreateTimerAction{
					FireAt: timestamppb.New(expectedFireAt),
					Name:   &timerName,
					Origin: &protos.CreateTimerAction_ActivityRetry{
						ActivityRetry: &protos.TimerOriginActivityRetry{
							TaskExecutionId: taskExecutionId,
						},
					},
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, s.NewEvents, 1) {
			timerCreated := s.NewEvents[0].GetTimerCreated()
			if assert.NotNil(t, timerCreated) {
				assert.WithinDuration(t, expectedFireAt, timerCreated.FireAt.AsTime(), 0)
				assert.Equal(t, timerName, timerCreated.GetName())
				activityRetry := timerCreated.GetActivityRetry()
				if assert.NotNil(t, activityRetry, "expected TimerCreatedEvent to carry ActivityRetry origin") {
					assert.Equal(t, taskExecutionId, activityRetry.TaskExecutionId)
				}
			}
		}
	}
}

func Test_CreateTimer_ChildWorkflowRetryOrigin(t *testing.T) {
	const iid = "abc"
	timerName := "myWorkflow-retry"
	childInstanceId := "child-instance-456"
	expectedFireAt := time.Now().UTC().Add(30 * time.Second)

	s := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyOrchestration",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  iid,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: 1,
			WorkflowActionType: &protos.WorkflowAction_CreateTimer{
				CreateTimer: &protos.CreateTimerAction{
					FireAt: timestamppb.New(expectedFireAt),
					Name:   &timerName,
					Origin: &protos.CreateTimerAction_ChildWorkflowRetry{
						ChildWorkflowRetry: &protos.TimerOriginChildWorkflowRetry{
							InstanceId: childInstanceId,
						},
					},
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, s.NewEvents, 1) {
			timerCreated := s.NewEvents[0].GetTimerCreated()
			if assert.NotNil(t, timerCreated) {
				assert.WithinDuration(t, expectedFireAt, timerCreated.FireAt.AsTime(), 0)
				assert.Equal(t, timerName, timerCreated.GetName())
				childWorkflowRetry := timerCreated.GetChildWorkflowRetry()
				if assert.NotNil(t, childWorkflowRetry, "expected TimerCreatedEvent to carry ChildWorkflowRetry origin") {
					assert.Equal(t, childInstanceId, childWorkflowRetry.InstanceId)
				}
			}
		}
	}
}

func Test_ChildWorkflowRetry_TimerOriginPointsToFirstChild(t *testing.T) {
	const parentID = "parent-instance"

	// Register a parent workflow that calls a child with retry policy (no explicit instance ID).
	r := task.NewTaskRegistry()
	r.AddWorkflowN("Parent", func(ctx *task.WorkflowContext) (any, error) {
		err := ctx.CallChildWorkflow("Child", task.WithChildWorkflowRetryPolicy(&task.RetryPolicy{
			MaxAttempts:          4,
			InitialRetryInterval: 1 * time.Second,
		})).Await(nil)
		return nil, err
	})
	r.AddWorkflowN("Child", func(ctx *task.WorkflowContext) (any, error) {
		return nil, errors.New("child failed")
	})

	executor := task.NewTaskExecutor(r)
	applier := runtimestate.NewApplier("test", "")

	startEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "Parent",
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  parentID,
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
			},
		},
	}

	// Round 1: Parent starts, produces CreateChildWorkflow action.
	resp, err := executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), nil, []*protos.HistoryEvent{startEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)
	childAction := resp.Actions[0].GetCreateChildWorkflow()
	require.NotNil(t, childAction)

	// Apply round 1 to get the ChildWorkflowInstanceCreated event.
	state := runtimestate.NewWorkflowRuntimeState(parentID, nil, []*protos.HistoryEvent{startEvent})
	_, err = applier.Actions(state, nil, resp.Actions, nil, nil)
	require.NoError(t, err)

	// The first child's instance ID (auto-generated by the applier).
	firstChildInstanceID := childAction.InstanceId

	// Simulate child failure (TaskScheduledId must match the CreateChildWorkflow action ID).
	childFailedEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ChildWorkflowInstanceFailed{
			ChildWorkflowInstanceFailed: &protos.ChildWorkflowInstanceFailedEvent{
				TaskScheduledId: 0,
				FailureDetails: &protos.TaskFailureDetails{
					ErrorMessage: "child failed",
				},
			},
		},
	}

	// Round 2: Parent replays, sees child failure, produces CreateTimer#1.
	oldEvents := append([]*protos.HistoryEvent{startEvent}, state.NewEvents...)
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents, []*protos.HistoryEvent{childFailedEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)

	// Verify first retry timer has ChildWorkflowRetry origin pointing to the first child.
	timer1 := resp.Actions[0].GetCreateTimer()
	require.NotNil(t, timer1)
	retry1 := timer1.GetChildWorkflowRetry()
	if assert.NotNil(t, retry1, "first retry timer should have ChildWorkflowRetry origin") {
		assert.Equal(t, firstChildInstanceID, retry1.InstanceId,
			"first retry timer origin should point to the first child instance ID")
	}

	// Apply round 2 to get TimerCreated event.
	state2 := runtimestate.NewWorkflowRuntimeState(parentID, nil, oldEvents)
	_, err = applier.Actions(state2, nil, resp.Actions, nil, nil)
	require.NoError(t, err)

	// Round 3: Timer fires, produces CreateChildWorkflow#2.
	timerFiredEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TimerFired{
			TimerFired: &protos.TimerFiredEvent{
				FireAt:  timer1.FireAt,
				TimerId: resp.Actions[0].Id,
			},
		},
	}
	oldEvents2 := make([]*protos.HistoryEvent, 0)
	oldEvents2 = append(oldEvents2, oldEvents...)
	oldEvents2 = append(oldEvents2, childFailedEvent)
	oldEvents2 = append(oldEvents2, state2.NewEvents...)
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents2, []*protos.HistoryEvent{timerFiredEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)
	childAction2 := resp.Actions[0].GetCreateChildWorkflow()
	require.NotNil(t, childAction2)
	assert.NotEqual(t, firstChildInstanceID, childAction2.InstanceId,
		"each retry should get a different auto-generated instance ID")

	// Apply round 3 to get ChildWorkflowInstanceCreated event.
	state3 := runtimestate.NewWorkflowRuntimeState(parentID, nil, oldEvents2)
	_, err = applier.Actions(state3, nil, resp.Actions, nil, nil)
	require.NoError(t, err)

	// Round 4: Second child fails, produces CreateTimer#3.
	childFailedEvent2 := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ChildWorkflowInstanceFailed{
			ChildWorkflowInstanceFailed: &protos.ChildWorkflowInstanceFailedEvent{
				TaskScheduledId: 2,
				FailureDetails: &protos.TaskFailureDetails{
					ErrorMessage: "child failed",
				},
			},
		},
	}
	oldEvents3 := make([]*protos.HistoryEvent, 0)
	oldEvents3 = append(oldEvents3, oldEvents2...)
	oldEvents3 = append(oldEvents3, timerFiredEvent)
	oldEvents3 = append(oldEvents3, state3.NewEvents...)
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents3, []*protos.HistoryEvent{childFailedEvent2}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)

	// Verify second retry timer also points to the FIRST child's instance ID.
	timer2 := resp.Actions[0].GetCreateTimer()
	require.NotNil(t, timer2)
	retry2 := timer2.GetChildWorkflowRetry()
	if assert.NotNil(t, retry2, "second retry timer should have ChildWorkflowRetry origin") {
		assert.Equal(t, firstChildInstanceID, retry2.InstanceId,
			"second retry timer origin should also point to the first child instance ID")
	}
}

// Verifies that when a child workflow with a retry policy fails and a retry
// attempt is created, the resulting ChildWorkflowInstanceCreatedEvent carries a
// RetryParentInstanceInfo pointing back to the first attempt's instance ID,
// while the first attempt itself carries no such field.
func Test_ChildWorkflowRetry_RetryParentInstanceInfoLinksToFirstChild(t *testing.T) {
	const parentID = "parent-instance"

	r := task.NewTaskRegistry()
	r.AddWorkflowN("Parent", func(ctx *task.WorkflowContext) (any, error) {
		err := ctx.CallChildWorkflow("Child", task.WithChildWorkflowRetryPolicy(&task.RetryPolicy{
			MaxAttempts:          4,
			InitialRetryInterval: 1 * time.Second,
		})).Await(nil)
		return nil, err
	})
	r.AddWorkflowN("Child", func(ctx *task.WorkflowContext) (any, error) {
		return nil, errors.New("child failed")
	})

	executor := task.NewTaskExecutor(r)
	applier := runtimestate.NewApplier("test", "")

	startEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "Parent",
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  parentID,
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
			},
		},
	}

	// Round 1: Parent starts, produces CreateChildWorkflow#1 (the first attempt).
	resp, err := executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), nil, []*protos.HistoryEvent{startEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)
	childAction := resp.Actions[0].GetCreateChildWorkflow()
	require.NotNil(t, childAction)

	state := runtimestate.NewWorkflowRuntimeState(parentID, nil, []*protos.HistoryEvent{startEvent})
	_, err = applier.Actions(state, nil, resp.Actions, nil, nil)
	require.NoError(t, err)

	firstChildInstanceID := childAction.InstanceId

	// The SDK must not stamp a retry parent on the first attempt's action.
	assert.Nil(t, childAction.GetRetryParentInstanceInfo(),
		"the first attempt action must not carry a RetryParentInstanceInfo")

	// The first attempt's ChildWorkflowInstanceCreatedEvent must NOT carry a
	// RetryParentInstanceInfo.
	created1 := findChildWorkflowInstanceCreated(state.NewEvents)
	require.NotNil(t, created1, "round 1 should produce a ChildWorkflowInstanceCreated event")
	assert.Equal(t, firstChildInstanceID, created1.InstanceId)
	assert.Nil(t, created1.RetryParentInstanceInfo,
		"the first attempt must not carry a RetryParentInstanceInfo")

	// Simulate first child failure.
	childFailedEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ChildWorkflowInstanceFailed{
			ChildWorkflowInstanceFailed: &protos.ChildWorkflowInstanceFailedEvent{
				TaskScheduledId: 0,
				FailureDetails: &protos.TaskFailureDetails{
					ErrorMessage: "child failed",
				},
			},
		},
	}

	// Round 2: Parent replays, sees failure, produces the retry CreateTimer.
	oldEvents := append([]*protos.HistoryEvent{startEvent}, state.NewEvents...)
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents, []*protos.HistoryEvent{childFailedEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)
	require.NotNil(t, resp.Actions[0].GetCreateTimer())
	timerActionID := resp.Actions[0].Id

	state2 := runtimestate.NewWorkflowRuntimeState(parentID, nil, oldEvents)
	_, err = applier.Actions(state2, nil, resp.Actions, nil, nil)
	require.NoError(t, err)

	// Round 3: The retry timer fires, producing CreateChildWorkflow#2 (the retry attempt).
	timerFiredEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TimerFired{
			TimerFired: &protos.TimerFiredEvent{
				TimerId: timerActionID,
			},
		},
	}
	oldEvents2 := make([]*protos.HistoryEvent, 0)
	oldEvents2 = append(oldEvents2, oldEvents...)
	oldEvents2 = append(oldEvents2, childFailedEvent)
	oldEvents2 = append(oldEvents2, state2.NewEvents...)
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents2, []*protos.HistoryEvent{timerFiredEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)
	childAction2 := resp.Actions[0].GetCreateChildWorkflow()
	require.NotNil(t, childAction2)

	// The SDK must stamp the retry re-creation action with the first attempt's
	// instance ID; the applier then copies it onto the event.
	require.NotNil(t, childAction2.GetRetryParentInstanceInfo(),
		"the retry re-creation action must carry a RetryParentInstanceInfo")
	assert.Equal(t, firstChildInstanceID, childAction2.GetRetryParentInstanceInfo().GetInstanceID(),
		"the retry action should reference the first attempt's instance ID")

	// Apply round 3 the way the backend does: the triggering TimerFired event is
	// appended to NewEvents (by applyWorkItem) before the actions are applied.
	state3 := runtimestate.NewWorkflowRuntimeState(parentID, nil, oldEvents2)
	require.NoError(t, runtimestate.AddEvent(state3, timerFiredEvent))
	_, err = applier.Actions(state3, nil, resp.Actions, nil, nil)
	require.NoError(t, err)

	created2 := findChildWorkflowInstanceCreated(state3.NewEvents)
	require.NotNil(t, created2, "round 3 should produce a ChildWorkflowInstanceCreated event")
	assert.NotEqual(t, firstChildInstanceID, created2.InstanceId,
		"the retry attempt should have its own instance ID")
	require.NotNil(t, created2.RetryParentInstanceInfo,
		"the retry attempt must carry a RetryParentInstanceInfo")
	assert.Equal(t, firstChildInstanceID, created2.RetryParentInstanceInfo.InstanceID,
		"the retry attempt should link back to the first attempt's instance ID")
}

// findChildWorkflowInstanceCreated returns the first
// ChildWorkflowInstanceCreatedEvent found in the given events, or nil.
func findChildWorkflowInstanceCreated(events []*protos.HistoryEvent) *protos.ChildWorkflowInstanceCreatedEvent {
	for _, e := range events {
		if created := e.GetChildWorkflowInstanceCreated(); created != nil {
			return created
		}
	}
	return nil
}

// Verifies the byte-identical concurrency case that pure runtime-side
// correlation cannot handle: several child workflows with the SAME name,
// version AND input, each a retry attempt of a different chain. The SDK stamps
// each re-creation action with its own first-attempt instance ID, and the
// applier must copy each through to its event without cross-linking — even
// though the actions are otherwise indistinguishable. A fresh (non-retry)
// creation carries nothing.
func Test_ChildWorkflowRetry_ApplierCopiesRetryParentPerAction(t *testing.T) {
	const parentID = "parent-instance"
	const firstA = "parent-instance:000a"
	const firstB = "parent-instance:0014"

	startEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "Parent",
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  parentID,
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
			},
		},
	}
	state := runtimestate.NewWorkflowRuntimeState(parentID, nil, []*protos.HistoryEvent{startEvent})

	// Three byte-identical child creations (same name/version/input). Two are
	// retry attempts carrying distinct first-attempt ids; one is a fresh attempt.
	createChild := func(id int32, instanceID, retryParent string) *protos.WorkflowAction {
		cc := &protos.CreateChildWorkflowAction{
			Name:       "Worker",
			Version:    wrapperspb.String("v1"),
			Input:      wrapperspb.String("same"),
			InstanceId: instanceID,
		}
		if retryParent != "" {
			cc.RetryParentInstanceInfo = &protos.RetryParentInstanceInfo{InstanceID: retryParent}
		}
		return &protos.WorkflowAction{
			Id:                 id,
			WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{CreateChildWorkflow: cc},
		}
	}
	actions := []*protos.WorkflowAction{
		createChild(30, "worker-a-attempt2", firstA),
		createChild(31, "worker-b-attempt2", firstB),
		createChild(32, "worker-c-attempt1", ""),
	}

	applier := runtimestate.NewApplier("test", "")
	_, err := applier.Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)

	created := map[string]*protos.ChildWorkflowInstanceCreatedEvent{}
	for _, e := range state.NewEvents {
		if c := e.GetChildWorkflowInstanceCreated(); c != nil {
			created[c.InstanceId] = c
		}
	}

	require.NotNil(t, created["worker-a-attempt2"])
	require.NotNil(t, created["worker-a-attempt2"].RetryParentInstanceInfo)
	assert.Equal(t, firstA, created["worker-a-attempt2"].RetryParentInstanceInfo.InstanceID,
		"worker A's retry must keep its own first-attempt id")

	require.NotNil(t, created["worker-b-attempt2"])
	require.NotNil(t, created["worker-b-attempt2"].RetryParentInstanceInfo)
	assert.Equal(t, firstB, created["worker-b-attempt2"].RetryParentInstanceInfo.InstanceID,
		"worker B's retry must keep its own first-attempt id")

	require.NotNil(t, created["worker-c-attempt1"])
	assert.Nil(t, created["worker-c-attempt1"].RetryParentInstanceInfo,
		"a fresh (non-retry) creation must not carry a RetryParentInstanceInfo")
}

func Test_ActivityRetry_TimerOriginMatchesTaskExecutionId(t *testing.T) {
	const parentID = "parent-instance"

	// Register a workflow that calls an activity with a retry policy.
	r := task.NewTaskRegistry()
	r.AddWorkflowN("Orchestration", func(ctx *task.WorkflowContext) (any, error) {
		err := ctx.CallActivity("FailActivity", task.WithActivityRetryPolicy(&task.RetryPolicy{
			MaxAttempts:          4,
			InitialRetryInterval: 1 * time.Second,
		})).Await(nil)
		return nil, err
	})
	r.AddActivityN("FailActivity", func(ctx task.ActivityContext) (any, error) {
		return nil, errors.New("activity failed")
	})

	executor := task.NewTaskExecutor(r)

	startEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "Orchestration",
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  parentID,
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
			},
		},
	}

	// Round 1: Workflow starts, produces ScheduleTask action.
	resp, err := executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), nil, []*protos.HistoryEvent{startEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)
	scheduleAction := resp.Actions[0].GetScheduleTask()
	require.NotNil(t, scheduleAction)

	// Record the task execution ID that was assigned to the scheduled task.
	scheduledTaskExecID := scheduleAction.TaskExecutionId
	require.NotEmpty(t, scheduledTaskExecID)

	// Build the TaskScheduled event (from the action).
	taskScheduledEvent := &protos.HistoryEvent{
		EventId:   resp.Actions[0].Id,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TaskScheduled{
			TaskScheduled: &protos.TaskScheduledEvent{
				Name:            scheduleAction.Name,
				TaskExecutionId: scheduledTaskExecID,
			},
		},
	}

	// Simulate task failure, carrying the same TaskExecutionId.
	taskFailedEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TaskFailed{
			TaskFailed: &protos.TaskFailedEvent{
				TaskScheduledId: resp.Actions[0].Id,
				FailureDetails: &protos.TaskFailureDetails{
					ErrorMessage: "activity failed",
				},
				TaskExecutionId: scheduledTaskExecID,
			},
		},
	}

	// Round 2: Replay with task failure, should produce a retry timer.
	oldEvents := []*protos.HistoryEvent{startEvent, taskScheduledEvent}
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents, []*protos.HistoryEvent{taskFailedEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)

	// Verify the first retry timer has ActivityRetry origin with the correct TaskExecutionId.
	timer1 := resp.Actions[0].GetCreateTimer()
	require.NotNil(t, timer1)
	retry1 := timer1.GetActivityRetry()
	if assert.NotNil(t, retry1, "first retry timer should have ActivityRetry origin") {
		assert.Equal(t, scheduledTaskExecID, retry1.TaskExecutionId,
			"first retry timer origin should carry the task execution ID from the scheduled task")
	}

	// Build the TimerCreated event.
	timerCreatedEvent := &protos.HistoryEvent{
		EventId:   resp.Actions[0].Id,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TimerCreated{
			TimerCreated: &protos.TimerCreatedEvent{
				FireAt: timer1.FireAt,
				Name:   timer1.Name,
			},
		},
	}

	// Timer fires.
	timerFiredEvent := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TimerFired{
			TimerFired: &protos.TimerFiredEvent{
				FireAt:  timer1.FireAt,
				TimerId: resp.Actions[0].Id,
			},
		},
	}

	// Round 3: Timer fires, produces second ScheduleTask.
	oldEvents2 := append([]*protos.HistoryEvent{}, oldEvents...)
	oldEvents2 = append(oldEvents2, taskFailedEvent, timerCreatedEvent)
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents2, []*protos.HistoryEvent{timerFiredEvent}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)
	scheduleAction2 := resp.Actions[0].GetScheduleTask()
	require.NotNil(t, scheduleAction2)
	// The retry should reuse the same task execution ID.
	assert.Equal(t, scheduledTaskExecID, scheduleAction2.TaskExecutionId,
		"retried activity should keep the same task execution ID")

	// Build second TaskScheduled + TaskFailed events.
	taskScheduledEvent2 := &protos.HistoryEvent{
		EventId:   resp.Actions[0].Id,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TaskScheduled{
			TaskScheduled: &protos.TaskScheduledEvent{
				Name:            scheduleAction2.Name,
				TaskExecutionId: scheduledTaskExecID,
			},
		},
	}
	taskFailedEvent2 := &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TaskFailed{
			TaskFailed: &protos.TaskFailedEvent{
				TaskScheduledId: resp.Actions[0].Id,
				FailureDetails: &protos.TaskFailureDetails{
					ErrorMessage: "activity failed",
				},
				TaskExecutionId: scheduledTaskExecID,
			},
		},
	}

	// Round 4: Second failure, should produce another retry timer.
	oldEvents3 := append([]*protos.HistoryEvent{}, oldEvents2...)
	oldEvents3 = append(oldEvents3, timerFiredEvent, taskScheduledEvent2)
	resp, err = executor.ExecuteWorkflow(context.Background(), api.InstanceID(parentID), oldEvents3, []*protos.HistoryEvent{taskFailedEvent2}, backend.ExecuteOptions{})
	require.NoError(t, err)
	require.Len(t, resp.Actions, 1)

	// Verify the second retry timer also has the correct TaskExecutionId.
	timer2 := resp.Actions[0].GetCreateTimer()
	require.NotNil(t, timer2)
	retry2 := timer2.GetActivityRetry()
	if assert.NotNil(t, retry2, "second retry timer should have ActivityRetry origin") {
		assert.Equal(t, scheduledTaskExecID, retry2.TaskExecutionId,
			"second retry timer origin should also carry the original task execution ID")
	}
}

func Test_ScheduleTask(t *testing.T) {
	const iid = "abc"
	expectedTaskID := int32(1)
	expectedName := "MyActivity"
	expectedInput := "{\"Foo\":5}"

	state := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyWorkflow",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  iid,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
					Input: wrapperspb.String(expectedInput),
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: expectedTaskID,
			WorkflowActionType: &protos.WorkflowAction_ScheduleTask{
				ScheduleTask: &protos.ScheduleTaskAction{Name: expectedName, Input: wrapperspb.String(expectedInput)},
			},
		},
	}

	tc := &protos.TraceContext{TraceParent: "trace", TraceState: wrapperspb.String("state")}
	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(state, nil, actions, tc, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, state.NewEvents, 1) {
			e := state.NewEvents[0]
			if taskScheduled := e.GetTaskScheduled(); assert.NotNil(t, taskScheduled) {
				assert.Equal(t, expectedTaskID, e.EventId)
				assert.Equal(t, expectedName, taskScheduled.Name)
				assert.Equal(t, expectedInput, taskScheduled.Input.GetValue())
				if assert.NotNil(t, taskScheduled.ParentTraceContext) {
					assert.Equal(t, "trace", taskScheduled.ParentTraceContext.TraceParent)
					assert.Equal(t, "state", taskScheduled.ParentTraceContext.TraceState.GetValue())
				}
			}
		}
		if assert.Len(t, state.PendingTasks, 1) {
			e := state.PendingTasks[0]
			if taskScheduled := e.GetTaskScheduled(); assert.NotNil(t, taskScheduled) {
				assert.Equal(t, expectedTaskID, e.EventId)
				assert.Equal(t, expectedName, taskScheduled.Name)
				assert.Equal(t, expectedInput, taskScheduled.Input.GetValue())
				if assert.NotNil(t, taskScheduled.ParentTraceContext) {
					assert.Equal(t, "trace", taskScheduled.ParentTraceContext.TraceParent)
					assert.Equal(t, "state", taskScheduled.ParentTraceContext.TraceState.GetValue())
				}
			}
		}
	}
}

func Test_CreateChildWorkflow(t *testing.T) {
	iid := "abc"
	expectedTaskID := int32(4)
	expectedInstanceID := "xyz"
	expectedName := "MyChildWorkflow"
	expectedInput := wrapperspb.String("{\"Foo\":5}")
	expectedTraceParent := "trace"
	expectedTraceState := "trace_state"

	state := runtimestate.NewWorkflowRuntimeState(iid, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Parent",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  iid,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: expectedTaskID,
			WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{
				CreateChildWorkflow: &protos.CreateChildWorkflowAction{
					Name:       expectedName,
					Input:      expectedInput,
					InstanceId: expectedInstanceID,
				},
			},
		},
	}

	tc := &protos.TraceContext{
		TraceParent: expectedTraceParent,
		TraceState:  wrapperspb.String(expectedTraceState),
	}
	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(state, nil, actions, tc, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, state.NewEvents, 1) {
			e := state.NewEvents[0]
			if orchCreated := e.GetChildWorkflowInstanceCreated(); assert.NotNil(t, orchCreated) {
				assert.Equal(t, expectedTaskID, e.EventId)
				assert.Equal(t, expectedInstanceID, orchCreated.InstanceId)
				assert.Equal(t, expectedName, orchCreated.Name)
				assert.Equal(t, expectedInput.GetValue(), orchCreated.Input.GetValue())
				if assert.NotNil(t, orchCreated.ParentTraceContext) {
					assert.Equal(t, expectedTraceParent, orchCreated.ParentTraceContext.TraceParent)
					assert.Equal(t, expectedTraceState, orchCreated.ParentTraceContext.TraceState.GetValue())
				}
			}
		}
		if assert.Len(t, state.PendingMessages, 1) {
			msg := state.PendingMessages[0]
			if executionStarted := msg.HistoryEvent.GetExecutionStarted(); assert.NotNil(t, executionStarted) {
				assert.Equal(t, int32(-1), msg.HistoryEvent.EventId)
				assert.Equal(t, expectedInstanceID, executionStarted.WorkflowInstance.InstanceId)
				assert.NotEmpty(t, executionStarted.WorkflowInstance.ExecutionId)
				assert.Equal(t, expectedName, executionStarted.Name)
				assert.Equal(t, expectedInput.GetValue(), executionStarted.Input.GetValue())
				if assert.NotNil(t, executionStarted.ParentInstance) {
					assert.Equal(t, "Parent", executionStarted.ParentInstance.Name.GetValue())
					assert.Equal(t, expectedTaskID, executionStarted.ParentInstance.TaskScheduledId)
					if assert.NotNil(t, executionStarted.ParentInstance.WorkflowInstance) {
						assert.Equal(t, iid, executionStarted.ParentInstance.WorkflowInstance.InstanceId)
					}
				}
				if assert.NotNil(t, executionStarted.ParentTraceContext) {
					assert.Equal(t, expectedTraceParent, executionStarted.ParentTraceContext.TraceParent)
					assert.Equal(t, expectedTraceState, executionStarted.ParentTraceContext.TraceState.GetValue())
				}
			}
		}
	}
}

func Test_CreateDetachedWorkflow(t *testing.T) {
	const callerID = "caller"
	const expectedTaskID = int32(7)
	const expectedInstanceID = "spawned"
	const expectedName = "MyDetachedWorkflow"
	const expectedExecID = "exec-fixed"
	const expectedTraceParent = "trace-detached"
	const expectedTraceState = "trace_state_detached"

	expectedInput := wrapperspb.String(`{"hello":"world"}`)
	expectedVersion := wrapperspb.String("v2")
	expectedTags := map[string]string{"team": "growth"}
	expectedStart := timestamppb.New(time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC))

	state := runtimestate.NewWorkflowRuntimeState(callerID, nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Caller",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  callerID,
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: expectedTaskID,
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					InstanceId:              expectedInstanceID,
					Name:                    expectedName,
					Version:                 expectedVersion,
					Input:                   expectedInput,
					Tags:                    expectedTags,
					ScheduledStartTimestamp: expectedStart,
					ExecutionId:             wrapperspb.String(expectedExecID),
				},
			},
		},
	}

	tc := &protos.TraceContext{
		TraceParent: expectedTraceParent,
		TraceState:  wrapperspb.String(expectedTraceState),
	}
	applier := runtimestate.NewApplier("caller-app", "")
	result, err := applier.Actions(state, nil, actions, tc, nil)
	require.NoError(t, err)
	assert.False(t, result.ContinuedAsNew)

	// Caller history records exactly one DetachedWorkflowInstanceCreated event
	// — and crucially no ChildWorkflowInstanceCreated, so recursive purge /
	// terminate cannot accidentally chase the spawned instance.
	require.Len(t, state.NewEvents, 1)
	created := state.NewEvents[0].GetDetachedWorkflowInstanceCreated()
	require.NotNil(t, created)
	assert.Equal(t, expectedTaskID, state.NewEvents[0].EventId)
	assert.Equal(t, expectedInstanceID, created.InstanceId)
	assert.Equal(t, expectedName, created.Name)
	assert.Equal(t, expectedVersion.GetValue(), created.Version.GetValue())
	assert.Nil(t, state.NewEvents[0].GetChildWorkflowInstanceCreated())

	// The spawned instance is delivered as a pending message carrying an
	// ExecutionStartedEvent with no ParentInstanceInfo (this is the
	// load-bearing distinction from CallChildWorkflow).
	require.Len(t, state.PendingMessages, 1)
	msg := state.PendingMessages[0]
	assert.Equal(t, expectedInstanceID, msg.TargetInstanceId)
	startEvent := msg.HistoryEvent.GetExecutionStarted()
	require.NotNil(t, startEvent)
	assert.Equal(t, expectedName, startEvent.Name)
	assert.Equal(t, expectedInput.GetValue(), startEvent.Input.GetValue())
	assert.Equal(t, expectedInstanceID, startEvent.WorkflowInstance.InstanceId)
	assert.Equal(t, expectedExecID, startEvent.WorkflowInstance.ExecutionId.GetValue())
	assert.Equal(t, expectedTags, startEvent.Tags)
	assert.Equal(t, expectedStart.AsTime(), startEvent.ScheduledStartTimestamp.AsTime())
	assert.Nil(t, startEvent.ParentInstance, "detached workflow must have no parent linkage")
	require.NotNil(t, startEvent.ParentTraceContext)
	assert.Equal(t, expectedTraceParent, startEvent.ParentTraceContext.TraceParent)
	assert.Equal(t, expectedTraceState, startEvent.ParentTraceContext.TraceState.GetValue())
}

func Test_CreateDetachedWorkflow_MintsExecutionIDWhenAbsent(t *testing.T) {
	tests := []struct {
		name        string
		executionID *wrapperspb.StringValue
	}{
		{name: "nil execution ID", executionID: nil},
		// An explicitly empty value must be treated the same as absent so
		// a malformed action cannot produce an instance with an empty
		// execution ID.
		{name: "empty execution ID", executionID: wrapperspb.String("")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := runtimestate.NewWorkflowRuntimeState("caller", nil, []*protos.HistoryEvent{
				{
					EventId:   -1,
					Timestamp: timestamppb.New(time.Now()),
					EventType: &protos.HistoryEvent_ExecutionStarted{
						ExecutionStarted: &protos.ExecutionStartedEvent{
							Name: "Caller",
							WorkflowInstance: &protos.WorkflowInstance{
								InstanceId:  "caller",
								ExecutionId: wrapperspb.String(uuid.New().String()),
							},
						},
					},
				},
			})

			actions := []*protos.WorkflowAction{
				{
					Id: 1,
					WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
						CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
							InstanceId:  "spawned-no-exec",
							Name:        "Spawned",
							ExecutionId: tt.executionID,
						},
					},
				},
			}

			applier := runtimestate.NewApplier("caller-app", "")
			_, err := applier.Actions(state, nil, actions, nil, nil)
			require.NoError(t, err)

			require.Len(t, state.PendingMessages, 1)
			startEvent := state.PendingMessages[0].HistoryEvent.GetExecutionStarted()
			require.NotNil(t, startEvent)
			assert.NotEmpty(t, startEvent.WorkflowInstance.ExecutionId.GetValue(),
				"applier must mint an execution ID when the action does not supply a usable one")
		})
	}
}

func Test_CreateDetachedWorkflow_RouterPropagated(t *testing.T) {
	state := runtimestate.NewWorkflowRuntimeState("caller", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Caller",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "caller",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	targetAppID := "target-app"
	actions := []*protos.WorkflowAction{
		{
			Id:     2,
			Router: &protos.TaskRouter{TargetAppID: &targetAppID},
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					InstanceId: "spawned-cross-app",
					Name:       "Spawned",
				},
			},
		},
	}

	applier := runtimestate.NewApplier("caller-app", "")
	_, err := applier.Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)

	require.Len(t, state.PendingMessages, 1)
	router := state.PendingMessages[0].HistoryEvent.GetRouter()
	require.NotNil(t, router)
	assert.Equal(t, targetAppID, router.GetTargetAppID())
	assert.Empty(t, router.GetSourceAppID(),
		"detached workflows must not carry a SourceAppID back-reference to the caller")
	assert.Empty(t, router.GetTargetAppNamespace(),
		"no namespace was requested, so it should not be set")

	// The caller's history event still records the full action.Router as
	// audit trail (caller's own record of where it scheduled the workflow).
	require.Len(t, state.NewEvents, 1)
	historyRouter := state.NewEvents[0].GetRouter()
	require.NotNil(t, historyRouter)
	assert.Equal(t, targetAppID, historyRouter.GetTargetAppID())
	assert.Equal(t, "caller-app", historyRouter.GetSourceAppID(),
		"caller's audit-trail event records the SourceAppID as expected")
	created := state.NewEvents[0].GetDetachedWorkflowInstanceCreated()
	require.NotNil(t, created)
	assert.Equal(t, "Spawned", created.Name)
}

// Test_CreateDetachedWorkflow_DispatcherCorrelationInvariant locks in
// the contract dispatchers (e.g. dapr) rely on to correlate a transient
// send failure back to the matching DetachedWorkflowInstanceCreatedEvent
// in NewEvents — so the event can be filtered out before partial-save
// and the action retried on the next reminder fire.
//
// Detached spawns drop ParentInstanceInfo and the dispatched StartEvent
// has EventId = -1, so neither of the existing correlation handles
// (TaskScheduled.EventId == action.Id, ParentInstance.TaskScheduledId)
// is available. The structural invariant the dispatcher must rely on:
//
//	For each PendingMessage emitted by a CreateDetachedWorkflowAction,
//	there is exactly one DetachedWorkflowInstanceCreatedEvent in the
//	same NewEvents batch whose InstanceId equals the message's
//	TargetInstanceId, and that event's EventId equals the originating
//	action.Id.
//
// Multiple detached spawns in the same batch each get a unique
// InstanceId (auto-generated IDs use a per-execution counter; explicit
// IDs are the workflow author's responsibility), so the mapping is 1:1.
func Test_CreateDetachedWorkflow_DispatcherCorrelationInvariant(t *testing.T) {
	state := runtimestate.NewWorkflowRuntimeState("caller", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Caller",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "caller",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	// Three detached spawns in a single applier batch, with distinct
	// instance IDs and non-contiguous action IDs (mimics a real batch
	// that interleaves other actions).
	actions := []*protos.WorkflowAction{
		{
			Id: 2,
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					InstanceId: "spawned-a",
					Name:       "A",
				},
			},
		},
		{
			Id: 5,
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					InstanceId: "spawned-b",
					Name:       "B",
				},
			},
		},
		{
			Id: 9,
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					InstanceId: "spawned-c",
					Name:       "C",
				},
			},
		},
	}

	applier := runtimestate.NewApplier("caller-app", "")
	_, err := applier.Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)
	require.Len(t, state.NewEvents, 3)
	require.Len(t, state.PendingMessages, 3)

	// Build the same correlation map a dispatcher would, then assert
	// every PendingMessage resolves to exactly one matching event whose
	// EventId equals the originating action.Id.
	createdByInstanceID := make(map[string]int32, len(state.NewEvents))
	for _, e := range state.NewEvents {
		dw := e.GetDetachedWorkflowInstanceCreated()
		require.NotNil(t, dw, "every NewEvent in this batch must be a DetachedWorkflowInstanceCreatedEvent")
		_, dup := createdByInstanceID[dw.InstanceId]
		require.False(t, dup, "InstanceId %q appears twice — invariant requires uniqueness within a batch", dw.InstanceId)
		createdByInstanceID[dw.InstanceId] = e.EventId
	}

	expected := map[string]int32{
		"spawned-a": 2,
		"spawned-b": 5,
		"spawned-c": 9,
	}
	for _, msg := range state.PendingMessages {
		require.NotEmpty(t, msg.TargetInstanceId)
		eventID, ok := createdByInstanceID[msg.TargetInstanceId]
		require.True(t, ok,
			"PendingMessage with TargetInstanceId %q has no matching DetachedWorkflowInstanceCreatedEvent in NewEvents — dispatchers cannot correlate this message",
			msg.TargetInstanceId)
		assert.Equal(t, expected[msg.TargetInstanceId], eventID,
			"event id for %q must equal the originating action.Id", msg.TargetInstanceId)
	}
}

func Test_CreateDetachedWorkflow_LocalSpawn_NoRouter(t *testing.T) {
	state := runtimestate.NewWorkflowRuntimeState("caller", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Caller",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "caller",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	// No Router on the action — purely in-app spawn.
	actions := []*protos.WorkflowAction{
		{
			Id: 4,
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					InstanceId: "spawned-local",
					Name:       "Spawned",
				},
			},
		},
	}

	applier := runtimestate.NewApplier("caller-app", "")
	_, err := applier.Actions(state, nil, actions, nil, nil)
	require.NoError(t, err)

	require.Len(t, state.PendingMessages, 1)
	assert.Nil(t, state.PendingMessages[0].HistoryEvent.GetRouter(),
		"local spawn must produce no router on the spawned StartEvent")
}

func Test_CreateDetachedWorkflow_MissingInstanceID_Errors(t *testing.T) {
	state := runtimestate.NewWorkflowRuntimeState("caller", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Caller",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "caller",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: 3,
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					Name: "Spawned",
					// InstanceId intentionally empty — the orchestrator
					// context layer rejects this earlier, but the applier
					// also defends against malformed inputs.
				},
			},
		},
	}

	applier := runtimestate.NewApplier("caller-app", "")
	_, err := applier.Actions(state, nil, actions, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "instance ID")
	assert.Empty(t, state.NewEvents)
	assert.Empty(t, state.PendingMessages)
}

// A worker that fails to match a recorded detached spawn on replay (for
// example an SDK replaying a rerun under a new caller instance ID) sends the
// CreateDetachedWorkflow action again. The applier must not record a second
// event or start a second instance for an action ID history already holds.
func Test_CreateDetachedWorkflow_AlreadyInHistory_Dropped(t *testing.T) {
	detachedAction := func(id int32, instanceID string) *protos.WorkflowAction {
		return &protos.WorkflowAction{
			Id: id,
			WorkflowActionType: &protos.WorkflowAction_CreateDetachedWorkflow{
				CreateDetachedWorkflow: &protos.CreateDetachedWorkflowAction{
					InstanceId: instanceID,
					Name:       "Spawned",
				},
			},
		}
	}
	history := func(events ...*protos.HistoryEvent) []*protos.HistoryEvent {
		return append([]*protos.HistoryEvent{{
			EventId:   -1,
			Timestamp: timestamppb.Now(),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name:             "Caller",
					WorkflowInstance: &protos.WorkflowInstance{InstanceId: "caller"},
				},
			},
		}}, events...)
	}
	recorded := &protos.HistoryEvent{
		EventId:   1,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_DetachedWorkflowInstanceCreated{
			DetachedWorkflowInstanceCreated: &protos.DetachedWorkflowInstanceCreatedEvent{InstanceId: "orig"},
		},
	}

	tests := map[string]struct {
		history    []*protos.HistoryEvent
		actions    []*protos.WorkflowAction
		expSpawned []string
		expDropped []int32
	}{
		"different instance ID": {
			history:    history(recorded),
			actions:    []*protos.WorkflowAction{detachedAction(1, "other")},
			expDropped: []int32{1},
		},
		"same instance ID": {
			history:    history(recorded),
			actions:    []*protos.WorkflowAction{detachedAction(1, "orig")},
			expDropped: []int32{1},
		},
		"new spawn next to a recorded one": {
			history:    history(recorded),
			actions:    []*protos.WorkflowAction{detachedAction(1, "other"), detachedAction(2, "fresh")},
			expSpawned: []string{"fresh"},
			expDropped: []int32{1},
		},
		"same ID twice in one batch": {
			history:    history(),
			actions:    []*protos.WorkflowAction{detachedAction(1, "first"), detachedAction(1, "second")},
			expSpawned: []string{"first"},
			expDropped: []int32{1},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			state := runtimestate.NewWorkflowRuntimeState("caller", nil, tc.history)

			result, err := runtimestate.NewApplier("caller-app", "").Actions(state, nil, tc.actions, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, tc.expDropped, result.DroppedDetachedIDs)

			var spawned, created []string
			for _, msg := range state.PendingMessages {
				spawned = append(spawned, msg.GetTargetInstanceId())
			}
			for _, e := range state.NewEvents {
				created = append(created, e.GetDetachedWorkflowInstanceCreated().GetInstanceId())
			}
			assert.Equal(t, tc.expSpawned, spawned)
			assert.Equal(t, tc.expSpawned, created)
		})
	}
}

func Test_SendEvent(t *testing.T) {
	expectedInstanceID := "xyz"
	expectedEventName := "MyEvent"
	expectedInput := "foo"

	s := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyWorkflow",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "abc",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
					Input: wrapperspb.String(expectedInput),
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: -1,
			WorkflowActionType: &protos.WorkflowAction_SendEvent{
				SendEvent: &protos.SendEventAction{
					Instance: &protos.WorkflowInstance{InstanceId: expectedInstanceID},
					Name:     expectedEventName,
					Data:     wrapperspb.String(expectedInput),
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	if assert.NoError(t, err) && assert.False(t, result.ContinuedAsNew) {
		if assert.Len(t, s.NewEvents, 1) {
			e := s.NewEvents[0]
			if sendEvent := e.GetEventSent(); assert.NotNil(t, sendEvent) {
				assert.Equal(t, expectedEventName, sendEvent.Name)
				assert.Equal(t, expectedInput, sendEvent.Input.GetValue())
				assert.Equal(t, expectedInstanceID, sendEvent.InstanceId)
			}
		}
		if assert.Len(t, s.PendingMessages, 1) {
			msg := s.PendingMessages[0]
			if sendEvent := msg.HistoryEvent.GetEventSent(); assert.NotNil(t, sendEvent) {
				assert.Equal(t, expectedEventName, sendEvent.Name)
				assert.Equal(t, expectedInput, sendEvent.Input.GetValue())
				assert.Equal(t, expectedInstanceID, sendEvent.InstanceId)
			}
		}
	}
}

func Test_StateIsValid(t *testing.T) {
	s := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{})
	assert.True(t, runtimestate.IsValid(s))
	s = runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyWorkflow",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "abc",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})
	assert.True(t, runtimestate.IsValid(s))
	s = runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_TaskCompleted{
				TaskCompleted: &protos.TaskCompletedEvent{
					TaskScheduledId: 1,
				},
			},
		},
	})
	assert.False(t, runtimestate.IsValid(s))
}

func Test_DuplicateEvents(t *testing.T) {
	s := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{})
	err := runtimestate.AddEvent(s, &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "MyWorkflow",
				WorkflowInstance: &protos.WorkflowInstance{
					InstanceId:  "abc",
					ExecutionId: wrapperspb.String(uuid.New().String()),
				},
			},
		},
	})
	if assert.NoError(t, err) {
		err = runtimestate.AddEvent(s, &protos.HistoryEvent{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyWorkflow",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "abc",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		})
		assert.ErrorIs(t, err, runtimestate.ErrDuplicateEvent)
	} else {
		return
	}

	// TODO: Add other types of duplicate events (task completion, external events, child workflow, etc.)
	err = runtimestate.AddEvent(s, &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_ExecutionCompleted{
			ExecutionCompleted: &protos.ExecutionCompletedEvent{
				WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED,
			},
		},
	})
	if assert.NoError(t, err) {
		err = runtimestate.AddEvent(s, &protos.HistoryEvent{
			EventId:   -1,
			Timestamp: timestamppb.Now(),
			EventType: &protos.HistoryEvent_ExecutionCompleted{
				ExecutionCompleted: &protos.ExecutionCompletedEvent{
					WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED,
				},
			},
		})
		assert.ErrorIs(t, err, runtimestate.ErrDuplicateEvent)
	} else {
		return
	}
}

// Verifies that a ContinueAsNew action cannot wipe a state that was already completed
// earlier in the same apply pass, e.g. by a termination.
func Test_RuntimeState_TerminatedThenContinueAsNew(t *testing.T) {
	s := runtimestate.NewWorkflowRuntimeState("abc", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "MyWorkflow",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "abc",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: 1,
			WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
				CompleteWorkflow: &protos.CompleteWorkflowAction{
					WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED,
					Result:         wrapperspb.String(`"stop"`),
				},
			},
		},
		{
			Id: 2,
			WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
				CompleteWorkflow: &protos.CompleteWorkflowAction{
					WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW,
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	require.NoError(t, err)
	require.False(t, result.ContinuedAsNew)
	require.True(t, runtimestate.IsCompleted(s))
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, runtimestate.RuntimeStatus(s))
	completions := 0
	for _, e := range s.NewEvents {
		if e.GetExecutionCompleted() != nil {
			completions++
		}
	}
	require.Equal(t, 1, completions)
}

// Verifies that a duplicate completion action in the same apply pass neither overrides
// the first completion nor queues a second parent notification message.
func Test_RuntimeState_DuplicateCompletionSingleParentNotification(t *testing.T) {
	s := runtimestate.NewWorkflowRuntimeState("child_id", nil, []*protos.HistoryEvent{
		{
			EventId:   -1,
			Timestamp: timestamppb.New(time.Now()),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "Child",
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "child_id",
						ExecutionId: wrapperspb.String(uuid.New().String()),
					},
					ParentInstance: &protos.ParentInstanceInfo{
						TaskScheduledId:  3,
						Name:             wrapperspb.String("Parent"),
						WorkflowInstance: &protos.WorkflowInstance{InstanceId: "parent_id"},
					},
				},
			},
		},
	})

	actions := []*protos.WorkflowAction{
		{
			Id: 1,
			WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
				CompleteWorkflow: &protos.CompleteWorkflowAction{
					WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED,
					Result:         wrapperspb.String(`"done"`),
				},
			},
		},
		{
			Id: 2,
			WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
				CompleteWorkflow: &protos.CompleteWorkflowAction{
					WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED,
					Result:         wrapperspb.String(`"stop"`),
				},
			},
		},
	}

	applier := runtimestate.NewApplier("example", "")
	result, err := applier.Actions(s, nil, actions, nil, nil)
	require.NoError(t, err)
	require.False(t, result.ContinuedAsNew)
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, runtimestate.RuntimeStatus(s))
	output, err := runtimestate.Output(s)
	require.NoError(t, err)
	require.Equal(t, `"done"`, output.GetValue())
	require.Len(t, s.PendingMessages, 1)
}

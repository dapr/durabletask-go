/*
Copyright 2026 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package task

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
)

func TestScheduleNewWorkflow_EmitsAction(t *testing.T) {
	ctx := newTestContext(t)
	startTime := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	id, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("spawned-1"),
		WithDetachedWorkflowInput(map[string]string{"hello": "world"}),
		WithDetachedWorkflowStartTime(startTime),
	)
	require.NoError(t, err)
	assert.Equal(t, api.InstanceID("spawned-1"), id)

	require.Len(t, ctx.pendingActions, 1)
	assert.Empty(t, ctx.pendingTasks, "ScheduleNewDetachedWorkflow is fire-and-forget; no Task should be registered")

	for _, a := range ctx.pendingActions {
		dw := a.GetCreateDetachedWorkflow()
		require.NotNil(t, dw)
		assert.Equal(t, "spawned-1", dw.InstanceId)
		assert.Equal(t, "dummyWorkflow", dw.Name)
		assert.Equal(t, `{"hello":"world"}`, dw.GetInput().GetValue())
		assert.Equal(t, startTime, dw.GetScheduledStartTimestamp().AsTime())
		assert.Nil(t, dw.GetExecutionId(), "execution IDs are runtime-minted; the SDK never sets one")
		assert.Empty(t, dw.GetTags(), "tags are not settable from the workflow context")
		assert.Nil(t, a.Router, "no router envelope should be emitted when no app/namespace target is set")
	}
}

func TestScheduleNewWorkflow_RawInput(t *testing.T) {
	ctx := newTestContext(t)
	raw := wrapperspb.String("raw-bytes")

	_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("spawned-raw"),
		WithRawDetachedWorkflowInput(raw),
	)
	require.NoError(t, err)

	require.Len(t, ctx.pendingActions, 1)
	for _, a := range ctx.pendingActions {
		dw := a.GetCreateDetachedWorkflow()
		require.NotNil(t, dw)
		assert.Equal(t, "raw-bytes", dw.GetInput().GetValue())
	}
}

func TestScheduleNewWorkflow_ExplicitEmptyInstanceID_Errors(t *testing.T) {
	ctx := newTestContext(t)

	id, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID(""),
	)
	require.Error(t, err)
	assert.Equal(t, api.EmptyInstanceID, id)
	assert.Contains(t, err.Error(), "empty string")
	assert.Empty(t, ctx.pendingActions, "no action should be scheduled when instanceID is set to an empty string")
	assert.Equal(t, int32(0), ctx.defaultDetachedWorkflowCounter,
		"a rejected call must not advance the default-ID counter")
}

func TestScheduleNewWorkflow_DefaultsInstanceID(t *testing.T) {
	ctx := newTestContext(t)

	// First default-ID spawn → "<caller>-0".
	id0, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow)
	require.NoError(t, err)
	assert.Equal(t, api.InstanceID("test-id-0"), id0)

	// An intervening action with a different shape (e.g., a timer) must
	// NOT advance the default-ID counter — the counter only tracks
	// default-ID spawns so the suffix is stable across replays even if
	// the user reorders unrelated calls.
	ctx.CreateTimer(time.Second)

	id1, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow)
	require.NoError(t, err)
	assert.Equal(t, api.InstanceID("test-id-1"), id1)

	// An explicit ID must not be overridden, and must not bump the
	// default counter.
	idExplicit, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("custom-id"),
	)
	require.NoError(t, err)
	assert.Equal(t, api.InstanceID("custom-id"), idExplicit)

	id2, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow)
	require.NoError(t, err)
	assert.Equal(t, api.InstanceID("test-id-2"), id2,
		"explicit-ID spawns must not advance the default-ID counter")
}

func TestScheduleNewWorkflow_NamespaceWithoutAppIDFails(t *testing.T) {
	ctx := newTestContext(t)

	id, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("spawned-ns"),
		WithDetachedWorkflowAppNamespace("target-ns"),
	)
	require.Error(t, err)
	assert.Equal(t, api.EmptyInstanceID, id)
	assert.Contains(t, err.Error(), "WithDetachedWorkflowAppID")
	assert.Empty(t, ctx.pendingActions)
}

func TestScheduleNewWorkflow_RouterAppIDOnly(t *testing.T) {
	ctx := newTestContext(t)

	_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("spawned-app"),
		WithDetachedWorkflowAppID("target-app"),
	)
	require.NoError(t, err)

	require.Len(t, ctx.pendingActions, 1)
	for _, a := range ctx.pendingActions {
		require.NotNil(t, a.Router)
		assert.Equal(t, "target-app", a.Router.GetTargetAppID())
		assert.Equal(t, "", a.Router.GetTargetAppNamespace())
	}
}

func TestScheduleNewWorkflow_RouterAppIDAndNamespace(t *testing.T) {
	ctx := newTestContext(t)

	_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("spawned-cross"),
		WithDetachedWorkflowAppID("target-app"),
		WithDetachedWorkflowAppNamespace("target-ns"),
	)
	require.NoError(t, err)

	require.Len(t, ctx.pendingActions, 1)
	for _, a := range ctx.pendingActions {
		require.NotNil(t, a.Router)
		assert.Equal(t, "target-app", a.Router.GetTargetAppID())
		assert.Equal(t, "target-ns", a.Router.GetTargetAppNamespace())
	}
}

func TestOnDetachedWorkflowCreated_RetiresPendingAction(t *testing.T) {
	ctx := newTestContext(t)

	_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("spawned-replay"),
	)
	require.NoError(t, err)
	require.Len(t, ctx.pendingActions, 1)

	// Find the emitted action's id so we can simulate the matching history event.
	var actionID int32
	for id := range ctx.pendingActions {
		actionID = id
	}

	err = ctx.processEvent(&protos.HistoryEvent{
		EventId:   actionID,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_DetachedWorkflowInstanceCreated{
			DetachedWorkflowInstanceCreated: &protos.DetachedWorkflowInstanceCreatedEvent{
				InstanceId: "spawned-replay",
			},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, ctx.pendingActions, "matching event should retire the pending action")
}

func TestOnDetachedWorkflowCreated_InstanceIDMismatch_Errors(t *testing.T) {
	ctx := newTestContext(t)

	// Current execution schedules "spawned-new" at sequence 0...
	_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow,
		WithDetachedWorkflowInstanceID("spawned-new"),
	)
	require.NoError(t, err)

	var actionID int32
	for id := range ctx.pendingActions {
		actionID = id
	}

	// ...but history records that the previous execution spawned
	// "spawned-old" at that position. The current execution's code has
	// already received "spawned-new" from ScheduleNewDetachedWorkflow, so
	// accepting this history would leave the workflow referencing an
	// instance that was never started.
	err = ctx.processEvent(&protos.HistoryEvent{
		EventId:   actionID,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_DetachedWorkflowInstanceCreated{
			DetachedWorkflowInstanceCreated: &protos.DetachedWorkflowInstanceCreatedEvent{
				InstanceId: "spawned-old",
			},
		},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "spawned-old")
	assert.Contains(t, err.Error(), "spawned-new")
	assert.Len(t, ctx.pendingActions, 1, "mismatched action must not be retired")
}

func TestOnDetachedWorkflowCreated_NondeterministicReplay_Errors(t *testing.T) {
	ctx := newTestContext(t)

	// No pending action staged for this id — simulating a history event
	// produced by a workflow version whose code path no longer schedules a
	// detached workflow at that sequence position.
	err := ctx.processEvent(&protos.HistoryEvent{
		EventId:   42,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_DetachedWorkflowInstanceCreated{
			DetachedWorkflowInstanceCreated: &protos.DetachedWorkflowInstanceCreatedEvent{
				InstanceId: "spawned-mismatch",
			},
		},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ScheduleNewDetachedWorkflow")
	assert.Contains(t, err.Error(), "spawned-mismatch")
	assert.Contains(t, err.Error(), "42")
}

func evDetachedCreated(id int32, instanceID string) *protos.HistoryEvent {
	return &protos.HistoryEvent{
		EventId:   id,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_DetachedWorkflowInstanceCreated{
			DetachedWorkflowInstanceCreated: &protos.DetachedWorkflowInstanceCreatedEvent{
				InstanceId: instanceID,
			},
		},
	}
}

// A rerun replays the caller's history under a new instance ID. Spawns
// already in history must hand back their recorded IDs and must not be
// re-emitted; spawns past the recorded ones are new.
func TestScheduleNewWorkflow_ReplayReturnsRecordedInstanceIDs(t *testing.T) {
	var got []api.InstanceID
	r := NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("wf", func(ctx *WorkflowContext) (any, error) {
		got = got[:0]
		for _, opts := range [][]DetachedWorkflowOptions{
			nil,
			{WithDetachedWorkflowInstanceID("explicit-new")},
			nil,
		} {
			id, err := ctx.ScheduleNewDetachedWorkflow("spawned", opts...)
			if err != nil {
				return nil, err
			}
			got = append(got, id)
		}
		return nil, ctx.CallActivity("act").Await(nil)
	}))

	ctx := NewWorkflowContext(r, "rerun", []*protos.HistoryEvent{
		evExecutionStarted("wf"),
		evDetachedCreated(0, "original-0"),
		evDetachedCreated(1, "explicit-original"),
	}, nil)
	actions := ctx.start()

	// The third spawn is new: it keeps the default-ID counter of this
	// execution, which the first (default-ID) spawn already advanced.
	assert.Equal(t, []api.InstanceID{"original-0", "explicit-original", "rerun-1"}, got)

	require.Len(t, actions, 2)
	var detached []string
	for _, a := range actions {
		assert.Nil(t, a.GetCompleteWorkflow(), "replay must not fail the workflow")
		if d := a.GetCreateDetachedWorkflow(); d != nil {
			detached = append(detached, d.GetInstanceId())
		}
	}
	assert.Equal(t, []string{"rerun-1"}, detached)
}

// The replayed call returns the recorded instance ID, so only the recorded
// workflow name reveals that the code now makes a different call there.
func TestOnDetachedWorkflowCreated_NameMismatch_Errors(t *testing.T) {
	ctx := newTestContext(t)

	_, err := ctx.ScheduleNewDetachedWorkflow("audit", WithDetachedWorkflowInstanceID("spawned"))
	require.NoError(t, err)

	created := evDetachedCreated(0, "spawned")
	created.GetDetachedWorkflowInstanceCreated().Name = "notify"
	err = ctx.processEvent(created)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "notify")
	assert.Contains(t, err.Error(), "audit")
	assert.Len(t, ctx.pendingActions, 1)

	// A history written before the name was recorded still replays.
	require.NoError(t, ctx.processEvent(evDetachedCreated(0, "spawned")))
	assert.Empty(t, ctx.pendingActions)
}

// A first turn whose remote dispatches partly failed is saved without the
// spawns that failed. The call for a missing spawn must stay a new spawn and
// must not take the ID recorded for a later call.
func TestScheduleNewWorkflow_ReplayWithMissingEarlierSpawn(t *testing.T) {
	var got []api.InstanceID
	r := NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("wf", func(ctx *WorkflowContext) (any, error) {
		got = got[:0]
		for range 2 {
			id, err := ctx.ScheduleNewDetachedWorkflow("spawned")
			if err != nil {
				return nil, err
			}
			got = append(got, id)
		}
		return nil, ctx.CallActivity("act").Await(nil)
	}))

	ctx := NewWorkflowContext(r, "caller", []*protos.HistoryEvent{
		evExecutionStarted("wf"),
		evDetachedCreated(1, "caller-1"),
	}, nil)
	actions := ctx.start()

	assert.Equal(t, []api.InstanceID{"caller-0", "caller-1"}, got)
	var detached []string
	for _, a := range actions {
		assert.Nil(t, a.GetCompleteWorkflow(), "replay must not fail the workflow")
		if d := a.GetCreateDetachedWorkflow(); d != nil {
			detached = append(detached, d.GetInstanceId())
		}
	}
	assert.Equal(t, []string{"caller-0"}, detached)
}

// A duplicate event for an event ID stands for the same call as the first.
func TestScheduleNewWorkflow_ReplayIgnoresDuplicateEventID(t *testing.T) {
	var got []api.InstanceID
	r := NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("wf", func(ctx *WorkflowContext) (any, error) {
		got = got[:0]
		for range 2 {
			id, err := ctx.ScheduleNewDetachedWorkflow("spawned")
			if err != nil {
				return nil, err
			}
			got = append(got, id)
		}
		return nil, ctx.CallActivity("act").Await(nil)
	}))

	ctx := NewWorkflowContext(r, "rerun", []*protos.HistoryEvent{
		evExecutionStarted("wf"),
		evDetachedCreated(0, "original-0"),
		evDetachedCreated(0, "duplicate"),
		evDetachedCreated(1, "original-1"),
	}, nil)
	ctx.start()

	assert.Equal(t, []api.InstanceID{"original-0", "original-1"}, got)
}

// A workflow that spawns and returns has queued its completion before the
// recorded spawn is checked. A mismatch must still fail it.
func TestScheduleNewWorkflow_ReplayFailureReplacesQueuedCompletion(t *testing.T) {
	r := NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("wf", func(ctx *WorkflowContext) (any, error) {
		_, err := ctx.ScheduleNewDetachedWorkflow("audit")
		return "done", err
	}))

	created := evDetachedCreated(0, "caller-0")
	created.GetDetachedWorkflowInstanceCreated().Name = "notify"
	ctx := NewWorkflowContext(r, "caller", []*protos.HistoryEvent{evExecutionStarted("wf"), created}, nil)
	actions := ctx.start()

	var statuses []protos.OrchestrationStatus
	for _, a := range actions {
		if c := a.GetCompleteWorkflow(); c != nil {
			statuses = append(statuses, c.GetWorkflowStatus())
		}
	}
	assert.Equal(t, []protos.OrchestrationStatus{protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED}, statuses)
}

// A retried partial dispatch records the earlier spawn after the later one.
func TestScheduleNewWorkflow_ReplayWithSpawnsRecordedOutOfOrder(t *testing.T) {
	var got []api.InstanceID
	r := NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("wf", func(ctx *WorkflowContext) (any, error) {
		got = got[:0]
		for range 2 {
			id, err := ctx.ScheduleNewDetachedWorkflow("spawned")
			if err != nil {
				return nil, err
			}
			got = append(got, id)
		}
		return nil, ctx.CallActivity("act").Await(nil)
	}))

	ctx := NewWorkflowContext(r, "rerun", []*protos.HistoryEvent{
		evExecutionStarted("wf"),
		evDetachedCreated(1, "original-1"),
		evDetachedCreated(0, "original-0"),
	}, nil)
	actions := ctx.start()

	assert.Equal(t, []api.InstanceID{"original-0", "original-1"}, got)
	for _, a := range actions {
		assert.Nil(t, a.GetCompleteWorkflow(), "replay must not fail the workflow")
		assert.Nil(t, a.GetCreateDetachedWorkflow())
	}
}

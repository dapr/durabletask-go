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

	"github.com/dapr/durabletask-go/api/protos"
)

func onlyAction(t *testing.T, ctx *WorkflowContext) *protos.WorkflowAction {
	t.Helper()
	require.Len(t, ctx.pendingActions, 1)
	for _, a := range ctx.pendingActions {
		return a
	}
	return nil
}

func TestCallActivity_Priority(t *testing.T) {
	t.Run("a level", func(t *testing.T) {
		ctx := newTestContext(t)
		ctx.CallActivity(dummyActivity, WithActivityPriority(protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL))
		p := onlyAction(t, ctx).GetScheduleTask().GetPriority()
		require.NotNil(t, p)
		assert.Equal(t, protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL, p.GetPriorityLevel())
	})

	t.Run("unspecified", func(t *testing.T) {
		ctx := newTestContext(t)
		ctx.CallActivity(dummyActivity, WithActivityPriority(protos.PriorityLevel_PRIORITY_LEVEL_UNSPECIFIED))
		assert.Nil(t, onlyAction(t, ctx).GetScheduleTask().GetPriority())
	})

	t.Run("without the option", func(t *testing.T) {
		ctx := newTestContext(t)
		ctx.CallActivity(dummyActivity)
		assert.Nil(t, onlyAction(t, ctx).GetScheduleTask().GetPriority())
	})

	t.Run("an unknown level fails the task", func(t *testing.T) {
		ctx := newTestContext(t)
		task := ctx.CallActivity(dummyActivity, WithActivityPriority(protos.PriorityLevel(42)))
		assert.Empty(t, ctx.pendingActions)
		ct, ok := task.(*completableTask)
		require.True(t, ok)
		assert.True(t, ct.isCompleted)
		assert.Contains(t, ct.failureDetails.GetErrorMessage(), "unknown priority level")
	})
}

// retriedAction replays a first attempt that failed and its retry timer
// fired, and returns the action of the second attempt.
func retriedAction(t *testing.T, wf Workflow, history ...*protos.HistoryEvent) *protos.WorkflowAction {
	t.Helper()
	r := NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("wf", wf))
	ctx := NewWorkflowContext(r, "compat", append([]*protos.HistoryEvent{cEvExecutionStarted("wf")}, history...), nil)
	actions := ctx.start()
	require.Len(t, actions, 1)
	assert.Equal(t, int32(2), actions[0].GetId())
	return actions[0]
}

func TestCallActivity_PriorityKeptOnRetry(t *testing.T) {
	a := retriedAction(t, func(ctx *WorkflowContext) (any, error) {
		return nil, ctx.CallActivity("A",
			WithActivityRetryPolicy(&RetryPolicy{MaxAttempts: 3, InitialRetryInterval: time.Second}),
			WithActivityPriority(protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL),
		).Await(nil)
	}, cEvTaskScheduled(0, "A"), cEvTaskFailed(0), cEvRetryTimerCreated(1), cEvTimerFired(1))

	require.NotNil(t, a.GetScheduleTask())
	assert.Equal(t, protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL, a.GetScheduleTask().GetPriority().GetPriorityLevel())
}

func TestCallChildWorkflow_PriorityKeptOnRetry(t *testing.T) {
	a := retriedAction(t, func(ctx *WorkflowContext) (any, error) {
		return nil, ctx.CallChildWorkflow("Child",
			WithChildWorkflowRetryPolicy(&RetryPolicy{MaxAttempts: 3, InitialRetryInterval: time.Second}),
			WithChildWorkflowPriority(protos.PriorityLevel_PRIORITY_LEVEL_HIGH),
		).Await(nil)
	}, cEvChildCreated(0, "Child"), cEvChildFailed(0), cEvChildRetryTimerCreated(1), cEvTimerFired(1))

	require.NotNil(t, a.GetCreateChildWorkflow())
	assert.Equal(t, protos.PriorityLevel_PRIORITY_LEVEL_HIGH, a.GetCreateChildWorkflow().GetPriority().GetPriorityLevel())
}

func TestCallChildWorkflow_Priority(t *testing.T) {
	t.Run("a level", func(t *testing.T) {
		ctx := newTestContext(t)
		ctx.CallChildWorkflow(dummyWorkflow, WithChildWorkflowPriority(protos.PriorityLevel_PRIORITY_LEVEL_HIGH))
		p := onlyAction(t, ctx).GetCreateChildWorkflow().GetPriority()
		require.NotNil(t, p)
		assert.Equal(t, protos.PriorityLevel_PRIORITY_LEVEL_HIGH, p.GetPriorityLevel())
	})

	t.Run("without the option", func(t *testing.T) {
		ctx := newTestContext(t)
		ctx.CallChildWorkflow(dummyWorkflow)
		assert.Nil(t, onlyAction(t, ctx).GetCreateChildWorkflow().GetPriority())
	})

	t.Run("an unknown level fails the task", func(t *testing.T) {
		ctx := newTestContext(t)
		task := ctx.CallChildWorkflow(dummyWorkflow, WithChildWorkflowPriority(protos.PriorityLevel(42)))
		assert.Empty(t, ctx.pendingActions)
		ct, ok := task.(*completableTask)
		require.True(t, ok)
		assert.True(t, ct.isCompleted)
		assert.Contains(t, ct.failureDetails.GetErrorMessage(), "unknown priority level")
	})
}

func TestScheduleNewDetachedWorkflow_Priority(t *testing.T) {
	t.Run("a level", func(t *testing.T) {
		ctx := newTestContext(t)
		_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow, WithDetachedWorkflowPriority(protos.PriorityLevel_PRIORITY_LEVEL_LOW))
		require.NoError(t, err)
		assert.Equal(t, protos.PriorityLevel_PRIORITY_LEVEL_LOW, onlyAction(t, ctx).GetCreateDetachedWorkflow().GetPriority().GetPriorityLevel())
	})

	t.Run("without the option", func(t *testing.T) {
		ctx := newTestContext(t)
		_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow)
		require.NoError(t, err)
		assert.Nil(t, onlyAction(t, ctx).GetCreateDetachedWorkflow().GetPriority())
	})

	t.Run("an unknown level fails the call", func(t *testing.T) {
		ctx := newTestContext(t)
		_, err := ctx.ScheduleNewDetachedWorkflow(dummyWorkflow, WithDetachedWorkflowPriority(protos.PriorityLevel(42)))
		require.ErrorContains(t, err, "unknown priority level")
		assert.Empty(t, ctx.pendingActions)
	})
}

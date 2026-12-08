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

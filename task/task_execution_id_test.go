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
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
)

// A turn that runs again schedules its activities with the TaskExecutionIds
// its lost run dispatched, so the backend recognises the repeat. Another
// execution of the same instance ID, the same execution ID under another
// instance ID, and another activity at the same sequence number get other
// IDs. Without an execution ID they are random.
func TestTaskExecutionIdIsStableAcrossRuns(t *testing.T) {
	r := NewTaskRegistry()
	fan := func(first, second string) Workflow {
		return func(ctx *WorkflowContext) (any, error) {
			a := ctx.CallActivity(first)
			b := ctx.CallActivity(second, WithActivityRetryPolicy(&RetryPolicy{MaxAttempts: 2, InitialRetryInterval: 1}))
			if err := a.Await(nil); err != nil {
				return nil, err
			}
			return nil, b.Await(nil)
		}
	}
	require.NoError(t, r.AddWorkflowN("fan", fan("a", "b")))
	require.NoError(t, r.AddWorkflowN("fan-other", fan("c", "d")))
	idsOf := func(workflowName, instanceID, executionID string) []string {
		started := &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{Name: workflowName, WorkflowInstance: &protos.WorkflowInstance{
				InstanceId: instanceID, ExecutionId: wrapperspb.String(executionID),
			}},
		}}
		ctx := NewWorkflowContext(r, api.InstanceID(instanceID), nil, []*protos.HistoryEvent{started})
		var out []string
		for _, a := range ctx.start() {
			if st := a.GetScheduleTask(); st != nil {
				out = append(out, st.GetTaskExecutionId())
			}
		}
		require.Len(t, out, 2)
		return out
	}
	ids := func(instanceID, executionID string) []string { return idsOf("fan", instanceID, executionID) }

	first := ids("id", "exec-1")
	assert.Equal(t, first, ids("id", "exec-1"), "a run again changed the TaskExecutionIds")
	assert.NotEqual(t, first[0], first[1], "two tasks of a turn share a TaskExecutionId")
	for _, other := range [][]string{ids("id", "exec-2"), ids("rerun", "exec-1"), idsOf("fan-other", "id", "exec-1")} {
		assert.NotEqual(t, first[0], other[0], "another task reused a TaskExecutionId")
		assert.NotEqual(t, first[1], other[1], "another task reused a TaskExecutionId")
	}
	assert.NotEqual(t, ids("id", ""), ids("id", ""), "without an execution ID the TaskExecutionIds are not random")
}

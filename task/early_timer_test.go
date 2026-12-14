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

	"github.com/dapr/durabletask-go/api/protos"
)

// A turn that runs again creates its timer afresh, with a later fire time,
// under the ID of the timer its lost run created. The firing of the lost
// run's timer, due earlier, must not complete the new timer; a firing due at
// the new timer's fire time does.
func TestEarlyTimerFiringIsIgnored(t *testing.T) {
	r := NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("sleeper", func(ctx *WorkflowContext) (any, error) {
		return nil, ctx.CreateTimer(time.Second).Await(nil)
	}))

	now := time.Now().UTC()
	started := &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.New(now), EventType: &protos.HistoryEvent_WorkflowStarted{
		WorkflowStarted: &protos.WorkflowStartedEvent{},
	}}
	execStarted := &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.New(now), EventType: &protos.HistoryEvent_ExecutionStarted{
		ExecutionStarted: &protos.ExecutionStartedEvent{Name: "sleeper", WorkflowInstance: &protos.WorkflowInstance{InstanceId: "id"}},
	}}
	fired := func(at time.Time) *protos.HistoryEvent {
		return &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_TimerFired{
			TimerFired: &protos.TimerFiredEvent{TimerId: 0, FireAt: timestamppb.New(at)},
		}}
	}
	completes := func(actions []*protos.WorkflowAction) bool {
		for _, a := range actions {
			if a.GetCompleteWorkflow() != nil {
				return true
			}
		}
		return false
	}
	run := func(newEvents ...*protos.HistoryEvent) []*protos.WorkflowAction {
		ctx := NewWorkflowContext(r, "id", nil, newEvents)
		ctx.SetLogger(new(warnLogger))
		return ctx.start()
	}

	// The lost run created its 1s timer 2s ago, so its firing is due 1s ago.
	actions := run(started, execStarted, fired(now.Add(-time.Second)))
	assert.False(t, completes(actions), "a firing due before the timer's fire time completed it")
	if assert.Len(t, actions, 1) {
		assert.NotNil(t, actions[0].GetCreateTimer())
	}

	assert.True(t, completes(run(started, execStarted, fired(now.Add(time.Second)))),
		"the timer's own firing did not complete it")
}

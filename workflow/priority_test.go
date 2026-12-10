package workflow

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/task"
)

func TestWithPriority(t *testing.T) {
	req := new(protos.CreateInstanceRequest)
	require.NoError(t, WithPriority(PriorityLevelHigh)(req))
	assert.Equal(t, protos.PriorityLevel_PRIORITY_LEVEL_HIGH, req.GetPriority().GetPriorityLevel())

	req = new(protos.CreateInstanceRequest)
	require.NoError(t, WithPriority(PriorityLevelUnspecified)(req))
	assert.Nil(t, req.GetPriority(), "nothing set leaves the field to the host")
}

func TestCallPriorityOptions(t *testing.T) {
	r := NewRegistry()
	require.NoError(t, r.AddWorkflowN("wf", func(ctx *WorkflowContext) (any, error) {
		ctx.CallActivity("A", WithActivityPriority(PriorityLevelCritical))
		ctx.CallChildWorkflow("Child", WithChildWorkflowPriority(PriorityLevelBackground))
		ctx.CallActivity("B")
		_, err := ctx.ScheduleNewDetachedWorkflow("Detached", WithDetachedWorkflowPriority(PriorityLevelLow))
		return nil, err
	}))

	started := &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_ExecutionStarted{
		ExecutionStarted: &protos.ExecutionStartedEvent{Name: "wf", WorkflowInstance: &protos.WorkflowInstance{InstanceId: "id"}},
	}}
	resp, err := task.NewTaskExecutor(r.registry).ExecuteWorkflow(t.Context(), "id", nil, []*protos.HistoryEvent{started}, backend.ExecuteOptions{})
	require.NoError(t, err)

	levels := make(map[string]protos.PriorityLevel)
	for _, a := range resp.GetActions() {
		switch {
		case a.GetScheduleTask() != nil:
			levels[a.GetScheduleTask().GetName()] = a.GetScheduleTask().GetPriority().GetPriorityLevel()
		case a.GetCreateChildWorkflow() != nil:
			levels[a.GetCreateChildWorkflow().GetName()] = a.GetCreateChildWorkflow().GetPriority().GetPriorityLevel()
		case a.GetCreateDetachedWorkflow() != nil:
			levels[a.GetCreateDetachedWorkflow().GetName()] = a.GetCreateDetachedWorkflow().GetPriority().GetPriorityLevel()
		}
	}
	assert.Equal(t, map[string]protos.PriorityLevel{
		"A":        protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL,
		"Child":    protos.PriorityLevel_PRIORITY_LEVEL_BACKGROUND,
		"B":        protos.PriorityLevel_PRIORITY_LEVEL_UNSPECIFIED,
		"Detached": protos.PriorityLevel_PRIORITY_LEVEL_LOW,
	}, levels)
}

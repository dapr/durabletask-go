package backend

import (
	"context"
	"fmt"
	"time"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
)

type WorkItem interface {
	fmt.Stringer
	IsWorkItem() bool
}

type WorkflowWorkItem struct {
	InstanceID api.InstanceID
	NewEvents  []*HistoryEvent
	LockedBy   string
	RetryCount int32
	State      *protos.WorkflowRuntimeState
	Properties map[string]interface{}
	// receive from caller
	IncomingHistory *protos.PropagatedHistory
	// sent to each activity (child wf use state.PendingMessages)
	OutgoingHistory map[int32]*protos.PropagatedHistory
	// Context, when set, is the context of the backend's turn that scheduled
	// the work item. Once it ends, the processor stops waiting for the
	// worker's result, abandons the work item and frees its slot, as when the
	// processor itself stops: a backend whose turn can end first, such as when
	// the workflow's key moves to another host, would otherwise hold the slot
	// until the worker's stream closes. A work item whose Context ended before
	// it is processed is abandoned without being sent to the worker. A result
	// that arrived before the end is still completed. An executor that runs
	// the workflow inline frees the slot once it returns.
	Context context.Context
}

// String implements core.WorkItem and fmt.Stringer
func (wi WorkflowWorkItem) String() string {
	return fmt.Sprintf("%s (%d event(s))", wi.InstanceID, len(wi.NewEvents))
}

// IsWorkItem implements core.WorkItem
func (wi WorkflowWorkItem) IsWorkItem() bool {
	return true
}

func (wi *WorkflowWorkItem) GetAbandonDelay() time.Duration {
	switch {
	case wi.RetryCount == 0:
		return time.Duration(0) // no delay
	case wi.RetryCount > 100:
		return 5 * time.Minute // max delay
	default:
		return time.Duration(wi.RetryCount) * time.Second // linear backoff
	}
}

type ActivityWorkItem struct {
	SequenceNumber int64
	InstanceID     api.InstanceID
	NewEvent       *HistoryEvent
	Result         *HistoryEvent
	LockedBy       string
	Properties     map[string]interface{}
	// receive from caller
	IncomingHistory *protos.PropagatedHistory
}

// String implements core.WorkItem and fmt.Stringer
func (wi ActivityWorkItem) String() string {
	name := wi.NewEvent.GetTaskScheduled().GetName()
	taskID := wi.NewEvent.EventId
	return fmt.Sprintf("%s/%s#%d", wi.InstanceID, name, taskID)
}

// IsWorkItem implements core.WorkItem
func (wi ActivityWorkItem) IsWorkItem() bool {
	return true
}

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
	// CompletionToken is the completion token of the dispatch the work
	// item's result was computed from, so that a backend can tell which
	// worker response it completes or abandons. A workflow that continues as
	// new is dispatched again within the same work item, and only the token
	// of the last dispatch is kept. The token is set only by an executor
	// that delivers results by callback, such as the gRPC executor, and is
	// empty otherwise.
	CompletionToken string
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
	// CompletionToken is the completion token of the dispatch the work
	// item's result was taken from. Like WorkflowWorkItem.CompletionToken,
	// it is set only by an executor that delivers results by callback.
	CompletionToken string
	// CompletionWaitsForSave is true when the dispatch the result was taken from
	// was sent on a work item stream whose worker advertised
	// WORKER_CAPABILITY_ACTIVITY_COMPLETION_WAITS_FOR_SAVE. The backend may then
	// answer the worker's CompleteActivityTask only once the result is
	// recorded in the workflow that scheduled the activity.
	CompletionWaitsForSave bool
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

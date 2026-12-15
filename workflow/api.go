package workflow

import (
	"time"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/kit/ptr"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type NewWorkflowOptions api.NewWorkflowOptions
type FetchWorkflowMetadataOptions api.FetchWorkflowMetadataOptions
type RaiseEventOptions api.RaiseEventOptions
type TerminateOptions api.TerminateOptions
type PurgeOptions api.PurgeOptions
type SuspendOptions api.SuspendOptions
type ResumeOptions api.ResumeOptions
type RerunOptions api.RerunOptions
type ListInstanceIDsOptions api.ListInstanceIDsOptions
type ListInstancesOptions api.ListInstancesOptions
type GetInstanceHistoryOptions api.GetInstanceHistoryOptions

// WithInstanceID configures an explicit workflow instance ID. If not
// specified, a random UUID value will be used for the workflow instance ID.
func WithInstanceID(id string) NewWorkflowOptions {
	return NewWorkflowOptions(api.WithInstanceID(api.InstanceID(id)))
}

// WithInput configures an input for the workflow. The specified input must be
// serializable.
func WithInput(input any) NewWorkflowOptions {
	return NewWorkflowOptions(api.WithInput(input))
}

// WithRawInput configures an input for the workflow. The specified input must
// be a string.
func WithRawInput(rawInput *wrapperspb.StringValue) NewWorkflowOptions {
	return NewWorkflowOptions(api.WithRawInput(rawInput))
}

// WithStartTime configures a start time at which the workflow should start
// running. Note that the actual start time could be later than the specified
// start time if the task hub is under load or if the app is not running at the
// specified start time.
func WithStartTime(startTime time.Time) NewWorkflowOptions {
	return NewWorkflowOptions(api.WithStartTime(startTime))
}

type (
	Ordering              = api.Ordering
	OrderingFailurePolicy = api.OrderingFailurePolicy
	PriorityLevel         = protos.PriorityLevel
)

const (
	PriorityLevelUnspecified = protos.PriorityLevel_PRIORITY_LEVEL_UNSPECIFIED
	PriorityLevelCritical    = protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL
	PriorityLevelHigh        = protos.PriorityLevel_PRIORITY_LEVEL_HIGH
	PriorityLevelNormal      = protos.PriorityLevel_PRIORITY_LEVEL_NORMAL
	PriorityLevelLow         = protos.PriorityLevel_PRIORITY_LEVEL_LOW
	PriorityLevelBackground  = protos.PriorityLevel_PRIORITY_LEVEL_BACKGROUND
)

// WithPriority starts the workflow at a priority level.
func WithPriority(level PriorityLevel) NewWorkflowOptions {
	return NewWorkflowOptions(api.WithPriority(level))
}

const (
	OrderingFailurePolicyContinue = api.OrderingFailurePolicyContinue
	OrderingFailurePolicyBlock    = api.OrderingFailurePolicyBlock
	OrderingFailurePolicyCancel   = api.OrderingFailurePolicyCancel
)

// WithOrdering queues the workflow under o: it stays pending and runs only
// once each workflow accepted before it under the key has finished.
func WithOrdering(o Ordering) NewWorkflowOptions {
	return NewWorkflowOptions(api.WithOrdering(o))
}

// WithFetchPayloads configures whether to load workflow inputs, outputs, and
// custom status values, which could be large.
func WithFetchPayloads(fetchPayloads bool) FetchWorkflowMetadataOptions {
	return FetchWorkflowMetadataOptions(api.WithFetchPayloads(fetchPayloads))
}

// WithEventPayload configures an event payload. The specified payload must be
// serializable.
func WithEventPayload(data any) RaiseEventOptions {
	return RaiseEventOptions(api.WithEventPayload(data))
}

// WithRawEventData configures an event payload that is a raw, unprocessed
// string (e.g. JSON data).
func WithRawEventData(data *wrapperspb.StringValue) RaiseEventOptions {
	return RaiseEventOptions(api.WithRawEventData(data))
}

// WithOutput configures an output for the terminated workflow. The specified
// output must be serializable.
func WithOutput(data any) TerminateOptions {
	return TerminateOptions(api.WithOutput(data))
}

// WithRawOutput configures a raw, unprocessed output (i.e. pre-serialized) for
// the terminated workflow.
func WithRawOutput(data *wrapperspb.StringValue) TerminateOptions {
	return TerminateOptions(api.WithRawOutput(data))
}

// WithRecursiveTerminate configures whether to terminate all child-workflows
// created by the target workflow.
func WithRecursiveTerminate(recursive bool) TerminateOptions {
	return TerminateOptions(api.WithRecursiveTerminate(recursive))
}

// WithRecursivePurge configures whether to purge all child-workflows created
// by the target workflow.
func WithRecursivePurge(recursive bool) PurgeOptions {
	return PurgeOptions(api.WithRecursivePurge(recursive))
}

func WithForcePurge(force bool) PurgeOptions {
	return PurgeOptions(api.WithForcePurge(force))
}

func WorkflowMetadataIsRunning(o *WorkflowMetadata) bool {
	return !WorkflowMetadataIsComplete(o)
}

func WorkflowMetadataIsComplete(o *WorkflowMetadata) bool {
	return api.WorkflowMetadataIsComplete(ptr.Of(protos.WorkflowMetadata(*o)))
}

func WithRerunInput(input any) RerunOptions {
	return RerunOptions(api.WithRerunInput(input))
}

func WithRerunNewInstanceID(id string) RerunOptions {
	return RerunOptions(api.WithRerunNewInstanceID(api.InstanceID(id)))
}

func WithRerunNewChildInstanceID(id string) RerunOptions {
	return RerunOptions(func(o *protos.RerunWorkflowFromEventRequest) error {
		o.NewChildWorkflowInstanceID = ptr.Of(id)
		return nil
	})
}

func WithListInstanceIDsPageSize(pageSize uint32) ListInstanceIDsOptions {
	return ListInstanceIDsOptions(api.WithListInstanceIDsPageSize(pageSize))
}

func WithListInstanceIDsContinuationToken(token string) ListInstanceIDsOptions {
	return ListInstanceIDsOptions(api.WithListInstanceIDsContinuationToken(token))
}

// WithListInstanceIDsInstanceIDPrefix lists only the instances whose ID starts
// with prefix, such as the runs of a workflow schedule ("<name>_").
func WithListInstanceIDsInstanceIDPrefix(prefix string) ListInstanceIDsOptions {
	return ListInstanceIDsOptions(api.WithListInstanceIDsInstanceIDPrefix(prefix))
}

// WithListInstancesPageSize sets the maximum number of instances in one page.
// The server can use a smaller maximum.
func WithListInstancesPageSize(pageSize uint32) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesPageSize(pageSize))
}

// WithListInstancesContinuationToken continues a listing from the token of
// the previous ListInstances response.
func WithListInstancesContinuationToken(token string) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesContinuationToken(token))
}

// WithListInstancesInstanceIDPrefix lists only the instances whose ID starts
// with prefix.
func WithListInstancesInstanceIDPrefix(prefix string) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesInstanceIDPrefix(prefix))
}

// WithListInstancesRuntimeStatus lists only the instances whose runtime status
// is one of statuses, such as StatusRunning.
func WithListInstancesRuntimeStatus(statuses ...api.OrchestrationStatus) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesRuntimeStatus(statuses...))
}

// WithListInstancesCreatedTimeFrom lists only the instances created at or
// after t. A zero t removes this bound.
func WithListInstancesCreatedTimeFrom(t time.Time) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesCreatedTimeFrom(t))
}

// WithListInstancesCreatedTimeTo lists only the instances created before t.
// A zero t removes this bound.
func WithListInstancesCreatedTimeTo(t time.Time) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesCreatedTimeTo(t))
}

// WithListInstancesCompletedTimeFrom lists only the instances that completed
// at or after t. A zero t removes this bound.
func WithListInstancesCompletedTimeFrom(t time.Time) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesCompletedTimeFrom(t))
}

// WithListInstancesCompletedTimeTo lists only the instances that completed
// before t. A zero t removes this bound.
func WithListInstancesCompletedTimeTo(t time.Time) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesCompletedTimeTo(t))
}

// WithListInstancesMinDuration lists only the instances whose duration is at
// least d. The duration is the completed time minus the created time. For an
// instance that has not completed, the server uses its current time. A zero
// or negative d removes this bound.
func WithListInstancesMinDuration(d time.Duration) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesMinDuration(d))
}

// WithListInstancesMaxDuration lists only the instances whose duration is
// less than d. The duration is the completed time minus the created time. For
// an instance that has not completed, the server uses its current time. A
// zero or negative d removes this bound.
func WithListInstancesMaxDuration(d time.Duration) ListInstancesOptions {
	return ListInstancesOptions(api.WithListInstancesMaxDuration(d))
}

// WithAppID targets the new workflow at the app with the given app ID rather
// than the local app.
func WithAppID(appID string) NewWorkflowOptions {
	return NewWorkflowOptions(api.WithAppID(appID))
}

// WithFetchAppID targets the metadata fetch at the workflow instance owned by
// the app with the given app ID rather than the local app.
func WithFetchAppID(appID string) FetchWorkflowMetadataOptions {
	return FetchWorkflowMetadataOptions(api.WithFetchAppID(appID))
}

// WithRaiseEventAppID targets the event at the workflow instance owned by the
// app with the given app ID rather than the local app.
func WithRaiseEventAppID(appID string) RaiseEventOptions {
	return RaiseEventOptions(api.WithRaiseEventAppID(appID))
}

// WithTerminateAppID targets the termination at the workflow instance owned by
// the app with the given app ID rather than the local app.
func WithTerminateAppID(appID string) TerminateOptions {
	return TerminateOptions(api.WithTerminateAppID(appID))
}

// WithSuspendAppID targets the suspension at the workflow instance owned by
// the app with the given app ID rather than the local app.
func WithSuspendAppID(appID string) SuspendOptions {
	return SuspendOptions(api.WithSuspendAppID(appID))
}

// WithResumeAppID targets the resumption at the workflow instance owned by the
// app with the given app ID rather than the local app.
func WithResumeAppID(appID string) ResumeOptions {
	return ResumeOptions(api.WithResumeAppID(appID))
}

// WithPurgeAppID targets the purge at the workflow instance owned by the app
// with the given app ID rather than the local app. The purge is delegated to
// the target app, which honours the caller's recursive flag.
func WithPurgeAppID(appID string) PurgeOptions {
	return PurgeOptions(api.WithPurgeAppID(appID))
}

// WithRerunAppID targets the rerun at the workflow instance owned by the app
// with the given app ID rather than the local app.
func WithRerunAppID(appID string) RerunOptions {
	return RerunOptions(api.WithRerunAppID(appID))
}

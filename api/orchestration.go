package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/kit/ptr"
)

type OrchestrationStatus = protos.OrchestrationStatus

const (
	RUNTIME_STATUS_RUNNING          OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_RUNNING
	RUNTIME_STATUS_COMPLETED        OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED
	RUNTIME_STATUS_CONTINUED_AS_NEW OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW
	RUNTIME_STATUS_FAILED           OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED
	RUNTIME_STATUS_CANCELED         OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_CANCELED
	RUNTIME_STATUS_TERMINATED       OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED
	RUNTIME_STATUS_PENDING          OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_PENDING
	RUNTIME_STATUS_SUSPENDED        OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_SUSPENDED
	RUNTIME_STATUS_STALLED          OrchestrationStatus = protos.OrchestrationStatus_ORCHESTRATION_STATUS_STALLED
)

// InstanceID is a unique identifier for a workflow instance.
type InstanceID string

func (i InstanceID) String() string {
	return string(i)
}

// NewWorkflowOptions configures options for starting a new workflow.
type NewWorkflowOptions func(*protos.CreateInstanceRequest) error

// GetWorkflowMetadataOptions is a set of options for fetching workflow metadata.
type FetchWorkflowMetadataOptions func(*protos.GetInstanceRequest)

// RaiseEventOptions is a set of options for raising a workflow event.
type RaiseEventOptions func(*protos.RaiseEventRequest) error

// TerminateOptions is a set of options for terminating a workflow.
type TerminateOptions func(*protos.TerminateRequest) error

// PurgeOptions is a set of options for purging a workflow.
type PurgeOptions func(*protos.PurgeInstancesRequest) error

// SuspendOptions is a set of options for suspending a workflow.
type SuspendOptions func(*protos.SuspendRequest) error

// ResumeOptions is a set of options for resuming a workflow.
type ResumeOptions func(*protos.ResumeRequest) error

type RerunOptions func(*protos.RerunWorkflowFromEventRequest) error

type ListInstanceIDsOptions func(*protos.ListInstanceIDsRequest) error

// ListInstancesOptions is a set of options for listing workflow instances
// with their summaries.
type ListInstancesOptions func(*protos.ListInstancesRequest) error

type GetInstanceHistoryOptions func(*protos.GetInstanceHistoryRequest) error

// WithInstanceID configures an explicit workflow instance ID. If not specified,
// a random UUID value will be used for the workflow instance ID.
func WithInstanceID(id InstanceID) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		req.InstanceId = string(id)
		return nil
	}
}

// WithInput configures an input for the workflow. The specified input must be serializable.
// Proto message types are serialized with protojson; all other types use encoding/json.
func WithInput(input any) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		bytes, err := marshalData(input)
		if err != nil {
			return err
		}
		req.Input = wrapperspb.String(string(bytes))
		return nil
	}
}

// WithRawInput configures an input for the workflow. The specified input must be a string.
func WithRawInput(rawInput *wrapperspb.StringValue) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		req.Input = rawInput
		return nil
	}
}

// WithPriority sets the caller's priority level.
func WithPriority(level protos.PriorityLevel) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		p, err := NewPriority(level)
		if err != nil {
			return err
		}
		req.Priority = p
		return nil
	}
}

// NewPriority builds a Priority from a level, nil for an unspecified level, and
// rejects a level the enum does not have.
func NewPriority(level protos.PriorityLevel) (*protos.Priority, error) {
	if level == protos.PriorityLevel_PRIORITY_LEVEL_UNSPECIFIED {
		return nil, nil
	}
	p := &protos.Priority{PriorityLevel: level.Enum()}
	if err := ValidatePriority(p); err != nil {
		return nil, err
	}
	return p, nil
}

// ResolvePriority is the call's priority, else the parent's. A level the enum
// does not have counts as unset, on either.
func ResolvePriority(call, parent *protos.Priority) *protos.Priority {
	for _, p := range []*protos.Priority{call, parent} {
		if p.GetPriorityLevel() != protos.PriorityLevel_PRIORITY_LEVEL_UNSPECIFIED && ValidatePriority(p) == nil {
			return proto.CloneOf(p)
		}
	}
	return nil
}

// ValidatePriority rejects a level the enum does not have.
func ValidatePriority(p *protos.Priority) error {
	if p == nil {
		return nil
	}
	if _, ok := protos.PriorityLevel_name[int32(p.GetPriorityLevel())]; !ok {
		return fmt.Errorf("unknown priority level %d", p.GetPriorityLevel())
	}
	return nil
}

// WithStartTime configures a start time at which the workflow should start running.
// Note that the actual start time could be later than the specified start time if the
// task hub is under load or if the app is not running at the specified start time.
func WithStartTime(startTime time.Time) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		req.ScheduledStartTimestamp = timestamppb.New(startTime)
		return nil
	}
}

// OrderingFailurePolicy is what a workflow does when the workflow before it
// under its ordering key ran and did not complete successfully.
type OrderingFailurePolicy = protos.OrderingFailurePolicy

const (
	// OrderingFailurePolicyContinue runs the workflow anyway. The default.
	OrderingFailurePolicyContinue = protos.OrderingFailurePolicy_ORDERING_FAILURE_POLICY_CONTINUE
	// OrderingFailurePolicyBlock keeps the workflow pending, holding up the
	// key, until the failed workflow is started again under its instance ID
	// and completes, or is purged.
	OrderingFailurePolicyBlock = protos.OrderingFailurePolicy_ORDERING_FAILURE_POLICY_BLOCK
	// OrderingFailurePolicyCancel completes the workflow as terminated
	// without running it.
	OrderingFailurePolicyCancel = protos.OrderingFailurePolicy_ORDERING_FAILURE_POLICY_CANCEL
)

// Ordering queues a workflow behind every other workflow of the same app
// started with the same key: it stays pending and runs only once each
// workflow accepted before it under the key has finished. The Dapr backend
// enforces it.
type Ordering struct {
	// Key names the queue.
	Key string
	// OnPredecessorFailure is what the workflow does when the workflow
	// before it under the key did not complete successfully.
	OnPredecessorFailure OrderingFailurePolicy
}

// WithOrdering queues the workflow under o.
func WithOrdering(o Ordering) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		req.Ordering = &protos.WorkflowOrdering{Key: o.Key, OnPredecessorFailure: ptr.Of(o.OnPredecessorFailure)}
		return nil
	}
}

// WithEnforceUniqueInstanceID configures scheduling to fail if an instance
// with the same ID already exists, whether active or completed. The gRPC
// client surfaces the failure as a gRPC ALREADY_EXISTS status, while the
// in-process client returns an error wrapping api.ErrDuplicateInstance.
// Without it, an existing completed instance is restarted.
func WithEnforceUniqueInstanceID() NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		req.EnforceUniqueInstanceId = true
		return nil
	}
}

// WithTags sets tags on the workflow instance. They are recorded on its
// ExecutionStarted event and carried across ContinueAsNew.
func WithTags(tags map[string]string) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		req.Tags = maps.Clone(tags)
		return nil
	}
}

// WithFetchPayloads configures whether to load workflow inputs, outputs, and custom status values, which could be large.
func WithFetchPayloads(fetchPayloads bool) FetchWorkflowMetadataOptions {
	return func(req *protos.GetInstanceRequest) {
		req.GetInputsAndOutputs = fetchPayloads
	}
}

// WithEventPayload configures an event payload. The specified payload must be serializable.
func WithEventPayload(data any) RaiseEventOptions {
	return func(req *protos.RaiseEventRequest) error {
		bytes, err := marshalData(data)
		if err != nil {
			return err
		}
		req.Input = wrapperspb.String(string(bytes))
		return nil
	}
}

// WithRawEventData configures an event payload that is a raw, unprocessed string (e.g. JSON data).
func WithRawEventData(data *wrapperspb.StringValue) RaiseEventOptions {
	return func(req *protos.RaiseEventRequest) error {
		req.Input = data
		return nil
	}
}

// WithOutput configures an output for the terminated workflow. The specified output must be serializable.
func WithOutput(data any) TerminateOptions {
	return func(req *protos.TerminateRequest) error {
		bytes, err := marshalData(data)
		if err != nil {
			return err
		}
		req.Output = wrapperspb.String(string(bytes))
		return nil
	}
}

// WithRawOutput configures a raw, unprocessed output (i.e. pre-serialized) for the terminated workflow.
func WithRawOutput(data *wrapperspb.StringValue) TerminateOptions {
	return func(req *protos.TerminateRequest) error {
		req.Output = data
		return nil
	}
}

// WithRecursiveTerminate configures whether to terminate all child workflows created by the target workflow.
func WithRecursiveTerminate(recursive bool) TerminateOptions {
	return func(req *protos.TerminateRequest) error {
		req.Recursive = recursive
		return nil
	}
}

// WithRecursivePurge configures whether to purge all child workflows created by the target workflow.
func WithRecursivePurge(recursive bool) PurgeOptions {
	return func(req *protos.PurgeInstancesRequest) error {
		req.Recursive = recursive
		return nil
	}
}

// WithForcePurge configures whether to purge a workflow, regardless of its
// state or if it is processable/being processed. Highly discouraged to use
// unless you know what you are doing.
func WithForcePurge(force bool) PurgeOptions {
	return func(req *protos.PurgeInstancesRequest) error {
		req.Force = &force
		return nil
	}
}

func WorkflowMetadataIsRunning(o *protos.WorkflowMetadata) bool {
	return !WorkflowMetadataIsComplete(o)
}

func WorkflowMetadataIsComplete(o *protos.WorkflowMetadata) bool {
	return o.GetRuntimeStatus() == protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED ||
		o.GetRuntimeStatus() == protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED ||
		o.GetRuntimeStatus() == protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED ||
		o.GetRuntimeStatus() == protos.OrchestrationStatus_ORCHESTRATION_STATUS_CANCELED
}

func WithRerunInput(input any) RerunOptions {
	return func(req *protos.RerunWorkflowFromEventRequest) error {
		req.OverwriteInput = true

		if input == nil {
			return nil
		}

		bytes, err := marshalData(input)
		if err != nil {
			return err
		}

		req.Input = wrapperspb.String(string(bytes))

		return nil
	}
}

// protoMarshaler uses default protojson options so JSON output uses camelCase
// field names (the protojson default).
var protoMarshaler = protojson.MarshalOptions{}

// marshalData serializes v to JSON. Proto message types use protojson for
// correct handling of well-known types (e.g. google.protobuf.Struct);
// all other types use encoding/json.
func marshalData(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if msg, ok := v.(proto.Message); ok {
		return protoMarshaler.Marshal(msg)
	}
	return json.Marshal(v)
}

func WithRerunNewInstanceID(id InstanceID) RerunOptions {
	return func(req *protos.RerunWorkflowFromEventRequest) error {
		req.NewInstanceID = ptr.Of(id.String())
		return nil
	}
}

func WithListInstanceIDsPageSize(pageSize uint32) ListInstanceIDsOptions {
	return func(req *protos.ListInstanceIDsRequest) error {
		req.PageSize = &pageSize
		return nil
	}
}

func WithListInstanceIDsContinuationToken(token string) ListInstanceIDsOptions {
	return func(req *protos.ListInstanceIDsRequest) error {
		req.ContinuationToken = &token
		return nil
	}
}

// WithListInstanceIDsInstanceIDPrefix lists only the instances whose ID starts
// with prefix.
func WithListInstanceIDsInstanceIDPrefix(prefix string) ListInstanceIDsOptions {
	return func(req *protos.ListInstanceIDsRequest) error {
		req.InstanceIdPrefix = &prefix
		return nil
	}
}

// WithListInstancesPageSize sets the maximum number of instances in one page.
// The server can use a smaller maximum.
func WithListInstancesPageSize(pageSize uint32) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		req.PageSize = &pageSize
		return nil
	}
}

// WithListInstancesContinuationToken continues a listing from the token of
// the previous ListInstances response. A token from ListInstanceIDs is not
// valid here.
func WithListInstancesContinuationToken(token string) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		req.ContinuationToken = &token
		return nil
	}
}

// WithListInstancesInstanceIDPrefix lists only the instances whose ID starts
// with prefix.
func WithListInstancesInstanceIDPrefix(prefix string) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		req.InstanceIdPrefix = &prefix
		return nil
	}
}

// WithListInstancesRuntimeStatus lists only the instances whose runtime status
// is one of statuses. Each use adds to the statuses of the earlier uses.
func WithListInstancesRuntimeStatus(statuses ...OrchestrationStatus) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		for _, s := range statuses {
			if _, ok := protos.OrchestrationStatus_name[int32(s)]; !ok {
				return fmt.Errorf("unknown runtime status %d", int32(s))
			}
		}
		f := listInstancesFilter(req)
		f.RuntimeStatus = append(f.RuntimeStatus, statuses...)
		return nil
	}
}

// WithListInstancesCreatedTimeFrom lists only the instances created at or
// after t. A zero t removes this bound.
func WithListInstancesCreatedTimeFrom(t time.Time) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		listInstancesFilter(req).CreatedTimeFrom = timestampOrNil(t)
		return nil
	}
}

// WithListInstancesCreatedTimeTo lists only the instances created before t.
// A zero t removes this bound.
func WithListInstancesCreatedTimeTo(t time.Time) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		listInstancesFilter(req).CreatedTimeTo = timestampOrNil(t)
		return nil
	}
}

// WithListInstancesCompletedTimeFrom lists only the instances that completed
// at or after t. An instance that has not completed does not match. A zero t
// removes this bound.
func WithListInstancesCompletedTimeFrom(t time.Time) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		listInstancesFilter(req).CompletedTimeFrom = timestampOrNil(t)
		return nil
	}
}

// WithListInstancesCompletedTimeTo lists only the instances that completed
// before t. An instance that has not completed does not match. A zero t
// removes this bound.
func WithListInstancesCompletedTimeTo(t time.Time) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		listInstancesFilter(req).CompletedTimeTo = timestampOrNil(t)
		return nil
	}
}

// WithListInstancesMinDuration lists only the instances whose duration is at
// least d. The duration is the completed time minus the created time. For an
// instance that has not completed, the server uses its current time. A zero
// or negative d removes this bound.
func WithListInstancesMinDuration(d time.Duration) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		listInstancesFilter(req).MinDuration = durationOrNil(d)
		return nil
	}
}

// WithListInstancesMaxDuration lists only the instances whose duration is
// less than d. The duration is the completed time minus the created time. For
// an instance that has not completed, the server uses its current time. A
// zero or negative d removes this bound.
func WithListInstancesMaxDuration(d time.Duration) ListInstancesOptions {
	return func(req *protos.ListInstancesRequest) error {
		listInstancesFilter(req).MaxDuration = durationOrNil(d)
		return nil
	}
}

// listInstancesFilter returns the filter of req, and allocates it if it is
// nil.
func listInstancesFilter(req *protos.ListInstancesRequest) *protos.ListInstancesFilter {
	if req.Filter == nil {
		req.Filter = new(protos.ListInstancesFilter)
	}
	return req.Filter
}

// timestampOrNil returns nil for a zero t, so that the bound is unset.
func timestampOrNil(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// durationOrNil returns nil for a zero or negative d, so that the bound is
// unset.
func durationOrNil(d time.Duration) *durationpb.Duration {
	if d <= 0 {
		return nil
	}
	return durationpb.New(d)
}

// routerWithTargetAppID returns r (allocating if nil) with the target app ID set.
func routerWithTargetAppID(r *protos.TaskRouter, appID string) *protos.TaskRouter {
	if r == nil {
		r = new(protos.TaskRouter)
	}
	r.TargetAppID = ptr.Of(appID)
	return r
}

// ValidateTaskRouter enforces the router invariant that cannot be checked
// inside a single option because options are order-independent: a target app
// namespace must be paired with a target app ID. Clients call this after
// applying all options. A nil router is valid.
func ValidateTaskRouter(r *protos.TaskRouter) error {
	if r.GetTargetAppNamespace() != "" && r.GetTargetAppID() == "" {
		return errors.New("a target app namespace requires a target app ID")
	}
	return nil
}

// WithAppID targets the new workflow at the app with the given app ID rather
// than the local app. The target app's access policy governs whether the
// schedule is permitted.
func WithAppID(appID string) NewWorkflowOptions {
	return func(req *protos.CreateInstanceRequest) error {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
		return nil
	}
}

// WithFetchAppID targets the metadata fetch at the workflow instance owned by
// the app with the given app ID rather than the local app.
func WithFetchAppID(appID string) FetchWorkflowMetadataOptions {
	return func(req *protos.GetInstanceRequest) {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
	}
}

// WithRaiseEventAppID targets the event at the workflow instance owned by the
// app with the given app ID rather than the local app.
func WithRaiseEventAppID(appID string) RaiseEventOptions {
	return func(req *protos.RaiseEventRequest) error {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
		return nil
	}
}

// WithTerminateAppID targets the termination at the workflow instance owned by
// the app with the given app ID rather than the local app.
func WithTerminateAppID(appID string) TerminateOptions {
	return func(req *protos.TerminateRequest) error {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
		return nil
	}
}

// WithSuspendAppID targets the suspension at the workflow instance owned by
// the app with the given app ID rather than the local app.
func WithSuspendAppID(appID string) SuspendOptions {
	return func(req *protos.SuspendRequest) error {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
		return nil
	}
}

// WithResumeAppID targets the resumption at the workflow instance owned by the
// app with the given app ID rather than the local app.
func WithResumeAppID(appID string) ResumeOptions {
	return func(req *protos.ResumeRequest) error {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
		return nil
	}
}

// WithPurgeAppID targets the purge at the workflow instance owned by the app
// with the given app ID rather than the local app. The purge is delegated to
// the target app, which honours the caller's recursive flag.
func WithPurgeAppID(appID string) PurgeOptions {
	return func(req *protos.PurgeInstancesRequest) error {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
		return nil
	}
}

// WithRerunAppID targets the rerun at the workflow instance owned by the app
// with the given app ID rather than the local app.
func WithRerunAppID(appID string) RerunOptions {
	return func(req *protos.RerunWorkflowFromEventRequest) error {
		req.Router = routerWithTargetAppID(req.GetRouter(), appID)
		return nil
	}
}

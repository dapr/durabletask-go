package task

import (
	"context"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
)

// CallActivityOption is the interface for options passed to CallActivity.
type CallActivityOption interface {
	applyActivityOption(*callActivityOptions) error
}

type CallActivityOptionFunc func(*callActivityOptions) error

func (f CallActivityOptionFunc) applyActivityOption(opts *callActivityOptions) error {
	return f(opts)
}

type callActivityOptions struct {
	rawInput           *wrapperspb.StringValue
	retryPolicy        *RetryPolicy
	targetAppID        *string
	targetAppNamespace *string
	propagationScope   *protos.HistoryPropagationScope
	priority           *protos.Priority
}

// WithActivityPriority sets the activity's level, else it inherits the workflow's.
func WithActivityPriority(level protos.PriorityLevel) CallActivityOptionFunc {
	return func(opts *callActivityOptions) error {
		p := api.NewPriority(level)
		if err := api.ValidatePriority(p); err != nil {
			return err
		}
		opts.priority = p
		return nil
	}
}

type RetryPolicy struct {
	// Max number of attempts to try the activity call, first execution inclusive
	MaxAttempts int
	// Timespan to wait for the first retry
	InitialRetryInterval time.Duration
	// Used to determine rate of increase of back-off
	BackoffCoefficient float64
	// Max timespan to wait for a retry
	MaxRetryInterval time.Duration
	// Total timeout across all the retries performed
	RetryTimeout time.Duration
	// Optional function to control if retries should proceed
	Handle func(error) bool
}

func (policy *RetryPolicy) Validate() error {
	if policy.InitialRetryInterval <= 0 {
		return fmt.Errorf("InitialRetryInterval must be greater than 0")
	}
	if policy.MaxAttempts <= 0 {
		// setting 1 max attempt is equivalent to not retrying
		policy.MaxAttempts = 1
	}
	if policy.BackoffCoefficient <= 0 {
		policy.BackoffCoefficient = 1
	}
	if policy.MaxRetryInterval <= 0 {
		policy.MaxRetryInterval = math.MaxInt64
	}
	if policy.RetryTimeout <= 0 {
		policy.RetryTimeout = math.MaxInt64
	}
	if policy.Handle == nil {
		policy.Handle = func(err error) bool {
			return true
		}
	}
	return nil
}

func WithActivityAppID(targetAppID string) CallActivityOptionFunc {
	return func(opt *callActivityOptions) error {
		opt.targetAppID = &targetAppID
		return nil
	}
}

// WithActivityAppNamespace specifies the Dapr namespace that hosts the target
// activity. When set, the routing envelope carries a targetAppNamespace so
// the caller sidecar performs a durable cross-namespace dispatch (service
// invocation with per-hop reminders) rather than a direct actor call via
// placement. Must be combined with WithActivityAppID; setting a namespace
// without an app ID is rejected when the activity is scheduled.
// Cross-namespace calls are gated by the WorkflowAccessPolicy feature: a
// policy on the target side must explicitly permit the caller's
// (namespace, appID).
func WithActivityAppNamespace(namespace string) CallActivityOptionFunc {
	return func(opt *callActivityOptions) error {
		opt.targetAppNamespace = &namespace
		return nil
	}
}

// WithActivityInput configures an input for an activity invocation.
// The specified input must be JSON serializable.
func WithActivityInput(input any) CallActivityOptionFunc {
	return func(opt *callActivityOptions) error {
		data, err := marshalData(input)
		if err != nil {
			return err
		}
		opt.rawInput = wrapperspb.String(string(data))
		return nil
	}
}

// WithRawActivityInput configures a raw input for an activity invocation.
func WithRawActivityInput(input *wrapperspb.StringValue) CallActivityOptionFunc {
	return func(opt *callActivityOptions) error {
		opt.rawInput = input
		return nil
	}
}

func WithActivityRetryPolicy(policy *RetryPolicy) CallActivityOptionFunc {
	return func(opt *callActivityOptions) error {
		if policy == nil {
			return nil
		}
		err := policy.Validate()
		if err != nil {
			return err
		}
		opt.retryPolicy = policy
		return nil
	}
}

// ActivityContext is the context parameter type for activity implementations.
type ActivityContext interface {
	GetInput(resultPtr any) error
	GetTaskID() int32
	GetTaskExecutionID() string
	Context() context.Context
	GetTraceContext() *protos.TraceContext
	GetPropagatedHistory() *api.PropagatedHistory
}

type activityContext struct {
	TaskID          int32
	TaskExecutionID string
	Name            string
	TraceContext    *protos.TraceContext

	rawInput          []byte
	ctx               context.Context
	propagatedHistory *api.PropagatedHistory
}

// Activity is the functional interface for activity implementations.
type Activity func(ctx ActivityContext) (any, error)

func newTaskActivityContext(ctx context.Context, taskID int32, ts *protos.TaskScheduledEvent, propagatedHistory *api.PropagatedHistory) *activityContext {
	return &activityContext{
		TaskID:            taskID,
		TaskExecutionID:   ts.TaskExecutionId,
		Name:              ts.Name,
		TraceContext:      ts.ParentTraceContext,
		rawInput:          []byte(ts.Input.GetValue()),
		ctx:               ctx,
		propagatedHistory: propagatedHistory,
	}
}

// GetInput unmarshals the serialized activity input and saves the result into [v].
func (actx *activityContext) GetInput(v any) error {
	return unmarshalData(actx.rawInput, v)
}

func (actx *activityContext) Context() context.Context {
	return actx.ctx
}

func (actx *activityContext) GetTaskID() int32 {
	return actx.TaskID
}

func (actx *activityContext) GetTaskExecutionID() string {
	return actx.TaskExecutionID
}

func (actx *activityContext) GetTraceContext() *protos.TraceContext {
	return actx.TraceContext
}

func (actx *activityContext) GetPropagatedHistory() *api.PropagatedHistory {
	return actx.propagatedHistory
}

package task

import (
	"cmp"
	"container/list"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/helpers"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/kit/ptr"
)

// externalEventIndefiniteFireAt is the sentinel fire-at value used for the
// synthetic timer backing WaitForExternalEvent calls with a negative
// timeout. It is chosen far enough in the future that it effectively never
// fires, and is used on replay to recognize optional pending timers that
// may be absent from histories produced by prior releases (see
// dropOptionalExternalEventTimerAt).
var externalEventIndefiniteFireAt = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)

type recordedDetachedSpawn struct {
	eventID    int32
	instanceID string
}

// Workflow is the functional interface for workflow functions.
type Workflow func(ctx *WorkflowContext) (any, error)

// WorkflowContext is the parameter type for workflow functions.
type WorkflowContext struct {
	ID             api.InstanceID
	Name           string
	VersionName    *string
	IsReplaying    bool
	CurrentTimeUtc time.Time

	registry            *TaskRegistry
	rawInput            []byte
	oldEvents           []*protos.HistoryEvent
	newEvents           []*protos.HistoryEvent
	suspendedEvents     []*protos.HistoryEvent
	isSuspended         bool
	isTerminated        bool
	historyIndex        int
	sequenceNumber      int32
	pendingActions      map[int32]*protos.WorkflowAction
	pendingTasks        map[int32]*completableTask
	continuedAsNew      bool
	continuedAsNewInput any
	customStatus        string

	// executionID is the execution ID of the ExecutionStarted event, which
	// nextTaskExecutionID derives TaskExecutionIds from.
	executionID string

	bufferedExternalEvents     map[string]*list.List
	pendingExternalEventTasks  map[string]*list.List
	saveBufferedExternalEvents bool
	logger                     backend.Logger
	historyPatches             map[string]bool
	appliedPatches             map[string]bool
	encounteredPatches         []string
	propagatedHistory          *api.PropagatedHistory

	// defaultDetachedWorkflowCounter tracks how many ScheduleNewDetachedWorkflow
	// calls have used the default-generated instance ID this execution.
	// It is incremented only when the caller does not pass
	// WithDetachedWorkflowInstanceID, so the suffix on generated IDs
	// reflects the order of default-ID spawns rather than the global
	// action sequence. Reset by start() each replay so the same workflow
	// code path always produces the same IDs.
	defaultDetachedWorkflowCounter int32

	// recordedDetachedIDs holds the instance IDs of the detached workflows
	// already spawned according to past history, in order. The Nth
	// ScheduleNewDetachedWorkflow call of an execution returns the Nth
	// recorded ID, so a replay under a different caller instance ID (a
	// rerun) keeps referring to the instance that actually exists.
	//
	// A recorded spawn is only handed to a call whose sequence number has
	// reached the event's ID. An event with a higher ID belongs to a later
	// call: the spawn in between is missing from history (its dispatch
	// failed and is being retried), so the earlier call is still new.
	recordedDetached  []recordedDetachedSpawn
	detachedCallIndex int
}

// callChildWorkflowOptions is a struct that holds the options for the CallChildWorkflow workflow method.
type callChildWorkflowOptions struct {
	instanceID         string
	rawInput           *wrapperspb.StringValue
	targetAppID        *string
	targetAppNamespace *string
	retryPolicy        *RetryPolicy
	propagationScope   *protos.HistoryPropagationScope
	inheritedTags      []string
	priority           *protos.Priority
}

// WithChildWorkflowPriority sets the child's level, else it inherits the parent's.
func WithChildWorkflowPriority(level protos.PriorityLevel) ChildWorkflowOptionFunc {
	return func(opts *callChildWorkflowOptions) error {
		p, err := api.NewPriority(level)
		if err != nil {
			return err
		}
		opts.priority = p
		return nil
	}
}

// ChildWorkflowOption is the interface for options passed to CallChildWorkflow.
type ChildWorkflowOption interface {
	applyChildWorkflowOption(*callChildWorkflowOptions) error
}

// ChildWorkflowOptionFunc adapts a function to the ChildWorkflowOption interface.
type ChildWorkflowOptionFunc func(*callChildWorkflowOptions) error

func (f ChildWorkflowOptionFunc) applyChildWorkflowOption(opts *callChildWorkflowOptions) error {
	return f(opts)
}

// ContinueAsNewOption is a functional option type for the ContinueAsNew workflow method.
type ContinueAsNewOption func(*WorkflowContext)

// WithChildWorkflowAppID is a functional option type for the CallChildWorkflow workflow method that specifies the app ID of the target activity.
func WithChildWorkflowAppID(appID string) ChildWorkflowOptionFunc {
	return func(opts *callChildWorkflowOptions) error {
		opts.targetAppID = &appID
		return nil
	}
}

// WithChildWorkflowAppNamespace specifies the Dapr namespace that hosts the
// target child workflow. When set, the routing envelope carries a
// targetAppNamespace so that the caller sidecar performs a durable
// cross-namespace dispatch (service invocation with per-hop reminders)
// instead of a direct actor call via placement. Must be combined with
// WithChildWorkflowAppID; setting a namespace without an app ID is
// rejected when the child workflow is scheduled. Cross-namespace calls are
// gated by the WorkflowAccessPolicy feature: a policy on the target side
// must explicitly permit the caller's (namespace, appID).
func WithChildWorkflowAppNamespace(namespace string) ChildWorkflowOptionFunc {
	return func(opts *callChildWorkflowOptions) error {
		opts.targetAppNamespace = &namespace
		return nil
	}
}

// WithKeepUnprocessedEvents returns a ContinueAsNewOptions struct that instructs the
// runtime to carry forward any unprocessed external events to the new instance.
func WithKeepUnprocessedEvents() ContinueAsNewOption {
	return func(ctx *WorkflowContext) {
		ctx.saveBufferedExternalEvents = true
	}
}

// WithChildWorkflowInput is a functional option type for the CallChildWorkflow
// workflow method that takes an input value and marshals it to JSON.
func WithChildWorkflowInput(input any) ChildWorkflowOptionFunc {
	return func(opts *callChildWorkflowOptions) error {
		bytes, err := marshalData(input)
		if err != nil {
			return fmt.Errorf("failed to marshal input to JSON: %w", err)
		}
		opts.rawInput = wrapperspb.String(string(bytes))
		return nil
	}
}

// WithRawChildWorkflowInput is a functional option type for the CallChildWorkflow
// workflow method that takes a raw input value.
func WithRawChildWorkflowInput(input *wrapperspb.StringValue) ChildWorkflowOptionFunc {
	return func(opts *callChildWorkflowOptions) error {
		opts.rawInput = input
		return nil
	}
}

// WithChildWorkflowInstanceID is a functional option type for the CallChildWorkflow
// workflow method that specifies the instance ID of the child workflow.
func WithChildWorkflowInstanceID(instanceID string) ChildWorkflowOptionFunc {
	return func(opts *callChildWorkflowOptions) error {
		opts.instanceID = instanceID
		return nil
	}
}

// WithChildWorkflowInheritedTags names tags of the calling workflow that the
// child workflow starts with too, with the caller's values. A name the
// calling workflow has no tag for is skipped. Without this option a child
// starts with no tags.
func WithChildWorkflowInheritedTags(names ...string) ChildWorkflowOptionFunc {
	return func(opts *callChildWorkflowOptions) error {
		opts.inheritedTags = append(opts.inheritedTags, names...)
		return nil
	}
}

func WithChildWorkflowRetryPolicy(policy *RetryPolicy) ChildWorkflowOptionFunc {
	return func(opt *callChildWorkflowOptions) error {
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

// NewWorkflowContext returns a new [WorkflowContext] struct with the specified parameters.
func NewWorkflowContext(registry *TaskRegistry, id api.InstanceID, oldEvents []*protos.HistoryEvent, newEvents []*protos.HistoryEvent) *WorkflowContext {
	return &WorkflowContext{
		ID:                        id,
		registry:                  registry,
		oldEvents:                 oldEvents,
		newEvents:                 newEvents,
		bufferedExternalEvents:    make(map[string]*list.List),
		pendingExternalEventTasks: make(map[string]*list.List),
		historyPatches:            make(map[string]bool),
		appliedPatches:            make(map[string]bool),
		encounteredPatches:        make([]string, 0),
		logger:                    backend.DefaultLogger(),
	}
}

// SetLogger sets the logger used for replay diagnostics on the context.
func (octx *WorkflowContext) SetLogger(l backend.Logger) {
	if l != nil {
		octx.logger = l
	}
}

func (ctx *WorkflowContext) start() (actions []*protos.WorkflowAction) {
	ctx.historyIndex = 0
	ctx.sequenceNumber = 0
	ctx.defaultDetachedWorkflowCounter = 0
	ctx.detachedCallIndex = 0
	ctx.recordedDetached = nil
	for _, e := range ctx.oldEvents {
		dw := e.GetDetachedWorkflowInstanceCreated()
		if dw == nil {
			continue
		}
		// A repeated event ID is a duplicate left by a worker that sent the
		// spawn twice. Only the first one stands for a call.
		if slices.ContainsFunc(ctx.recordedDetached, func(r recordedDetachedSpawn) bool {
			return r.eventID == e.GetEventId()
		}) {
			continue
		}
		ctx.recordedDetached = append(ctx.recordedDetached, recordedDetachedSpawn{
			eventID:    e.GetEventId(),
			instanceID: dw.GetInstanceId(),
		})
	}
	// A retried partial dispatch records an earlier spawn after a later one.
	slices.SortStableFunc(ctx.recordedDetached, func(a, b recordedDetachedSpawn) int {
		return cmp.Compare(a.eventID, b.eventID)
	})
	ctx.pendingActions = make(map[int32]*protos.WorkflowAction)
	ctx.pendingTasks = make(map[int32]*completableTask)

	defer func() {
		result := recover()
		if result == ErrTaskBlocked {
			// Expected, normal part of execution
			actions = ctx.actions()
		} else if result != nil {
			// Unexpected panic!
			panic(result)
		}
	}()

	for {
		if ok, err := ctx.processNextEvent(); err != nil {
			if api.IsUnsupportedVersionError(err) {
				ctx.setVersionNotRegistered()
				break
			}
			// A replay failure can surface after the workflow function already
			// returned, for example when a spawn-then-return workflow no longer
			// matches its history. The failure replaces the queued completion.
			for id, a := range ctx.pendingActions {
				if a.GetCompleteWorkflow() != nil {
					delete(ctx.pendingActions, id)
				}
			}
			ctx.setFailed(err)
			break
		} else if !ok {
			// Workflow finished, break out of the loop and return any pending actions
			break
		}
	}
	return ctx.actions()
}

func (ctx *WorkflowContext) processNextEvent() (bool, error) {
	e, ok := ctx.getNextHistoryEvent()
	if !ok {
		// No more history
		return false, nil
	}

	if err := ctx.processEvent(e); err != nil {
		// Internal failure processing event
		return true, err
	}
	return true, nil
}

// awaitUntil processes history events one at a time until [done] reports true, returning nil once
// it does. It returns any error processNextEvent reports along the way. If history runs out before
// [done] is satisfied, awaitUntil panics with ErrTaskBlocked, the same control-flow signal Await
// uses: this is normal for workflow functions, which must never recover from it.
func (ctx *WorkflowContext) awaitUntil(done func() bool) error {
	for !done() {
		ok, err := ctx.processNextEvent()
		if err != nil {
			return err
		}
		if !ok {
			// TODO: Need a rule about using "defer" in workflows because planned panics will invoke them unexpectedly
			// TODO: @joshvanl: remove panic- panic is something that should
			// _never_ be called in normal operation.
			panic(ErrTaskBlocked)
		}
	}
	return nil
}

func (ctx *WorkflowContext) getNextHistoryEvent() (*protos.HistoryEvent, bool) {
	var historyList []*protos.HistoryEvent
	index := ctx.historyIndex
	if ctx.historyIndex >= len(ctx.oldEvents)+len(ctx.newEvents) {
		return nil, false
	} else if ctx.historyIndex < len(ctx.oldEvents) {
		ctx.IsReplaying = true
		historyList = ctx.oldEvents
	} else {
		ctx.IsReplaying = false
		historyList = ctx.newEvents
		index -= len(ctx.oldEvents)
	}

	ctx.historyIndex++
	e := historyList[index]
	return e, true
}

func (ctx *WorkflowContext) processEvent(e *backend.HistoryEvent) error {
	// A terminated workflow must not process any further events; in particular
	// it must never resume the workflow function, which would otherwise emit
	// actions competing with the termination.
	if ctx.isTerminated {
		return nil
	}

	// Buffer certain events if we're in a suspended state
	if ctx.isSuspended && (e.GetExecutionResumed() == nil && e.GetExecutionTerminated() == nil) {
		ctx.suspendedEvents = append(ctx.suspendedEvents, e)
		return nil
	}

	var err error = nil
	if os := e.GetWorkflowStarted(); os != nil {
		// WorkflowStarted is only used to update the current workflow time and history patches
		ctx.CurrentTimeUtc = e.Timestamp.AsTime()
		if version := os.GetVersion(); version != nil {
			for _, p := range version.GetPatches() {
				ctx.historyPatches[p] = true
			}
			if version.Name != nil {
				ctx.VersionName = ptr.Of(version.GetName())
			}
		}
	} else if es := e.GetExecutionStarted(); es != nil {
		err = ctx.onExecutionStarted(es)
	} else if ts := e.GetTaskScheduled(); ts != nil {
		err = ctx.onTaskScheduled(e.EventId, ts)
	} else if tc := e.GetTaskCompleted(); tc != nil {
		err = ctx.onTaskCompleted(tc)
	} else if tf := e.GetTaskFailed(); tf != nil {
		err = ctx.onTaskFailed(tf)
	} else if ts := e.GetChildWorkflowInstanceCreated(); ts != nil {
		err = ctx.onChildWorkflowScheduled(e.EventId, ts)
	} else if sc := e.GetChildWorkflowInstanceCompleted(); sc != nil {
		err = ctx.onChildWorkflowCompleted(sc)
	} else if sf := e.GetChildWorkflowInstanceFailed(); sf != nil {
		err = ctx.onChildWorkflowFailed(sf)
	} else if dw := e.GetDetachedWorkflowInstanceCreated(); dw != nil {
		err = ctx.onDetachedWorkflowCreated(e.EventId, dw)
	} else if tc := e.GetTimerCreated(); tc != nil {
		err = ctx.onTimerCreated(e)
	} else if tf := e.GetTimerFired(); tf != nil {
		err = ctx.onTimerFired(tf)
	} else if er := e.GetEventRaised(); er != nil {
		err = ctx.onExternalEventRaised(e)
	} else if es := e.GetExecutionSuspended(); es != nil {
		err = ctx.onExecutionSuspended(es)
	} else if er := e.GetExecutionResumed(); er != nil {
		err = ctx.onExecutionResumed(er)
	} else if et := e.GetExecutionTerminated(); et != nil {
		err = ctx.onExecutionTerminated(et)
	} else if e.GetExecutionStalled() != nil {
		// Nothing to do
	} else if oc := e.GetWorkflowCompleted(); oc != nil {
		// Nothing to do
	} else {
		err = fmt.Errorf("don't know how to handle event: %v", e)
	}
	return err
}

func (octx *WorkflowContext) SetCustomStatus(cs string) {
	octx.customStatus = cs
}

// GetInput unmarshals the serialized workflow input and stores it in [v].
func (octx *WorkflowContext) GetInput(v any) error {
	return unmarshalData(octx.rawInput, v)
}

// GetPropagatedHistory returns the propagated history from a parent workflow,
// or nil if no history was propagated. The propagated history contains events
// from the parent (and optionally ancestor) workflows that opted to propagate
// their execution context.
func (octx *WorkflowContext) GetPropagatedHistory() *api.PropagatedHistory {
	return octx.propagatedHistory
}

// SetPropagatedHistory sets the propagated history on the context.
func (octx *WorkflowContext) SetPropagatedHistory(ph *api.PropagatedHistory) {
	octx.propagatedHistory = ph
}

// CallActivity schedules an asynchronous invocation of an activity function. The [activity]
// parameter can be either the name of an activity as a string or can be a pointer to the function
// that implements the activity, in which case the name is obtained via reflection.
func (ctx *WorkflowContext) CallActivity(activity interface{}, opts ...CallActivityOption) Task {
	options := new(callActivityOptions)
	for _, configure := range opts {
		if err := configure.applyActivityOption(options); err != nil {
			failedTask := newTask(ctx)
			failedTask.fail(&protos.TaskFailureDetails{
				ErrorType:    reflect.TypeOf(err).String(),
				ErrorMessage: err.Error(),
			})
			return failedTask
		}
	}

	if t := validateAppNamespaceRequiresAppID(ctx, options.targetAppID, options.targetAppNamespace,
		"InvalidActivityOptions", "WithActivityAppNamespace", "WithActivityAppID"); t != nil {
		return t
	}

	activityName := helpers.GetTaskFunctionName(activity)

	if options.retryPolicy != nil {
		return ctx.internalScheduleTaskWithRetries(activityName+"-retry", ctx.CurrentTimeUtc, func(taskExecutionId string, _ bool) *completableTask {
			return ctx.internalScheduleActivity(activityName, taskExecutionId, options)
		}, *options.retryPolicy, func(a *protos.CreateTimerAction, execID string) {
			a.Origin = &protos.CreateTimerAction_ActivityRetry{
				ActivityRetry: &protos.TimerOriginActivityRetry{
					TaskExecutionId: execID,
				},
			}
		})
	}

	return ctx.internalScheduleActivity(activityName, ctx.nextTaskExecutionID(activityName), options)
}

// nextTaskExecutionID returns the TaskExecutionId for the task the workflow
// schedules next, which runs name. It is derived from the instance ID, the
// execution ID, the task's sequence number and name, so when a turn that was
// not saved runs again, the task it schedules carries the ID its lost run
// dispatched, and the backend recognises the dispatch as a repeat. The IDs are
// only as unique as the execution ID: the backend must give every execution
// its own, including a recreated instance, a ContinueAsNew generation and
// each rerun, even one into an instance ID an earlier rerun used. Then no
// other execution's tasks share an ID with this execution's. Without an
// execution ID it is random.
func (ctx *WorkflowContext) nextTaskExecutionID(name string) string {
	if ctx.executionID == "" {
		return uuid.NewString()
	}
	seed := fmt.Appendf(nil, "%d:%s/%d:%s/%d/%s", len(ctx.ID), ctx.ID, len(ctx.executionID), ctx.executionID, ctx.sequenceNumber, name)
	return uuid.NewSHA1(taskExecutionIDSpace, seed).String()
}

// taskExecutionIDSpace is the UUID namespace of derived TaskExecutionIds.
var taskExecutionIDSpace = uuid.NewSHA1(uuid.NameSpaceOID, []byte("dapr.durabletask.task-execution-id"))

func (ctx *WorkflowContext) internalScheduleActivity(activityName, taskExecutionId string, options *callActivityOptions) *completableTask {
	scheduleTaskAction := &protos.WorkflowAction{
		Id: ctx.getNextSequenceNumber(),
		WorkflowActionType: &protos.WorkflowAction_ScheduleTask{
			ScheduleTask: &protos.ScheduleTaskAction{Name: activityName, TaskExecutionId: taskExecutionId, Input: options.rawInput},
		},
	}

	if r := taskRouterFromTarget(options.targetAppID, options.targetAppNamespace); r != nil {
		scheduleTaskAction.Router = r
	}

	if options.propagationScope != nil {
		if st := scheduleTaskAction.GetScheduleTask(); st != nil {
			st.HistoryPropagationScope = options.propagationScope
		}
	}
	scheduleTaskAction.GetScheduleTask().Priority = options.priority

	ctx.pendingActions[scheduleTaskAction.Id] = scheduleTaskAction

	task := newTask(ctx)
	ctx.pendingTasks[scheduleTaskAction.Id] = task
	return task
}

func (ctx *WorkflowContext) CallChildWorkflow(workflow interface{}, opts ...ChildWorkflowOption) Task {
	options := new(callChildWorkflowOptions)
	for _, configure := range opts {
		if err := configure.applyChildWorkflowOption(options); err != nil {
			failedTask := newTask(ctx)
			failedTask.fail(&protos.TaskFailureDetails{
				ErrorType:    reflect.TypeOf(err).String(),
				ErrorMessage: err.Error(),
			})
			return failedTask
		}
	}

	if t := validateAppNamespaceRequiresAppID(ctx, options.targetAppID, options.targetAppNamespace,
		"InvalidChildWorkflowOptions", "WithChildWorkflowAppNamespace", "WithChildWorkflowAppID"); t != nil {
		return t
	}

	workflowName := helpers.GetTaskFunctionName(workflow)

	if options.retryPolicy != nil {
		// Compute the first child's instance ID for the timer origin.
		// Each retry still gets its own instance ID from the applier.
		firstInstanceID := options.instanceID
		if firstInstanceID == "" {
			firstInstanceID = helpers.GenerateChildWorkflowInstanceID(string(ctx.ID), ctx.sequenceNumber)
		}
		return ctx.internalScheduleTaskWithRetries(workflowName+"-retry", ctx.CurrentTimeUtc, func(_ string, isRetry bool) *completableTask {
			// On retry attempts (2nd onward) carry the first attempt's instance
			// ID so the runtime can record it on the resulting
			// ChildWorkflowInstanceCreatedEvent and consumers can correlate the
			// retry chain. The first attempt carries nothing.
			if isRetry {
				return ctx.internalCallChildWorkflow(workflowName, options, &firstInstanceID)
			}
			return ctx.internalCallChildWorkflow(workflowName, options, nil)
		}, *options.retryPolicy, func(a *protos.CreateTimerAction, _ string) {
			a.Origin = &protos.CreateTimerAction_ChildWorkflowRetry{
				ChildWorkflowRetry: &protos.TimerOriginChildWorkflowRetry{
					InstanceId: firstInstanceID,
				},
			}
		})
	}

	return ctx.internalCallChildWorkflow(workflowName, options, nil)
}

// internalCallChildWorkflow schedules a child workflow. retryParentInstanceID,
// when non-nil, is the instance ID of the first attempt in this child's retry
// chain; it is set only on retry attempts (2nd onward) and is persisted by the
// runtime onto the ChildWorkflowInstanceCreatedEvent for retry-chain correlation.
func (ctx *WorkflowContext) internalCallChildWorkflow(workflowName string, options *callChildWorkflowOptions, retryParentInstanceID *string) *completableTask {
	createChildWorkflow := &protos.CreateChildWorkflowAction{
		Name:          workflowName,
		Input:         options.rawInput,
		InstanceId:    options.instanceID,
		InheritedTags: options.inheritedTags,
		Priority:      options.priority,
	}
	if retryParentInstanceID != nil {
		createChildWorkflow.RetryParentInstanceInfo = &protos.RetryParentInstanceInfo{
			InstanceID: *retryParentInstanceID,
		}
	}
	createChildWorkflowAction := &protos.WorkflowAction{
		Id: ctx.getNextSequenceNumber(),
		WorkflowActionType: &protos.WorkflowAction_CreateChildWorkflow{
			CreateChildWorkflow: createChildWorkflow,
		},
	}

	if r := taskRouterFromTarget(options.targetAppID, options.targetAppNamespace); r != nil {
		createChildWorkflowAction.Router = r
	}

	if options.propagationScope != nil {
		if cw := createChildWorkflowAction.GetCreateChildWorkflow(); cw != nil {
			cw.HistoryPropagationScope = options.propagationScope
		}
	}

	ctx.pendingActions[createChildWorkflowAction.Id] = createChildWorkflowAction

	task := newTask(ctx)
	ctx.pendingTasks[createChildWorkflowAction.Id] = task
	return task
}

// internalScheduleTaskWithRetries schedules [schedule]'s first attempt immediately and returns a
// plain *completableTask for the whole retry chain. The chain advances -- deciding whether a failed
// attempt retries, arming its backoff timer, scheduling the next attempt -- only when the returned
// task is polled (by Await or Select), never as a side effect of history alone: an attempt nobody
// observes stays failed and retries no further. A decode error from Await(v) on a successful
// attempt is returned as-is and never triggers a retry, and polling a chain that has already
// completed or failed (a second Await, or a Select that still includes it) is a no-op that never
// starts another chain. Both differ from the Await-driven design this replaced, and histories it
// recorded in either state do not replay.
func (ctx *WorkflowContext) internalScheduleTaskWithRetries(name string, initialAttempt time.Time, schedule func(taskExecutionId string, isRetry bool) *completableTask, policy RetryPolicy, setTimerOrigin func(*protos.CreateTimerAction, string)) Task {
	outer := newTask(ctx)
	taskExecutionId := ctx.nextTaskExecutionID(name)
	current := schedule(taskExecutionId, false)
	retryCount := 0
	var timer *completableTask

	// giveUp completes outer with the current attempt's terminal state. A canceled attempt has no
	// failureDetails, so it must propagate as a cancellation rather than as a nil-error success.
	giveUp := func() {
		if current.isCanceled {
			outer.cancel()
			return
		}
		outer.fail(current.failureDetails)
	}

	outer.advance = func() {
		if outer.isCompleted {
			return
		}
		for {
			if timer != nil {
				if !timer.isCompleted {
					return
				}
				// Observing the fired timer is itself what schedules the next attempt, and its
				// action's sequence number is assigned here -- at the same point Await/Select's
				// poll notices the timer fired -- matching where the previous, Await-driven retry
				// design allocated it, so replay stays compatible with histories recorded before
				// retries became pollable.
				current = schedule(taskExecutionId, true)
				timer = nil
				retryCount++
				continue
			}

			if !current.isCompleted {
				return
			}

			// TaskExecutionId reflects what's recorded on this attempt's TaskScheduled/
			// TaskCompleted/TaskFailed history events, which is what must be threaded into the
			// next attempt and its backoff timer's origin so replay stays deterministic. A
			// canceled attempt has no execution id of its own (nothing cancels activity/child
			// tasks today, so this is currently unreachable, but cancellation must not erase the
			// chain's carried id for whichever future attempt comes next).
			if id := current.TaskExecutionId(); id != "" {
				taskExecutionId = id
			}

			err := current.completionError()
			if err == nil {
				outer.complete(current.rawResult)
				return
			}
			outer.taskExecutionId = taskExecutionId

			if retryCount+1 >= policy.MaxAttempts {
				giveUp()
				return
			}
			nextDelay := computeNextDelay(ctx.CurrentTimeUtc, policy, retryCount, initialAttempt, err)
			if nextDelay == 0 {
				giveUp()
				return
			}

			var action *protos.CreateTimerAction
			timer, action = ctx.createTimerInternal(&name, nextDelay)
			setTimerOrigin(action, taskExecutionId)
			return
		}
	}

	return outer
}

func computeNextDelay(currentTimeUtc time.Time, policy RetryPolicy, attempt int, firstAttempt time.Time, err error) time.Duration {
	if policy.Handle(err) {
		isExpired := false
		if policy.RetryTimeout != math.MaxInt64 {
			isExpired = currentTimeUtc.After(firstAttempt.Add(policy.RetryTimeout))
		}
		if !isExpired {
			nextDelayMs := float64(policy.InitialRetryInterval.Milliseconds()) * math.Pow(policy.BackoffCoefficient, float64(attempt))
			if nextDelayMs < float64(policy.MaxRetryInterval.Milliseconds()) {
				return time.Duration(int64(nextDelayMs) * int64(time.Millisecond))
			}
			return policy.MaxRetryInterval
		}
	}
	return 0
}

// CreateTimer schedules a durable timer that expires after the specified delay.
func (ctx *WorkflowContext) CreateTimer(delay time.Duration, opts ...CreateTimerOption) Task {
	options := new(createTimerOptions)
	for _, configure := range opts {
		if err := configure(options); err != nil {
			failedTask := newTask(ctx)
			failedTask.fail(&protos.TaskFailureDetails{
				ErrorType:    reflect.TypeOf(err).String(),
				ErrorMessage: err.Error(),
			})
			return failedTask
		}
	}
	task, _ := ctx.createTimerInternal(options.name, delay)
	return task
}

func (ctx *WorkflowContext) createTimerInternal(name *string, delay time.Duration) (*completableTask, *protos.CreateTimerAction) {
	fireAt := ctx.CurrentTimeUtc.Add(delay)
	createTimer := &protos.CreateTimerAction{
		FireAt: timestamppb.New(fireAt),
		Name:   name,
		Origin: &protos.CreateTimerAction_CreateTimer{
			CreateTimer: &protos.TimerOriginCreateTimer{},
		},
	}
	timerAction := &protos.WorkflowAction{
		Id: ctx.getNextSequenceNumber(),
		WorkflowActionType: &protos.WorkflowAction_CreateTimer{
			CreateTimer: createTimer,
		},
	}
	ctx.pendingActions[timerAction.Id] = timerAction

	task := newTask(ctx)
	ctx.pendingTasks[timerAction.Id] = task
	return task, createTimer
}

func (ctx *WorkflowContext) createExternalEventTimerInternal(eventName string, fireAt time.Time) *completableTask {
	timerAction := &protos.WorkflowAction{
		Id: ctx.getNextSequenceNumber(),
		WorkflowActionType: &protos.WorkflowAction_CreateTimer{
			CreateTimer: &protos.CreateTimerAction{
				FireAt: timestamppb.New(fireAt),
				Name:   &eventName,
				Origin: &protos.CreateTimerAction_ExternalEvent{
					ExternalEvent: &protos.TimerOriginExternalEvent{
						Name: eventName,
					},
				},
			},
		},
	}
	ctx.pendingActions[timerAction.Id] = timerAction

	task := newTask(ctx)
	ctx.pendingTasks[timerAction.Id] = task
	return task
}

// WaitForSingleEvent creates a task that is completed only after an event named [eventName] is received by this workflow
// or when the specified timeout expires.
//
// The [timeout] parameter can be used to define a timeout for receiving the event. If the timeout expires before the
// named event is received, the task will be completed and will return a timeout error value [ErrTaskCanceled] when
// awaited. Otherwise, the awaited task will return the deserialized payload of the received event. A Duration value
// of zero returns a canceled task if the event isn't already available in the history. Use a negative Duration to
// wait indefinitely for the event to be received.
//
// Workflows can wait for the same event name multiple times, so waiting for multiple events with the same name
// is allowed. Each event received by an workflow will complete just one task returned by this method.
//
// A task returned by this method that is passed to [WorkflowContext.Select] but loses -- another
// candidate completes first -- is not retired: it remains queued for its event name. If the
// workflow then calls WaitForSingleEvent again for that same name (for example, re-selecting in a
// loop after handling the winner) the two tasks queue in call order, and the next matching event
// completes whichever of them is oldest, not necessarily the one just created. A loop over Select
// that discards losing tasks between iterations can therefore end up permanently waiting on a task
// no later iteration still holds a reference to. To race the same event name across iterations
// safely, carry every losing task forward into the next Select call instead of creating a new one
// for a name still pending.
//
// Note that event names are case-insensitive.
func (ctx *WorkflowContext) WaitForSingleEvent(eventName string, timeout time.Duration) Task {
	task := newTask(ctx)
	key := strings.ToUpper(eventName)
	if eventList, ok := ctx.bufferedExternalEvents[key]; ok {
		// An event with this name arrived already and can be consumed immediately.
		next := eventList.Front()
		if eventList.Len() > 1 {
			eventList.Remove(next)
		} else {
			delete(ctx.bufferedExternalEvents, key)
		}
		rawValue := []byte(next.Value.(*protos.HistoryEvent).GetEventRaised().GetInput().GetValue())
		task.complete(rawValue)
	} else if timeout == 0 {
		// Zero-timeout means fail immediately if the event isn't already buffered.
		task.cancel()
	} else {
		// Keep a reference to this task so we can complete it when the event of this name arrives
		var taskList *list.List
		var ok bool
		if taskList, ok = ctx.pendingExternalEventTasks[key]; !ok {
			taskList = list.New()
			ctx.pendingExternalEventTasks[key] = taskList
		}
		taskElement := taskList.PushBack(task)

		var fireAt time.Time
		if timeout > 0 {
			fireAt = ctx.CurrentTimeUtc.Add(timeout)
		} else {
			fireAt = externalEventIndefiniteFireAt
		}
		ctx.createExternalEventTimerInternal(eventName, fireAt).onCompleted(func() {
			if task.isCompleted {
				// The event won the race: the task was already completed by
				// onExternalEventRaised and deregistered. Nothing cancels the
				// durable timer, so its TimerFired still arrives later; it must
				// not cancel the delivered result, nor touch
				// pendingExternalEventTasks, where this key may now belong to a
				// newer waiter on the same event name.
				return
			}
			task.cancel()
			if taskList.Len() > 1 {
				taskList.Remove(taskElement)
			} else {
				delete(ctx.pendingExternalEventTasks, key)
			}
		})
	}
	return task
}

// Select blocks until the first of the given [tasks] completes and returns its index. Once Select
// returns, callers should call Await on the task at the returned index to obtain its result or
// error; the remaining tasks are left pending and may still be selected or awaited later (for
// example, in a loop that repeatedly selects over the tasks that have not yet completed) -- doing so
// is required, not optional, for a losing [WorkflowContext.WaitForSingleEvent] task: see its doc
// comment for why discarding one instead of carrying it forward can hang a later Select on the same
// event name.
//
// Select polls the given tasks' completion state after each history event is processed, so if more
// than one of them is found completed at the same time -- whether because they were already
// completed before Select was called, or because a single history event completed several of them
// at once (possible when a batch of events buffered during a suspended execution is replayed) --
// the one with the lowest index wins; this is the only tie-break rule Select ever applies. When two
// or more of the given tasks are retry-configured and both become newly failed within the same
// poll, their backoff timers are still allocated in argument order, not simultaneously.
//
// Select requires at least one task and returns an error if no tasks are given, if any task is nil,
// or if any task was not obtained from this same WorkflowContext (e.g. via CallActivity, CreateTimer,
// or WaitForSingleEvent, with or without a retry policy) -- a task from a different WorkflowContext
// can never complete from this context's point of view, which would otherwise block the workflow
// indefinitely with no diagnostic. A Task not created by a WorkflowContext method is rejected with
// ErrTaskNotSelectable.
//
// Like Await, Select may panic with ErrTaskBlocked as the panic value when none of the tasks have
// completed and there is no further history to process. This is normal control flow for workflow
// functions, which must never recover from such panics.
func (ctx *WorkflowContext) Select(tasks ...Task) (int, error) {
	if len(tasks) == 0 {
		return -1, errors.New("Select requires at least one task")
	}

	completable := make([]*completableTask, len(tasks))
	for i, t := range tasks {
		if t == nil {
			return -1, fmt.Errorf("task at index %d is nil", i)
		}
		// Every Task this package hands out, including retry-configured ones (see
		// internalScheduleTaskWithRetries), is backed by *completableTask; this only fails for a
		// Task implementation from outside the package.
		ct, ok := t.(*completableTask)
		if !ok {
			return -1, fmt.Errorf("task at index %d: %w", i, ErrTaskNotSelectable)
		}
		if ct.workflowCtx != ctx {
			return -1, fmt.Errorf("task at index %d belongs to a different WorkflowContext", i)
		}
		completable[i] = ct
	}

	// Every candidate is polled on every check, not just until the first completed one is found:
	// skipping a later candidate's pollCompleted call would skip its advance too (see
	// internalScheduleTaskWithRetries), leaving a retry candidate's backoff timer allocated on
	// whatever later poll happens to reach it instead of here -- making its action sequence number
	// depend on which candidate happened to win, rather than only on argument order and history, the
	// same way plain tasks already behave. A single history event can also complete more than one
	// candidate at once (e.g. onExecutionResumed replaying a batch buffered during a suspension), so
	// ties still go to the lowest index.
	winner := -1
	if err := ctx.awaitUntil(func() bool {
		for i, ct := range completable {
			if ct.pollCompleted() && winner < 0 {
				winner = i
			}
		}
		return winner >= 0
	}); err != nil {
		return -1, err
	}
	return winner, nil
}

func (ctx *WorkflowContext) ContinueAsNew(newInput any, options ...ContinueAsNewOption) {
	ctx.continuedAsNew = true
	ctx.continuedAsNewInput = newInput
	for _, option := range options {
		option(ctx)
	}
}

func (ctx *WorkflowContext) IsPatched(patchName string) bool {
	isPatched := ctx.isPatched(patchName)
	if isPatched {
		ctx.encounteredPatches = append(ctx.encounteredPatches, patchName)
	}
	return isPatched
}

func (ctx *WorkflowContext) isPatched(patchName string) bool {
	if patched, exists := ctx.appliedPatches[patchName]; exists {
		return patched
	}

	if ctx.historyPatches[patchName] {
		ctx.appliedPatches[patchName] = true
		return true
	}

	totalEvents := len(ctx.oldEvents) + len(ctx.newEvents)
	if ctx.historyIndex < totalEvents {
		// We're not at the end of the history stream, we assume the previous used the unpatched version
		ctx.appliedPatches[patchName] = false
		return false
	}

	// We're at the end of the history stream, we can run the patched version and save the decision for next rerun
	ctx.appliedPatches[patchName] = true
	return true
}

func (ctx *WorkflowContext) getWorkflow(es *protos.ExecutionStartedEvent) (Workflow, error) {
	workflow, version, err := ctx.registry.ResolveWorkflow(es.Name, ctx.VersionName)
	if err != nil {
		return nil, err
	}
	if version != nil {
		ctx.VersionName = version
	}
	return workflow, nil
}

func (ctx *WorkflowContext) onExecutionStarted(es *protos.ExecutionStartedEvent) error {
	workflow, err := ctx.getWorkflow(es)
	if err != nil {
		return err
	}
	ctx.Name = es.Name
	ctx.executionID = es.GetWorkflowInstance().GetExecutionId().GetValue()
	if es.Input != nil {
		ctx.rawInput = []byte(es.Input.Value)
	}

	output, appError := workflow(ctx)

	if appError != nil {
		err = ctx.setFailed(appError)
	} else if ctx.continuedAsNew {
		err = ctx.setContinuedAsNew()
	} else {
		err = ctx.setComplete(output)
	}

	if appError == nil && err != nil {
		completionErr := fmt.Errorf("failed to complete the workflow: %w", err)
		if err2 := ctx.setFailed(completionErr); err2 != nil {
			return completionErr
		}
	}
	return nil
}

func (ctx *WorkflowContext) onTaskScheduled(taskID int32, ts *protos.TaskScheduledEvent) error {
	a, ok := ctx.pendingActions[taskID]
	if !ok || a.GetScheduleTask() == nil {
		// Tolerate histories from before WaitForExternalEvent started emitting
		// a synthetic timer for negative timeouts.
		if ctx.dropOptionalExternalEventTimerAt(taskID) {
			a, ok = ctx.pendingActions[taskID]
		}
	}
	if !ok || a.GetScheduleTask() == nil {
		return fmt.Errorf(
			"a previous execution called CallActivity for '%s' and sequence number %d at this point in the workflow logic, but the current execution doesn't have this action with this sequence number",
			ts.Name,
			taskID,
		)
	}
	delete(ctx.pendingActions, taskID)
	return nil
}

func (ctx *WorkflowContext) onTaskCompleted(tc *protos.TaskCompletedEvent) error {
	taskID := tc.TaskScheduledId
	task, ok := ctx.pendingTasks[taskID]
	if !ok {
		ctx.logger.Warnf("%v: ignoring TaskCompleted for id %d: no pending activity with that id", ctx.ID, taskID)
		return nil
	}
	delete(ctx.pendingTasks, taskID)

	if tc.Result != nil {
		task.complete([]byte(tc.Result.Value))
	} else {
		task.complete(nil)
	}
	return nil
}

func (ctx *WorkflowContext) onTaskFailed(tf *protos.TaskFailedEvent) error {
	taskID := tf.TaskScheduledId
	task, ok := ctx.pendingTasks[taskID]
	if !ok {
		ctx.logger.Warnf("%v: ignoring TaskFailed for id %d: no pending activity with that id", ctx.ID, taskID)
		return nil
	}
	delete(ctx.pendingTasks, taskID)

	// Set before fail() so TaskExecutionId() already reflects this event's value for anything that
	// observes the task's completion afterward (e.g. a retry chain's advance, polled later by
	// Await/Select).
	task.taskExecutionId = tf.TaskExecutionId
	// completing a task will resume the corresponding Await() call
	task.fail(tf.FailureDetails)
	return nil
}

func (ctx *WorkflowContext) onChildWorkflowScheduled(taskID int32, ts *protos.ChildWorkflowInstanceCreatedEvent) error {
	a, ok := ctx.pendingActions[taskID]
	if !ok || a.GetCreateChildWorkflow() == nil {
		if ctx.dropOptionalExternalEventTimerAt(taskID) {
			a, ok = ctx.pendingActions[taskID]
		}
	}
	if !ok || a.GetCreateChildWorkflow() == nil {
		return fmt.Errorf(
			"a previous execution called CallChildWorkflow for '%s' and sequence number %d at this point in the workflow logic, but the current execution doesn't have this action with this sequence number",
			ts.Name,
			taskID,
		)
	}
	delete(ctx.pendingActions, taskID)
	return nil
}

func (ctx *WorkflowContext) onChildWorkflowCompleted(soc *protos.ChildWorkflowInstanceCompletedEvent) error {
	taskID := soc.TaskScheduledId
	task, ok := ctx.pendingTasks[taskID]
	if !ok {
		ctx.logger.Warnf("%v: ignoring ChildWorkflowInstanceCompleted for id %d: no pending child workflow with that id", ctx.ID, taskID)
		return nil
	}
	delete(ctx.pendingTasks, taskID)

	// completing a task will resume the corresponding Await() call
	if soc.Result != nil {
		task.complete([]byte(soc.Result.Value))
	} else {
		task.complete(nil)
	}
	return nil
}

func (ctx *WorkflowContext) onChildWorkflowFailed(sof *protos.ChildWorkflowInstanceFailedEvent) error {
	taskID := sof.TaskScheduledId
	task, ok := ctx.pendingTasks[taskID]
	if !ok {
		ctx.logger.Warnf("%v: ignoring ChildWorkflowInstanceFailed for id %d: no pending child workflow with that id", ctx.ID, taskID)
		return nil
	}
	delete(ctx.pendingTasks, taskID)

	// A terminated child reports its end with no failure details. The task
	// must still fail: with nil details Await would return a nil error, as if
	// the child had completed.
	fd := sof.FailureDetails
	if fd == nil {
		fd = &protos.TaskFailureDetails{
			ErrorType:    "ChildWorkflowFailed",
			ErrorMessage: "the child workflow did not complete successfully, for example because it was terminated",
		}
	}

	// completing a task will resume the corresponding Await() call
	task.fail(fd)
	return nil
}

func (ctx *WorkflowContext) onTimerCreated(e *protos.HistoryEvent) error {
	tc := e.GetTimerCreated()
	// If the pending action at this position is an optional external-event
	// timer but the incoming TimerCreated event is something else (e.g. a
	// real CreateTimer-origin timer emitted by pre-patch code), drop the
	// optional timer and shift later pending ids down so we match correctly.
	if a, ok := ctx.pendingActions[e.EventId]; ok &&
		isOptionalExternalEventTimerAction(a) &&
		!isOptionalExternalEventTimerCreatedEvent(tc) {
		ctx.dropOptionalExternalEventTimerAt(e.EventId)
	}
	if a, ok := ctx.pendingActions[e.EventId]; !ok || a.GetCreateTimer() == nil {
		return fmt.Errorf(
			"a previous execution called CreateTimer with sequence number %d, but the current execution doesn't have this action with this sequence number",
			e.EventId,
		)
	}
	delete(ctx.pendingActions, e.EventId)
	return nil
}

func (ctx *WorkflowContext) onTimerFired(tf *protos.TimerFiredEvent) error {
	timerID := tf.TimerId
	task, ok := ctx.pendingTasks[timerID]
	if !ok {
		ctx.logger.Warnf("%v: ignoring TimerFired for id %d: no pending timer with that id", ctx.ID, timerID)
		return nil
	}
	delete(ctx.pendingTasks, timerID)

	// completing a task will resume the corresponding Await() call
	task.complete(nil)
	return nil
}

func (ctx *WorkflowContext) onExternalEventRaised(e *protos.HistoryEvent) error {
	er := e.GetEventRaised()
	key := strings.ToUpper(er.GetName())
	if pendingTasks, ok := ctx.pendingExternalEventTasks[key]; ok {
		// Complete the previously allocated task associated with this event name.
		elem := pendingTasks.Front()
		task := elem.Value.(*completableTask)
		if pendingTasks.Len() > 1 {
			pendingTasks.Remove(elem)
		} else {
			delete(ctx.pendingExternalEventTasks, key)
		}
		rawValue := []byte(er.Input.GetValue())
		task.complete(rawValue)
	} else {
		// Add this event to the buffered list of events with this name.
		var eventList *list.List
		var ok bool
		if eventList, ok = ctx.bufferedExternalEvents[key]; !ok {
			eventList = list.New()
			ctx.bufferedExternalEvents[key] = eventList
		}
		eventList.PushBack(e)
	}
	return nil
}

func (ctx *WorkflowContext) onExecutionSuspended(er *protos.ExecutionSuspendedEvent) error {
	ctx.isSuspended = true
	return nil
}

func (ctx *WorkflowContext) onExecutionResumed(er *protos.ExecutionResumedEvent) error {
	ctx.isSuspended = false
	for _, e := range ctx.suspendedEvents {
		if err := ctx.processEvent(e); err != nil {
			return err
		}
	}
	ctx.suspendedEvents = nil
	return nil
}

func (ctx *WorkflowContext) onExecutionTerminated(et *protos.ExecutionTerminatedEvent) error {
	ctx.isTerminated = true
	for id, a := range ctx.pendingActions {
		co := a.GetCompleteWorkflow()
		if co == nil {
			continue
		}
		if co.WorkflowStatus == protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW {
			// ContinueAsNew must never override a terminate.
			delete(ctx.pendingActions, id)
			break
		}
		// A completion recorded before the terminate wins, matching the
		// behavior across work items where a completed workflow drops
		// subsequent terminate events.
		return nil
	}
	return ctx.setCompleteInternal(et.Input, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, nil)
}

func (ctx *WorkflowContext) setComplete(output any) error {
	status := protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED
	var rawOutput *wrapperspb.StringValue
	if output != nil {
		bytes, err := marshalData(output)
		if err != nil {
			return fmt.Errorf("failed to marshal output to JSON: %w", err)
		}
		rawOutput = wrapperspb.String(string(bytes))
	}
	if err := ctx.setCompleteInternal(rawOutput, status, nil); err != nil {
		return err
	}
	return nil
}

func (ctx *WorkflowContext) setFailed(appError error) error {
	fd := &protos.TaskFailureDetails{
		ErrorType:    reflect.TypeOf(appError).String(),
		ErrorMessage: appError.Error(),
	}
	failedStatus := protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED
	if err := ctx.setCompleteInternal(nil, failedStatus, fd); err != nil {
		return err
	}
	return nil
}

func (ctx *WorkflowContext) setContinuedAsNew() error {
	status := protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW
	var newRawInput *wrapperspb.StringValue
	if ctx.continuedAsNewInput != nil {
		bytes, err := marshalData(ctx.continuedAsNewInput)
		if err != nil {
			return fmt.Errorf("failed to marshal continue-as-new payload to JSON: %w", err)
		}
		newRawInput = wrapperspb.String(string(bytes))
	}
	if err := ctx.setCompleteInternal(newRawInput, status, nil); err != nil {
		return err
	}
	return nil
}

func (ctx *WorkflowContext) setCompleteInternal(
	rawResult *wrapperspb.StringValue,
	status protos.OrchestrationStatus,
	failureDetails *protos.TaskFailureDetails,
) error {
	sequenceNumber := ctx.getNextSequenceNumber()
	completedAction := &protos.WorkflowAction{
		Id: sequenceNumber,
		WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
			CompleteWorkflow: &protos.CompleteWorkflowAction{
				WorkflowStatus: status,
				Result:         rawResult,
				FailureDetails: failureDetails,
			},
		},
	}

	ctx.pendingActions[sequenceNumber] = completedAction
	return nil
}

func (ctx *WorkflowContext) setVersionNotRegistered() error {
	sequenceNumber := ctx.getNextSequenceNumber()
	ctx.pendingActions[sequenceNumber] = &protos.WorkflowAction{
		Id: sequenceNumber,
		WorkflowActionType: &protos.WorkflowAction_WorkflowVersionNotAvailable{
			WorkflowVersionNotAvailable: &protos.WorkflowVersionNotAvailableAction{},
		},
	}
	return nil
}

func (ctx *WorkflowContext) getNextSequenceNumber() int32 {
	current := ctx.sequenceNumber
	ctx.sequenceNumber++
	return current
}

// isOptionalExternalEventTimerAction reports whether the given pending workflow
// action is a synthetic timer emitted by WaitForExternalEvent with a
// negative timeout. Such timers were not created by earlier releases and
// must be dropped when replaying a history produced by one of those releases
// so sequence-number determinism is preserved.
func isOptionalExternalEventTimerAction(a *protos.WorkflowAction) bool {
	if a == nil {
		return false
	}
	ct := a.GetCreateTimer()
	if ct == nil || ct.GetExternalEvent() == nil {
		return false
	}
	fa := ct.GetFireAt()
	if fa == nil {
		return false
	}
	return fa.AsTime().Equal(externalEventIndefiniteFireAt)
}

// isOptionalExternalEventTimerCreatedEvent reports whether a TimerCreated
// history event was emitted for a synthetic external-event timer. When a
// TimerCreated event matches both sides (pending action and history event),
// the replay is of a history already produced by the current release and the
// optional timer should be matched normally rather than shifted out.
func isOptionalExternalEventTimerCreatedEvent(tc *protos.TimerCreatedEvent) bool {
	if tc == nil || tc.GetExternalEvent() == nil {
		return false
	}
	fa := tc.GetFireAt()
	if fa == nil {
		return false
	}
	return fa.AsTime().Equal(externalEventIndefiniteFireAt)
}

// dropOptionalExternalEventTimerAt removes the optional pending CreateTimer
// action/task (if any) at ID atID and shifts every later pending action and
// pending task id down by one. This lets the SDK tolerate replaying a
// history that was produced before WaitForExternalEvent started emitting a
// synthetic CreateTimer action for negative timeouts. Returns true if an
// optional timer was removed.
func (ctx *WorkflowContext) dropOptionalExternalEventTimerAt(atID int32) bool {
	a, ok := ctx.pendingActions[atID]
	if !ok || !isOptionalExternalEventTimerAction(a) {
		return false
	}

	delete(ctx.pendingActions, atID)
	delete(ctx.pendingTasks, atID)

	// Collect later ids and shift them down, ascending so reinsertion is stable.
	actionIDs := make([]int32, 0, len(ctx.pendingActions))
	for id := range ctx.pendingActions {
		if id > atID {
			actionIDs = append(actionIDs, id)
		}
	}
	sort.Slice(actionIDs, func(i, j int) bool { return actionIDs[i] < actionIDs[j] })
	for _, id := range actionIDs {
		act := ctx.pendingActions[id]
		delete(ctx.pendingActions, id)
		act.Id = id - 1
		ctx.pendingActions[id-1] = act
	}

	taskIDs := make([]int32, 0, len(ctx.pendingTasks))
	for id := range ctx.pendingTasks {
		if id > atID {
			taskIDs = append(taskIDs, id)
		}
	}
	sort.Slice(taskIDs, func(i, j int) bool { return taskIDs[i] < taskIDs[j] })
	for _, id := range taskIDs {
		t := ctx.pendingTasks[id]
		delete(ctx.pendingTasks, id)
		ctx.pendingTasks[id-1] = t
	}

	ctx.sequenceNumber--
	return true
}

func (ctx *WorkflowContext) actions() []*protos.WorkflowAction {
	// A suspended workflow returns no actions, unless it was terminated while
	// suspended: the termination action must still be emitted.
	if ctx.isSuspended && !ctx.isTerminated {
		return nil
	}

	var actions []*protos.WorkflowAction
	for _, a := range ctx.pendingActions {
		// A terminated workflow must not start any new work: emit only the
		// completion action and keep everything else withheld, in particular
		// tasks and timers that suspension had suppressed before the
		// terminate arrived.
		if ctx.isTerminated && a.GetCompleteWorkflow() == nil {
			continue
		}
		actions = append(actions, a)
		if ctx.continuedAsNew && ctx.saveBufferedExternalEvents {
			if co := a.GetCompleteWorkflow(); co != nil {
				for _, eventList := range ctx.bufferedExternalEvents {
					for item := eventList.Front(); item != nil; item = item.Next() {
						e := item.Value.(*protos.HistoryEvent)
						co.CarryoverEvents = append(co.CarryoverEvents, e)
					}
				}
			}
		}
	}
	sort.Slice(actions, func(i, j int) bool {
		return actions[i].Id < actions[j].Id
	})
	return actions
}

// taskRouterFromTarget builds the routing envelope shared by activity and
// child-workflow scheduling. Returns nil when the call is local (no target
// app ID). Cross-namespace routing requires both target app ID and
// namespace; the caller validates that invariant via
// validateAppNamespaceRequiresAppID before reaching here.
func taskRouterFromTarget(targetAppID, targetAppNamespace *string) *protos.TaskRouter {
	if targetAppID == nil {
		return nil
	}
	r := &protos.TaskRouter{TargetAppID: ptr.Of(*targetAppID)}
	if targetAppNamespace != nil {
		r.TargetAppNamespace = ptr.Of(*targetAppNamespace)
	}
	return r
}

// validateAppNamespaceRequiresAppID enforces the documented invariant that
// a target namespace must be paired with a target app ID. Returns a failed
// task tagged with errorType when the invariant is violated, otherwise
// nil. Activity and child-workflow scheduling share this check; the option
// names differ between the two call sites which is why they are passed in.
func validateAppNamespaceRequiresAppID(ctx *WorkflowContext, targetAppID, targetAppNamespace *string, errorType, nsOptName, appIDOptName string) Task {
	if targetAppNamespace == nil || targetAppID != nil {
		return nil
	}
	failedTask := newTask(ctx)
	failedTask.fail(&protos.TaskFailureDetails{
		ErrorType:    errorType,
		ErrorMessage: nsOptName + " requires " + appIDOptName + " to also be set",
	})
	return failedTask
}

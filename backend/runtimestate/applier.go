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

package runtimestate

import (
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/helpers"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend/runtimestate/dedup"
	"github.com/dapr/kit/ptr"
)

type Applier struct {
	appID     string
	namespace string
}

// ActionsResult is the per-call output of Applier.Actions
type ActionsResult struct {
	// ContinuedAsNew reports whether a CONTINUED_AS_NEW completion was applied.
	ContinuedAsNew bool

	// OutgoingHistory is the history being propagated TO each activity
	// being dispatched this apply — ex: the outgoing payload from this
	// wf to its activities, keyed by TaskScheduled event ID
	OutgoingHistory map[int32]*protos.PropagatedHistory

	// NewIncomingHistory is the propagated history chunk to attach to the
	// new generation when a CONTINUED_AS_NEW completion is applied. Built
	// from the prior generation's events plus whatever lineage the prior
	// generation received, so the new generation continues to see the
	// chain. Nil if propagation is not active for this workflow.
	NewIncomingHistory *protos.PropagatedHistory

	// DroppedDetachedIDs lists the IDs of CreateDetachedWorkflow actions
	// that were ignored because history already records a detached spawn
	// at that ID. Non-empty only when the worker replayed incorrectly.
	DroppedDetachedIDs []int32
}

func NewApplier(appID string, namespace string) *Applier {
	return &Applier{
		appID:     appID,
		namespace: namespace,
	}
}

// Actions takes a set of actions and updates its internal state, including populating the outbox.
// receivedHistory is the propagated history this workflow received from its parent, used when
// assembling outgoing propagated history
func (a *Applier) Actions(s *protos.WorkflowRuntimeState, customStatus *wrapperspb.StringValue, actions []*protos.WorkflowAction, currentTraceContext *protos.TraceContext, receivedHistory *protos.PropagatedHistory) (ActionsResult, error) {
	var result ActionsResult
	s.CustomStatus = customStatus
	s.Stalled = nil

	// An action whose resolution is already in the state's events (the
	// backend handed the worker a result that arrived before its scheduling
	// was saved) still gets its scheduling event recorded so the history
	// stays replayable, but its work must not be dispatched again.
	resolved := dedup.NewForState(s)

	for _, action := range actions {
		if action.Router == nil {
			action.Router = &protos.TaskRouter{
				SourceAppID: a.appID,
			}
		} else {
			action.Router.SourceAppID = a.appID
		}

		if completedAction := action.GetCompleteWorkflow(); completedAction != nil {
			// A completion already applied in this pass wins: a later
			// completion, including ContinueAsNew, must not override or
			// wipe it.
			if s.CompletedEvent != nil {
				continue
			}
			if completedAction.WorkflowStatus == protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW {
				// Capture a propagated chunk from the prior generation BEFORE we
				// wipe state, so the new generation can continue the chain
				if scope := canForwardScope(receivedHistory); scope != protos.HistoryPropagationScope_HISTORY_PROPAGATION_SCOPE_NONE {
					ph, err := AssembleProtoPropagatedHistory(s, scope, receivedHistory, a.appID)
					if err != nil {
						return result, fmt.Errorf("failed to assemble propagated history for ContinueAsNew: %w", err)
					}
					result.NewIncomingHistory = ph
				}

				newState := NewWorkflowRuntimeState(s.InstanceId, customStatus, []*protos.HistoryEvent{})
				newState.ContinuedAsNew = true
				_ = AddEvent(newState, &protos.HistoryEvent{
					EventId:   -1,
					Timestamp: timestamppb.Now(),
					EventType: &protos.HistoryEvent_WorkflowStarted{
						WorkflowStarted: &protos.WorkflowStartedEvent{},
					},
					Router: action.Router,
				})

				// Duplicate the start event info, updating just the input.
				// ParentTraceContext is reset to a fresh root when the prior
				// generation was traced. Copying the previous generation's
				// ParentTraceContext caused every generation of an eternal
				// ContinueAsNew workflow to re-parent its span off the very
				// first generation's trace and produce an unbounded single
				// trace that kept accumulating spans across every iteration
				// (dapr/dapr#10064). If the workflow was not being traced
				// (prior ParentTraceContext was nil), leave it nil so we do
				// not introduce tracing where the caller opted out.
				var newParentTraceContext *protos.TraceContext
				if s.StartEvent.ParentTraceContext != nil {
					newParentTraceContext = helpers.NewRootTraceContext()
				}
				_ = AddEvent(newState,
					&protos.HistoryEvent{
						EventId:   -1,
						Timestamp: timestamppb.New(time.Now()),
						EventType: &protos.HistoryEvent_ExecutionStarted{
							ExecutionStarted: &protos.ExecutionStartedEvent{
								Name:           s.StartEvent.Name,
								ParentInstance: s.StartEvent.ParentInstance,
								Input:          completedAction.Result,
								WorkflowInstance: &protos.WorkflowInstance{
									InstanceId:  s.InstanceId,
									ExecutionId: wrapperspb.String(nextExecutionID(s)),
								},
								ParentTraceContext: newParentTraceContext,
								Priority:           api.ResolvePriority(s.StartEvent.Priority, nil),
								// Tags describe the instance, not one
								// execution of it, so the next execution
								// keeps them.
								Tags:     maps.Clone(s.StartEvent.GetTags()),
								Ordering: s.StartEvent.GetOrdering(),
							},
						},
						Router: action.Router,
					},
				)

				// Unprocessed "carryover" events
				for _, e := range completedAction.CarryoverEvents {
					_ = AddEvent(newState, e)
				}

				// Overwrite the current state object with a new one
				*s = *newState

				// ignore all remaining actions
				result.ContinuedAsNew = true
				return result, nil
			} else {
				AddEvent(s, &protos.HistoryEvent{
					EventId:   action.Id,
					Timestamp: timestamppb.Now(),
					EventType: &protos.HistoryEvent_ExecutionCompleted{
						ExecutionCompleted: &protos.ExecutionCompletedEvent{
							WorkflowStatus: completedAction.WorkflowStatus,
							Result:         completedAction.Result,
							FailureDetails: completedAction.FailureDetails,
						},
					},
					Router: action.Router,
				})
				if parentInstance := s.StartEvent.GetParentInstance(); parentInstance != nil {
					var completionRouter *protos.TaskRouter

					if parentInstance.AppID != nil {
						completionRouter = &protos.TaskRouter{
							SourceAppID: action.Router.GetSourceAppID(),
							TargetAppID: ptr.Of(parentInstance.GetAppID()),
						}
						// Propagate the parent's namespace so the dispatcher
						// in the host (dapr) classifies the result hop as
						// cross-namespace and ships back to the parent's
						// sidecar via service invocation rather than via
						// placement in the local (target) namespace.
						if parentInstance.AppNamespace != nil {
							completionRouter.TargetAppNamespace = ptr.Of(parentInstance.GetAppNamespace())
						}
					} else {
						completionRouter = action.Router
					}

					msg := &protos.WorkflowRuntimeStateMessage{
						HistoryEvent: &protos.HistoryEvent{
							EventId:   -1,
							Timestamp: timestamppb.Now(),
							Router:    completionRouter,
						},
						TargetInstanceId: s.StartEvent.GetParentInstance().WorkflowInstance.InstanceId,
					}
					if completedAction.WorkflowStatus == protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED {
						msg.HistoryEvent.EventType = &protos.HistoryEvent_ChildWorkflowInstanceCompleted{
							ChildWorkflowInstanceCompleted: &protos.ChildWorkflowInstanceCompletedEvent{
								TaskScheduledId: s.StartEvent.ParentInstance.TaskScheduledId,
								Result:          completedAction.Result,
							},
						}
					} else {
						// TODO: What is the expected result for termination?
						msg.HistoryEvent.EventType = &protos.HistoryEvent_ChildWorkflowInstanceFailed{
							ChildWorkflowInstanceFailed: &protos.ChildWorkflowInstanceFailedEvent{
								TaskScheduledId: s.StartEvent.ParentInstance.TaskScheduledId,
								FailureDetails:  completedAction.FailureDetails,
							},
						}
					}
					s.PendingMessages = append(s.PendingMessages, msg)
				}
			}
		} else if timerAction := action.GetCreateTimer(); timerAction != nil {
			timerCreated := &protos.TimerCreatedEvent{
				FireAt: timerAction.FireAt,
				Name:   timerAction.Name,
			}
			switch o := timerAction.GetOrigin().(type) {
			case *protos.CreateTimerAction_CreateTimer:
				timerCreated.Origin = &protos.TimerCreatedEvent_CreateTimer{CreateTimer: o.CreateTimer}
			case *protos.CreateTimerAction_ExternalEvent:
				timerCreated.Origin = &protos.TimerCreatedEvent_ExternalEvent{ExternalEvent: o.ExternalEvent}
			case *protos.CreateTimerAction_ActivityRetry:
				timerCreated.Origin = &protos.TimerCreatedEvent_ActivityRetry{ActivityRetry: o.ActivityRetry}
			case *protos.CreateTimerAction_ChildWorkflowRetry:
				timerCreated.Origin = &protos.TimerCreatedEvent_ChildWorkflowRetry{ChildWorkflowRetry: o.ChildWorkflowRetry}
			default:
				// Origin is nil or an unrecognized type; timerCreated.Origin stays nil.
			}
			_ = AddEvent(s, &protos.HistoryEvent{
				EventId:   action.Id,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_TimerCreated{
					TimerCreated: timerCreated,
				},
				Router: action.Router,
			})
			if resolved.Has(dedup.KindTimer, action.Id) {
				continue
			}
			// TODO cant pass trace context
			s.PendingTimers = append(s.PendingTimers, &protos.HistoryEvent{
				EventId:   -1,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_TimerFired{
					TimerFired: &protos.TimerFiredEvent{
						TimerId: action.Id,
						FireAt:  timerAction.FireAt,
					},
				},
			})
		} else if scheduleTask := action.GetScheduleTask(); scheduleTask != nil {
			scheduledEvent := &protos.HistoryEvent{
				EventId:   action.Id,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_TaskScheduled{
					TaskScheduled: &protos.TaskScheduledEvent{
						Name:                    scheduleTask.Name,
						TaskExecutionId:         scheduleTask.TaskExecutionId,
						Version:                 scheduleTask.Version,
						Input:                   scheduleTask.Input,
						ParentTraceContext:      currentTraceContext,
						HistoryPropagationScope: scheduleTask.HistoryPropagationScope,
						Priority:                api.ResolvePriority(scheduleTask.Priority, nil),
					},
				},
				Router: action.Router,
			}
			_ = AddEvent(s, scheduledEvent)
			if resolved.Has(dedup.KindTask, action.Id) {
				continue
			}
			s.PendingTasks = append(s.PendingTasks, scheduledEvent)
			if scheduleTask.GetHistoryPropagationScope() != protos.HistoryPropagationScope_HISTORY_PROPAGATION_SCOPE_NONE {
				if result.OutgoingHistory == nil {
					result.OutgoingHistory = make(map[int32]*protos.PropagatedHistory)
				}
				// Consumed by Dapr's actors backend: the activity actor
				// receives each PropagatedHistory and persists it on its
				// reminder data so it is replayed when the activity runs.
				// In-process sqlite/postgres backends in this repo do not
				// consume OutgoingHistory, so chunks built here are
				// effectively no-ops on those backends.
				ph, err := AssembleProtoPropagatedHistory(s, scheduleTask.GetHistoryPropagationScope(), receivedHistory, a.appID)
				if err != nil {
					return result, fmt.Errorf("failed to assemble propagated history for activity: %w", err)
				}
				result.OutgoingHistory[action.Id] = ph
			}
		} else if createSO := action.GetCreateChildWorkflow(); createSO != nil {
			// Autogenerate an instance ID for the child workflow if none is provided, using a
			// deterministic algorithm based on the parent instance ID to help enable de-duplication.
			if createSO.InstanceId == "" {
				createSO.InstanceId = helpers.GenerateChildWorkflowInstanceID(s.InstanceId, action.Id)
			}
			// The child starts with the parent's values for the tags the
			// call names, and the parent's history records them for a rerun.
			tags := inheritedTags(s.StartEvent.GetTags(), createSO.GetInheritedTags())
			_ = AddEvent(s, &protos.HistoryEvent{
				EventId:   action.Id,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_ChildWorkflowInstanceCreated{
					ChildWorkflowInstanceCreated: &protos.ChildWorkflowInstanceCreatedEvent{
						Name:                    createSO.Name,
						Version:                 createSO.Version,
						Input:                   createSO.Input,
						InstanceId:              createSO.InstanceId,
						ParentTraceContext:      currentTraceContext,
						HistoryPropagationScope: createSO.HistoryPropagationScope,
						RetryParentInstanceInfo: createSO.GetRetryParentInstanceInfo(),
						Tags:                    tags,
						Priority:                api.ResolvePriority(createSO.Priority, nil),
					},
				},
				Router: action.Router,
			})
			if resolved.Has(dedup.KindChild, action.Id) {
				continue
			}
			startEvent := &protos.HistoryEvent{
				EventId:   -1,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_ExecutionStarted{
					ExecutionStarted: &protos.ExecutionStartedEvent{
						Name:           createSO.Name,
						ParentInstance: parentInstanceInfo(a.namespace, action, s),
						Input:          createSO.Input,
						WorkflowInstance: &protos.WorkflowInstance{
							InstanceId:  createSO.InstanceId,
							ExecutionId: wrapperspb.String(uuid.New().String()),
						},
						ParentTraceContext: currentTraceContext,
						Priority:           api.ResolvePriority(createSO.Priority, s.StartEvent.Priority),
						Tags:               maps.Clone(tags),
					},
				},
				Router: action.Router,
			}

			msg := &protos.WorkflowRuntimeStateMessage{
				HistoryEvent:     startEvent,
				TargetInstanceId: createSO.InstanceId,
			}
			if createSO.GetHistoryPropagationScope() != protos.HistoryPropagationScope_HISTORY_PROPAGATION_SCOPE_NONE {
				// Consumed by Dapr's actors backend: the child workflow
				// actor receives this PropagatedHistory on its create
				// request and persists it in its state store. In-process
				// sqlite/postgres backends in this repo do not consume
				// PendingMessages.PropagatedHistory, so chunks built here
				// are effectively no-ops on those backends.
				ph, err := AssembleProtoPropagatedHistory(s, createSO.GetHistoryPropagationScope(), receivedHistory, a.appID)
				if err != nil {
					return result, fmt.Errorf("failed to assemble propagated history for child workflow: %w", err)
				}
				msg.PropagatedHistory = ph
			}
			s.PendingMessages = append(s.PendingMessages, msg)
		} else if createDetached := action.GetCreateDetachedWorkflow(); createDetached != nil {
			// Detached workflows are fully decoupled from the caller: the
			// spawned ExecutionStartedEvent carries no ParentInstanceInfo,
			// so completion and failure do not flow back to the caller's
			// history. Recursive purge / terminate enumerate only
			// ChildWorkflowInstanceCreated events, so detached spawns are
			// correctly excluded from those traversals.
			if createDetached.InstanceId == "" {
				return result, fmt.Errorf("CreateDetachedWorkflowAction requires an instance ID")
			}

			// A spawn already recorded at this ID must not start a second
			// instance. A worker only re-sends it when its replay failed to
			// match the history event, e.g. after a rerun changed the
			// caller's instance ID. Dropped rather than rejected: an error
			// here would have the backend retry the same turn forever.
			if detachedAlreadyCreated(s, action.Id) {
				result.DroppedDetachedIDs = append(result.DroppedDetachedIDs, action.Id)
				continue
			}

			priority := api.ResolvePriority(createDetached.Priority, nil)
			_ = AddEvent(s, &protos.HistoryEvent{
				EventId:   action.Id,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_DetachedWorkflowInstanceCreated{
					DetachedWorkflowInstanceCreated: &protos.DetachedWorkflowInstanceCreatedEvent{
						InstanceId: createDetached.InstanceId,
						Name:       createDetached.Name,
						Version:    createDetached.Version,
						Priority:   priority,
					},
				},
				Router: action.Router,
			})

			// Mint an execution ID if the action did not supply one,
			// matching the client ScheduleNewWorkflow behavior so the new
			// instance always has a stable executionId on its start event.
			// An explicitly empty value is treated the same as absent so a
			// malformed action cannot produce an instance with an empty
			// execution ID.
			executionID := createDetached.GetExecutionId()
			if executionID.GetValue() == "" {
				executionID = wrapperspb.String(uuid.New().String())
			}

			// Prefer the trace context the workflow author attached to
			// the action; fall back to the caller's current trace context
			// so a detached workflow scheduled without explicit tracing
			// still inherits a parent span.
			traceContext := createDetached.GetParentTraceContext()
			if traceContext == nil {
				traceContext = currentTraceContext
			}

			// Build a target-only router for the spawned StartEvent so the
			// new instance carries no back-reference to the caller. The
			// applier loop stamps action.Router.SourceAppID = a.appID, which
			// is what CallChildWorkflow propagates to its child so completion
			// can flow back. Detached workflows do not flow completion back,
			// so dropping SourceAppID gives the spawned instance the same
			// router shape a client-scheduled top-level workflow would have.
			var spawnedRouter *protos.TaskRouter
			if r := action.Router; r != nil && r.GetTargetAppID() != "" {
				spawnedRouter = &protos.TaskRouter{
					TargetAppID: ptr.Of(r.GetTargetAppID()),
				}
				if ns := r.GetTargetAppNamespace(); ns != "" {
					spawnedRouter.TargetAppNamespace = ptr.Of(ns)
				}
			}

			startEvent := &protos.HistoryEvent{
				EventId:   -1,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_ExecutionStarted{
					ExecutionStarted: &protos.ExecutionStartedEvent{
						Name:                    createDetached.Name,
						Input:                   createDetached.Input,
						ScheduledStartTimestamp: createDetached.ScheduledStartTimestamp,
						Tags:                    createDetached.Tags,
						WorkflowInstance: &protos.WorkflowInstance{
							InstanceId:  createDetached.InstanceId,
							ExecutionId: executionID,
						},
						ParentTraceContext: traceContext,
						Priority:           proto.CloneOf(priority),
						// ParentInstance is intentionally left nil: the
						// detached workflow has no parent linkage.
					},
				},
				Router: spawnedRouter,
			}

			s.PendingMessages = append(s.PendingMessages, &protos.WorkflowRuntimeStateMessage{
				HistoryEvent:     startEvent,
				TargetInstanceId: createDetached.InstanceId,
			})
		} else if sendEvent := action.GetSendEvent(); sendEvent != nil {
			e := &protos.HistoryEvent{
				EventId:   action.Id,
				Timestamp: timestamppb.New(time.Now()),
				EventType: &protos.HistoryEvent_EventSent{
					EventSent: &protos.EventSentEvent{
						InstanceId: sendEvent.Instance.InstanceId,
						Name:       sendEvent.Name,
						Input:      sendEvent.Data,
					},
				},
				Router: action.Router,
			}
			_ = AddEvent(s, e)
			s.PendingMessages = append(s.PendingMessages, &protos.WorkflowRuntimeStateMessage{HistoryEvent: e, TargetInstanceId: sendEvent.Instance.InstanceId})
		} else if terminate := action.GetTerminateWorkflow(); terminate != nil {
			// Send a message to terminate the target workflow
			msg := &protos.WorkflowRuntimeStateMessage{
				TargetInstanceId: terminate.InstanceId,
				HistoryEvent: &protos.HistoryEvent{
					EventId:   -1,
					Timestamp: timestamppb.Now(),
					EventType: &protos.HistoryEvent_ExecutionTerminated{
						ExecutionTerminated: &protos.ExecutionTerminatedEvent{
							Input:   terminate.Reason,
							Recurse: terminate.Recurse,
						},
					},
					Router: action.Router,
				},
			}
			s.PendingMessages = append(s.PendingMessages, msg)
		} else if versionNotAvailable := action.GetWorkflowVersionNotAvailable(); versionNotAvailable != nil {
			versionName := ""
			for _, e := range s.OldEvents {
				if es := e.GetWorkflowStarted(); es != nil {
					versionName = es.GetVersion().GetName()
					break
				}
			}

			msg := &protos.WorkflowRuntimeStateMessage{
				HistoryEvent: &protos.HistoryEvent{
					EventId:   -1,
					Timestamp: timestamppb.Now(),
					EventType: &protos.HistoryEvent_ExecutionStalled{
						ExecutionStalled: &protos.ExecutionStalledEvent{
							Reason:      protos.StalledReason_VERSION_NOT_AVAILABLE,
							Description: ptr.Of(fmt.Sprintf("Version not available: %s", versionName)),
						},
					},
					Router: action.Router,
				},
			}
			s.PendingMessages = append(s.PendingMessages, msg)
		} else {
			return result, fmt.Errorf("unknown action type: %v", action)
		}
	}

	return result, nil
}

// parentInstanceInfo constructs the ParentInstanceInfo embedded in a
// scheduled child workflow's StartEvent. Carries the parent's namespace
// (so cross-namespace completion routing can flip the destination back
// to the parent's sidecar) and the parent's executionId (so a stale
// result that arrives after the parent was purged + recreated under the
// same instance ID is detectable and droppable).
func parentInstanceInfo(parentNamespace string, action *protos.WorkflowAction, s *protos.WorkflowRuntimeState) *protos.ParentInstanceInfo {
	parentInstance := &protos.WorkflowInstance{InstanceId: string(s.InstanceId)}
	if execID := s.StartEvent.GetWorkflowInstance().GetExecutionId(); execID != nil {
		parentInstance.ExecutionId = execID
	}
	pi := &protos.ParentInstanceInfo{
		TaskScheduledId:  action.Id,
		Name:             wrapperspb.String(s.StartEvent.Name),
		WorkflowInstance: parentInstance,
		AppID:            ptr.Of(action.Router.GetSourceAppID()),
	}
	if parentNamespace != "" {
		pi.AppNamespace = ptr.Of(parentNamespace)
	}
	return pi
}

// ponytail: linear scan per detached action; build an ID set once per
// Actions call if workflows start spawning many detached instances per turn.
func detachedAlreadyCreated(s *protos.WorkflowRuntimeState, id int32) bool {
	for _, events := range [][]*protos.HistoryEvent{s.OldEvents, s.NewEvents} {
		for _, e := range events {
			if e.GetEventId() == id && e.GetDetachedWorkflowInstanceCreated() != nil {
				return true
			}
		}
	}
	return false
}

// inheritedTags is the values in parent of the tags names lists, in a new map.
// Nil when parent has none of them.
func inheritedTags(parent map[string]string, names []string) map[string]string {
	var tags map[string]string
	for _, name := range names {
		value, ok := parent[name]
		if !ok {
			continue
		}
		if tags == nil {
			tags = make(map[string]string, len(names))
		}
		tags[name] = value
	}
	return tags
}

// nextExecutionID returns the execution ID of the generation that s continues
// as new into. It is derived from s's instance ID and execution ID, so a
// ContinueAsNew turn that runs again starts the same execution, whose tasks
// keep the TaskExecutionIds its lost run dispatched. Without an execution ID
// it is random.
func nextExecutionID(s *protos.WorkflowRuntimeState) string {
	id := s.GetStartEvent().GetWorkflowInstance().GetExecutionId().GetValue()
	if id == "" {
		return uuid.New().String()
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, fmt.Appendf(nil, "%d:%s/%s/continued-as-new", len(s.GetInstanceId()), s.GetInstanceId(), id)).String()
}

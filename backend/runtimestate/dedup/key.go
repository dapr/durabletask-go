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

// Package dedup detects duplicate task-resolution events
// (TaskCompleted/TaskFailed/TimerFired/ChildWorkflowInstance{Completed,Failed})
// inside a workflow's runtime state.
package dedup

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dapr/durabletask-go/api/protos"
)

// Kind names the family of correlator that identifies a task-resolution event.
// Two events are duplicates only when they share both kind and id.
type Kind uint8

const (
	KindNone Kind = iota
	// KindTask covers TaskCompleted and TaskFailed, both correlated by
	// TaskScheduledId. A failure arriving after a completion (or vice versa) for
	// the same id is still a duplicate.
	KindTask
	KindTimer
	// KindChild covers ChildWorkflowInstanceCompleted and
	// ChildWorkflowInstanceFailed, correlated by TaskScheduledId.
	KindChild
)

// Of returns the (kind, id) correlator for e. Returns (KindNone, 0, false)
// for events with no resolution semantics.
func Of(e *protos.HistoryEvent) (Kind, int32, bool) {
	switch {
	case e.GetTaskCompleted() != nil:
		return KindTask, e.GetTaskCompleted().GetTaskScheduledId(), true
	case e.GetTaskFailed() != nil:
		return KindTask, e.GetTaskFailed().GetTaskScheduledId(), true
	case e.GetTimerFired() != nil:
		return KindTimer, e.GetTimerFired().GetTimerId(), true
	case e.GetChildWorkflowInstanceCompleted() != nil:
		return KindChild, e.GetChildWorkflowInstanceCompleted().GetTaskScheduledId(), true
	case e.GetChildWorkflowInstanceFailed() != nil:
		return KindChild, e.GetChildWorkflowInstanceFailed().GetTaskScheduledId(), true
	}
	return KindNone, 0, false
}

// IsPresent reports whether events contains a resolution event with the
// given (kind, id) correlator.
func IsPresent(events []*protos.HistoryEvent, kind Kind, id int32) bool {
	for _, e := range events {
		if k, existingID, ok := Of(e); ok && k == kind && existingID == id {
			return true
		}
	}
	return false
}

// TimerFiredBy reports whether events holds a firing of timer id that is due
// no earlier than fireAt. A firing earlier than fireAt was armed for an
// earlier timer with the same ID, which a turn that ran again created
// afresh with a later fire time; it does not resolve the timer.
func TimerFiredBy(events []*protos.HistoryEvent, id int32, fireAt *timestamppb.Timestamp) bool {
	for _, e := range events {
		if tf := e.GetTimerFired(); tf != nil && tf.GetTimerId() == id && !FiresEarly(tf, fireAt) {
			return true
		}
	}
	return false
}

// FiresEarly reports whether the firing tf is due before fireAt, the fire
// time of the timer it names.
func FiresEarly(tf *protos.TimerFiredEvent, fireAt *timestamppb.Timestamp) bool {
	if tf.GetFireAt() == nil || fireAt == nil {
		return false
	}
	return tf.GetFireAt().AsTime().Before(fireAt.AsTime())
}

// TimerFiringIsDuplicate reports whether tf, a firing of a timer, is a
// duplicate of a firing in old or new, the history and the events that
// follow it. It is when a firing at the same fire time is there, or a
// firing no earlier than the fire time of the latest timer created under
// its ID, which that firing resolves. A firing earlier than that was armed
// for an earlier timer with the same ID, which a turn that ran again
// created afresh, so the new timer's own firing is not a duplicate of it.
// Without a timer created under its ID, any firing of the ID is.
func TimerFiringIsDuplicate(old, new []*protos.HistoryEvent, tf *protos.TimerFiredEvent) bool {
	if SameTimerFiring(old, tf) || SameTimerFiring(new, tf) {
		return true
	}
	id := tf.GetTimerId()
	fireAt := timerFireAt(new, id)
	if fireAt == nil {
		fireAt = timerFireAt(old, id)
	}
	if fireAt == nil {
		return IsPresent(old, KindTimer, id) || IsPresent(new, KindTimer, id)
	}
	return TimerFiredBy(old, id, fireAt) || TimerFiredBy(new, id, fireAt)
}

// timerFireAt returns the fire time of the latest timer events create
// under id, or nil if they create none.
func timerFireAt(events []*protos.HistoryEvent, id int32) *timestamppb.Timestamp {
	for i := len(events) - 1; i >= 0; i-- {
		if tc := events[i].GetTimerCreated(); tc != nil && events[i].GetEventId() == id {
			return tc.GetFireAt()
		}
	}
	return nil
}

// SameTimerFiring reports whether events holds a firing of the same timer at
// the same fire time as tf: a redelivery rather than a firing of a timer
// created again under the same ID.
func SameTimerFiring(events []*protos.HistoryEvent, tf *protos.TimerFiredEvent) bool {
	for _, e := range events {
		if x := e.GetTimerFired(); x != nil && x.GetTimerId() == tf.GetTimerId() &&
			proto.Equal(x.GetFireAt(), tf.GetFireAt()) {
			return true
		}
	}
	return false
}

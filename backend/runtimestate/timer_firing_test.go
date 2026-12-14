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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dapr/durabletask-go/api/protos"
)

func timerFired(id int32, at time.Time) *protos.HistoryEvent {
	return &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_TimerFired{
		TimerFired: &protos.TimerFiredEvent{TimerId: id, FireAt: timestamppb.New(at)},
	}}
}

func timerCreated(id int32, at time.Time) *protos.HistoryEvent {
	return &protos.HistoryEvent{EventId: id, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_TimerCreated{
		TimerCreated: &protos.TimerCreatedEvent{FireAt: timestamppb.New(at)},
	}}
}

// A firing of a timer is a duplicate of a firing at the same fire time, and
// of one that resolves the latest timer created under its ID. A firing due
// before that timer's fire time does not: a turn that runs again creates
// its timer afresh under the ID of the one its lost run armed, and both
// firings arrive.
func TestTimerFiringDedupKeysOnFireTime(t *testing.T) {
	at := time.Now()
	later := at.Add(time.Second)

	t.Run("timer created again", func(t *testing.T) {
		s := NewWorkflowRuntimeState("id", nil, []*protos.HistoryEvent{timerFired(0, at), timerCreated(0, later)})
		errs := AddEvents(s, []*protos.HistoryEvent{timerFired(0, at), timerFired(0, later), timerFired(0, later.Add(time.Second))})
		require.Len(t, errs, 3)
		require.ErrorIs(t, errs[0], ErrDuplicateEvent, "a redelivered firing was accepted")
		require.NoError(t, errs[1], "the firing of a timer created again was dropped")
		require.ErrorIs(t, errs[2], ErrDuplicateEvent, "a second firing of the timer created again was accepted")

		loaded := NewWorkflowRuntimeState("id", nil, []*protos.HistoryEvent{timerFired(0, at), timerCreated(0, later), timerFired(0, later)})
		assert.Len(t, loaded.GetOldEvents(), 3, "loading the history dropped the later firing")
	})

	t.Run("timer fired at its time", func(t *testing.T) {
		s := NewWorkflowRuntimeState("id", nil, []*protos.HistoryEvent{timerCreated(0, at), timerFired(0, at)})
		require.ErrorIs(t, AddEvent(s, timerFired(0, later)), ErrDuplicateEvent, "a later firing of a fired timer was accepted")
	})

	t.Run("no timer created", func(t *testing.T) {
		s := NewWorkflowRuntimeState("id", nil, []*protos.HistoryEvent{timerFired(0, at)})
		require.ErrorIs(t, AddEvent(s, timerFired(0, later)), ErrDuplicateEvent, "a second firing of a timer the history does not create was accepted")
	})
}

// The applier arms a timer whose only firing in the state is due before its
// fire time, and does not arm one whose firing is due at its fire time.
func TestApplierArmsTimerWithEarlyFiring(t *testing.T) {
	at := time.Now()
	for _, tc := range []struct {
		name   string
		firing time.Time
		armed  bool
	}{
		{"early firing", at.Add(-time.Second), true},
		{"own firing", at, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewWorkflowRuntimeState("id", nil, nil)
			require.NoError(t, AddEvent(s, &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{Name: "w", WorkflowInstance: &protos.WorkflowInstance{InstanceId: "id"}},
			}}))
			require.NoError(t, AddEvent(s, timerFired(0, tc.firing)))
			_, err := NewApplier("app", "ns").Actions(s, nil, []*protos.WorkflowAction{{
				Id: 0,
				WorkflowActionType: &protos.WorkflowAction_CreateTimer{
					CreateTimer: &protos.CreateTimerAction{FireAt: timestamppb.New(at)},
				},
			}}, nil, nil)
			require.NoError(t, err)
			if tc.armed {
				assert.Len(t, s.GetPendingTimers(), 1)
			} else {
				assert.Empty(t, s.GetPendingTimers())
			}
		})
	}
}

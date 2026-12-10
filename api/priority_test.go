package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/durabletask-go/api/protos"
)

const (
	unspecified = protos.PriorityLevel_PRIORITY_LEVEL_UNSPECIFIED
	critical    = protos.PriorityLevel_PRIORITY_LEVEL_CRITICAL
)

func TestWithPriority(t *testing.T) {
	req := new(protos.CreateInstanceRequest)
	require.NoError(t, WithPriority(critical)(req))
	assert.Equal(t, critical, req.GetPriority().GetPriorityLevel())

	req = new(protos.CreateInstanceRequest)
	require.NoError(t, WithPriority(unspecified)(req))
	assert.Nil(t, req.GetPriority(), "an unspecified level sets nothing")

	req = new(protos.CreateInstanceRequest)
	require.Error(t, WithPriority(protos.PriorityLevel(42))(req))
	assert.Nil(t, req.GetPriority())

	req = new(protos.CreateInstanceRequest)
	require.NoError(t, WithPriority(critical)(req))
	require.Error(t, WithPriority(protos.PriorityLevel(42))(req))
	assert.Equal(t, critical, req.GetPriority().GetPriorityLevel(), "a rejected level leaves what was set")
}

func TestResolvePriority(t *testing.T) {
	low := &protos.Priority{PriorityLevel: protos.PriorityLevel_PRIORITY_LEVEL_LOW.Enum()}
	high := &protos.Priority{PriorityLevel: critical.Enum()}
	unknown := &protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}
	for name, tc := range map[string]struct {
		call, parent *protos.Priority
		want         *protos.Priority
	}{
		"unset call":                   {call: nil, parent: high, want: high},
		"empty call":                   {call: &protos.Priority{}, parent: high, want: high},
		"unknown call":                 {call: unknown, parent: high, want: high},
		"a call level":                 {call: low, parent: high, want: low},
		"unset call, unknown parent":   {call: nil, parent: unknown, want: nil},
		"a call level, unknown parent": {call: low, parent: unknown, want: low},
		"unknown call and parent":      {call: unknown, parent: unknown, want: nil},
		"unset call and parent":        {call: nil, parent: nil, want: nil},
		"unknown call, no parent":      {call: unknown, parent: nil, want: nil},
	} {
		t.Run(name, func(t *testing.T) {
			got := ResolvePriority(tc.call, tc.parent)
			if tc.want == nil {
				assert.Nil(t, got)
				return
			}
			assert.Equal(t, tc.want.GetPriorityLevel(), got.GetPriorityLevel())
			assert.NotSame(t, tc.parent, got, "a copy")
			assert.NotSame(t, tc.call, got, "a copy")
		})
	}
}

func TestValidatePriority(t *testing.T) {
	require.NoError(t, ValidatePriority(nil))
	require.NoError(t, ValidatePriority(&protos.Priority{}))
	for level, name := range protos.PriorityLevel_name {
		require.NoError(t, ValidatePriority(&protos.Priority{PriorityLevel: protos.PriorityLevel(level).Enum()}), name)
	}
	require.Error(t, ValidatePriority(&protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}), "a value the enum does not have")
}

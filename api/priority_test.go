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
	parent := &protos.Priority{PriorityLevel: critical.Enum()}
	low := protos.PriorityLevel_PRIORITY_LEVEL_LOW
	for name, tc := range map[string]struct {
		call *protos.Priority
		want protos.PriorityLevel
	}{
		"unset":         {call: nil, want: critical},
		"empty":         {call: &protos.Priority{}, want: critical},
		"unknown level": {call: &protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}, want: critical},
		"a level":       {call: &protos.Priority{PriorityLevel: low.Enum()}, want: low},
	} {
		t.Run(name, func(t *testing.T) {
			got := ResolvePriority(tc.call, parent)
			assert.Equal(t, tc.want, got.GetPriorityLevel())
			assert.NotSame(t, parent, got, "a copy")
			assert.NotSame(t, tc.call, got, "a copy")
		})
	}
	assert.Nil(t, ResolvePriority(nil, nil))
	assert.Nil(t, ResolvePriority(&protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}, nil))
}

func TestValidatePriority(t *testing.T) {
	require.NoError(t, ValidatePriority(nil))
	require.NoError(t, ValidatePriority(&protos.Priority{}))
	for level, name := range protos.PriorityLevel_name {
		require.NoError(t, ValidatePriority(&protos.Priority{PriorityLevel: protos.PriorityLevel(level).Enum()}), name)
	}
	require.Error(t, ValidatePriority(&protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}), "a value the enum does not have")
}

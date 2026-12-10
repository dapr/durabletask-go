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
}

func TestValidatePriority(t *testing.T) {
	require.NoError(t, ValidatePriority(nil))
	require.NoError(t, ValidatePriority(&protos.Priority{}))
	for level, name := range protos.PriorityLevel_name {
		require.NoError(t, ValidatePriority(&protos.Priority{PriorityLevel: protos.PriorityLevel(level).Enum()}), name)
	}
	require.Error(t, ValidatePriority(&protos.Priority{PriorityLevel: protos.PriorityLevel(42).Enum()}), "a value the enum does not have")
}

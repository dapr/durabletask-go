package workflow

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/durabletask-go/api/protos"
)

func TestWithPriority(t *testing.T) {
	req := new(protos.CreateInstanceRequest)
	require.NoError(t, WithPriority(PriorityLevelHigh)(req))
	assert.Equal(t, protos.PriorityLevel_PRIORITY_LEVEL_HIGH, req.GetPriority().GetPriorityLevel())

	req = new(protos.CreateInstanceRequest)
	require.NoError(t, WithPriority(PriorityLevelUnspecified)(req))
	assert.Nil(t, req.GetPriority(), "nothing set leaves the field to the host")
}

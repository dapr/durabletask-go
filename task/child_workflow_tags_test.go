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

package task

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCallChildWorkflow_InheritedTags(t *testing.T) {
	ctx := newTestContext(t)
	ctx.CallChildWorkflow(dummyWorkflow,
		WithChildWorkflowInheritedTags("owner"),
		WithChildWorkflowInheritedTags("team", "tenant"),
	)

	require.Len(t, ctx.pendingActions, 1)
	for _, a := range ctx.pendingActions {
		assert.Equal(t, []string{"owner", "team", "tenant"}, a.GetCreateChildWorkflow().GetInheritedTags())
	}
}

func TestCallChildWorkflow_NoInheritedTagsByDefault(t *testing.T) {
	ctx := newTestContext(t)
	ctx.CallChildWorkflow(dummyWorkflow)

	require.Len(t, ctx.pendingActions, 1)
	for _, a := range ctx.pendingActions {
		assert.Empty(t, a.GetCreateChildWorkflow().GetInheritedTags())
	}
}

package consumer

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPolicyValidateMaxConcurrentRunsLimit(t *testing.T) {
	require.Equal(t, 10000, MaxConcurrentRunsLimit)

	atLimit := Policy{Name: "Max", Scopes: []string{"mcp:access"}, RequestsPerMinute: 60, MaxConcurrentRuns: 10000}
	require.NoError(t, atLimit.Validate())

	over := Policy{Name: "Over", Scopes: []string{"mcp:access"}, RequestsPerMinute: 60, MaxConcurrentRuns: 10001}
	require.ErrorContains(t, over.Validate(), "max_concurrent_runs 1..10000")

	zero := Policy{Name: "Zero", Scopes: []string{"mcp:access"}, RequestsPerMinute: 60, MaxConcurrentRuns: 0}
	require.ErrorContains(t, zero.Validate(), "max_concurrent_runs 1..10000")
}

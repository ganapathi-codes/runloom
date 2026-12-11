package workflows_test

import (
	"testing"

	"github.com/itsneel/runloom/workflows/internal/engine"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
)

// Verifies that histories recorded on v0.2.5 (parallel, subworkflow, foreach,
// repeat, http, guard) replay cleanly on the current interpreter without
// nondeterminism errors.
func TestReplayV025BaselineHistory(t *testing.T) {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(engine.RunloomWorkflow)
	require.NoError(t, replayer.ReplayWorkflowHistoryFromJSONFile(nil, "../testdata/histories/v0.2.5-baseline.json"))
}

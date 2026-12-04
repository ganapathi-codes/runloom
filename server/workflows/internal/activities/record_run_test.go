package activities

import (
	"context"
	"testing"
	"time"

	"github.com/example/runloom/workflows/internal/model"
	"github.com/example/runloom/workflows/internal/store"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
)

func TestRunRegistrationIdentityAndIdempotence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	team := uuid.NewString()
	opened := 0
	recorder := RunRecorder{OpenTeam: func(ctx context.Context, id string) (RecordingStore, error) {
		opened++
		return store.OpenTeam(ctx, "file", "", "", dir, id)
	}}
	input := model.RunInput{TeamID: team, Source: "child", Actor: "tester", ParentWorkflowID: team + "-parent", Definition: model.Definition{ID: "child", Version: 1, InputSchema: map[string]any{"type": "object", "required": []any{"name"}}}, Input: map[string]any{"name": "Avery"}}
	info := activity.Info{WorkflowExecution: workflow.Execution{ID: team + "-child", RunID: uuid.NewString()}}
	wrongNamespace := input
	wrongNamespace.Metadata = &model.ExecutionMetadata{Namespace: "another-org", TeamID: team}
	require.ErrorContains(t, recorder.recordExecution(ctx, wrongNamespace, info), "InvalidNamespace")
	require.Zero(t, opened, "namespace mismatch must fail before opening a database")
	spoofed := input
	spoofed.TeamID = uuid.NewString()
	require.ErrorContains(t, recorder.recordExecution(ctx, spoofed, info), "InvalidTeam")
	require.Zero(t, opened)
	spoofed = input
	spoofed.Source = "manual"
	require.ErrorContains(t, recorder.recordExecution(ctx, spoofed, info), "InvalidSource")
	require.Zero(t, opened)
	require.NoError(t, recorder.recordExecution(ctx, input, info))
	require.NoError(t, recorder.recordExecution(ctx, input, info))
	b, err := store.OpenTeam(ctx, "file", "", "", dir, team)
	require.NoError(t, err)
	defer b.Close(ctx)
	events, err := b.ListAudit(info.WorkflowExecution.ID, "", 100)
	require.NoError(t, err)
	require.Len(t, events, 1)
	run, err := b.GetRun(info.WorkflowExecution.ID)
	require.NoError(t, err)
	require.Equal(t, "Avery", run.Input["name"])
	testInfo := info
	testInfo.WorkflowExecution.ID = team + "-test-child"
	testInput := input
	testInput.IsTest = true
	require.NoError(t, recorder.recordExecution(ctx, testInput, testInfo))
	testRun, err := b.GetRun(testInfo.WorkflowExecution.ID)
	require.NoError(t, err)
	require.Equal(t, "child_test", testRun.TriggerType, "nested test children must remain labeled in history")
	info.WorkflowExecution.RunID = uuid.NewString()
	require.ErrorContains(t, recorder.recordExecution(ctx, input, info), "another execution")
	info.WorkflowExecution.ID = team + "-invalid"
	input.Input = map[string]any{}
	require.ErrorContains(t, recorder.recordExecution(ctx, input, info), "InvalidInput")
	_, err = b.GetRun(info.WorkflowExecution.ID)
	require.NoError(t, err, "invalid child input must remain visible in run history")
}

func TestScheduledRetirementUsesTemporalStartTime(t *testing.T) {
	team, dir := uuid.NewString(), t.TempDir()
	open := func(ctx context.Context, id string) (RecordingStore, error) {
		return store.OpenTeam(ctx, "file", "", "", dir, id)
	}
	db, err := store.OpenTeam(t.Context(), "file", "", "", dir, team)
	require.NoError(t, err)
	defer db.Close(context.Background())
	child := model.Definition{ID: "child", Name: "Child", SchemaVersion: "1.0", Steps: []model.Step{{ID: "end", Type: "end"}}}
	_, err = db.SaveDraft(child)
	require.NoError(t, err)
	require.NoError(t, db.RetirePublished(t.Context(), child.ID, 0))
	retired, err := db.Retirements(t.Context())
	require.NoError(t, err)
	recorder := RunRecorder{OpenTeam: open}
	for _, elapsed := range []time.Duration{-time.Second, time.Second} {
		start := retired[child.ID].Add(elapsed)
		info := activity.Info{WorkflowExecution: workflow.Execution{ID: team + "-" + uuid.NewString(), RunID: uuid.NewString()}}
		input := model.RunInput{TeamID: team, Source: "schedule", Definition: model.Definition{ID: "parent", Version: 1}, ScheduledStart: &start, ScheduledDependencies: []string{child.ID}}
		err := recorder.recordExecution(t.Context(), input, info)
		if elapsed < 0 {
			require.NoError(t, err)
			continue
		}
		require.ErrorContains(t, err, "WorkflowRetired")
		_, err = db.GetRun(info.WorkflowExecution.ID)
		require.ErrorIs(t, err, store.ErrNotFound)
	}
}

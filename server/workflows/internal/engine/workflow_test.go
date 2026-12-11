package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/itsneel/runloom/workflows/internal/activities"
	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/filenode"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func workflowExample(t *testing.T) model.Definition {
	t.Helper()
	data, err := os.ReadFile("../../testdata/examples/employee-onboarding.json")
	require.NoError(t, err)
	var value model.Definition
	require.NoError(t, json.Unmarshal(data, &value))
	value, err = definition.Normalize(value)
	require.NoError(t, err)
	value.Version = 1
	return value
}

func registerActivities(environment *testsuite.TestWorkflowEnvironment) {
	environment.RegisterActivityWithOptions(activities.Echo, activity.RegisterOptions{Name: "runloom.echo"})
	environment.RegisterActivityWithOptions(activities.Compose, activity.RegisterOptions{Name: "runloom.compose"})
	environment.RegisterActivityWithOptions(activities.Sum, activity.RegisterOptions{Name: "runloom.sum"})
}

func TestRunloomWorkflowApprovalParallelAndTimer(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	environment := suite.NewTestWorkflowEnvironment()
	registerActivities(environment)
	environment.RegisterDelayedCallback(func() {
		query, err := environment.QueryWorkflow("status")
		require.NoError(t, err)
		var state model.RunState
		require.NoError(t, query.Get(&state))
		require.Equal(t, "running", state.Status)
		environment.SignalWorkflow("approval", model.ApprovalDecision{StepID: "manager-approval", Approved: true, Comment: "approved", Actor: "manager"})
		environment.SignalWorkflow("callback", model.WorkflowEvent{StepID: "provisioning-callback", Payload: map[string]any{"status": "ready"}, Actor: "provisioning-service"})
		environment.SignalWorkflow("resume", model.WorkflowEvent{StepID: "operator-review", Payload: map[string]any{}, Actor: "operator"})
	}, time.Second)

	environment.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: workflowExample(t), Input: map[string]any{"employee_name": "Avery", "department": "Engineering"}})

	require.True(t, environment.IsWorkflowCompleted())
	require.NoError(t, environment.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, environment.GetWorkflowResult(&result))
	require.Equal(t, "completed", result.Status)
	require.Equal(t, "email", result.Steps["email-account"].Output.(map[string]any)["system"])
	require.Equal(t, "chat", result.Steps["chat-account"].Output.(map[string]any)["system"])
	require.Equal(t, "ready", result.Output.(map[string]any)["provisioning"].(map[string]any)["status"])
}

func TestRunloomWorkflowCancellationIsNotSwallowed(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	environment := suite.NewTestWorkflowEnvironment()
	definitionValue := model.Definition{SchemaVersion: "1.0", ID: "cancel-test", Name: "Cancel test", Version: 1, InputSchema: map[string]any{}, Steps: []model.Step{{ID: "long-wait", Type: "wait", Seconds: 3600}}}
	environment.RegisterDelayedCallback(environment.CancelWorkflow, time.Second)

	environment.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: definitionValue, Input: map[string]any{}})

	require.Error(t, environment.GetWorkflowError())
	require.True(t, temporal.IsCanceledError(environment.GetWorkflowError()))
}

func TestRunloomWorkflowCallbackAndPauseResume(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	environment := suite.NewTestWorkflowEnvironment()
	definitionValue := model.Definition{
		SchemaVersion: "1.0",
		ID:            "interactive-test",
		Name:          "Interactive test",
		Version:       1,
		InputSchema:   map[string]any{},
		Steps: []model.Step{
			{ID: "external-result", Type: "callback", CallbackKey: "external.ready", Prompt: "Wait for external data", OnTimeout: "fail"},
			{ID: "operator-checkpoint", Type: "pause", Message: "Review before continuing", OnTimeout: "fail"},
			{ID: "named-event", Type: "signal", SignalName: "documents.ready", Prompt: "Wait for documents", OnTimeout: "fail"},
		},
		Output: map[string]any{
			"callback":   "${steps.external-result.output.payload}",
			"resumed_by": "${steps.operator-checkpoint.output.actor}",
			"signal":     "${steps.named-event.output.payload}",
		},
	}
	environment.RegisterDelayedCallback(func() {
		environment.SignalWorkflow("callback", model.WorkflowEvent{StepID: "external-result", Payload: map[string]any{"ready": true}, Actor: "crm"})
		environment.SignalWorkflow("resume", model.WorkflowEvent{StepID: "operator-checkpoint", Payload: map[string]any{}, Actor: "operator"})
		environment.SignalWorkflow("signal", model.WorkflowEvent{SignalName: "documents.ready", Payload: map[string]any{"count": 3}, Actor: "document-service"})
	}, time.Second)

	environment.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: definitionValue, Input: map[string]any{}})

	require.NoError(t, environment.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, environment.GetWorkflowResult(&result))
	output := result.Output.(map[string]any)
	require.Equal(t, true, output["callback"].(map[string]any)["ready"])
	require.Equal(t, "operator", output["resumed_by"])
	require.Equal(t, float64(3), output["signal"].(map[string]any)["count"])
}

func TestFileReferenceFlowsBetweenSteps(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "team", "files")
	require.NoError(t, os.MkdirAll(dir, 0700))
	data := bytes.Repeat([]byte("csv,"), 20000)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "input.CSV"), data, 0600))
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	conn := filenode.Connection{ID: "archive", Container: "files", Provider: "nfs", Writable: true}
	env.RegisterActivityWithOptions(func(ctx context.Context, team string, op filenode.Operation) (filenode.Result, error) {
		return filenode.Execute(ctx, conn, team, "", root, op, 100_000)
	}, activity.RegisterOptions{Name: "runloom.internal.file"})
	d := model.Definition{SchemaVersion: "1.0", ID: "file-copy", Name: "File copy", Version: 1, InputSchema: map[string]any{}, Steps: []model.Step{
		{ID: "read-report", Type: "file", File: &filenode.Operation{ConnectionID: "archive", Action: "read", Path: "${input.name}", AllowedExtensions: []string{".csv"}}},
		{ID: "copy-report", Type: "file", File: &filenode.Operation{ConnectionID: "archive", Action: "write", Path: "copy.csv", SourcePath: "${steps.read-report.output.path}", AllowedExtensions: []string{".CSV"}}},
	}}
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{TeamID: "team", Definition: d, Input: map[string]any{"name": "input.CSV"}})
	require.NoError(t, env.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, env.GetWorkflowResult(&result))
	require.NotContains(t, result.Steps["read-report"].Output.(map[string]any), "content_base64")
	stored := result.Steps["copy-report"].Output.(map[string]any)["path"].(string)
	require.Regexp(t, "^[0-9a-f-]{36}\\.csv$", stored)
	require.NoFileExists(t, filepath.Join(dir, "copy.csv"))
	copied, err := os.ReadFile(filepath.Join(dir, stored))
	require.NoError(t, err)
	require.Equal(t, data, copied)

	legacy := suite.NewTestWorkflowEnvironment()
	legacy.OnGetVersion("uuid-file-names", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	legacy.RegisterActivityWithOptions(func(ctx context.Context, team string, op filenode.Operation) (filenode.Result, error) {
		return filenode.Execute(ctx, conn, team, "", root, op, 100_000)
	}, activity.RegisterOptions{Name: "runloom.internal.file"})
	legacy.ExecuteWorkflow(RunloomWorkflow, model.RunInput{TeamID: "team", Definition: d, Input: map[string]any{"name": "input.CSV"}})
	require.NoError(t, legacy.GetWorkflowError())
	require.FileExists(t, filepath.Join(dir, "copy.csv"))
}

func TestRunExpressionsRootNestedChildTestAndSignalHandler(t *testing.T) {
	grandchild, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", Kind: "child", ID: "grandchild", Name: "Grandchild", Version: 1,
		Steps: []model.Step{{ID: "done", Type: "end", With: map[string]any{"workflow_id": "${run.workflow_id}", "root_workflow_id": "${run.root_workflow_id}"}}},
	})
	require.NoError(t, err)
	child, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", Kind: "child", ID: "child", Name: "Child", Version: 1,
		Steps: []model.Step{
			{ID: "call-grandchild", Type: "subworkflow", DefinitionID: "grandchild", Version: 1},
			{ID: "done", Type: "end", With: map[string]any{"workflow_id": "${run.workflow_id}", "root_workflow_id": "${run.root_workflow_id}", "grandchild": "${steps.call-grandchild.output}"}},
		},
	})
	require.NoError(t, err)
	rootDef, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "root-run", Name: "Root", Version: 1,
		SignalHandlers: []model.SignalHandler{{
			ID: "on-ping", SignalName: "ping",
			Steps: []model.Step{{ID: "sig-end", Type: "end", With: map[string]any{"workflow_id": "${run.workflow_id}", "root_workflow_id": "${run.root_workflow_id}"}}},
		}},
		Steps: []model.Step{
			{ID: "call-child", Type: "subworkflow", DefinitionID: "child", Version: 1},
			{ID: "par", Type: "parallel", Branches: []model.Branch{
				{ID: "b1", Steps: []model.Step{{ID: "t1", Type: "transform", Data: &model.DataOperation{Operation: "map", Source: map[string]any{"x": 1}, Fields: []model.FieldMapping{{Name: "run", Value: "${run.workflow_id}"}}}}}},
				{ID: "b2", Steps: []model.Step{{ID: "t2", Type: "transform", Data: &model.DataOperation{Operation: "map", Source: map[string]any{"x": 1}, Fields: []model.FieldMapping{{Name: "root", Value: "${run.root_workflow_id}"}}}}}},
			}},
			{ID: "fe", Type: "foreach", ForEach: &model.ForEach{Items: []any{"a"}, Concurrency: 1, Output: "${run.workflow_id}:${run.root_workflow_id}"},
				Branches: []model.Branch{{ID: "body", Steps: []model.Step{{ID: "w", Type: "wait", Seconds: 1}}}}},
			{ID: "done", Type: "end", With: map[string]any{
				"workflow_id": "${run.workflow_id}", "root_workflow_id": "${run.root_workflow_id}",
				"child": "${steps.call-child.output}", "par1": "${steps.t1.output.run}", "par2": "${steps.t2.output.root}", "fe": "${steps.fe.output}",
			}},
		},
	})
	require.NoError(t, err)

	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(RunloomWorkflow)
	env.RegisterActivityWithOptions(func(context.Context, model.RunInput) error { return nil }, activity.RegisterOptions{Name: "runloom.internal.record_run"})
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow("ping", map[string]any{"payload": map[string]any{"ok": true}})
	}, 0)
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{
		TeamID:     "team-1",
		Definition: rootDef,
		Definitions: map[string]model.Definition{
			definition.DefinitionKey("child", 1):      child,
			definition.DefinitionKey("grandchild", 1): grandchild,
		},
	})
	require.NoError(t, env.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, env.GetWorkflowResult(&result))
	out := result.Output.(map[string]any)
	rootID := out["workflow_id"].(string)
	require.NotEmpty(t, rootID)
	require.Equal(t, rootID, out["root_workflow_id"])
	require.Equal(t, rootID, out["par1"])
	require.Equal(t, rootID, out["par2"])
	require.Equal(t, []any{rootID + ":" + rootID}, out["fe"])

	childOut := out["child"].(map[string]any)
	require.NotEqual(t, rootID, childOut["workflow_id"])
	require.Equal(t, rootID, childOut["root_workflow_id"])
	grandOut := childOut["grandchild"].(map[string]any)
	require.NotEqual(t, rootID, grandOut["workflow_id"])
	require.NotEqual(t, childOut["workflow_id"], grandOut["workflow_id"])
	require.Equal(t, rootID, grandOut["root_workflow_id"])

	sigOut := result.SignalHandlers["ping"].Output.(map[string]any)
	require.Equal(t, rootID, sigOut["workflow_id"])
	require.Equal(t, rootID, sigOut["root_workflow_id"])

	for _, tc := range []struct {
		name string
		fn   any
		def  model.Definition
	}{
		{"child_test", RunloomChildTestWorkflow, grandchild},
		{"draft_test", RunloomDraftTestWorkflow, model.Definition{SchemaVersion: "1.0", Kind: "main", ID: "draft-1", Name: "Draft", Version: 0, Steps: grandchild.Steps}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := suite.NewTestWorkflowEnvironment()
			e.ExecuteWorkflow(tc.fn, model.RunInput{Definition: tc.def})
			require.NoError(t, e.GetWorkflowError())
			var r model.RunResult
			require.NoError(t, e.GetWorkflowResult(&r))
			m := r.Output.(map[string]any)
			require.NotEmpty(t, m["workflow_id"])
			require.Equal(t, m["workflow_id"], m["root_workflow_id"])
		})
	}
}

func TestRunExpressionsGrandchildPreservesRootWithoutTemporalRootExecution(t *testing.T) {
	grandchild, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", Kind: "child", ID: "grandchild", Name: "Grandchild", Version: 1,
		Steps: []model.Step{{ID: "done", Type: "end", With: map[string]any{
			"workflow_id":      "${run.workflow_id}",
			"root_workflow_id": "${run.root_workflow_id}",
		}}},
	})
	require.NoError(t, err)
	child, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", Kind: "child", ID: "child", Name: "Child", Version: 1,
		Steps: []model.Step{
			{ID: "call-grandchild", Type: "subworkflow", DefinitionID: "grandchild", Version: 1},
			{ID: "done", Type: "end", With: map[string]any{
				"workflow_id":      "${run.workflow_id}",
				"root_workflow_id": "${run.root_workflow_id}",
				"grandchild":       "${steps.call-grandchild.output}",
			}},
		},
	})
	require.NoError(t, err)
	rootDef, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "root-run", Name: "Root", Version: 1,
		Steps: []model.Step{
			{ID: "call-child", Type: "subworkflow", DefinitionID: "child", Version: 1},
			{ID: "done", Type: "end", With: map[string]any{
				"workflow_id":      "${run.workflow_id}",
				"root_workflow_id": "${run.root_workflow_id}",
				"child":            "${steps.call-child.output}",
			}},
		},
	})
	require.NoError(t, err)

	origInfo := workflowInfo
	t.Cleanup(func() { workflowInfo = origInfo })
	descendantCalls := 0
	workflowInfo = func(ctx workflow.Context) *workflow.Info {
		copied := *origInfo(ctx)
		if copied.ParentWorkflowExecution != nil {
			descendantCalls++
			copied.RootWorkflowExecution = nil
		}
		return &copied
	}

	for _, withMetadata := range []bool{false, true} {
		name := "without_metadata"
		if withMetadata {
			name = "with_metadata"
		}
		t.Run(name, func(t *testing.T) {
			descendantCalls = 0
			suite := testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterWorkflow(RunloomWorkflow)
			env.RegisterActivityWithOptions(func(context.Context, model.RunInput) error { return nil }, activity.RegisterOptions{Name: "runloom.internal.record_run"})
			runInput := model.RunInput{
				TeamID:     "team-1",
				Definition: rootDef,
				Definitions: map[string]model.Definition{
					definition.DefinitionKey("child", 1):      child,
					definition.DefinitionKey("grandchild", 1): grandchild,
				},
			}
			if withMetadata {
				runInput.Metadata = &model.ExecutionMetadata{
					OrgID: "org-1", TeamID: "team-1", ProjectID: "proj-1",
					DefinitionID: "root-run", DefinitionVersion: 1,
				}
				runInput.ChildMetadata = map[string]model.ExecutionMetadata{
					definition.DefinitionKey("child", 1): {
						OrgID: "org-1", TeamID: "team-1", ProjectID: "proj-1",
						DefinitionID: "child", DefinitionVersion: 1,
					},
					definition.DefinitionKey("grandchild", 1): {
						OrgID: "org-1", TeamID: "team-1", ProjectID: "proj-1",
						DefinitionID: "grandchild", DefinitionVersion: 1,
					},
				}
			}
			env.ExecuteWorkflow(RunloomWorkflow, runInput)
			require.NoError(t, env.GetWorkflowError())
			require.GreaterOrEqual(t, descendantCalls, 2)

			var result model.RunResult
			require.NoError(t, env.GetWorkflowResult(&result))
			out := result.Output.(map[string]any)
			rootID := out["workflow_id"].(string)
			childOut := out["child"].(map[string]any)
			childID := childOut["workflow_id"].(string)
			grandOut := childOut["grandchild"].(map[string]any)
			grandID := grandOut["workflow_id"].(string)

			require.NotEmpty(t, rootID)
			require.NotEmpty(t, childID)
			require.NotEmpty(t, grandID)
			require.NotEqual(t, rootID, childID)
			require.NotEqual(t, rootID, grandID)
			require.NotEqual(t, childID, grandID)
			require.Equal(t, rootID, out["root_workflow_id"])
			require.Equal(t, rootID, childOut["root_workflow_id"])
			require.Equal(t, grandID, grandOut["workflow_id"])
			require.Equal(t, rootID, grandOut["root_workflow_id"])
		})
	}

	t.Run("metadata_only_legacy_parent", func(t *testing.T) {
		workflowInfo = func(ctx workflow.Context) *workflow.Info {
			copied := *origInfo(ctx)
			copied.RootWorkflowExecution = nil
			if copied.ParentWorkflowExecution == nil {
				copied.ParentWorkflowExecution = &workflow.Execution{ID: "parent-wf-legacy"}
			}
			return &copied
		}
		suite := testsuite.WorkflowTestSuite{}
		env := suite.NewTestWorkflowEnvironment()
		env.RegisterWorkflow(RunloomWorkflow)
		env.RegisterActivityWithOptions(func(context.Context, model.RunInput) error { return nil }, activity.RegisterOptions{Name: "runloom.internal.record_run"})
		env.ExecuteWorkflow(runWorkflow, model.RunInput{
			TeamID:           "team-1",
			ParentWorkflowID: "parent-wf-legacy",
			Definition:       child,
			Definitions: map[string]model.Definition{
				definition.DefinitionKey("grandchild", 1): grandchild,
			},
			Metadata: &model.ExecutionMetadata{
				OrgID: "org-1", TeamID: "team-1", ProjectID: "proj-1",
				DefinitionID: "child", DefinitionVersion: 1, RootExecutionID: "legacy-root-wf",
			},
			ChildMetadata: map[string]model.ExecutionMetadata{
				definition.DefinitionKey("grandchild", 1): {
					OrgID: "org-1", TeamID: "team-1", ProjectID: "proj-1",
					DefinitionID: "grandchild", DefinitionVersion: 1,
				},
			},
		})
		require.NoError(t, env.GetWorkflowError())
		var result model.RunResult
		require.NoError(t, env.GetWorkflowResult(&result))
		childOut := result.Output.(map[string]any)
		grandOut := childOut["grandchild"].(map[string]any)
		require.Equal(t, "legacy-root-wf", childOut["root_workflow_id"])
		require.Equal(t, "legacy-root-wf", grandOut["root_workflow_id"])
		require.NotEqual(t, childOut["workflow_id"], grandOut["workflow_id"])
	})
}

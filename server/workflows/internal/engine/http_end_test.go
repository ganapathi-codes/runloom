package engine

import (
	"context"
	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"testing"
)

func TestHTTPAndEarlyEnd(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(_ context.Context, input model.HTTPActivityInput) (map[string]any, error) {
		require.Equal(t, "team-a", input.TeamID)
		require.Equal(t, "BASE", input.BaseVariable)
		require.Equal(t, "https://api.example.com/items/42", input.Request.URL)
		require.Equal(t, "key-name", input.Request.SecretHeaders["Authorization"].Secret)
		return map[string]any{"status_code": 200, "body": map[string]any{"ok": true}}, nil
	}, activity.RegisterOptions{Name: "runloom.internal.http"})
	d := model.Definition{SchemaVersion: "1.0", ID: "api-end", Name: "API end", Steps: []model.Step{
		{ID: "call", Type: "http", HTTP: &model.HTTPRequest{URL: "${env.BASE}/items/${input.id}", Method: "POST", Body: map[string]any{"id": "${input.id}"}, SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "key-name"}}}},
		{ID: "decision", Type: "condition", If: &model.ConditionExpression{Left: true, Operator: "equals", Right: true}, Then: []model.Step{{ID: "end", Type: "end", With: map[string]any{"result": "${steps.call.output.body.ok}"}}}},
		{ID: "must-not-run", Type: "activity", Activity: "unregistered.must-not-run"},
	}, Output: "${steps.must-not-run.output}"}
	d, err := definition.Normalize(d)
	require.NoError(t, err)
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{TeamID: "team-a", Definition: d, Env: map[string]any{"BASE": "https://api.example.com"}, Input: map[string]any{"id": "42"}})
	require.NoError(t, env.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, map[string]any{"result": true}, result.Output)
	require.NotContains(t, result.Steps, "must-not-run")
	require.Contains(t, result.Steps, "end")
}

func TestEndWithoutExplicitOutput(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: model.Definition{Steps: []model.Step{{ID: "end", Type: "end"}}, Output: "${input.missing}"}})
	require.NoError(t, env.GetWorkflowError())
}

func TestHTTPDynamicSecretHeaderAllowlistEnforcedBeforeActivity(t *testing.T) {
	d, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "dyn-secret", Name: "DynamicSecret",
		Steps: []model.Step{{
			ID: "call", Type: "http",
			HTTP: &model.HTTPRequest{
				URL: "https://api.example.com/jobs", Method: "POST",
				SecretHeaders: map[string]model.SecretHeader{
					"Authorization": {Secret: "${input.secret_name}", Prefix: "Bearer ", AllowedSecrets: []string{"billing-api-key", "orders-api-key"}},
				},
			},
		}},
		Output: "${steps.call.output.body}",
	})
	require.NoError(t, err)

	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	calls := 0
	env.RegisterActivityWithOptions(func(_ context.Context, input model.HTTPActivityInput) (map[string]any, error) {
		calls++
		require.Equal(t, "orders-api-key", input.Request.SecretHeaders["Authorization"].Secret)
		return map[string]any{"status_code": 200, "body": map[string]any{"ok": true}}, nil
	}, activity.RegisterOptions{Name: "runloom.internal.http"})
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{TeamID: "team-a", Definition: d, Input: map[string]any{"secret_name": "orders-api-key"}})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 1, calls)
	// Definition template map must stay untouched across executions.
	require.Equal(t, "${input.secret_name}", d.Steps[0].HTTP.SecretHeaders["Authorization"].Secret)

	// Disallowed secret must fail before calling the activity (no vault existence oracle).
	denied := suite.NewTestWorkflowEnvironment()
	deniedCalls := 0
	denied.RegisterActivityWithOptions(func(_ context.Context, _ model.HTTPActivityInput) (map[string]any, error) {
		deniedCalls++
		return map[string]any{"status_code": 200}, nil
	}, activity.RegisterOptions{Name: "runloom.internal.http"})
	denied.ExecuteWorkflow(RunloomWorkflow, model.RunInput{TeamID: "team-a", Definition: d, Input: map[string]any{"secret_name": "other-team-secret"}})
	require.ErrorContains(t, denied.GetWorkflowError(), "SecretNotAllowed")
	require.Equal(t, 0, deniedCalls)
}

package definition

import (
	"strings"
	"testing"

	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/prompts"
	"github.com/stretchr/testify/require"
)

func TestHeaderExpressionContract(t *testing.T) {
	h := &model.HTTPRequest{URL: "https://api.example.com", Method: "GET", Headers: map[string]string{"Idempotency-Key": "${env.EVENT_ID}"}}
	require.NoError(t, ValidateHTTP(h))
	d := model.Definition{Steps: []model.Step{{ID: "call", Type: "http", HTTP: h}}}
	require.Equal(t, []string{"env.EVENT_ID"}, EnvironmentRequest(d, nil).Paths)
	for _, v := range []any{nil, 33, "invalid\r\nheader", strings.Repeat("x", 8193)} {
		_, err := ResolveHeaders(h.Headers, map[string]any{"env": map[string]any{"EVENT_ID": v}})
		require.Error(t, err)
		require.NotContains(t, err.Error(), "invalid\r\nheader")
	}
	h.Headers["Authorization"] = "${env.TOKEN}"
	require.ErrorContains(t, ValidateHTTP(h), "secret_headers")
}

func TestRecoveryVariableScope(t *testing.T) {
	d := model.Definition{Steps: []model.Step{{ID: "protect", Type: "guard", Branches: []model.Branch{
		{ID: "body", Steps: []model.Step{{ID: "first", Type: "wait"}}},
		{ID: "on_error", Steps: []model.Step{{ID: "notify", Type: "wait"}}},
	}}, {ID: "after", Type: "wait"}}}
	for _, target := range []string{"first", "notify", "after"} {
		hints, err := VariableHints(d, target)
		require.NoError(t, err)
		paths := map[string]VariableHint{}
		for _, hint := range hints {
			paths[hint.Path] = hint
		}
		if target == "notify" {
			require.Contains(t, paths, "failure.type")
			require.True(t, paths["steps.first.output"].Optional)
		} else {
			require.NotContains(t, paths, "failure.type")
		}
		if target == "after" {
			require.Contains(t, paths, "steps.first.output")
			require.False(t, paths["steps.first.output"].Optional)
			require.NotContains(t, paths, "steps.notify.output")
		}
		require.Equal(t, "string", paths["run.workflow_id"].Type)
		require.False(t, paths["run.workflow_id"].Optional)
		require.Equal(t, "string", paths["run.root_workflow_id"].Type)
		require.False(t, paths["run.root_workflow_id"].Optional)
	}
}

func TestRunVariableHintsAndPromptMappings(t *testing.T) {
	tmpl := &prompts.Template{
		Text: "Run ${vars.workflow_id} / ${vars.root_workflow_id}",
		Variables: []prompts.Variable{
			{Name: "workflow_id", Type: "string", Required: true},
			{Name: "root_workflow_id", Type: "string", Required: true},
		},
	}
	valid := model.Definition{
		SchemaVersion: "1.0", ID: "trace-prompt", Name: "Trace",
		Steps: []model.Step{{
			ID: "ask", Type: "llm", Model: "gpt-test", PromptTemplate: tmpl,
			PromptInputs: map[string]any{"workflow_id": "${run.workflow_id}", "root_workflow_id": "${run.root_workflow_id}"},
		}},
	}
	require.NoError(t, ValidatePromptMappings(valid))

	invalid := valid
	invalid.Steps = []model.Step{{
		ID: "ask", Type: "llm", Model: "gpt-test", PromptTemplate: tmpl,
		PromptInputs: map[string]any{"workflow_id": "${run.unknown}", "root_workflow_id": "${run.root_workflow_id}"},
	}}
	require.ErrorContains(t, ValidatePromptMappings(invalid), "unavailable prompt input reference run.unknown")
}

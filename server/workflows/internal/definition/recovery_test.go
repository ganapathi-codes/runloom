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

func TestContinueOnErrorValidationAndVariableScope(t *testing.T) {
	fe := model.Definition{
		SchemaVersion: "1.0", ID: "fe-iso", Name: "ForEach",
		Steps: []model.Step{{
			ID: "fan", Type: "foreach", ContinueOnError: true,
			ForEach:  &model.ForEach{Items: []any{"a", "b"}, Concurrency: 2, Output: "${loop.item}"},
			Branches: []model.Branch{{ID: "body", Steps: []model.Step{{ID: "w", Type: "wait", Seconds: 1}}}},
		}},
	}
	normFE, err := Normalize(fe)
	require.NoError(t, err)
	feSchema := StepOutputSchema(normFE.Steps[0])
	require.Equal(t, "array", feSchema["type"])
	require.Contains(t, feSchema, "items")

	par := model.Definition{
		SchemaVersion: "1.0", ID: "par-iso", Name: "Parallel",
		Steps: []model.Step{
			{
				ID: "fan", Type: "parallel", ContinueOnError: true,
				Branches: []model.Branch{
					{ID: "b1", Steps: []model.Step{{ID: "s1", Type: "wait", Seconds: 1}}},
					{ID: "b2", Steps: []model.Step{{ID: "s2", Type: "wait", Seconds: 1}}},
				},
			},
			{ID: "after", Type: "wait", Seconds: 1},
		},
	}
	normPar, err := Normalize(par)
	require.NoError(t, err)
	hints, err := VariableHints(normPar, "after")
	require.NoError(t, err)
	byPath := map[string]VariableHint{}
	for _, h := range hints {
		byPath[h.Path] = h
	}
	require.True(t, byPath["steps.s1.output"].Optional)
	require.True(t, byPath["steps.s2.output"].Optional)
	require.Equal(t, "string", byPath["steps.fan.output.b1.status"].Type)
	require.Equal(t, "string", byPath["steps.fan.output.b2.status"].Type)
	require.Equal(t, "string", byPath["steps.fan.output.b1.error.type"].Type)
	require.NotContains(t, byPath, "steps.fan.output.b1.error.message")

	bad := model.Definition{
		SchemaVersion: "1.0", ID: "bad-coe", Name: "Bad",
		Steps: []model.Step{{ID: "w", Type: "wait", Seconds: 1, ContinueOnError: true}},
	}
	_, err = Normalize(bad)
	require.ErrorContains(t, err, "continue_on_error")
}

package definition

import (
	"testing"

	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
)

func TestNestedConfigurationReferences(t *testing.T) {
	leaf := model.Step{
		Integration: &model.Integration{Secret: "billing-key"},
		If:          &model.ConditionExpression{Operator: "exists", Left: "${env.SETTINGS.enabled}"},
	}
	then := model.Step{Then: []model.Step{leaf}}
	parallel := model.Step{Branches: []model.Branch{{Steps: []model.Step{then}}}}
	handler := model.SignalHandler{Steps: []model.Step{{Else: []model.Step{parallel}}}}
	d := model.Definition{Description: "${env.UNUSED}", SignalHandlers: []model.SignalHandler{handler}}
	require.True(t, UsesSecret(d, "billing-key"))
	require.False(t, UsesSecret(d, "billing"))
	require.True(t, UsesEnvironmentVariable(d, "SETTINGS"))
	require.False(t, UsesEnvironmentVariable(d, "SET"))
	require.False(t, UsesEnvironmentVariable(d, "UNUSED"))
	d.Output = map[string]any{"all": "${env}"}
	require.True(t, UsesEnvironmentVariable(d, "UNUSED"))

	dynamic := model.Definition{
		Steps: []model.Step{{
			ID: "call", Type: "http",
			HTTP: &model.HTTPRequest{
				URL: "https://api.example.com/jobs", Method: "POST",
				SecretHeaders: map[string]model.SecretHeader{
					"Authorization": {Secret: "${input.secret_name}", Prefix: "Bearer ", AllowedSecrets: []string{"billing-key", "orders-key"}},
				},
			},
		}},
	}
	require.Equal(t, []string{"billing-key", "orders-key"}, SecretNames(dynamic))
	require.True(t, UsesSecret(dynamic, "billing-key"))
	require.True(t, UsesSecret(dynamic, "orders-key"))
	require.False(t, UsesSecret(dynamic, "${input.secret_name}"))

	both := model.Definition{
		Steps: []model.Step{{
			ID: "call", Type: "http",
			HTTP: &model.HTTPRequest{
				URL: "https://api.example.com", Method: "GET",
				SecretHeaders: map[string]model.SecretHeader{
					"Authorization": {Secret: "static-key", AllowedSecrets: []string{"other-key"}},
				},
			},
		}},
	}
	require.Equal(t, []string{"other-key", "static-key"}, SecretNames(both))
}

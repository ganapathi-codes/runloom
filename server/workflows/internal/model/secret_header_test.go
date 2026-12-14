package model

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSecretHeaderUnmarshalJSON(t *testing.T) {
	t.Run("omitted_allowed_secrets_decodes_nil_slice", func(t *testing.T) {
		var h SecretHeader
		require.NoError(t, json.Unmarshal([]byte(`{"secret":"billing-api-key","prefix":"Bearer "}`), &h))
		require.Equal(t, SecretHeader{Secret: "billing-api-key", Prefix: "Bearer "}, h)
		require.Nil(t, h.AllowedSecrets)

		raw, err := json.Marshal(h)
		require.NoError(t, err)
		require.Equal(t, `{"secret":"billing-api-key","prefix":"Bearer "}`, string(raw))
	})

	t.Run("empty_allowed_secrets_decodes_non_nil_slice", func(t *testing.T) {
		var h SecretHeader
		require.NoError(t, json.Unmarshal([]byte(`{"secret":"billing-api-key","allowed_secrets":[]}`), &h))
		require.NotNil(t, h.AllowedSecrets)
		require.Empty(t, h.AllowedSecrets)
	})

	t.Run("dynamic_allowed_secrets_round_trips", func(t *testing.T) {
		var h SecretHeader
		require.NoError(t, json.Unmarshal([]byte(`{"secret":"${input.api_secret}","prefix":"Bearer ","allowed_secrets":["billing-api-key","orders-api-key"]}`), &h))
		require.Equal(t, SecretHeader{
			Secret:         "${input.api_secret}",
			Prefix:         "Bearer ",
			AllowedSecrets: []string{"billing-api-key", "orders-api-key"},
		}, h)
	})

	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "null_header", raw: `null`},
		{name: "null_secret", raw: `{"secret":null}`},
		{name: "null_prefix", raw: `{"secret":"billing-api-key","prefix":null}`},
		{name: "null_allowed_secrets", raw: `{"secret":"billing-api-key","allowed_secrets":null}`},
		{name: "null_allowed_secrets_entry", raw: `{"secret":"${input.api_secret}","allowed_secrets":["billing-api-key",null]}`},
		{name: "unknown_field", raw: `{"secret":"billing-api-key","extra":true}`},
		// Property names match exactly and only once, as in the workflow schema.
		{name: "uppercase_allowed_secrets", raw: `{"secret":"${input.choice}","ALLOWED_SECRETS":["beta"]}`},
		{name: "conflicting_allowed_secrets", raw: `{"secret":"${input.choice}","allowed_secrets":["alpha"],"ALLOWED_SECRETS":["beta"]}`},
		{name: "uppercase_secret", raw: `{"SECRET":"alpha"}`},
		{name: "mixed_case_prefix", raw: `{"secret":"alpha","Prefix":"Bearer "}`},
		{name: "repeated_secret", raw: `{"secret":"alpha","secret":"beta"}`},
		{name: "repeated_allowed_secrets", raw: `{"secret":"${input.choice}","allowed_secrets":["alpha"],"allowed_secrets":["beta"]}`},
		{name: "repeated_escaped_secret", raw: `{"secret":"alpha","secr\u0065t":"beta"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h SecretHeader
			require.Error(t, json.Unmarshal([]byte(tc.raw), &h))
		})
	}
}

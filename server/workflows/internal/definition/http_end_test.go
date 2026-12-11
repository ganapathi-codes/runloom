package definition

import (
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestHTTPAndEndValidation(t *testing.T) {
	d := model.Definition{SchemaVersion: "1.0", ID: "api-test", Name: "API test", Steps: []model.Step{{ID: "call", Type: "http", HTTP: &model.HTTPRequest{URL: "https://api.example.com/items/${input.id}", Method: "POST", SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "api-key", Prefix: "Bearer "}}}}, {ID: "end", Type: "end", With: map[string]any{}}}}
	n, err := Normalize(d)
	require.NoError(t, err)
	require.Equal(t, 1, n.Steps[0].Retry.MaximumAttempts)
	for _, raw := range []string{"http://example.com", "https://user:pass@example.com", "https://example.com:8443", "https://${input.host}/", "https://example.com/#fragment"} {
		_, err := HTTPOrigin(raw)
		require.Error(t, err, raw)
	}
	d.Steps = append(d.Steps, model.Step{ID: "after", Type: "wait", Seconds: 1})
	_, err = Normalize(d)
	require.ErrorContains(t, err, "unreachable")
	d.Steps = []model.Step{{ID: "parallel", Type: "parallel", Branches: []model.Branch{{ID: "a", Steps: []model.Step{{ID: "end", Type: "end"}}}, {ID: "b", Steps: []model.Step{{ID: "wait", Type: "wait", Seconds: 1}}}}}}
	_, err = Normalize(d)
	require.ErrorContains(t, err, "parallel join")
	h := model.HTTPRequest{URL: "https://api.example.com", Method: "GET"}
	for _, headers := range []map[string]string{{"Authorization": "literal"}, {"X-Api-Key": "literal"}, {"Host": "evil.com"}, {"X-Test": "bad\r\nInjected: yes"}, {"accept": "one", "Accept": "two"}} {
		h.Headers = headers
		require.Error(t, ValidateHTTP(&h))
	}
	h.Headers = nil
	h.SecretHeaders = map[string]model.SecretHeader{"Authorization": {Secret: "../other-team"}}
	require.Error(t, ValidateHTTP(&h))
}

func TestHTTPResponseHeadersAndUnredactedKeysValidation(t *testing.T) {
	base := func() model.HTTPRequest {
		return model.HTTPRequest{URL: "https://api.example.com/send", Method: "POST"}
	}
	ok := base()
	ok.ResponseHeaders = []string{"X-Message-Id", "Retry-After"}
	ok.UnredactedKeys = []string{"page_tokens", "token_usage", "claim_token"}
	require.NoError(t, ValidateHTTP(&ok))

	hints, err := VariableHints(model.Definition{
		SchemaVersion: "1.0", ID: "send", Name: "Send",
		Steps: []model.Step{
			{ID: "call", Type: "http", HTTP: &ok},
			{ID: "after", Type: "wait", Seconds: 1},
		},
	}, "after")
	require.NoError(t, err)
	paths := map[string]VariableHint{}
	for _, h := range hints {
		paths[h.Path] = h
	}
	require.Equal(t, "string", paths["steps.call.output.headers.x-message-id"].Type)
	require.True(t, paths["steps.call.output.headers.x-message-id"].Optional)

	for _, badResp := range [][]string{
		{"Set-Cookie"}, {"Authorization"}, {"WWW-Authenticate"}, {"Proxy-Authenticate"},
		{"X-Api-Key"}, {"X-Session-Token"}, {"X-Secret-Id"},
		{"X-Message-Id", "x-message-id"}, {"Bad.Header"},
	} {
		h := base()
		h.ResponseHeaders = badResp
		require.Error(t, ValidateHTTP(&h), badResp)
	}

	for _, badKeys := range [][]string{
		{"normal_field"}, {"token"}, {"access_token"}, {"refresh_token"}, {"id_token"},
		{"secret"}, {"client_secret"}, {"password"}, {"api_key"}, {"authorization"}, {"cookie"}, {"private_key"},
		{"page_tokens", "PAGE_TOKENS"}, {""}, {" page_tokens "},
	} {
		h := base()
		h.UnredactedKeys = badKeys
		require.Error(t, ValidateHTTP(&h), badKeys)
	}
}

func TestDynamicSecretHeaderAllowlistValidation(t *testing.T) {
	req := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{
			"Authorization": {Secret: "${input.agent_secret}", Prefix: "Bearer ", AllowedSecrets: []string{"ai-service-key", "agent-rex-key"}},
		},
	}
	require.NoError(t, ValidateHTTPTemplate(req))

	// Environment variable selector is discovered for snapshotting.
	envReq := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{
			"Authorization": {Secret: "${env.AGENT_SECRET}", Prefix: "Bearer ", AllowedSecrets: []string{"ai-service-key"}},
		},
	}
	envSnapshot := EnvironmentRequest(model.Definition{Steps: []model.Step{{ID: "call", Type: "http", HTTP: envReq}}}, nil)
	require.NotNil(t, envSnapshot)
	require.Contains(t, envSnapshot.Paths, "env.AGENT_SECRET")

	// Reject dynamic secret without allowed_secrets.
	noAllow := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "${input.agent_secret}", Prefix: "Bearer "}},
	}
	require.ErrorContains(t, ValidateHTTPTemplate(noAllow), "allowed_secrets")

	// Reject duplicate or invalid allowed_secrets and non-allowlisted literal.
	dupAllow := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "${input.s}", AllowedSecrets: []string{"a", "a"}}},
	}
	require.Error(t, ValidateHTTPTemplate(dupAllow))

	outside := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "other-key", AllowedSecrets: []string{"ai-service-key"}}},
	}
	require.ErrorContains(t, ValidateHTTP(outside), "allowed_secrets")
}

func TestExpandedCredentialHeaderAndUnredactedKeyBlocklists(t *testing.T) {
	for _, blockedHeader := range []string{"X-Session-Id", "X-Amz-Signature", "X-Password", "X-Credential", "X-Jwt-Assertion", "Location"} {
		h := model.HTTPRequest{URL: "https://api.example.com", Method: "GET", ResponseHeaders: []string{blockedHeader}}
		require.Error(t, ValidateHTTP(&h), blockedHeader)
	}
	for _, blockedKey := range []string{
		"auth_token", "session_token", "api_token", "bearer_token", "secret_key", "signing_secret",
		"user_password", "x_api_key", "set_cookie", "client_secret_value", "access.token",
		"token_value", "tokens", "oauth2_token", "xsrf_token", "security_token", "private_token",
		"token_auth", "access:token", "auth/token", "idToken",
	} {
		h := model.HTTPRequest{URL: "https://api.example.com", Method: "GET", UnredactedKeys: []string{blockedKey}}
		require.Error(t, ValidateHTTP(&h), blockedKey)
	}
	allowed := model.HTTPRequest{
		URL: "https://api.example.com", Method: "GET",
		ResponseHeaders: []string{"X-Message-Id", "Content-Type", "X-Request-Id", "ETag"},
		UnredactedKeys:  []string{"page_tokens", "claim_token", "token_usage", "next_page_token", "input_tokens", "valid_token", "uuid_token", "paid_token"},
	}
	require.NoError(t, ValidateHTTP(&allowed))
}

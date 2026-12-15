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

func TestDynamicSecretHeaderAllowlistValidation(t *testing.T) {
	req := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{
			"Authorization": {Secret: "${input.api_secret}", Prefix: "Bearer ", AllowedSecrets: []string{"billing-api-key", "orders-api-key"}},
		},
	}
	require.NoError(t, ValidateHTTPTemplate(req))

	// Environment variable selector is discovered for snapshotting.
	envReq := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{
			"Authorization": {Secret: "${env.API_SECRET}", Prefix: "Bearer ", AllowedSecrets: []string{"billing-api-key"}},
		},
	}
	envSnapshot := EnvironmentRequest(model.Definition{Steps: []model.Step{{ID: "call", Type: "http", HTTP: envReq}}}, nil)
	require.NotNil(t, envSnapshot)
	require.Contains(t, envSnapshot.Paths, "env.API_SECRET")

	// Reject dynamic secret without allowed_secrets.
	noAllow := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "${input.api_secret}", Prefix: "Bearer "}},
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
		SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "other-key", AllowedSecrets: []string{"billing-api-key"}}},
	}
	require.ErrorContains(t, ValidateHTTP(outside), "allowed_secrets")

	// Reject allowed_secrets on a fixed (non-expression) secret name in templates.
	staticWithAllow := &model.HTTPRequest{
		URL: "https://api.example.com/jobs", Method: "POST",
		SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "billing-api-key", AllowedSecrets: []string{"billing-api-key"}}},
	}
	require.ErrorContains(t, ValidateHTTPTemplate(staticWithAllow), "dynamic secret_headers")
}

func TestHTTPResponseHeadersValidationAndHints(t *testing.T) {
	base := func() model.HTTPRequest {
		return model.HTTPRequest{URL: "https://api.example.com/send", Method: "POST"}
	}
	ok := base()
	ok.ResponseHeaders = []string{"X-Message-Id", "Retry-After", "Link", "ETag"}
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
	require.Equal(t, "string", paths["steps.call.output.headers.retry-after"].Type)
	require.Equal(t, "string", paths["steps.call.output.headers.link"].Type)

	// Reject sensitive, redirect, duplicate, and invalid response headers.
	for _, badHeaders := range [][]string{
		{"Set-Cookie"}, {"Authorization"}, {"X-Api-Key"}, {"X-Auth-Token"}, {"X-Secret"},
		{"X-Session-Id"}, {"X-Amz-Signature"}, {"X-Password"}, {"X-Credential"},
		{"X-Jwt-Assertion"}, {"Location"}, {"Content-Location"}, {"Refresh"},
		{"X-CSRF-Token"}, {"X-XSRF"}, {"X-Bearer"}, {"X-Passwd"}, {"X-Signing-Key"}, {"X-PHPSESSID"},
		{"X-Message-Id", "x-message-id"}, {"Bad.Header"}, {""},
	} {
		h := base()
		h.ResponseHeaders = badHeaders
		require.Error(t, ValidateHTTP(&h), badHeaders)
	}
	// Preserve backward compatibility for non-secret request headers such as X-Auth-Email.
	cfReq := base()
	cfReq.Headers = map[string]string{"X-Auth-Email": "ops@example.com"}
	require.NoError(t, ValidateHTTP(&cfReq))
}

func TestHTTPUnredactedKeysValidation(t *testing.T) {
	base := func() model.HTTPRequest {
		return model.HTTPRequest{URL: "https://api.example.com/send", Method: "POST"}
	}
	allowed := base()
	allowed.UnredactedKeys = []string{
		"page_tokens", "token_usage", "next_page_token", "nextPageToken",
		"input_tokens", "cursor_token", "promptTokenCount", "totalTokenCount",
		"cached_tokens", "reasoning_tokens", "tokens_used", "deltaToken",
		"skipToken", "change_token", "start_page_token", "page_token_v2",
	}
	require.NoError(t, ValidateHTTP(&allowed))

	allowedWord := base()
	allowedWord.UnredactedKeys = []string{"tokenized", "tokenizer", "prompt_tokens_details", "secretary", "SECRETARIAT", "secretaries_count"}
	require.NoError(t, ValidateHTTP(&allowedWord))

	for _, badKeys := range [][]string{
		{"normal_field"}, {"token"}, {"tokens"}, {"access_token"}, {"refresh_token"}, {"id_token"},
		{"auth_token"}, {"session_token"}, {"api_token"}, {"bearer_token"}, {"secret"}, {"client_secret"},
		{"secret_key"}, {"signing_secret"}, {"password"}, {"user_password"}, {"api_key"}, {"x_api_key"},
		{"authorization"}, {"cookie"}, {"set_cookie"}, {"private_key"}, {"access.token"},
		{"token_value"}, {"oauth2_token"}, {"xsrf_token"}, {"security_token"}, {"private_token"},
		{"token_auth"}, {"access:token"}, {"auth/token"}, {"idToken"},
		{"accesstoken"}, {"refreshtoken"}, {"idtoken"}, {"github_token"}, {"slack_token"}, {"stripe_token"},
		{"user_token"}, {"callback_token"}, {"token_data"},
		{"request_token"}, {"claim_token"}, {"stream_token"}, {"valid_token"}, {"token_v2"}, {"resume_token"},
		{"tokenized_card"}, {"tokenized_pan"}, {"card_tokenized"}, {"item_token"}, {"record_token"},
		{"page_tokens", "PAGE_TOKENS"}, {""}, {" page_tokens "},
		{"secrEtkey"}, {"pass_word_token"}, {"clientSecret"}, {"clientsecret"}, {"cooKie"}, {"authoriZation"},
		// Keys with no word boundaries still hide a credential word.
		{"DATABASEPASSWORD"}, {"databasepassword"}, {"DB_ADMINPASSWD"}, {"MYAPIKEY"}, {"webhooksecret"}, {"SESSIONCOOKIE"},
		// Plurals, trailing digits, compounds split in the middle and words after the
		// credential word count too.
		{"AWSSECRETKEY"}, {"STRIPESECRETKEY"}, {"dbsecrets"}, {"DATABASEPASSWORDS"}, {"SESSIONCOOKIES"},
		{"PASSWORD1"}, {"secret2"}, {"dbpassword2"}, {"stripeapi_key"}, {"MYAPI_KEY"},
		{"PASSWORDHASH"}, {"SECRETVALUE"}, {"secretarypassword"},
	} {
		h := base()
		h.UnredactedKeys = badKeys
		require.Error(t, ValidateHTTP(&h), badKeys)
	}
}

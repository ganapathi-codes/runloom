package activities

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"testing"

	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
)

type httpTransport func(*http.Request) (*http.Response, error)

func (f httpTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type testSecretResolver struct{}

func (testSecretResolver) Resolve(_ context.Context, team, name string) (string, error) {
	if team != "team-a" || name != "api-key" {
		return "", errors.New("denied")
	}
	return "synthetic-test-value", nil
}
func TestHTTPSecretIsolationAndRedaction(t *testing.T) {
	a := &HTTP{Secrets: testSecretResolver{}}
	input := model.HTTPActivityInput{TeamID: "team-a", Request: model.HTTPRequest{URL: "https://api.example.com/test", Method: "POST", Body: map[string]any{"hello": "world"}, SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "api-key", Prefix: "Bearer "}}}}
	calls := 0
	client := &http.Client{Transport: httpTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, "Bearer synthetic-test-value", r.Header.Get("Authorization"))
		require.Equal(t, "POST", r.Method)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true,"echo":"synthetic-test-value","token":"anything","nested":["synthetic-test-value"]}`)), Header: make(http.Header)}, nil
	})}
	out, err := a.call(context.Background(), input, client)
	require.NoError(t, err)
	raw, _ := json.Marshal(out)
	require.NotContains(t, string(raw), "synthetic-test-value")
	require.NotContains(t, string(raw), "anything")
	require.Contains(t, string(raw), `"ok":true`)
	input.TeamID = "team-b"
	_, err = a.call(context.Background(), input, client)
	require.Error(t, err)
	require.Equal(t, 1, calls)
	input.TeamID = "team-a"
	input.Request.URL = "https://another-api.example.com"
	_, err = a.call(context.Background(), input, client)
	require.NoError(t, err)
	require.Equal(t, 2, calls)
}

func TestHTTPNetworkPolicy(t *testing.T) {
	for _, raw := range []string{"127.0.0.1", "10.1.2.3", "172.16.1.1", "192.168.1.1", "169.254.169.254", "100.100.100.200", "::1", "::ffff:127.0.0.1", "fc00::1", "fe80::1", "64:ff9b::a00:1", "192.0.2.1", "0.0.0.0"} {
		require.False(t, publicIP(netip.MustParseAddr(raw)), raw)
	}
	require.True(t, publicIP(netip.MustParseAddr("8.8.8.8")))
	_, err := (&HTTP{}).dial(context.Background(), model.HTTPActivityInput{}, "tcp", "127.0.0.1:443")
	require.ErrorContains(t, err, "not a public")
	_, err = (&HTTP{}).Call(context.Background(), model.HTTPActivityInput{Request: model.HTTPRequest{URL: "https://127.0.0.1/secret", Method: "GET"}})
	require.Error(t, err)
	require.ErrorContains(t, err, "not a public address")
	require.NotContains(t, err.Error(), "/secret")
}

func TestHTTPErrorsNeverIncludeProviderBodyOrURL(t *testing.T) {
	for _, status := range []int{302, 400, 401, 429, 500} {
		client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("sensitive response")), Header: make(http.Header)}, nil
		})}
		_, err := (&HTTP{}).call(context.Background(), model.HTTPActivityInput{Request: model.HTTPRequest{URL: "https://api.example.com/?sensitive=query", Method: "GET"}}, client)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "sensitive")
		var app *temporal.ApplicationError
		if status < 500 && status != 429 {
			require.ErrorAs(t, err, &app)
			require.True(t, app.NonRetryable())
		}
	}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 256*1024+1))), Header: make(http.Header)}, nil
	})}
	_, err := (&HTTP{}).call(context.Background(), model.HTTPActivityInput{Request: model.HTTPRequest{URL: "https://api.example.com/", Method: "GET"}}, client)
	require.ErrorContains(t, err, "256 KiB")
}

func TestHandledHTTPConflictReturnsRedactedJSON(t *testing.T) {
	input := model.HTTPActivityInput{TeamID: "team-a", Request: model.HTTPRequest{
		Method: "POST", URL: "https://api.example.com/orders", HandledStatuses: []int{409},
		SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "api-key"}},
	}}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader(`{"details":{"reason":"already_claimed","token":"private"},"synthetic-test-value":"synthetic-test-value"}`))}, nil
	})}
	output, err := (&HTTP{Secrets: testSecretResolver{}}).call(context.Background(), input, client)
	require.NoError(t, err)
	require.Equal(t, 409, output["status_code"])
	require.Equal(t, map[string]any{"details": map[string]any{"reason": "already_claimed", "token": "[REDACTED]"}, "[REDACTED]": "[REDACTED]"}, output["body"])
	for _, codes := range [][]int{{302}, {409, 409}, {600}} {
		input.Request.HandledStatuses = codes
		_, err = (&HTTP{}).call(context.Background(), input, client)
		require.ErrorContains(t, err, "handled_statuses")
	}
}

func TestSlackConnectionTestAndSendUseFixedEndpoints(t *testing.T) {
	const token = "synthetic-test-value"
	var paths []string
	ok := true
	a := &HTTP{SlackConnections: testSecretResolver{}, client: &http.Client{Transport: httpTransport(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "https", req.URL.Scheme)
		require.Equal(t, "slack.com", req.URL.Host)
		require.Equal(t, "POST", req.Method)
		require.Equal(t, "Bearer "+token, req.Header.Get("Authorization"))
		paths = append(paths, req.URL.Path)
		if req.URL.Path == "/api/chat.postMessage" {
			var body map[string]any
			require.NoError(t, json.NewDecoder(req.Body).Decode(&body))
			require.Equal(t, "C123", body["channel"])
			require.Equal(t, "hello", body["text"])
		}
		body, _ := json.Marshal(map[string]any{"ok": ok, "channel": "C123", "ts": "1.2", "echo": token})
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	})}}
	ctx := context.Background()
	require.NoError(t, a.TestSlack(ctx, "team-a", "api-key"))
	in := model.IntegrationInput{TeamID: "team-a", Integration: model.Integration{Operation: "slack-send", ConnectionID: "api-key", Parameters: map[string]any{"channel": "C123", "text": "hello"}}}
	out, err := a.Integration(ctx, in)
	require.NoError(t, err)
	require.Equal(t, "1.2", out["body"].(map[string]any)["ts"])
	require.Equal(t, "[REDACTED]", out["body"].(map[string]any)["echo"])
	ok = false
	require.ErrorContains(t, a.TestSlack(ctx, "team-a", "api-key"), "Slack rejected")
	_, err = a.Integration(ctx, in)
	require.ErrorContains(t, err, "Slack rejected")
	in.TeamID = "another-team"
	_, err = a.Integration(ctx, in)
	require.Error(t, err)
	in.TeamID = "team-a"
	in.Integration.Operation = "teams-send"
	_, err = a.Integration(ctx, in)
	require.Error(t, err)
	in.Integration.Operation = "slack-send"
	in.Integration.Secret = "also-a-secret"
	_, err = a.Integration(ctx, in)
	require.Error(t, err)
	require.Equal(t, []string{"/api/auth.test", "/api/chat.postMessage", "/api/auth.test", "/api/chat.postMessage"}, paths)
}

func TestPrivateHTTPRequiresTeamVariableAndExactHostname(t *testing.T) {
	a := HTTP{PrivateVariableHost: func(_ context.Context, team, name string) (string, error) {
		if team == "team" && name == "ORDERS" {
			return "orders.example.test", nil
		}
		return "", nil
	}}
	check := func(team, variable, host string, ips ...string) error {
		input := model.HTTPActivityInput{TeamID: team, BaseVariable: variable, Request: model.HTTPRequest{URL: "https://" + host + "/orders"}}
		var addresses []netip.Addr
		for _, raw := range ips {
			addresses = append(addresses, netip.MustParseAddr(raw))
		}
		return a.checkDestination(t.Context(), input, host, addresses)
	}
	require.NoError(t, check("team", "ORDERS", "orders.example.test", "10.20.0.8", "10.20.0.7"))
	require.NoError(t, check("team", "", "public.example.test", "8.8.8.8"))
	require.ErrorIs(t, check("team", "", "orders.example.test", "10.20.0.8"), errPrivateDestination)
	require.ErrorIs(t, check("other", "ORDERS", "orders.example.test", "10.20.0.8"), errPrivateDestination)
	require.ErrorIs(t, check("team", "UNMARKED", "orders.example.test", "10.20.0.8"), errPrivateDestination)
	require.ErrorIs(t, check("team", "ORDERS", "other.example.test", "10.20.0.8"), errPrivateDestination)
	require.NoError(t, check("team", "ORDERS", "orders.example.test", "10.20.0.8", "10.20.1.1"))
	require.ErrorIs(t, check("team", "ORDERS", "orders.example.test", "10.20.0.8", "169.254.169.254"), errPrivateDestination)
}

func TestHTTPResponseHeadersAllowlistAndEncodedSecretScrubbing(t *testing.T) {
	a := &HTTP{Secrets: testSecretResolver{}}
	input := model.HTTPActivityInput{
		TeamID: "team-a",
		Request: model.HTTPRequest{
			URL:             "https://api.example.com/send",
			Method:          "POST",
			SecretHeaders:   map[string]model.SecretHeader{"Authorization": {Secret: "api-key", Prefix: "Bearer "}},
			ResponseHeaders: []string{"X-Message-Id", "X-Missing", "X-Multi", "X-Echo", "Link"},
		},
	}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Add("X-Message-Id", "msg-123")
		headers.Add("X-Multi", "one")
		headers.Add("X-Multi", "two")
		headers.Add("X-Echo", "leak-synthetic-test-value-here")
		headers.Add("Link", `<https://user:pass@api.example.com/items?page=2&access_token=upstream-secret&access_key=sk_live_secret&X-Amz-Signature=deadbeef&page_token=next2>; rel="next"`)
		headers.Add("Set-Cookie", "session=secret")
		return &http.Response{
			StatusCode: 202,
			Header:     headers,
			Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
		}, nil
	})}
	out, err := a.call(context.Background(), input, client)
	require.NoError(t, err)
	require.Equal(t, 202, out["status_code"])
	headers := out["headers"].(map[string]any)
	require.Equal(t, map[string]any{
		"x-message-id": "msg-123",
		"x-multi":      "one, two",
		"x-echo":       "leak-[REDACTED]-here",
		"link":         `<https://api.example.com/items?page=2&access_token=[REDACTED]&access_key=[REDACTED]&X-Amz-Signature=[REDACTED]&page_token=next2>; rel="next"`,
	}, headers)
	require.Equal(t, "<[REDACTED]>", sanitizeLinkHeader(`<https://user:pass@api.example.com/items?access_token=secret`))
	require.Equal(t, "[REDACTED]", sanitizeLinkHeader(`rel="unterminated, <https://user:pass@api.example.com/items?access_token=secret>`))
	_, hasMissing := headers["x-missing"]
	require.False(t, hasMissing)
	_, hasCookie := headers["set-cookie"]
	require.False(t, hasCookie)

	oversized := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Add("X-Message-Id", strings.Repeat("a", 8193))
		return &http.Response{StatusCode: 200, Header: headers, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})}
	_, err = a.call(context.Background(), input, oversized)
	require.ErrorContains(t, err, "8 KiB")

	// Encoded secret scrubbing across base64/hex/URL/RFC 3986 and single-pass replacer safety.
	const rawSecret = "my sec+ret/val=1?"
	a2 := &HTTP{Secrets: funcSecretResolver(func(_, _ string) (string, error) { return rawSecret, nil })}
	rfc3986 := strings.ReplaceAll(url.QueryEscape(rawSecret), "+", "%20")
	payload, _ := json.Marshal(map[string]string{
		"raw":           rawSecret,
		"b64_std":       base64.StdEncoding.EncodeToString([]byte(rawSecret)),
		"b64_raw":       base64.RawStdEncoding.EncodeToString([]byte(rawSecret)),
		"b64_url":       base64.URLEncoding.EncodeToString([]byte(rawSecret)),
		"b64_raw_url":   base64.RawURLEncoding.EncodeToString([]byte(rawSecret)),
		"hex_lower":     hex.EncodeToString([]byte(rawSecret)),
		"hex_upper":     strings.ToUpper(hex.EncodeToString([]byte(rawSecret))),
		"url_upper":     url.QueryEscape(rawSecret),
		"url_lower_pct": lowerPercentHex(url.QueryEscape(rawSecret)),
		"rfc3986_upper": rfc3986,
		"rfc3986_lower": lowerPercentHex(rfc3986),
		"path_lower":    lowerPercentHex(url.PathEscape(rawSecret)),
	})
	encClient := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(payload)))}, nil
	})}
	out2, err := a2.call(context.Background(), model.HTTPActivityInput{
		TeamID: "team-a",
		Request: model.HTTPRequest{
			URL:           "https://api.example.com/echo",
			Method:        "GET",
			SecretHeaders: map[string]model.SecretHeader{"Authorization": {Secret: "api-key", Prefix: "Bearer "}},
		},
	}, encClient)
	require.NoError(t, err)
	body2 := out2["body"].(map[string]any)
	for k, v := range body2 {
		require.Equal(t, "[REDACTED]", v, "variant %s leaked: %v", k, v)
	}
	require.Equal(t, "[REDACTED]", redactHTTP("REDACT", []string{"REDACT", "ACT"}, nil))
	shortVars := secretRedactionVariants("ab")
	require.Contains(t, shortVars, "ab")
	require.Contains(t, shortVars, base64.StdEncoding.EncodeToString([]byte("ab")))
	require.NotContains(t, shortVars, hex.EncodeToString([]byte("ab")))
	shortPctVars := secretRedactionVariants("a/b")
	require.Contains(t, shortPctVars, "a%2Fb")
	require.Contains(t, shortPctVars, "a%2fb")
}

type funcSecretResolver func(string, string) (string, error)

func (f funcSecretResolver) Resolve(_ context.Context, team, name string) (string, error) {
	return f(team, name)
}

func TestHTTPUnredactedKeysStillScrubsSecretValues(t *testing.T) {
	a := &HTTP{Secrets: testSecretResolver{}}
	input := model.HTTPActivityInput{
		TeamID: "team-a",
		Request: model.HTTPRequest{
			URL:            "https://api.example.com/list",
			Method:         "GET",
			SecretHeaders:  map[string]model.SecretHeader{"Authorization": {Secret: "api-key", Prefix: "Bearer "}},
			UnredactedKeys: []string{"page_tokens", "cursor_token"},
		},
	}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"page_tokens":["p1","synthetic-test-value"],"cursor_token":"cur-42","access_token":"must-redact","token":"must-redact-2"}`)),
		}, nil
	})}
	out, err := a.call(context.Background(), input, client)
	require.NoError(t, err)
	body := out["body"].(map[string]any)
	require.Equal(t, []any{"p1", "[REDACTED]"}, body["page_tokens"])
	require.Equal(t, "cur-42", body["cursor_token"])
	require.Equal(t, "[REDACTED]", body["access_token"])
	require.Equal(t, "[REDACTED]", body["token"])
}

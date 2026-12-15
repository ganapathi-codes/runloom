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
			ResponseHeaders: []string{"X-Message-Id", "X-Missing", "X-Multi", "X-Echo", "Link", "Operation-Location"},
		},
	}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Add("X-Message-Id", "msg-123")
		headers.Add("X-Multi", "one")
		headers.Add("X-Multi", "two")
		headers.Add("X-Echo", "leak-synthetic-test-value-here")
		headers.Add("Link", `<https://user:pass@api.example.com/items?page=2&keyword=golang&pageToken=pt1&nextPageToken=pt2&$skiptoken=st1&page_token=next2&sort_key=created&access_token=upstream-secret&access_key=sk_live_secret&session_id=sess1&PHPSESSID=php1&X-Amz-Signature=deadbeef>; rel="next"`)
		headers.Add("Operation-Location", `https://user:pass@api.example.com/ops/42?api-key=secret-key&session_id=s1&pageToken=pt1`)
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
		"x-message-id":       "msg-123",
		"x-multi":            "one, two",
		"x-echo":             "leak-[REDACTED]-here",
		"link":               `<https://api.example.com/items?page=2&keyword=golang&pageToken=pt1&nextPageToken=pt2&$skiptoken=st1&page_token=next2&sort_key=created&access_token=[REDACTED]&access_key=[REDACTED]&session_id=[REDACTED]&PHPSESSID=[REDACTED]&X-Amz-Signature=[REDACTED]>; rel="next"`,
		"operation-location": `https://api.example.com/ops/42?api-key=[REDACTED]&session_id=[REDACTED]&pageToken=pt1`,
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

func TestHTTPResponseHeadersEmbeddedURLsFragmentsAndFinalSize(t *testing.T) {
	// URLs inside a header value are cleaned, not only values that are a URL by themselves.
	raw := "next=https://example.test/?pageToken=p1&session_id=fixture"
	require.Equal(t, "next=https://example.test/?pageToken=p1&session_id=[REDACTED]", sanitizeResponseHeaderValues("x-next-page", []string{raw}, raw))
	two := `first="https://a.example.test/?access_token=t1"; second=<HTTPS://b.example.test/p?sort_key=k&api_key=k2>`
	require.Equal(t, `first="https://a.example.test/?access_token=[REDACTED]"; second=<https://b.example.test/p?sort_key=k&api_key=[REDACTED]>`, sanitizeResponseHeaderValues("x-links", []string{two}, two))
	plain := "no url here, retry=5"
	require.Equal(t, plain, sanitizeResponseHeaderValues("x-plain", []string{plain}, plain))

	// Encoded delimiters in a fragment stay encoded when another fragment parameter is masked.
	require.Equal(t, "https://example.test/p#pageToken=a%26b&session_id=[REDACTED]", sanitizeLinkTarget("https://example.test/p#pageToken=a%26b&session_id=fixture"))
	require.Equal(t, "https://example.test/p#pageToken=a%26b", sanitizeLinkTarget("https://example.test/p#pageToken=a%26b"))

	// The 8 KiB cap applies to the value after resolved secrets are masked.
	a := &HTTP{Secrets: funcSecretResolver(func(_, _ string) (string, error) { return "abcd", nil })}
	input := model.HTTPActivityInput{TeamID: "team-a", Request: model.HTTPRequest{
		URL: "https://api.example.com/send", Method: "POST",
		SecretHeaders:   map[string]model.SecretHeader{"Authorization": {Secret: "api-key"}},
		ResponseHeaders: []string{"X-Echo"},
	}}
	grows := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Add("X-Echo", strings.Repeat("abcd", 2000))
		return &http.Response{StatusCode: 200, Header: headers, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})}
	_, err := a.call(context.Background(), input, grows)
	require.ErrorContains(t, err, "8 KiB")

	// URL cleaning must not re-encode part of a secret before it is scrubbed.
	odd := &HTTP{Secrets: funcSecretResolver(func(_, _ string) (string, error) { return "p{q r", nil })}
	echo := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Add("X-Echo", "see https://h.test/x/p{q r end")
		return &http.Response{StatusCode: 200, Header: headers, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})}
	out, err := odd.call(context.Background(), input, echo)
	require.NoError(t, err)
	got := out["headers"].(map[string]any)["x-echo"].(string)
	require.NotContains(t, got, "p{q")
	require.NotContains(t, got, "p%7Bq")
	require.Contains(t, got, "[REDACTED]")
}

type funcSecretResolver func(string, string) (string, error)

func (f funcSecretResolver) Resolve(_ context.Context, team, name string) (string, error) {
	return f(team, name)
}

func TestHTTPResponseHeaderURLKeepsApostropheInsideURL(t *testing.T) {
	cases := map[string]string{
		// An unquoted apostrophe is part of the URL, so the whole credential is masked.
		"https://user:pa'ss@h.test/x":              "https://h.test/x",
		"https://h.test/cb?access_token=ab'cd&x=1": "https://h.test/cb?access_token=[REDACTED]&x=1",
		"see https://h.test/a?pageToken=p'q next":  "see https://h.test/a?pageToken=p'q next",
		// A quote that opens the URL still closes it.
		"next='https://h.test/a?session_id=s1', other": "next='https://h.test/a?session_id=[REDACTED]', other",
		"next='https://h.test/a?session_id=s1'":        "next='https://h.test/a?session_id=[REDACTED]'",
		// Inside a quoted URL, only an apostrophe before a separator closes it.
		"next='https://h.test/o'brien?access_token=SECRET1'": "next='https://h.test/o'brien?access_token=[REDACTED]'",
		"next='https://h.test/a?access_token=ab'cd'":         "next='https://h.test/a?access_token=[REDACTED]'",
		"next='https://user:pa'ss@h.test/x'; rel=next":       "next='https://h.test/x'; rel=next",
	}
	for raw, want := range cases {
		got := sanitizeResponseHeaderValues("x-next", []string{raw}, raw)
		require.Equal(t, want, got, raw)
		require.NotContains(t, got, "ss@", raw)
		require.NotContains(t, got, "'cd", raw)
		require.NotContains(t, got, "SECRET1", raw)
	}
}

func TestHTTPResponseHeaderCleansQuotedLinkParamsAndRelativeURLs(t *testing.T) {
	cases := []struct{ name, raw, want string }{
		{"link", `<https://h.test/a?page=2>; rel="next"; anchor="https://h.test/b?session_id=s1&page=3"`, `<https://h.test/a?page=2>; rel="next"; anchor="https://h.test/b?session_id=[REDACTED]&page=3"`},
		{"link", `<https://h.test/a>; title="say \"hi\""`, `<https://h.test/a>; title="say \"hi\""`},
		{"operation-location", "/jobs/1?access_token=abc&page=2", "/jobs/1?access_token=[REDACTED]&page=2"},
		{"operation-location", "//user:pw@h.test/x", "//h.test/x"},
		{"operation-location", "?sig=abc", "?sig=[REDACTED]"},
		// Ordinary relative paths keep their exact spelling.
		{"operation-location", "/jobs/a|b?page=2", "/jobs/a|b?page=2"},
		{"x-note", "/not a url?token=x", "/not a url?token=x"},
		// Link parameters outside double quotes, relative anchors, credential names and
		// escaped quotes are cleaned too.
		{"link", `<https://h.test/a>; anchor='https://h.test/b?session_id=s1'`, `<https://h.test/a>; anchor='https://h.test/b?session_id=[REDACTED]'`},
		{"link", `<https://h.test/a>; anchor=https://h.test/b?session_id=s1, <https://h.test/c>; rel="next"`, `<https://h.test/a>; anchor=https://h.test/b?session_id=[REDACTED], <https://h.test/c>; rel="next"`},
		{"link", `<https://h.test/a>; anchor="//h.test/b?session_id=s1"`, `<https://h.test/a>; anchor="//h.test/b?session_id=[REDACTED]"`},
		{"link", `<https://h.test/a>; anchor="/b?session_id=s1"`, `<https://h.test/a>; anchor="/b?session_id=[REDACTED]"`},
		{"link", `<https://h.test/a>; anchor='/b?page=2;session_id=s1'`, `<https://h.test/a>; anchor='/b?page=2;session_id=[REDACTED]'`},
		{"link", `<https://h.test/a>; anchor=/b?page=2;session_id=s1`, `<https://h.test/a>; anchor=/b?page=2;session_id=[REDACTED]`},
		{"link", `<https://h.test/a>; sig="abc"; rel="next"`, `<https://h.test/a>; sig="[REDACTED]"; rel="next"`},
		{"link", `<https://h.test/a>; anchor="https://h.test/b?p=\"&session_id=s1"`, `<https://h.test/a>; anchor="https://h.test/b?p=%22&session_id=[REDACTED]"`},
		{"link", `<https://h.test/a>; rel=next; title=o'brien, <https://h.test/c>; anchor="/c?page=2"`, `<https://h.test/a>; rel=next; title=o'brien, <https://h.test/c>; anchor="/c?page=2"`},
		// A URL without a leading slash or scheme is cleaned too.
		{"operation-location", "jobs/1?sig=abc", "jobs/1?sig=[REDACTED]"},
		{"operation-location", "./jobs/1?sig=abc", "./jobs/1?sig=[REDACTED]"},
		{"x-refresh", "0;url=/login?session_id=s1", "0;url=/login?session_id=[REDACTED]"},
		{"x-owner", "user@example.com", "user@example.com"},
		{"x-next", "next=https://h.test/x?page=2", "next=https://h.test/x?page=2"},
		// Path parameters and ; separators hold session ids too.
		{"operation-location", "https://h.test/app;jsessionid=ABC/x?page=2", "https://h.test/app;jsessionid=[REDACTED]/x?page=2"},
		{"operation-location", "/app;jsessionid=ABC?page=2;sid=s2", "/app;jsessionid=[REDACTED]?page=2;sid=[REDACTED]"},
		{"x-cache", "max-age=0;must-revalidate", "max-age=0;must-revalidate"},
	}
	for _, c := range cases {
		require.Equal(t, c.want, sanitizeResponseHeaderValues(c.name, []string{c.raw}, c.raw), c.raw)
	}
	require.Equal(t, "[REDACTED]", sanitizeResponseHeaderValues("link", []string{`<https://h.test/a>; anchor="https://h.test/b?session_id=s1`}, `<https://h.test/a>; anchor="https://h.test/b?session_id=s1`))
}

func TestHTTPResponseHeaderScrubsMixedCaseSecretBeforeURLCleaning(t *testing.T) {
	// URL cleaning re-escapes a path with | in it and turns %2f into /, so a mixed-case
	// encoded secret must be masked before cleaning, not only after it.
	a := &HTTP{Secrets: funcSecretResolver(func(_, _ string) (string, error) { return "ab/cd?ef", nil })}
	input := model.HTTPActivityInput{TeamID: "team-a", Request: model.HTTPRequest{
		URL: "https://api.example.com/send", Method: "POST",
		SecretHeaders:   map[string]model.SecretHeader{"Authorization": {Secret: "api-key"}},
		ResponseHeaders: []string{"X-Next", "Operation-Location"},
	}}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		headers := make(http.Header)
		headers.Add("X-Next", "https://h.test/x/ab%2fcd%3Fef|z")
		headers.Add("Operation-Location", "/x/ab%2fcd%3Fef|z?sig=1")
		return &http.Response{StatusCode: 200, Header: headers, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})}
	out, err := a.call(context.Background(), input, client)
	require.NoError(t, err)
	for name, value := range out["headers"].(map[string]any) {
		got := value.(string)
		require.Contains(t, got, "REDACTED", name)
		for _, leak := range []string{"ab/cd", "cd%3F", "cd?ef", "ab%2f", "ab%2F", "sig=1"} {
			require.NotContains(t, got, leak, name)
		}
	}
}

func TestHTTPSecretScrubMatchesMixedCasePercentEscapes(t *testing.T) {
	replacer := newSecretReplacer(secretRedactionVariants("a/b?c"))
	for _, raw := range []string{"x=a%2fb%3Fc", "x=a%2Fb%3fc", "x=a%2Fb%3Fc", "x=a%2fb%3fc"} {
		require.Equal(t, "x=[REDACTED]", redactWithReplacer(raw, replacer, nil), raw)
	}
	// Values without the secret keep their escapes as they are.
	require.Equal(t, "x=a%2fz", redactWithReplacer("x=a%2fz", replacer, nil))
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

func TestHTTPUnredactedKeysMatchAnyLetterCase(t *testing.T) {
	a := &HTTP{Secrets: testSecretResolver{}}
	input := model.HTTPActivityInput{
		TeamID: "team-a",
		Request: model.HTTPRequest{
			URL:            "https://api.example.com/list",
			Method:         "GET",
			UnredactedKeys: []string{"pageToken", "secreTary"},
		},
	}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     make(http.Header),
			Body: io.NopCloser(strings.NewReader(`{
				"pageToken": "p1", "pagetoken": "p2", "PAGETOKEN": "p3", "PageToken": "p4",
				"items": [{"pagetoken": "p5"}, {"PAGETOKEN": "p6", "access_token": "must-redact"}],
				"secretary": "s1", "SECRETARY": "s2", "secretkey": "must-redact-2",
				"clientsecret": "must-redact-3", "session_token": "must-redact-4", "token": "must-redact-5"
			}`)),
		}, nil
	})}
	out, err := a.call(context.Background(), input, client)
	require.NoError(t, err)
	body := out["body"].(map[string]any)
	for key, want := range map[string]string{"pageToken": "p1", "pagetoken": "p2", "PAGETOKEN": "p3", "PageToken": "p4", "secretary": "s1", "SECRETARY": "s2"} {
		require.Equal(t, want, body[key], key)
	}
	items := body["items"].([]any)
	require.Equal(t, "p5", items[0].(map[string]any)["pagetoken"])
	require.Equal(t, "p6", items[1].(map[string]any)["PAGETOKEN"])
	require.Equal(t, "[REDACTED]", items[1].(map[string]any)["access_token"])
	for _, key := range []string{"secretkey", "clientsecret", "session_token", "token"} {
		require.Equal(t, "[REDACTED]", body[key], key)
	}
}

func TestHTTPUnredactedKeysMasksNestedCredentialsAtEveryDepth(t *testing.T) {
	a := &HTTP{Secrets: testSecretResolver{}}
	input := model.HTTPActivityInput{
		TeamID: "team-a",
		Request: model.HTTPRequest{
			URL:            "https://api.example.com/usage",
			Method:         "GET",
			SecretHeaders:  map[string]model.SecretHeader{"Authorization": {Secret: "api-key", Prefix: "Bearer "}},
			UnredactedKeys: []string{"prompt_tokens_details", "usage_tokens_details"},
		},
	}
	client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     make(http.Header),
			Body: io.NopCloser(strings.NewReader(`{
				"prompt_tokens_details": {
					"cached_count": 12,
					"author": "alice",
					"possession_date": "2026-12-01",
					"repossession": false,
					"credentialing_status": "verified",
					"jwt": "eyJ-nested-jwt",
					"session_id": "sess-nested",
					"apiKey": "sk-nested-key",
					"access_key": "ak-nested-key",
					"accessKey": "ak-camel-key",
					"private_key": "pk-nested",
					"bearer": "bearer-nested",
					"signature": "sig-nested",
					"passwd": "pw-nested",
					"pwd": "pwd-nested",
					"passphrase": "pp-nested",
					"otp": "123456",
					"hmac": "hmac-nested",
					"authcode": "ac-nested",
					"authkey": "ak2-nested",
					"client_auth": "auth-nested",
					"credential": "cred-nested",
					"access_token": "tok-nested",
					"breakdown": [
						{"count": 4, "possession_date": "2026-12-02", "jwt": "eyJ-arr-jwt", "session_id": "sess-arr", "apiKey": "sk-arr", "access_key": "ak-arr", "signature": "sig-arr", "access_token": "tok-arr"}
					]
				},
				"usage_tokens_details": [
					{"count": 9, "bearer": "bearer-top-arr", "private_key": "pk-top-arr", "client_auth": "auth-top-arr"}
				]
			}`)),
		}, nil
	})}
	out, err := a.call(context.Background(), input, client)
	require.NoError(t, err)
	body := out["body"].(map[string]any)

	details := body["prompt_tokens_details"].(map[string]any)
	require.Equal(t, float64(12), details["cached_count"])
	require.Equal(t, "alice", details["author"])
	require.Equal(t, "2026-12-01", details["possession_date"])
	require.Equal(t, false, details["repossession"])
	require.Equal(t, "verified", details["credentialing_status"])
	for _, credKey := range []string{
		"jwt", "session_id", "apiKey", "access_key", "accessKey", "private_key",
		"bearer", "signature", "passwd", "pwd", "passphrase", "otp", "hmac",
		"authcode", "authkey", "client_auth", "credential", "access_token",
	} {
		require.Equal(t, "[REDACTED]", details[credKey], "nested key %s must be redacted", credKey)
	}

	breakdown := details["breakdown"].([]any)
	require.Len(t, breakdown, 1)
	entry := breakdown[0].(map[string]any)
	require.Equal(t, float64(4), entry["count"])
	require.Equal(t, "2026-12-02", entry["possession_date"])
	for _, credKey := range []string{"jwt", "session_id", "apiKey", "access_key", "signature", "access_token"} {
		require.Equal(t, "[REDACTED]", entry[credKey], "array-nested key %s must be redacted", credKey)
	}

	topArr := body["usage_tokens_details"].([]any)
	require.Len(t, topArr, 1)
	topEntry := topArr[0].(map[string]any)
	require.Equal(t, float64(9), topEntry["count"])
	for _, credKey := range []string{"bearer", "private_key", "client_auth"} {
		require.Equal(t, "[REDACTED]", topEntry[credKey], "top array key %s must be redacted", credKey)
	}

	// Default redaction without unredacted_keys (shared with database steps) preserves non-heuristic fields.
	defaultOut := redactHTTP(map[string]any{"possession_date": "2026-12-01", "signature_date": "2026-12-02", "access_token": "tok"}, nil, nil).(map[string]any)
	require.Equal(t, "2026-12-01", defaultOut["possession_date"])
	require.Equal(t, "2026-12-02", defaultOut["signature_date"])
	require.Equal(t, "[REDACTED]", defaultOut["access_token"])
}

func TestHTTPUnredactedKeysLeaveUnrelatedFieldsUnchanged(t *testing.T) {
	body := `{"tokens_used":5,"sessions":12,"signature_date":"2026-01-01","auth_method":"sso","photo_kenya":"x","access_token":"tok","details":{"tokens_used":1,"sessions":2}}`
	call := func(keep []string) map[string]any {
		client := &http.Client{Transport: httpTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		out, err := (&HTTP{}).call(context.Background(), model.HTTPActivityInput{TeamID: "t", Request: model.HTTPRequest{URL: "https://api.example.com/usage", Method: "GET", UnredactedKeys: keep}}, client)
		require.NoError(t, err)
		return out["body"].(map[string]any)
	}
	before, after := call(nil), call([]string{"tokens_used"})
	require.Equal(t, "[REDACTED]", before["tokens_used"])
	require.Equal(t, float64(5), after["tokens_used"])
	for _, key := range []string{"sessions", "signature_date", "auth_method", "photo_kenya", "access_token"} {
		require.Equal(t, before[key], after[key], key)
	}
	// The listed key is kept at any depth; its unlisted siblings stay as before.
	require.Equal(t, map[string]any{"tokens_used": float64(1), "sessions": float64(2)}, after["details"])
}

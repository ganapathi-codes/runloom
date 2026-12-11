package activities

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/privatehttp"
	"go.temporal.io/sdk/temporal"
)

type SecretResolver interface {
	Resolve(context.Context, string, string) (string, error)
}
type HTTP struct {
	PrivateVariableHost func(context.Context, string, string) (string, error)

	Secrets          SecretResolver
	SlackConnections SecretResolver
	client           *http.Client
}

// Explicitly reject special-use networks as well as RFC1918 and loopback.
func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip) {
		return false
	}
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	for _, block := range []string{"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "2001::/23", "2001:db8::/32", "2002::/16", "64:ff9b::/96", "64:ff9b:1::/48"} {
		if netip.MustParsePrefix(block).Contains(ip) {
			return false
		}
	}
	return true
}

var errPrivateDestination = errors.New("API destination is not a public address")

func (a *HTTP) dial(ctx context.Context, input model.HTTPActivityInput, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("invalid API address")
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(ips) == 0 {
		return nil, fmt.Errorf("API DNS lookup failed")
	}
	if err := a.checkDestination(ctx, input, host, ips); err != nil {
		return nil, err
	}
	// Dial the validated address directly: no second DNS lookup / rebinding window.
	return (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, net.JoinHostPort(ips[0].String(), port))
}

// Authorize the resolved addresses before dialing any of them. A URL-variable
// grant is checked at use time so revoking it also affects waiting runs.
func (a *HTTP) checkDestination(ctx context.Context, input model.HTTPActivityInput, host string, ips []netip.Addr) error {
	private := false
	for _, ip := range ips {
		if !publicIP(ip) {
			private = true
			break
		}
	}
	if !private {
		return nil
	}
	origin := privatehttp.Host(input.Request.URL)
	if input.BaseVariable == "" || origin == "" || !strings.EqualFold(origin, host) || a.PrivateVariableHost == nil {
		return errPrivateDestination
	}
	for _, ip := range ips {
		if !publicIP(ip) && !privatehttp.PermittedIP(ip) {
			return errPrivateDestination
		}
	}
	approved, err := a.PrivateVariableHost(ctx, input.TeamID, input.BaseVariable)
	if err != nil {
		return err
	}
	if approved != origin {
		return errPrivateDestination
	}
	return nil
}

func (a *HTTP) Call(ctx context.Context, input model.HTTPActivityInput) (map[string]any, error) {
	if a.client != nil {
		return a.call(ctx, input, a.client)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		return a.dial(ctx, input, network, address)
	}, TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: 30 * time.Second, DisableCompression: true}
	defer transport.CloseIdleConnections()
	return a.call(ctx, input, &http.Client{Transport: transport, Timeout: 300 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }})
}

func (a *HTTP) call(ctx context.Context, input model.HTTPActivityInput, client *http.Client) (map[string]any, error) {
	h := input.Request
	fail := func(message string) (map[string]any, error) {
		return nil, temporal.NewNonRetryableApplicationError(message, "HTTPRequestError", nil)
	}
	if err := definition.ValidateHTTP(&h); err != nil {
		return fail(err.Error())
	}
	var body []byte
	if h.Body != nil {
		var err error
		body, err = json.Marshal(h.Body)
		if err != nil || len(body) > 256*1024 {
			return fail("API JSON body exceeds 256 KiB or is invalid")
		}
	}
	request, err := http.NewRequestWithContext(ctx, h.Method, h.URL, bytes.NewReader(body))
	if err != nil {
		return fail("invalid API request")
	}
	request.Header.Set("Accept", "application/json")
	if h.Body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for name, value := range h.Headers {
		request.Header.Set(name, value)
	}
	redactions := []string{}
	for name, reference := range h.SecretHeaders {
		if a.Secrets == nil {
			return fail("workflow secrets are not configured")
		}
		value, err := a.Secrets.Resolve(ctx, input.TeamID, reference.Secret)
		if err != nil {
			return fail("secret unavailable for this team")
		}
		request.Header.Set(name, reference.Prefix+value)
		redactions = append(redactions, secretRedactionVariants(value)...)
	}
	replacer := newSecretReplacer(redactions)
	response, err := client.Do(request)
	if errors.Is(err, errPrivateDestination) {
		return fail(errPrivateDestination.Error())
	}
	if err != nil {
		return nil, fmt.Errorf("external API connection failed")
	}
	defer response.Body.Close()
	if (response.StatusCode < 200 || response.StatusCode >= 300) && !slices.Contains(h.HandledStatuses, response.StatusCode) {
		message := fmt.Sprintf("external API returned HTTP %d", response.StatusCode)
		if response.StatusCode == 429 || response.StatusCode >= 500 {
			return nil, fmt.Errorf("%s", message)
		}
		return fail(message)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 256*1024+1))
	if err != nil || len(raw) > 256*1024 {
		return fail("API response unreadable or exceeds 256 KiB")
	}
	var data any
	if len(raw) > 0 && h.Method != "HEAD" {
		if json.Unmarshal(raw, &data) != nil {
			return fail("API response must be JSON")
		}
	}
	var keep map[string]bool
	if len(h.UnredactedKeys) > 0 {
		keep = make(map[string]bool, len(h.UnredactedKeys))
		for _, key := range h.UnredactedKeys {
			keep[strings.ToLower(key)] = true
		}
	}
	out := map[string]any{"status_code": response.StatusCode, "body": redactWithReplacer(data, replacer, keep)}
	if len(h.ResponseHeaders) > 0 {
		headers := map[string]any{}
		for _, name := range h.ResponseHeaders {
			values := response.Header.Values(name)
			if len(values) == 0 {
				continue
			}
			joined := strings.Join(values, ", ")
			if len(joined) > 8192 {
				return fail("API response header exceeds 8 KiB")
			}
			lowerName := strings.ToLower(name)
			if lowerName == "link" {
				joined = sanitizeLinkHeader(joined)
			}
			headers[lowerName] = redactWithReplacer(joined, replacer, nil)
		}
		out["headers"] = headers
	}
	return out, nil
}

func sanitizeLinkHeader(raw string) string {
	var out strings.Builder
	out.Grow(len(raw))
	inQuotes := false
	escaped := false
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if inQuotes {
			out.WriteByte(ch)
			if escaped {
				escaped = false
			} else if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inQuotes = false
			}
			continue
		}
		if ch == '"' {
			inQuotes = true
			out.WriteByte(ch)
			continue
		}
		if ch == '<' {
			end := strings.IndexByte(raw[i+1:], '>')
			if end < 0 {
				out.WriteString("<[REDACTED]>")
				break
			}
			target := raw[i+1 : i+1+end]
			out.WriteByte('<')
			out.WriteString(sanitizeLinkTarget(target))
			out.WriteByte('>')
			i += end + 1
			continue
		}
		out.WriteByte(ch)
	}
	if inQuotes {
		return "[REDACTED]"
	}
	return out.String()
}

func sanitizeLinkTarget(target string) string {
	u, err := url.Parse(strings.TrimSpace(target))
	if err != nil {
		return "[REDACTED]"
	}
	u.User = nil
	if u.RawQuery != "" {
		u.RawQuery = sanitizeQueryString(u.RawQuery)
	}
	if strings.Contains(u.Fragment, "=") {
		u.Fragment = sanitizeQueryString(u.Fragment)
	}
	return u.String()
}

func sanitizeQueryString(rawQuery string) string {
	parts := strings.Split(rawQuery, "&")
	changed := false
	for i, part := range parts {
		key, _, hasVal := strings.Cut(part, "=")
		if !hasVal {
			continue
		}
		decoded, err := url.QueryUnescape(key)
		if err != nil {
			decoded = key
		}
		if isCredentialQueryParam(strings.ToLower(strings.TrimSpace(decoded))) {
			parts[i] = key + "=[REDACTED]"
			changed = true
		}
	}
	if !changed {
		return rawQuery
	}
	return strings.Join(parts, "&")
}

func isCredentialQueryParam(lower string) bool {
	switch lower {
	case "page_token", "next_page_token", "prev_page_token", "page-token", "next-page-token", "prev-page-token", "continuation_token", "continuation-token", "cursor_token",
		"idempotency_key", "idempotency-key", "sort_key", "sort-key", "page_key", "page-key", "cursor_key", "cursor-key", "next_key", "next-key", "start_key", "start-key", "last_evaluated_key", "last-evaluated-key":
		return false
	case "auth", "sig", "jwt", "pwd", "pass", "session":
		return true
	}
	for _, needle := range []string{"key", "token", "secret", "password", "passwd", "signature", "credential", "authorization", "cookie", "bearer"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func newSecretReplacer(secrets []string) *strings.Replacer {
	ordered := uniqueLongestFirst(secrets)
	if len(ordered) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(ordered)*2)
	for _, secret := range ordered {
		pairs = append(pairs, secret, "[REDACTED]")
	}
	return strings.NewReplacer(pairs...)
}

func redactHTTP(value any, secrets []string, keep map[string]bool) any {
	return redactWithReplacer(value, newSecretReplacer(secrets), keep)
}

func redactWithReplacer(value any, replacer *strings.Replacer, keep map[string]bool) any {
	switch v := value.(type) {
	case string:
		if replacer != nil {
			return replacer.Replace(v)
		}
		return v
	case []any:
		for i := range v {
			v[i] = redactWithReplacer(v[i], replacer, keep)
		}
		return v
	case map[string]any:
		clean := map[string]any{}
		for key, item := range v {
			name := redactWithReplacer(key, replacer, nil).(string)
			if definition.IsHeuristicRedactedKey(key) && !keep[strings.ToLower(key)] {
				clean[name] = "[REDACTED]"
			} else {
				clean[name] = redactWithReplacer(item, replacer, keep)
			}
		}
		return clean
	default:
		return value
	}
}

func lowerPercentHex(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			b.WriteByte('%')
			b.WriteString(strings.ToLower(s[i+1 : i+3]))
			i += 2
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func secretRedactionVariants(value string) []string {
	if value == "" {
		return nil
	}
	raw := []byte(value)
	qe := url.QueryEscape(value)
	qe20 := strings.ReplaceAll(qe, "+", "%20")
	pe := url.PathEscape(value)
	stdB64 := base64.StdEncoding.EncodeToString(raw)
	if len(value) < 4 {
		// Retain baseline and percent-escaped redaction forms for short values while avoiding short hex/unpadded substrings.
		return []string{value, stdB64, qe, lowerPercentHex(qe), qe20, lowerPercentHex(qe20), pe, lowerPercentHex(pe)}
	}
	hexLower := hex.EncodeToString(raw)
	return []string{
		value,
		stdB64,
		base64.RawStdEncoding.EncodeToString(raw),
		base64.URLEncoding.EncodeToString(raw),
		base64.RawURLEncoding.EncodeToString(raw),
		hexLower,
		strings.ToUpper(hexLower),
		qe,
		lowerPercentHex(qe),
		qe20,
		lowerPercentHex(qe20),
		pe,
		lowerPercentHex(pe),
	}
}

func uniqueLongestFirst(items []string) []string {
	seen := make(map[string]bool, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if len(out[i]) != len(out[j]) {
			return len(out[i]) > len(out[j])
		}
		return out[i] < out[j]
	})
	return out
}

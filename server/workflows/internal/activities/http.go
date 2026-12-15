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
			if replacer != nil {
				// Scrub secrets before URL cleaning re-encodes part of a value, then again after it.
				scrubbed := make([]string, len(values))
				for i, v := range values {
					scrubbed[i] = replaceSecrets(replacer, v)
				}
				values, joined = scrubbed, strings.Join(scrubbed, ", ")
			}
			sanitized, _ := redactWithReplacer(sanitizeResponseHeaderValues(lowerName, values, joined), replacer, nil).(string)
			if len(sanitized) > 8192 {
				return fail("API response header exceeds 8 KiB")
			}
			headers[lowerName] = sanitized
		}
		out["headers"] = headers
	}
	return out, nil
}

func sanitizeResponseHeaderValues(lowerName string, values []string, joined string) string {
	if lowerName == "link" {
		return sanitizeLinkHeader(joined)
	}
	changed := false
	clean := make([]string, len(values))
	for i, v := range values {
		clean[i] = sanitizeHeaderURLs(v)
		changed = changed || clean[i] != v
	}
	if !changed {
		return joined
	}
	return strings.Join(clean, ", ")
}

// sanitizeEmbeddedURLs cleans every http(s) URL inside a header value, not only
// a value that is a URL by itself (for example "next=https://host/?session_id=x").
func sanitizeEmbeddedURLs(value string) string {
	var out strings.Builder
	last := 0
	for i := 0; i < len(value); i++ {
		n := urlSchemePrefixLen(value[i:])
		if n == 0 {
			continue
		}
		end := i + n
		// A quote is legal inside a URL, so it ends the URL only when one opened it.
		quoted := i > 0 && value[i-1] == '\''
		for end < len(value) && !embeddedURLEnds(value, end, quoted) {
			end++
		}
		out.WriteString(value[last:i])
		out.WriteString(sanitizeLinkTarget(value[i:end]))
		last = end
		i = end - 1
	}
	if last == 0 {
		return value
	}
	out.WriteString(value[last:])
	return out.String()
}

// sanitizeHeaderURLs cleans the absolute URLs inside a header value, then the value
// itself when it is a URL without an http(s) scheme.
func sanitizeHeaderURLs(value string) string {
	return sanitizeRelativeURL(sanitizeEmbeddedURLs(value))
}

// sanitizeRelativeURL cleans a header value that is a URL without an http(s) scheme
// (for example an Operation-Location of "/jobs/1?access_token=…" or "jobs/1?sig=…").
// A value without user info or a credential parameter keeps its exact spelling.
func sanitizeRelativeURL(value string) string {
	trimmed := strings.TrimSpace(value)
	if !strings.ContainsAny(trimmed, "?#@;") || strings.ContainsAny(trimmed, " \t\r\n") {
		return value
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		// Only a value that starts like a URL path is masked when it does not parse,
		// so text such as "next=https://…" keeps its cleaned URL.
		if strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, "?") {
			return "[REDACTED]"
		}
		return value
	}
	if clean := sanitizeLinkTarget(trimmed); clean != u.String() {
		return clean
	}
	return value
}

func urlSchemePrefixLen(s string) int {
	for _, prefix := range []string{"https://", "http://"} {
		if len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix) {
			return len(prefix)
		}
	}
	return 0
}

func embeddedURLEnds(value string, at int, quoted bool) bool {
	switch value[at] {
	case ' ', '\t', '\r', '\n', '"', '<', '>', '`':
		return true
	case '\'':
		// In a quoted URL an apostrophe can still be part of the URL (o'brien, a token
		// or password byte). Only the closing quote ends it: one at the end of the value
		// or before a separator.
		if !quoted {
			return false
		}
		if at+1 == len(value) {
			return true
		}
		switch value[at+1] {
		case ' ', '\t', '\r', '\n', ',', ';', '>', '"', ')':
			return true
		}
	}
	return false
}

// sanitizeLinkHeader cleans each <target> and each parameter of a Link header. A
// parameter is cleaned like a query parameter: a credential name masks its value, and
// a value that holds an absolute or a relative URL is cleaned, quoted or not.
func sanitizeLinkHeader(raw string) string {
	var out strings.Builder
	out.Grow(len(raw))
	plain := 0 // start of the parameter text after the last target or quoted string
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if ch != '"' && ch != '<' {
			continue
		}
		params := raw[plain:i]
		out.WriteString(sanitizeLinkParams(params))
		if ch == '"' {
			end := closingQuote(raw, i+1)
			if end < 0 {
				return "[REDACTED]"
			}
			content := sanitizeQuotedLinkParam(raw[i+1 : end])
			if isCredentialQueryParam(linkParamName(params)) {
				content = "[REDACTED]"
			}
			out.WriteByte('"')
			out.WriteString(content)
			out.WriteByte('"')
			i = end
		} else {
			end := strings.IndexByte(raw[i+1:], '>')
			if end < 0 {
				out.WriteString("<[REDACTED]>")
				return out.String()
			}
			out.WriteByte('<')
			out.WriteString(sanitizeLinkTarget(raw[i+1 : i+1+end]))
			out.WriteByte('>')
			i += end + 1
		}
		plain = i + 1
	}
	out.WriteString(sanitizeLinkParams(raw[plain:]))
	return out.String()
}

// sanitizeLinkParams cleans Link parameters that are not in double quotes. RFC 8288
// allows only tokens there, but some servers send anchor=https://… or anchor='/b?…'.
// The text is split at ; and , outside single quotes.
func sanitizeLinkParams(text string) string {
	if strings.IndexByte(text, '=') < 0 {
		return text
	}
	var out strings.Builder
	start, quoted := 0, false
	for i := 0; i <= len(text); i++ {
		if i < len(text) {
			if text[i] == '\'' {
				quoted = !quoted
			}
			if quoted || text[i] != ';' && text[i] != ',' {
				continue
			}
		}
		out.WriteString(sanitizeLinkParam(text[start:i]))
		if i < len(text) {
			out.WriteByte(text[i])
		}
		start = i + 1
	}
	return out.String()
}

func sanitizeLinkParam(param string) string {
	name, value, ok := strings.Cut(param, "=")
	if !ok {
		return param
	}
	v := strings.TrimSpace(value)
	if v == "" {
		return param
	}
	if isCredentialQueryParam(strings.TrimSpace(name)) {
		return name + "=[REDACTED]"
	}
	if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
		v = v[1 : len(v)-1]
	}
	clean := sanitizeHeaderURLs(v)
	if clean == v {
		return param
	}
	at := len(name) + 1 + strings.Index(value, v)
	return param[:at] + clean + param[at+len(v):]
}

// linkParamName returns the name of the parameter whose value starts right after text
// ("…; anchor="), or "" when text does not end with "=".
func linkParamName(text string) string {
	text = strings.TrimRight(text, " \t")
	if !strings.HasSuffix(text, "=") {
		return ""
	}
	text = text[:len(text)-1]
	if i := strings.LastIndexAny(text, ";,"); i >= 0 {
		text = text[i+1:]
	}
	return strings.TrimSpace(text)
}

// sanitizeQuotedLinkParam cleans the content of a quoted Link parameter, which can hold
// an absolute or a relative URL. An escaped quote is read as %22, so a URL does not end
// there. Content with nothing to clean keeps its exact spelling.
func sanitizeQuotedLinkParam(content string) string {
	value := content
	if strings.IndexByte(content, '\\') >= 0 {
		var b strings.Builder
		b.Grow(len(content))
		for i := 0; i < len(content); i++ {
			c := content[i]
			if c == '\\' && i+1 < len(content) {
				i++
				c = content[i]
			}
			if c == '"' {
				b.WriteString("%22")
			} else {
				b.WriteByte(c)
			}
		}
		value = b.String()
	}
	clean := sanitizeHeaderURLs(value)
	if clean == value {
		return content
	}
	return strings.ReplaceAll(clean, `\`, `\\`)
}

// closingQuote returns the index of the quote that ends a quoted string starting at
// from, skipping backslash escapes, or -1 when the string is not closed.
func closingQuote(raw string, from int) int {
	for i := from; i < len(raw); i++ {
		switch raw[i] {
		case '\\':
			i++
		case '"':
			return i
		}
	}
	return -1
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
	// Path parameters such as /app;jsessionid=… are cleaned like query parameters.
	if raw := u.EscapedPath(); strings.Contains(raw, ";") {
		if clean := sanitizePathParams(raw); clean != raw {
			path, err := url.PathUnescape(clean)
			if err != nil {
				return "[REDACTED]"
			}
			u.Path, u.RawPath = path, clean
		}
	}
	// Clean the escaped fragment so encoded delimiters such as %26 stay encoded.
	if raw := u.EscapedFragment(); strings.Contains(raw, "=") {
		if clean := sanitizeQueryString(raw); clean != raw {
			fragment, err := url.PathUnescape(clean)
			if err != nil {
				return "[REDACTED]"
			}
			u.Fragment, u.RawFragment = fragment, clean
		}
	}
	return u.String()
}

func sanitizePathParams(escapedPath string) string {
	segs := strings.Split(escapedPath, "/")
	for i, seg := range segs {
		if name, params, ok := strings.Cut(seg, ";"); ok {
			segs[i] = name + ";" + sanitizeQueryString(params)
		}
	}
	return strings.Join(segs, "/")
}

// sanitizeQueryString masks credential parameters. Both & and the older ; separate
// parameters, and each separator is kept as it was.
func sanitizeQueryString(rawQuery string) string {
	var out strings.Builder
	changed := false
	start := 0
	for i := 0; i <= len(rawQuery); i++ {
		if i < len(rawQuery) && rawQuery[i] != '&' && rawQuery[i] != ';' {
			continue
		}
		part := rawQuery[start:i]
		if key, _, hasVal := strings.Cut(part, "="); hasVal {
			decoded, err := url.QueryUnescape(key)
			if err != nil {
				decoded = key
			}
			if isCredentialQueryParam(strings.TrimSpace(decoded)) {
				if !changed {
					out.Grow(len(rawQuery))
					out.WriteString(rawQuery[:start])
					changed = true
				}
				part = key + "=[REDACTED]"
			}
		}
		if changed {
			out.WriteString(part)
			if i < len(rawQuery) {
				out.WriteByte(rawQuery[i])
			}
		}
		start = i + 1
	}
	if !changed {
		return rawQuery
	}
	return out.String()
}

var blockedQueryParamSegments = map[string]bool{
	"secret": true, "secrets": true,
	"password": true, "passwords": true, "passwd": true, "pwd": true, "pass": true,
	"passphrase": true, "passphrases": true, "passcode": true, "passcodes": true,
	"auth": true, "authn": true, "authz": true, "authorization": true, "authcode": true, "authkey": true,
	"sig": true, "signature": true, "signatures": true, "signing": true,
	"jwt": true, "jwts": true,
	"session": true, "sessions": true, "sessionid": true,
	"phpsessid": true, "jsessionid": true, "aspsessionid": true, "sessid": true, "sid": true,
	"credential": true, "credentials": true,
	"cookie": true, "cookies": true, "bearer": true,
	"csrf": true, "xsrf": true, "oauth": true, "oauth2": true, "otp": true, "hmac": true,
	"apikey": true, "apikeys": true, "privatekey": true, "privatekeys": true,
	"accesskey": true, "accesskeys": true, "secretkey": true, "signingkey": true, "clientsecret": true,
}

var blockedQueryParamPairs = map[string]bool{
	"api_key": true, "access_key": true, "private_key": true, "secret_key": true,
	"signing_key": true, "auth_key": true, "auth_code": true, "session_key": true,
	"session_id": true, "client_secret": true, "encryption_key": true, "master_key": true,
	"subscription_key": true, "app_key": true, "license_key": true,
}

var safeQueryKeySegments = map[string]bool{
	"idempotency": true, "sort": true, "order": true, "page": true, "cursor": true,
	"next": true, "prev": true, "previous": true, "start": true, "last": true,
	"evaluated": true, "exclusive": true, "partition": true, "group": true,
	"search": true, "filter": true, "field": true, "column": true,
}

var safePaginationTokenCompound = map[string]bool{
	"pagetoken": true, "nextpagetoken": true, "prevpagetoken": true,
	"skiptoken": true, "deltatoken": true, "continuationtoken": true,
	"cursortoken": true, "changetoken": true, "synctoken": true, "scrolltoken": true,
}

var safePaginationTokenPrefixes = map[string]bool{
	"page": true, "pagination": true, "next": true, "prev": true, "previous": true,
	"skip": true, "delta": true, "continuation": true, "cursor": true, "change": true,
	"sync": true, "scroll": true, "bookmark": true, "start": true, "batch": true, "chunk": true,
}

func isCredentialQueryParam(rawKey string) bool {
	segs := definition.SplitKeySegments(rawKey)
	if len(segs) == 0 {
		return false
	}
	hasKeySeg := false
	for i, seg := range segs {
		if blockedQueryParamSegments[seg] {
			return true
		}
		if i+1 < len(segs) && blockedQueryParamPairs[seg+"_"+segs[i+1]] {
			return true
		}
		if seg == "key" || seg == "keys" {
			hasKeySeg = true
		}
	}
	if hasKeySeg {
		if len(segs) < 2 {
			return true
		}
		for _, seg := range segs {
			if seg == "key" || seg == "keys" {
				continue
			}
			if !safeQueryKeySegments[seg] {
				return true
			}
		}
	}
	joined := strings.Join(segs, "")
	if strings.Contains(joined, "token") {
		if len(segs) == 1 && safePaginationTokenCompound[segs[0]] {
			return false
		}
		tokenIdx := -1
		for i, seg := range segs {
			if !strings.Contains(seg, "token") {
				continue
			}
			if seg == "token" || seg == "tokens" {
				if tokenIdx >= 0 {
					return true
				}
				tokenIdx = i
			} else {
				return true
			}
		}
		if tokenIdx < 1 || tokenIdx != len(segs)-1 {
			return true
		}
		for _, prefix := range segs[:tokenIdx] {
			if !safePaginationTokenPrefixes[prefix] {
				return true
			}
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
	return redactValue(value, replacer, keep, false)
}

// strict is true below a key that unredacted_keys kept. Fields outside such a key
// are masked exactly as without unredacted_keys.
func redactValue(value any, replacer *strings.Replacer, keep map[string]bool, strict bool) any {
	switch v := value.(type) {
	case string:
		if replacer != nil {
			return replaceSecrets(replacer, v)
		}
		return v
	case []any:
		for i := range v {
			v[i] = redactValue(v[i], replacer, keep, strict)
		}
		return v
	case map[string]any:
		clean := map[string]any{}
		for key, item := range v {
			name := redactWithReplacer(key, replacer, nil).(string)
			kept := keep[strings.ToLower(key)]
			mask := definition.IsHeuristicRedactedKey(key) && !kept
			if !mask && (kept || strict) {
				// A listed key matches in any letter case: its validated spelling stands
				// in for token names that lose word boundaries (pageToken vs PAGETOKEN).
				// Credential words, pairs and compounds stay masked in every case, and
				// inside a kept value every unlisted ambiguous token name stays masked.
				credential, blocked := definition.UnredactedKeyRisk(key)
				mask = credential || (blocked && !kept)
			}
			if mask {
				clean[name] = "[REDACTED]"
			} else {
				clean[name] = redactValue(item, replacer, keep, strict || kept)
			}
		}
		return clean
	default:
		return value
	}
}

// replaceSecrets also catches a percent-encoded secret whose escapes mix upper and lower
// case hex: a value with escapes is matched again with every escape in upper case.
func replaceSecrets(replacer *strings.Replacer, value string) string {
	out := replacer.Replace(value)
	if !hasLowerPercentHex(out) {
		return out
	}
	upper := upperPercentHex(out)
	if replaced := replacer.Replace(upper); replaced != upper {
		return replaced
	}
	return out
}

// hasLowerPercentHex reports whether s has an escape such as %2f, without allocating.
func hasLowerPercentHex(s string) bool {
	for i := strings.IndexByte(s, '%'); i >= 0 && i+2 < len(s); {
		a, b := s[i+1], s[i+2]
		if isHexDigit(a) && isHexDigit(b) && ('a' <= a && a <= 'f' || 'a' <= b && b <= 'f') {
			return true
		}
		next := strings.IndexByte(s[i+1:], '%')
		if next < 0 {
			return false
		}
		i += next + 1
	}
	return false
}

func upperPercentHex(s string) string {
	b := []byte(s)
	for i := 0; i+2 < len(b); i++ {
		if b[i] == '%' && isHexDigit(b[i+1]) && isHexDigit(b[i+2]) {
			b[i+1], b[i+2] = upperHexDigit(b[i+1]), upperHexDigit(b[i+2])
			i += 2
		}
	}
	return string(b)
}

func upperHexDigit(c byte) byte {
	if 'a' <= c && c <= 'f' {
		return c - 'a' + 'A'
	}
	return c
}

func isHexDigit(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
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

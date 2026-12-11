package definition

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/itsneel/runloom/workflows/internal/model"
)

var (
	ErrSecretNotAllowed = errors.New("resolved secret is not in allowed_secrets")
	headerName          = regexp.MustCompile(`^[!#$%&'*+.^_` + "`" + `|~0-9A-Za-z-]+$`)
	responseHeaderName  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,99}$`)
)

func isCredentialHeaderName(name string, responseHeader bool) bool {
	lower := strings.ToLower(name)
	if lower == "authorization" || lower == "cookie" {
		return true
	}
	if responseHeader {
		if lower == "location" || lower == "content-location" || lower == "refresh" {
			return true
		}
		for _, blocked := range []string{
			"cookie", "auth", "session", "password", "passwd", "credential",
			"signature", "signing", "jwt", "csrf", "xsrf", "bearer", "phpsessid",
		} {
			if strings.Contains(lower, blocked) {
				return true
			}
		}
	}
	return (lower != "idempotency-key" && strings.Contains(lower, "key")) || strings.Contains(lower, "token") || strings.Contains(lower, "secret")
}

func IsHeuristicRedactedKey(key string) bool {
	lower := strings.ToLower(key)
	return strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "password") || strings.Contains(lower, "authorization") || strings.Contains(lower, "cookie") || strings.Contains(lower, "api_key")
}

// SplitKeySegments splits an identifier or query parameter name into lowercase
// alphanumeric word segments on punctuation and camelCase boundaries.
func SplitKeySegments(key string) []string {
	var segs []string
	var cur []rune
	flush := func() {
		if len(cur) > 0 {
			segs = append(segs, strings.ToLower(string(cur)))
			cur = cur[:0]
		}
	}
	runes := []rune(key)
	for i, r := range runes {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			flush()
			continue
		}
		if len(cur) > 0 && unicode.IsUpper(r) {
			prev := runes[i-1]
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				flush()
			}
		}
		cur = append(cur, r)
	}
	flush()
	return segs
}

var allowedTokenPrefixes = map[string]bool{
	"page": true, "pagination": true, "next": true, "prev": true, "previous": true,
	"continuation": true, "cursor": true, "sync": true,
	"delta": true, "skip": true, "change": true, "start": true,
	"sort": true, "bookmark": true, "offset": true, "batch": true, "chunk": true, "scroll": true,
	"idempotency": true, "correlation": true, "count": true, "total": true,
	"prompt": true, "input": true, "output": true, "completion": true,
	"cached": true, "reasoning": true, "usage": true,
	"max": true, "min": true, "limit": true,
}

var allowedTokenSuffixes = map[string]bool{
	"count": true, "usage": true, "used": true, "limit": true,
	"total": true, "budget": true, "remaining": true, "details": true,
}

func isVersionSegment(seg string) bool {
	if len(seg) < 2 || seg[0] != 'v' {
		return false
	}
	for i := 1; i < len(seg); i++ {
		if seg[i] < '0' || seg[i] > '9' {
			return false
		}
	}
	return true
}

var blockedCredentialSegments = map[string]bool{
	"password": true, "passwords": true, "passwd": true, "pwd": true,
	"passphrase": true, "passphrases": true, "passcode": true, "passcodes": true,
	"cookie": true, "cookies": true, "authorization": true,
	"secret": true, "secrets": true, "credential": true, "credentials": true,
	"session": true, "sessions": true, "sessionid": true,
	"bearer": true, "jwt": true, "jwts": true, "csrf": true, "xsrf": true,
	"oauth": true, "oauth2": true, "signature": true, "signatures": true, "signing": true,
	"auth": true, "authn": true, "authz": true, "authcode": true, "authkey": true,
	"otp": true, "hmac": true,
	"apikey": true, "apikeys": true, "privatekey": true, "privatekeys": true,
	"accesskey": true, "accesskeys": true, "secretkey": true, "signingkey": true,
}

var blockedCredentialPairs = map[string]bool{
	"api_key": true, "api_keys": true,
	"private_key": true, "private_keys": true,
	"access_key": true, "access_keys": true,
	"secret_key": true, "signing_key": true, "session_key": true,
	"auth_key": true, "auth_code": true,
	"client_secret": true, "signing_secret": true, "webhook_secret": true,
	"encryption_key": true, "master_key": true,
}

var blockedCredentialCompounds = func() map[string]bool {
	out := make(map[string]bool, len(blockedCredentialSegments)+len(blockedCredentialPairs))
	for word := range blockedCredentialSegments {
		out[word] = true
	}
	for pair := range blockedCredentialPairs {
		out[strings.ReplaceAll(pair, "_", "")] = true
	}
	return out
}()

// IsBlockedUnredactedKey reports whether a response object key name matches a
// mandatory credential pattern that must always be redacted and cannot be exempted
// through unredacted_keys.
func IsBlockedUnredactedKey(key string) bool {
	_, blocked := UnredactedKeyRisk(key)
	return blocked
}

// UnredactedKeyRisk splits key once. credential reports a credential word, pair or
// compound (such as "clientsecret") that no unredacted_keys entry can exempt in
// any letter case. blocked also covers token names that are ambiguous on their
// own segmentation, such as "pagetoken", and is the rule for unredacted_keys entries.
func UnredactedKeyRisk(key string) (credential, blocked bool) {
	segs := SplitKeySegments(key)
	for i, seg := range segs {
		if blockedCredentialSegments[seg] {
			return true, true
		}
		if i+1 < len(segs) && blockedCredentialPairs[seg+"_"+segs[i+1]] {
			return true, true
		}
	}
	joined := strings.Join(segs, "")
	if blockedCredentialCompounds[joined] {
		return true, true
	}
	// A key without word breaks (DATABASEPASSWORD, AWSSECRETKEY, MYAPI_KEY, PASSWORD1)
	// still holds a credential word, so the joined key is checked for one anywhere, the
	// same as its spelling with word breaks. Ordinary words that contain one (secretary,
	// credentialing) are taken out first. Short words such as "session" or "auth" are not
	// checked, so possession and author are not affected.
	if containsCredentialWord(joined) {
		return true, true
	}
	return false, isAmbiguousTokenKey(segs, joined)
}

var credentialWordsInKey = []string{
	"password", "passwd", "passphrase", "passcode", "secret", "credential",
	"apikey", "privatekey", "accesskey", "signingkey", "authorization", "bearer", "cookie",
}

var ordinaryWordsInKey = strings.NewReplacer(
	"secretary", "", "secretaries", "", "secretariat", "", "secretion", "",
	"credentialing", "", "credentialed", "",
)

func containsCredentialWord(joined string) bool {
	rest := ordinaryWordsInKey.Replace(joined)
	for _, word := range credentialWordsInKey {
		if strings.Contains(rest, word) {
			return true
		}
	}
	return false
}

func isAmbiguousTokenKey(segs []string, joined string) bool {
	if strings.Contains(joined, "token") {
		if len(segs) == 1 && (segs[0] == "tokenized" || segs[0] == "tokenizer") {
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
		if tokenIdx < 0 || len(segs) < 2 {
			return true
		}
		for _, prefix := range segs[:tokenIdx] {
			if !allowedTokenPrefixes[prefix] {
				return true
			}
		}
		suffixes := segs[tokenIdx+1:]
		if tokenIdx == 0 {
			if len(suffixes) == 0 {
				return true
			}
			for _, suffix := range suffixes {
				if !allowedTokenSuffixes[suffix] {
					return true
				}
			}
			return false
		}
		for _, suffix := range suffixes {
			if !allowedTokenSuffixes[suffix] && !isVersionSegment(suffix) {
				return true
			}
		}
		return false
	}
	return false
}

// Origin deliberately excludes credentials, fragments and non-default ports.
func HTTPOrigin(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Port() != "" && u.Port() != "443") || strings.ContainsAny(u.Host, "${}\\") {
		return "", fmt.Errorf("API URL must use HTTPS on port 443 without credentials or fragments")
	}
	return "https://" + strings.ToLower(u.Hostname()), nil
}

// Only team-managed base URLs can supply an origin. Runtime activity validation still checks the resolved request.
var environmentBase = regexp.MustCompile(`^\$\{(env\.[A-Za-z_][A-Za-z0-9_]*)\}([/?]|$)`)

func HTTPBaseVariable(template string) string {
	if m := environmentBase.FindStringSubmatch(template); m != nil {
		return strings.TrimPrefix(m[1], "env.")
	}
	return ""
}

func ValidateHTTPTemplate(h *model.HTTPRequest) error {
	if h == nil {
		return ValidateHTTP(h)
	}
	template := *h
	if m := environmentBase.FindStringSubmatch(template.URL); m != nil {
		template.URL = "https://example.invalid" + template.URL[len(m[0])-len(m[2]):]
	}
	if len(h.SecretHeaders) > 0 {
		headers := make(map[string]model.SecretHeader, len(h.SecretHeaders))
		for name, sh := range h.SecretHeaders {
			if IsSingleReference(sh.Secret) {
				if len(sh.AllowedSecrets) == 0 {
					return fmt.Errorf("dynamic secret_headers reference requires allowed_secrets")
				}
				if err := validateAllowedSecrets(sh.AllowedSecrets); err != nil {
					return err
				}
				sh.Secret = sh.AllowedSecrets[0]
			} else if sh.AllowedSecrets != nil {
				return fmt.Errorf("allowed_secrets is only valid with dynamic secret_headers expressions")
			}
			headers[name] = sh
		}
		template.SecretHeaders = headers
	}
	return ValidateHTTP(&template)
}

func validateAllowedSecrets(names []string) error {
	if len(names) == 0 || len(names) > 16 {
		return fmt.Errorf("allowed_secrets must contain 1 to 16 secret names")
	}
	seen := map[string]bool{}
	for _, name := range names {
		if !idPattern.MatchString(name) || seen[name] {
			return fmt.Errorf("allowed_secrets must contain unique valid secret names")
		}
		seen[name] = true
	}
	return nil
}

func ValidateHTTP(h *model.HTTPRequest) error {
	if h == nil {
		return fmt.Errorf("http configuration is required")
	}
	if _, err := HTTPOrigin(h.URL); err != nil {
		return err
	}
	if len(h.URL) > 8192 {
		return fmt.Errorf("API URL is too long")
	}
	switch h.Method {
	case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
	default:
		return fmt.Errorf("unsupported API method")
	}
	seenStatus := map[int]bool{}
	for _, status := range h.HandledStatuses {
		if status < 400 || status > 599 || seenStatus[status] {
			return fmt.Errorf("handled_statuses must contain unique HTTP status codes from 400 to 599")
		}
		seenStatus[status] = true
	}
	if len(h.Headers)+len(h.SecretHeaders) > 32 {
		return fmt.Errorf("at most 32 API headers are allowed")
	}
	seen := map[string]bool{}
	check := func(name, value string) error {
		key := http.CanonicalHeaderKey(name)
		if !headerName.MatchString(name) || len(name) > 100 || strings.ContainsAny(value, "\r\n\x00") || len(value) > 8192 || seen[key] {
			return fmt.Errorf("invalid or duplicate API header")
		}
		seen[key] = true
		switch strings.ToLower(name) {
		case "host", "connection", "content-length", "transfer-encoding", "proxy-authorization", "proxy-connection", "trailer", "upgrade", "te":
			return fmt.Errorf("reserved API header")
		}
		return nil
	}
	for name, value := range h.Headers {
		if err := check(name, value); err != nil {
			return err
		}
		if isCredentialHeaderName(name, false) {
			return fmt.Errorf("credential headers must use secret_headers")
		}
	}
	for name, value := range h.SecretHeaders {
		if err := check(name, value.Prefix); err != nil {
			return err
		}
		if !idPattern.MatchString(value.Secret) || (value.Prefix != "" && value.Prefix != "Bearer " && value.Prefix != "Basic ") {
			return fmt.Errorf("invalid secret reference or prefix")
		}
		if len(value.AllowedSecrets) > 0 {
			if err := validateAllowedSecrets(value.AllowedSecrets); err != nil {
				return err
			}
			if !slices.Contains(value.AllowedSecrets, value.Secret) {
				return fmt.Errorf("secret %q is not in allowed_secrets", value.Secret)
			}
		}
	}
	if len(h.ResponseHeaders) > 16 {
		return fmt.Errorf("at most 16 response_headers are allowed")
	}
	seenResp := map[string]bool{}
	for _, name := range h.ResponseHeaders {
		lower := strings.ToLower(name)
		if !responseHeaderName.MatchString(name) || seenResp[lower] {
			return fmt.Errorf("response_headers must contain unique expression-safe header names")
		}
		if isCredentialHeaderName(name, true) {
			return fmt.Errorf("response_headers cannot include credential or authentication headers")
		}
		seenResp[lower] = true
	}
	if len(h.UnredactedKeys) > 16 {
		return fmt.Errorf("at most 16 unredacted_keys are allowed")
	}
	seenKeys := map[string]bool{}
	for _, key := range h.UnredactedKeys {
		lower := strings.ToLower(key)
		if key == "" || len(key) > 100 || strings.TrimSpace(key) != key || seenKeys[lower] {
			return fmt.Errorf("unredacted_keys must contain unique nonempty key names up to 100 characters")
		}
		if !IsHeuristicRedactedKey(key) {
			return fmt.Errorf("unredacted_keys entry %q does not match automatic key-name redaction", key)
		}
		if IsBlockedUnredactedKey(key) {
			return fmt.Errorf("unredacted_keys cannot allow credential key %q", key)
		}
		seenKeys[lower] = true
	}
	return nil
}

func HasHeaderExpressions(headers map[string]string) bool {
	//workflowcheck:ignore the result is independent of iteration order
	for _, v := range headers {
		if referencePattern.MatchString(v) {
			return true
		}
	}
	return false
}
func ResolveHeaders(headers map[string]string, context map[string]any) (map[string]string, error) {
	out := make(map[string]string, len(headers))
	names := make([]string, 0, len(headers))
	//workflowcheck:ignore keys are sorted before resolving or returning an error
	for name := range headers {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		value, err := Resolve(headers[name], context)
		if err != nil {
			return nil, fmt.Errorf("could not resolve HTTP header %s", name)
		}
		text, ok := value.(string)
		if !ok || len(text) > 8192 || strings.ContainsAny(text, "\x00\r\n") {
			return nil, fmt.Errorf("HTTP header %s must resolve to valid text", name)
		}
		out[name] = text
	}
	return out, nil
}

func HasSecretHeaderExpressions(headers map[string]model.SecretHeader) bool {
	//workflowcheck:ignore the result is independent of iteration order
	for _, v := range headers {
		if IsSingleReference(v.Secret) {
			return true
		}
	}
	return false
}

func ResolveSecretHeaders(headers map[string]model.SecretHeader, context map[string]any) (map[string]model.SecretHeader, error) {
	out := make(map[string]model.SecretHeader, len(headers))
	names := make([]string, 0, len(headers))
	//workflowcheck:ignore keys are sorted before resolving or returning an error
	for name := range headers {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		h := headers[name]
		if !IsSingleReference(h.Secret) {
			out[name] = h
			continue
		}
		resolved, err := Resolve(h.Secret, context)
		if err != nil {
			return nil, fmt.Errorf("could not resolve secret header %s", name)
		}
		text, ok := resolved.(string)
		if !ok || !idPattern.MatchString(text) || !slices.Contains(h.AllowedSecrets, text) {
			return nil, fmt.Errorf("resolved secret for header %s: %w", name, ErrSecretNotAllowed)
		}
		h.Secret = text
		out[name] = h
	}
	return out, nil
}

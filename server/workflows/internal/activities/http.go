package activities

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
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
		redactions = append(redactions, value, base64.StdEncoding.EncodeToString([]byte(value)), url.QueryEscape(value), url.PathEscape(value))
	}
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
	out := map[string]any{"status_code": response.StatusCode, "body": redactHTTP(data, redactions, keep)}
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
			headers[strings.ToLower(name)] = redactHTTP(joined, redactions, nil)
		}
		out["headers"] = headers
	}
	return out, nil
}

func redactHTTP(value any, secrets []string, keep map[string]bool) any {
	switch v := value.(type) {
	case string:
		for _, secret := range secrets {
			if secret != "" {
				v = strings.ReplaceAll(v, secret, "[REDACTED]")
			}
		}
		return v
	case []any:
		for i := range v {
			v[i] = redactHTTP(v[i], secrets, keep)
		}
		return v
	case map[string]any:
		clean := map[string]any{}
		for key, item := range v {
			name := redactHTTP(key, secrets, nil).(string)
			if definition.IsHeuristicRedactedKey(key) && !keep[strings.ToLower(key)] {
				clean[name] = "[REDACTED]"
			} else {
				clean[name] = redactHTTP(item, secrets, keep)
			}
		}
		return clean
	default:
		return value
	}
}

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itsneel/runloom/auth/internal/access"
	"github.com/itsneel/runloom/auth/internal/consumer"
	"github.com/itsneel/runloom/auth/internal/store"
	"github.com/stretchr/testify/require"
)

func TestServiceAccountProvisioningDiagnostics(t *testing.T) {
	const mcpPolicy = `{"name":"Test","scopes":["mcp:access"],"grants":[],"requests_per_minute":60,"max_concurrent_runs":1}`
	const path = "/api/v1/studio/orgs/org/teams/team/service-accounts"
	for _, tc := range []struct {
		name                     string
		tokenStatus, scopeStatus int
		want                     string
		denyCreate               bool
	}{
		{"missing scope", 200, 200, `"mcp:access" client scope`, false},
		{"rejected credential", 401, 0, "rejected the Runloom provisioner credential", false},
		{"insufficient permission", 200, 403, "denied the Runloom provisioner access", false},
		{"provider error", 200, 500, "List realm client scopes: Keycloak returned HTTP 500", false},
		{"read-only scope, create denied", 200, 200, "Create Keycloak client: Keycloak denied", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := mcpPolicy
			if tc.denyCreate {
				policy = `{"name":"Read only","scopes":["runs:read"],"grants":[{"definition_id":"main","versions":[1]}],"requests_per_minute":60,"max_concurrent_runs":1}`
			}
			g := membershipGateway(t)
			g.OpenTeam = func(context.Context, string) (store.Backend, error) { return workflowReferences{}, nil }
			kc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/realms/test/protocol/openid-connect/token":
					w.WriteHeader(tc.tokenStatus)
					_, _ = w.Write([]byte(`{"access_token":"synthetic-private-token"}`))
				case "/admin/realms/test/client-scopes":
					w.WriteHeader(tc.scopeStatus)
					if tc.scopeStatus == 200 {
						_, _ = w.Write([]byte(`[{"name":"runs:read"}]`))
					} else {
						_, _ = w.Write([]byte("synthetic-private-provider-body"))
					}
				case "/admin/realms/test/clients":
					if !tc.denyCreate {
						t.Error("unexpected client creation")
					}
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte("synthetic-private-provider-body"))
				default:
					t.Errorf("unexpected provider request %s", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer kc.Close()
			file := filepath.Join(t.TempDir(), "provisioner")
			require.NoError(t, os.WriteFile(file, []byte("synthetic-private-credential"), 0600))
			g.ConsumerProvider = &consumer.Keycloak{BaseURL: kc.URL, Realm: "test", SecretFile: file, ClientID: "provisioner"}
			require.Equal(t, 403, rosterRequest(g, "editor", "POST", path, policy).Code)
			res := rosterRequest(g, "team-admin", "POST", path, policy)
			require.Equal(t, 503, res.Code)
			var detail struct{ Detail string }
			require.NoError(t, json.Unmarshal(res.Body.Bytes(), &detail))
			require.Contains(t, detail.Detail, tc.want)
			require.NotContains(t, res.Body.String(), "synthetic-private")
			state, _, err := g.Directory.Repo.Read(t.Context())
			require.NoError(t, err)
			require.Len(t, state.ServiceAccounts, 1)
			for _, account := range state.ServiceAccounts {
				require.Equal(t, "provisioning_failed", account.Status)
			}
		})
	}
}

type cleanupProvider struct {
	consumer.Provider
	calls   atomic.Int32
	started chan struct{}
	finish  chan struct{}
}

func (p *cleanupProvider) Disable(context.Context, string) error {
	if p.calls.Add(1) == 1 {
		close(p.started)
		<-p.finish
		return errors.New("provider unavailable")
	}
	return nil
}

func TestServiceAccountRevokesOnlyOnce(t *testing.T) {
	g := membershipGateway(t)
	provider := &cleanupProvider{started: make(chan struct{}), finish: make(chan struct{})}
	g.ConsumerProvider = provider
	const path = "/api/v1/studio/orgs/org/teams/team/service-accounts/test/"
	require.NoError(t, g.Directory.UpdateModule(t.Context(), "consumers", func(s *access.State) error {
		s.ServiceAccounts["test"] = consumer.Account{ClientID: "test", TeamID: "team", OrgID: "org", ProviderID: "provider", Generation: "initial", Status: "active"}
		return nil
	}))
	call := func(action string) *httptest.ResponseRecorder {
		return rosterRequest(g, "team-admin", "POST", path+action, "{}")
	}
	require.Equal(t, 409, call("retry-cleanup").Code)
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- call("revoke") }()
	t.Cleanup(func() {
		select {
		case <-provider.finish:
		default:
			close(provider.finish)
		}
	})
	select {
	case <-provider.started:
	case <-time.After(5 * time.Second):
		t.Fatal("revocation did not reach the provider")
	}
	require.Equal(t, 409, call("revoke").Code)
	require.Equal(t, 409, call("retry-cleanup").Code)
	close(provider.finish)
	response := <-first
	require.Equal(t, 200, response.Code)
	require.Contains(t, response.Body.String(), `"provider_disabled":false`)
	readAccount := func() consumer.Account {
		s, _, err := g.Directory.Repo.Read(t.Context())
		require.NoError(t, err)
		count := 0
		for _, e := range s.Events {
			if e.Action == "service_account.revoke" && e.Target == "test" {
				count++
			}
		}
		require.Equal(t, 1, count)
		return s.ServiceAccounts["test"]
	}
	failed := readAccount()
	require.Equal(t, "cleanup_failed", failed.Status)
	require.NotEqual(t, "initial", failed.Generation)
	require.Equal(t, 409, call("revoke").Code)
	require.Equal(t, 403, rosterRequest(g, "editor", "POST", path+"retry-cleanup", "{}").Code)
	response = call("retry-cleanup")
	require.Equal(t, 200, response.Code)
	require.Contains(t, response.Body.String(), `"provider_disabled":true`)
	done := readAccount()
	require.Equal(t, "revoked", done.Status)
	require.Equal(t, failed.Generation, done.Generation)
	require.Equal(t, 409, call("revoke").Code)
	require.Equal(t, 409, call("retry-cleanup").Code)
	require.Equal(t, done, readAccount())
	require.Equal(t, int32(2), provider.calls.Load())
}

func TestServiceAccountLimitStopsProvisioning(t *testing.T) {
	t.Setenv("RUNLOOM_MAX_SERVICE_ACCOUNTS_PER_TEAM", "1")
	g := membershipGateway(t)
	g.OpenTeam = func(context.Context, string) (store.Backend, error) { return workflowReferences{}, nil }
	g.ConsumerProvider = &cleanupProvider{} // Create must never be called for this request.
	require.NoError(t, g.Directory.UpdateModule(t.Context(), "consumers", func(s *access.State) error {
		s.ServiceAccounts["pending"] = consumer.Account{TeamID: "team", OrgID: "org", Status: "provisioning"}
		return nil
	}))
	const policy = `{"name":"New","scopes":["mcp:access"],"grants":[],"requests_per_minute":60,"max_concurrent_runs":1}`
	res := rosterRequest(g, "team-admin", "POST", "/api/v1/studio/orgs/org/teams/team/service-accounts", policy)
	require.Equal(t, 400, res.Code, res.Body.String())
	require.Contains(t, res.Body.String(), "service accounts (1)")
}

type acceptProvider struct {
	consumer.Provider
}

func (acceptProvider) Create(_ context.Context, id, _, _ string, _ []string) (string, string, error) {
	return "provider-" + id, "subject-" + id, nil
}

func TestServiceAccountMaxConcurrentRunsLimit(t *testing.T) {
	g := membershipGateway(t)
	g.OpenTeam = func(context.Context, string) (store.Backend, error) { return workflowReferences{}, nil }
	g.ConsumerProvider = acceptProvider{}
	const path = "/api/v1/studio/orgs/org/teams/team/service-accounts"
	over := `{"name":"Over","scopes":["mcp:access"],"grants":[],"requests_per_minute":60,"max_concurrent_runs":10001}`
	res := rosterRequest(g, "team-admin", "POST", path, over)
	require.Equal(t, 422, res.Code, res.Body.String())
	require.Contains(t, res.Body.String(), "max_concurrent_runs 1..10000")

	atLimit := `{"name":"Max","scopes":["mcp:access"],"grants":[],"requests_per_minute":60,"max_concurrent_runs":10000}`
	res = rosterRequest(g, "team-admin", "POST", path, atLimit)
	require.Equal(t, 201, res.Code, res.Body.String())
	require.Contains(t, res.Body.String(), `"max_concurrent_runs":10000`)

	valid := consumer.Policy{Name: "Max", Scopes: []string{"mcp:access"}, RequestsPerMinute: 60, MaxConcurrentRuns: 10000}
	require.NoError(t, valid.Validate())
	invalid := consumer.Policy{Name: "Over", Scopes: []string{"mcp:access"}, RequestsPerMinute: 60, MaxConcurrentRuns: 10001}
	require.ErrorContains(t, invalid.Validate(), "max_concurrent_runs 1..10000")
}

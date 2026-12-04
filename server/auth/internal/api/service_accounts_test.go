package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/example/runloom/auth/internal/consumer"
	"github.com/example/runloom/auth/internal/store"
	"github.com/stretchr/testify/require"
)

func TestServiceAccountProvisioningDiagnostics(t *testing.T) {
	const policy = `{"name":"Test","scopes":["mcp:access"],"grants":[],"requests_per_minute":60,"max_concurrent_runs":1}`
	const path = "/api/v1/studio/orgs/org/teams/team/service-accounts"
	for _, tc := range []struct {
		name                     string
		tokenStatus, scopeStatus int
		want                     string
	}{
		{"missing scope", 200, 200, `"mcp:access" client scope`},
		{"rejected credential", 401, 0, "rejected the Runloom provisioner credential"},
		{"insufficient permission", 200, 403, "denied the Runloom provisioner access"},
		{"unknown provider error", 200, 500, "could not finish provisioning"},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
						_, _ = w.Write([]byte(`[{"name":"workflows:read"}]`))
					} else {
						_, _ = w.Write([]byte("synthetic-private-provider-body"))
					}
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

package api

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/itsneel/runloom/workflows/internal/mcp"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/store"
	"github.com/stretchr/testify/require"
)

// A case variant or a repeated property name must not save at any level, so a
// published allowlist can never differ from the JSON that was reviewed.
func TestSaveDefinitionRejectsAmbiguousKeys(t *testing.T) {
	b, err := store.New(t.TempDir())
	require.NoError(t, err)
	s := New(b, &documentedClient{}, "test")
	defer s.Close()
	alpha := `{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"]}}`
	beta := `{"Authorization":{"secret":"${input.choice}","allowed_secrets":["beta"]}}`
	for http, want := range map[string]string{
		`"secret_headers":{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"],"ALLOWED_SECRETS":["beta"]}}`: `unknown key "ALLOWED_SECRETS"`,
		`"secret_headers":{"Authorization":{"secret":"${input.choice}","ALLOWED_SECRETS":["beta"]}}`:                             `unknown key "ALLOWED_SECRETS"`,
		`"secret_headers":{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"],"allowed_secrets":["beta"]}}`: `repeated key "allowed_secrets"`,
		`"secret_headers":` + alpha + `,"SECRET_HEADERS":` + beta:                                                                `unknown key "SECRET_HEADERS"`,
		`"secret_headers":` + alpha + `,"secret_headers":` + beta:                                                                `repeated key "secret_headers"`,
		`"secret_headers":{"Authorization":{"secret":"alpha"},"Authorization":{"secret":"beta"}}`:                                `repeated key "Authorization"`,
	} {
		body := `{"schema_version":"1.0","id":"ambiguous-secret","name":"Ambiguous","input_schema":{"type":"object"},"steps":[{"id":"call","type":"http","http":{"method":"POST","url":"https://api.example.com/jobs",` + http + `}}]}`
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/api/v1/studio/definitions", strings.NewReader(body)))
		require.Equal(t, 422, w.Code, http)
		require.Contains(t, detail(t, w), want, http)
		_, err := b.Get("ambiguous-secret", nil)
		require.Error(t, err, "nothing is saved for %s", http)
	}
}

// Import reads the same way and says which key it refused.
func TestTransferRejectsAmbiguousKeys(t *testing.T) {
	f := newConsumerFixture(t)
	for body, want := range map[string]string{
		`{"mode":"import","mode":"export","team":"` + f.team + `"}`: `repeated key "mode"`,
		`{"MODE":"import","team":"` + f.team + `"}`:                 `unknown key "MODE"`,
	} {
		r := httptest.NewRequest("POST", "/api/v1/studio/transfers/preview", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer admin")
		r.Header.Set("X-Runloom-Team", f.team)
		w := httptest.NewRecorder()
		f.g.ServeHTTP(w, r)
		require.Equal(t, 400, w.Code, body)
		require.Contains(t, detail(t, w), "invalid workflow transfer request: top level: "+want, body)
	}
}

func detail(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct{ Detail string }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	return body.Detail
}

// MCP tools must not re-encode a definition or transfer before the strict check:
// json.Unmarshal into a map or struct keeps the last repeated key and drops the
// case variant, and the API would then see only clean JSON.
func TestMCPDefinitionPathsRejectAmbiguousKeys(t *testing.T) {
	f := newConsumerFixture(t)
	id := mcp.Identity{Actor: "admin", Team: f.team, Org: f.org, Role: "admin", Name: "Admin", ID: "dev", Permissions: []string{"drafts:read", "drafts:write"}}
	alpha := `{"id":"call","type":"http","http":{"method":"POST","url":"https://api.example.com/jobs","secret_headers":{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"]}}}}`
	beta := strings.Replace(alpha, `"alpha"`, `"beta"`, 1)
	definition := func(steps string) string {
		return `{"schema_version":"1.0","kind":"main","name":"Strict","input_schema":{"type":"object"},"steps":` + steps + `}`
	}
	_, err := f.g.callMCP(t.Context(), id, mcp.Tool{Name: "create_draft", Permission: "drafts:write"}, mcp.Arguments{Project: "default", Definition: json.RawMessage(definition(`[` + alpha + `],"steps":[` + beta + `]`))})
	require.ErrorContains(t, err, `invalid definition: top level: repeated key "steps"`)

	v, err := f.g.callMCP(t.Context(), id, mcp.Tool{Name: "create_draft", Permission: "drafts:write"}, mcp.Arguments{Project: "default", Definition: json.RawMessage(definition(`[` + alpha + `]`))})
	require.NoError(t, err)
	draft := v.(reviewedDraft)
	_, err = f.g.callMCP(t.Context(), id, mcp.Tool{Name: "save_draft", Permission: "drafts:write"}, mcp.Arguments{Workflow: draft.Definition.ID, Revision: draft.Revision, Definition: json.RawMessage(strings.Replace(definition(`[`+beta+`]`), `"name":"Strict"`, `"name":"Strict","NAME":"Other"`, 1))})
	require.ErrorContains(t, err, `invalid definition: top level: unknown key "NAME" (property names are case-sensitive)`)
	tenant, err := f.g.tenant(t.Context(), f.team)
	require.NoError(t, err)
	zero := 0
	saved, err := tenant.backend.Get(draft.Definition.ID, &zero)
	require.NoError(t, err)
	require.Equal(t, []string{"alpha"}, saved.Steps[0].HTTP.SecretHeaders["Authorization"].AllowedSecrets)

	for http, want := range map[string]string{
		`"secret_headers":{"Authorization":{"secret":"alpha"}},"SECRET_HEADERS":{"Authorization":{"secret":"beta"}}`: `invalid transfer: release.root.steps[].http: unknown key "SECRET_HEADERS"`,
		`"secret_headers":{"Authorization":{"secret":"alpha"}},"secret_headers":{"Authorization":{"secret":"beta"}}`: `invalid transfer: release.root.steps[].http: repeated key "secret_headers"`,
	} {
		root := `{"schema_version":"1.0","id":"imported","kind":"main","name":"Imported","version":1,"trigger":{"type":"manual"},"input_schema":{"type":"object"},"steps":[{"id":"call","type":"http","http":{"method":"POST","url":"https://api.example.com/jobs",` + http + `}}]}`
		transfer := `{"mode":"import","destination_action":"create","project":"General","source_id":"imported","version":1,"name":"Imported","release":{"source_team":"other","format":"runloom.workflow-release/v1","root":` + root + `,"children":{},"requirements":[]}}`
		for _, tool := range []string{"preview_transfer", "apply_transfer"} {
			_, err := f.g.callMCP(t.Context(), id, mcp.Tool{Name: tool, Permission: "drafts:write"}, mcp.Arguments{Transfer: json.RawMessage(transfer)})
			require.ErrorContains(t, err, want, tool)
		}
	}
}

// Two "definition" arguments in one tools/call would keep only the last one.
func TestMCPToolArgumentsRejectRepeatedNames(t *testing.T) {
	f := newConsumerFixture(t)
	policy := mcp.Identity{Actor: "admin", Team: f.team, Org: f.org, Role: "admin", Name: "Editor", ID: "dev", Permissions: []string{"drafts:read", "drafts:write"}}
	f.g.EnableMCP(func(context.Context, string) (mcp.Identity, error) { return policy, nil })
	definition := `{"schema_version":"1.0","kind":"main","name":"Envelope","input_schema":{"type":"object"},"steps":[{"id":"done","type":"end"}]}`
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"create_draft","arguments":{"project":"default","definition":` + definition + `,"definition":` + strings.Replace(definition, "Envelope", "Other", 1) + `}}}`
	r := httptest.NewRequest("POST", "/api/v1/mcp", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer rlmcp_test")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	r.Header.Set("Mcp-Protocol-Version", "2025-06-18")
	w := httptest.NewRecorder()
	f.g.ServeHTTP(w, r)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `Invalid tool arguments: top level: repeated key \"definition\"`)
}

// A draft test run starts a workflow with real team secrets, so it reads the
// submitted definition as strictly as a save does.
func TestDraftTestRunRejectsAmbiguousKeys(t *testing.T) {
	b, err := store.New(t.TempDir())
	require.NoError(t, err)
	_, err = b.SaveDraft(model.Definition{SchemaVersion: "1.0", Kind: "main", ID: "draft", Name: "Saved draft", InputSchema: map[string]any{"type": "object"}, Steps: []model.Step{{ID: "echo", Type: "activity", Activity: "runloom.echo"}}})
	require.NoError(t, err)
	c := &childTestClient{}
	s := New(b, c, "test")
	defer s.Close()
	for http, want := range map[string]string{
		`"secret_headers":{"Authorization":{"secret":"alpha"}},"SECRET_HEADERS":{"Authorization":{"secret":"beta"}}`: `unknown key "SECRET_HEADERS"`,
		`"secret_headers":{"Authorization":{"secret":"alpha"}},"secret_headers":{"Authorization":{"secret":"beta"}}`: `repeated key "secret_headers"`,
	} {
		body := `{"definition":{"schema_version":"1.0","kind":"main","id":"draft","name":"Unsaved","trigger":{"type":"manual"},"input_schema":{"type":"object"},"steps":[{"id":"call","type":"http","http":{"method":"POST","url":"https://api.example.com/jobs",` + http + `}}]},"input":{}}`
		r := httptest.NewRequest("POST", "/api/v1/studio/definitions/draft/test", strings.NewReader(body))
		r.Header.Set("X-Runloom-Team", "team")
		r.Header.Set("X-Runloom-Actor", "editor")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		require.Equal(t, 422, w.Code, http)
		require.Contains(t, detail(t, w), want, http)
	}
	require.Zero(t, c.starts)
}

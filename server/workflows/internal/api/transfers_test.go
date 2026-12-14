package api

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/access"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
)

func transferCall(t *testing.T, f *consumerFixture, user, team, method, path string, body any, status int, out any) {
	t.Helper()
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	r := httptest.NewRequest(method, "/api/v1/studio/"+path, bytes.NewReader(raw))
	r.Header.Set("Authorization", "Bearer "+user)
	r.Header.Set("X-Runloom-Team", team)
	w := httptest.NewRecorder()
	f.g.ServeHTTP(w, r)
	require.Equal(t, status, w.Code, w.Body.String())
	if out != nil {
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), out))
	}
}

func TestPromoteBetweenIndependentInstances(t *testing.T) {
	stage, prod := newConsumerFixture(t), newConsumerFixture(t)
	ctx := t.Context()
	from, err := stage.g.tenant(ctx, stage.team)
	require.NoError(t, err)
	to, err := prod.g.tenant(ctx, prod.team)
	require.NoError(t, err)
	parent := model.Definition{SchemaVersion: "1.0", ID: "intake", Name: "Intake", Steps: []model.Step{{ID: "invoke", Type: "subworkflow", DefinitionID: "child", Version: 1, With: map[string]any{"name": "Example"}}}, Output: "${env.REGION}"}
	_, err = from.backend.SaveDraft(parent)
	require.NoError(t, err)
	_, err = from.backend.Publish(parent.ID)
	require.NoError(t, err)
	var release workflowRelease
	transferCall(t, stage, "admin", stage.team, "GET", "definitions/intake/release?version=1", nil, 200, &release)
	require.Contains(t, release.Children, "child@1")
	require.Contains(t, release.Requirements, "variable env.REGION")
	transferCall(t, stage, "admin", stage.team, "GET", "definitions/intake/release?version=0", nil, 400, nil)
	b := transferRequest{Mode: "import", Release: &release, Team: prod.team, Project: "default", SourceID: "intake", Version: 1, ID: "intake", Name: "Intake"}
	var preview struct {
		Warnings  []string
		Proposed  model.Definition
		Expected  string
		Problems  []string
		Unchanged bool
	}
	review := func() {
		transferCall(t, prod, "admin", prod.team, "POST", "transfers/preview", b, 200, &preview)
		b.Expected = preview.Expected
	}
	review()
	require.NotEmpty(t, preview.Problems)
	transferCall(t, prod, "admin", prod.team, "POST", "transfers/apply", b, 422, nil)
	require.NoError(t, to.backend.SetEnvironmentVariable(ctx, "REGION", "production", true))
	review()
	require.Empty(t, preview.Problems)
	editToken := uuid.NewString()
	_, err = to.backend.ChangeEditLock(ctx, b.ID, "editor", "Editor", editToken, "acquire")
	require.NoError(t, err)
	transferCall(t, prod, "admin", prod.team, "POST", "transfers/apply", b, 423, nil)
	_, err = to.backend.ChangeEditLock(ctx, b.ID, "editor", "Editor", editToken, "release")
	require.NoError(t, err)
	review()
	transferCall(t, prod, "admin", prod.team, "POST", "transfers/apply", b, 200, nil)
	transferCall(t, prod, "admin", prod.team, "POST", "transfers/apply", b, 200, nil)
	review()
	require.True(t, preview.Unchanged)
	commits, err := to.backend.ListCommits("intake", 5)
	require.NoError(t, err)
	require.Len(t, commits, 1)
	_, err = to.backend.Get("intake", nil)
	require.Error(t, err)
	// A new release keeps the target ID. A production edit after preview forces another review.
	parent.Name = "Intake v2"
	_, err = from.backend.SaveDraft(parent)
	require.NoError(t, err)
	_, err = from.backend.Publish(parent.ID)
	require.NoError(t, err)
	transferCall(t, stage, "admin", stage.team, "GET", "definitions/intake/release?version=2", nil, 200, &release)
	b.Version = 2
	b.Name = parent.Name
	b.ID = "another-target" // Later promotions must reuse the original destination.
	review()
	require.Equal(t, "intake", preview.Proposed.ID)
	parent.Name = "Local production change"
	_, err = to.backend.SaveDraft(parent)
	require.NoError(t, err)
	transferCall(t, prod, "admin", prod.team, "POST", "transfers/apply", b, 409, nil)
	review()
	require.NotEmpty(t, preview.Warnings)
	transferCall(t, prod, "admin", prod.team, "POST", "transfers/apply", b, 200, nil)
	delete(release.Children, "child@1")
	transferCall(t, prod, "admin", prod.team, "POST", "transfers/preview", b, 422, nil)
}

func TestImportAsNewOrUpgradeSelectedWorkflow(t *testing.T) {
	f := newConsumerFixture(t)
	var release workflowRelease
	transferCall(t, f, "admin", f.team, "GET", "definitions/main/release?version=1", nil, 200, &release)
	tenant, err := f.g.tenant(t.Context(), f.team)
	require.NoError(t, err)
	project, err := tenant.backend.CreateProject(t.Context(), "Imports")
	require.NoError(t, err)
	b := transferRequest{Mode: "import", Team: f.team, Project: project.ID, Release: &release, SourceID: "main", Version: 1, Name: "Copy", ID: "legacy-target"}
	var p struct {
		Current   *model.Definition
		Proposed  model.Definition
		Expected  string
		Problems  []string
		Unchanged bool
	}
	review := func() {
		transferCall(t, f, "admin", f.team, "POST", "transfers/preview", b, 200, &p)
		b.Expected = p.Expected
	}
	save := func() {
		require.Empty(t, p.Problems)
		transferCall(t, f, "admin", f.team, "POST", "transfers/apply", b, 200, nil)
	}
	// A historical source mapping must not redirect either explicit action.
	review()
	save()
	b.ImportAction = "create"
	b.ID = ""
	review()
	require.Nil(t, p.Current)
	require.Regexp(t, transferID, p.Proposed.ID)
	require.NotEqual(t, "main", p.Proposed.ID)
	transferCall(t, f, "admin", f.team, "POST", "transfers/apply", b, 422, nil)
	b.ID = p.Proposed.ID
	save()
	save() // retry the reviewed request
	created := b.ID
	b.ID = ""
	review()
	require.NotEqual(t, created, p.Proposed.ID)
	saveID := p.Proposed.ID
	b.ID = "main"
	review()
	require.NotEmpty(t, p.Problems)
	transferCall(t, f, "admin", f.team, "POST", "transfers/apply", b, 422, nil)

	b.ImportAction = "upgrade"
	b.ID = saveID // previewing a create did not persist this workflow
	review()
	require.NotEmpty(t, p.Problems)
	transferCall(t, f, "admin", f.team, "POST", "transfers/apply", b, 422, nil)
	b.ID = "main"
	review()
	require.NotEmpty(t, p.Problems) // main belongs to General
	b.Project = "default"
	b.Name = "Upgraded main"
	review()
	require.Equal(t, "main", p.Current.ID)
	b.ID = created
	transferCall(t, f, "admin", f.team, "POST", "transfers/apply", b, 422, nil)
	b.ID = "main"
	save()
	review()
	require.True(t, p.Unchanged)
	snapshot, err := tenant.backend.Get("main", &b.Version)
	require.NoError(t, err)
	require.Equal(t, release.Root, snapshot)
	zero := 0
	for _, id := range []string{"legacy-target", created} {
		draft, err := tenant.backend.Get(id, &zero)
		require.NoError(t, err)
		require.Equal(t, "Copy", draft.Name)
	}
}

func TestDuplicateWorkflowTeamAndProjectPermissions(t *testing.T) {
	f := newConsumerFixture(t)
	ctx := t.Context()
	admin := f.g.Verifier.(testVerifier)["admin"]
	other, err := f.directory.CreateTeam(ctx, admin, f.org, "Operations")
	require.NoError(t, err)
	dest, err := f.g.tenant(ctx, other)
	require.NoError(t, err)
	project, err := dest.backend.CreateProject(ctx, "Receiving")
	require.NoError(t, err)
	for _, role := range []string{"editor", "viewer"} {
		u := access.User{ID: role, Email: role + "@example.test"}
		f.g.Verifier.(testVerifier)[role] = u
		_, err = f.directory.Bind(ctx, u)
		require.NoError(t, err)
		require.NoError(t, f.directory.SetMember(ctx, admin, f.org, "", u.Email, "member", false))
		require.NoError(t, f.directory.SetMember(ctx, admin, f.org, f.team, u.Email, role, false))
	}
	b := transferRequest{Mode: "duplicate", SourceID: "main", Version: 0, ID: "copy", Name: "Copy", Team: f.team, Project: "default"}
	var p struct {
		Expected string
		Problems []string
	}
	transferCall(t, f, "viewer", f.team, "POST", "transfers/preview", b, 403, nil)
	transferCall(t, f, "editor", f.team, "POST", "transfers/preview", b, 200, &p)
	b.Expected = p.Expected
	transferCall(t, f, "editor", f.team, "POST", "transfers/apply", b, 200, nil)
	b.Mode = "import"
	transferCall(t, f, "editor", f.team, "POST", "transfers/preview", b, 403, nil)
	b.Mode = "duplicate"
	b.Team = other
	b.Project = project.ID
	transferCall(t, f, "editor", f.team, "POST", "transfers/preview", b, 403, nil)
	transferCall(t, f, "admin", f.team, "POST", "transfers/preview", b, 200, &p)
	require.Empty(t, p.Problems)
	b.Expected = p.Expected
	transferCall(t, f, "admin", f.team, "POST", "transfers/apply", b, 200, nil)
	cat, err := dest.backend.ProjectCatalog(ctx)
	require.NoError(t, err)
	require.Equal(t, project.ID, cat.WorkflowProject("copy"))
	zero := 0
	d, err := dest.backend.Get("copy", &zero)
	require.NoError(t, err)
	require.Equal(t, "Copy", d.Name)
	b.Name = "Overwrite"
	transferCall(t, f, "admin", f.team, "POST", "transfers/preview", b, 200, &p)
	require.NotEmpty(t, p.Problems)
	// Upgrade the selected target in place, only with access to both teams.
	b.DestinationAction = "upgrade"
	transferCall(t, f, "editor", f.team, "POST", "transfers/preview", b, 403, nil)
	b.Project = "default"
	transferCall(t, f, "admin", f.team, "POST", "transfers/preview", b, 200, &p)
	require.NotEmpty(t, p.Problems)
	b.Project = project.ID
	transferCall(t, f, "admin", f.team, "POST", "transfers/preview", b, 200, &p)
	require.Empty(t, p.Problems)
	b.Expected = p.Expected
	transferCall(t, f, "admin", f.team, "POST", "transfers/apply", b, 200, nil)
	d, err = dest.backend.Get("copy", &zero)
	require.NoError(t, err)
	require.Equal(t, "Overwrite", d.Name)

	b.ID = "no-such-workflow"
	transferCall(t, f, "admin", f.team, "POST", "transfers/preview", b, 200, &p)
	require.NotEmpty(t, p.Problems)
	b.Team, b.Project, b.ID = f.team, "default", b.SourceID
	transferCall(t, f, "editor", f.team, "POST", "transfers/preview", b, 422, nil)
	b.DestinationAction, b.ID = "create", ""
	var fresh struct {
		Proposed model.Definition
		Expected string
	}
	transferCall(t, f, "editor", f.team, "POST", "transfers/preview", b, 200, &fresh)
	require.Regexp(t, transferID, fresh.Proposed.ID)
	require.NotEqual(t, b.SourceID, fresh.Proposed.ID)
	b.ID, b.Expected = fresh.Proposed.ID, fresh.Expected
	transferCall(t, f, "editor", f.team, "POST", "transfers/apply", b, 200, nil)

}

func TestTwoProjectsPinTheSameSharedWorkflow(t *testing.T) {
	f := newConsumerFixture(t)
	ctx := t.Context()
	tenant, err := f.g.tenant(ctx, f.team)
	require.NoError(t, err)
	shared, err := tenant.backend.CreateProject(ctx, "Shared")
	require.NoError(t, err)
	require.NoError(t, tenant.backend.AssignProject(ctx, "child", shared.ID))
	parents := []string{"orders", "returns"}
	for _, id := range parents {
		project, err := tenant.backend.CreateProject(ctx, id)
		require.NoError(t, err)
		parent := model.Definition{SchemaVersion: "1.0", ID: id, Name: id, Steps: []model.Step{
			{ID: "review", Type: "subworkflow", DefinitionID: "child", Version: 1, With: map[string]any{"name": "Example"}},
		}}
		_, err = tenant.backend.SaveDraft(parent)
		require.NoError(t, err)
		require.NoError(t, tenant.backend.AssignProject(ctx, parent.ID, project.ID))
		transferCall(t, f, "admin", f.team, "POST", "definitions/"+id+"/publish", nil, 200, nil)
	}
	child, err := tenant.backend.Get("child", nil)
	require.NoError(t, err)
	child.Name = "Updated shared workflow"
	child.Version = 0
	_, err = tenant.backend.SaveDraft(child)
	require.NoError(t, err)
	transferCall(t, f, "admin", f.team, "POST", "definitions/child/publish", nil, 200, nil)
	for _, id := range parents {
		var release workflowRelease
		transferCall(t, f, "admin", f.team, "GET", "definitions/"+id+"/release?version=1", nil, 200, &release)
		require.Len(t, release.Children, 1)
		require.Equal(t, "child", release.Children["child@1"].Name)
	}
}

func TestReleaseRequirementsIncludeAllowedSecretsNotExpression(t *testing.T) {
	f := newConsumerFixture(t)
	tenant, err := f.g.tenant(t.Context(), f.team)
	require.NoError(t, err)
	wf := model.Definition{
		SchemaVersion: "1.0", ID: "dyn-secret-export", Name: "DynamicSecret",
		Steps: []model.Step{{
			ID: "call", Type: "http",
			HTTP: &model.HTTPRequest{
				URL: "https://api.example.com/jobs", Method: "POST",
				SecretHeaders: map[string]model.SecretHeader{
					"Authorization": {Secret: "${input.secret_name}", Prefix: "Bearer ", AllowedSecrets: []string{"billing-key", "orders-key"}},
				},
			},
		}},
	}
	_, err = tenant.backend.SaveDraft(wf)
	require.NoError(t, err)
	_, err = tenant.backend.Publish(wf.ID)
	require.NoError(t, err)
	var release workflowRelease
	transferCall(t, f, "admin", f.team, "GET", "definitions/dyn-secret-export/release?version=1", nil, 200, &release)
	require.Contains(t, release.Requirements, "secret billing-key")
	require.Contains(t, release.Requirements, "secret orders-key")
	require.NotContains(t, release.Requirements, "secret ${input.secret_name}")
}

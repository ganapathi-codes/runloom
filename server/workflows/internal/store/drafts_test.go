package store

import (
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"testing"
)

func exerciseInvalidDrafts(t *testing.T, b Backend) {
	t.Helper()
	d := model.Definition{SchemaVersion: "1.0", ID: "draft-" + uuid.NewString(), Name: "Work in progress", Steps: []model.Step{{ID: "done", Type: "end"}}}
	_, err := b.SaveDraft(d)
	require.NoError(t, err)
	first, err := b.Publish(d.ID)
	require.NoError(t, err)
	require.Equal(t, 1, first.Version)
	d.Steps = []model.Step{{ID: "ask", Type: "llm", Model: "default", Prompt: ""}}
	saved, commit, err := b.CommitDraft(d, CommitMeta{Actor: "editor"})
	require.NoError(t, err)
	require.Zero(t, saved.Version)
	require.Empty(t, saved.Steps[0].Prompt)
	_, err = b.Publish(d.ID)
	require.Error(t, err)
	latest, err := b.Get(d.ID, nil)
	require.NoError(t, err)
	require.Equal(t, first, latest)
	history, err := b.ListCommits(d.ID, 10)
	require.NoError(t, err)
	require.Len(t, history, 3, "failed publication must not create a commit")
	restored, _, err := b.RestoreCommit(d.ID, commit.CommitID, CommitMeta{Actor: "editor"})
	require.NoError(t, err)
	require.Empty(t, restored.Steps[0].Prompt)
	d.Steps = nil
	_, err = b.SaveDraft(d)
	require.NoError(t, err)
	_, err = b.Publish(d.ID)
	require.Error(t, err)
	d.Steps = []model.Step{{ID: "done", Type: "end"}}
	_, err = b.SaveDraft(d)
	require.NoError(t, err)
	published, err := b.Publish(d.ID)
	require.NoError(t, err)
	require.Equal(t, first.Version, published.Version, "restored content matches the latest published version")
	d.Name = "Changed content"
	_, err = b.SaveDraft(d)
	require.NoError(t, err)
	type outcome struct {
		version int
		created bool
		err     error
	}
	results := make(chan outcome, 5)
	for range cap(results) {
		go func() {
			v, created, err := b.PublishWithCommit(d.ID, CommitMeta{Actor: "editor"})
			results <- outcome{v.Version, created, err}
		}()
	}
	createdCount := 0
	for range cap(results) {
		result := <-results
		require.NoError(t, result.err)
		require.Equal(t, 2, result.version)
		if result.created {
			createdCount++
		}
	}
	require.Equal(t, 1, createdCount)
	publishedHistory, err := b.ListPublishes(d.ID)
	require.NoError(t, err)
	require.Len(t, publishedHistory, 2)
	d.ID = "../unsafe"
	_, err = b.SaveDraft(d)
	require.Error(t, err)
}
func TestInvalidDraftPersistence(t *testing.T) {
	b, err := New(t.TempDir())
	require.NoError(t, err)
	exerciseInvalidDrafts(t, b)
}

// A saved and reloaded draft must publish with the same result that validation gives before the save.
func exerciseSecretHeaderListDrafts(t *testing.T, b Backend) {
	t.Helper()
	const fixedOnly = "allowed_secrets is only valid with dynamic secret_headers expressions"
	cases := []struct{ name, secret, list, wantErr string }{
		{"fixed secret without list", "alpha", "", ""},
		{"fixed secret with empty list", "alpha", `,"allowed_secrets":[]`, fixedOnly},
		{"fixed secret with list", "alpha", `,"allowed_secrets":["alpha"]`, fixedOnly},
		{"dynamic secret with empty list", "${input.choice}", `,"allowed_secrets":[]`, "dynamic secret_headers reference requires allowed_secrets"},
		{"dynamic secret with list", "${input.choice}", `,"allowed_secrets":["alpha","beta"]`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := "secret-list-" + uuid.NewString()[:8]
			raw := fmt.Sprintf(`{"schema_version":"1.0","id":%q,"name":"Test","steps":[{"id":"call","type":"http","http":{"url":"https://example.test","method":"GET","secret_headers":{"Authorization":{"secret":%q%s}}}}]}`, id, tc.secret, tc.list)
			var v, want model.Definition
			require.NoError(t, json.Unmarshal([]byte(raw), &v))
			require.NoError(t, json.Unmarshal([]byte(raw), &want))
			_, validationErr := definition.Normalize(v)
			_, err := b.SaveDraft(v)
			require.NoError(t, err, "an unfinished draft can always be saved")
			zero := 0
			saved, err := b.Get(id, &zero)
			require.NoError(t, err)
			require.Equal(t, want.Steps[0].HTTP.SecretHeaders, saved.Steps[0].HTTP.SecretHeaders, "reload keeps the list as written")
			_, err = b.Publish(id)
			if tc.wantErr == "" {
				require.NoError(t, validationErr)
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, validationErr, tc.wantErr)
			require.ErrorContains(t, err, tc.wantErr, "publication must give the validation result")
		})
	}
}

func TestSecretHeaderListSurvivesDraftReload(t *testing.T) {
	b, err := New(t.TempDir())
	require.NoError(t, err)
	exerciseSecretHeaderListDrafts(t, b)
}

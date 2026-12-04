package store

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/example/runloom/workflows/internal/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkflowRetirement(t *testing.T) {
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		t.Run(driver, func(t *testing.T) {
			url := os.Getenv(map[string]string{"postgres": "RUNLOOM_TEST_POSTGRES_URL", "mongodb": "RUNLOOM_TEST_MONGODB_URL"}[driver])
			if driver != "file" && url == "" {
				t.Skip("local database fixture required")
			}
			team, dir := uuid.NewString(), t.TempDir()
			open := func() Backend {
				b, err := OpenTeam(t.Context(), driver, url, "runloom_retirement_tests", dir, team)
				require.NoError(t, err)
				return b
			}
			b := open()
			d := model.Definition{ID: "review", Name: "Review", SchemaVersion: "1.0", Steps: []model.Step{{ID: "finish", Type: "end"}}}
			_, err := b.SaveDraft(d)
			require.NoError(t, err)
			for i := range 2 {
				d.Description = fmt.Sprintf("Revision %d", i)
				_, err = b.SaveDraft(d)
				require.NoError(t, err)
				_, err = b.Publish(d.ID)
				require.NoError(t, err)
			}
			again, created, err := b.PublishWithCommit(d.ID, CommitMeta{Actor: "different-editor", Message: "Retry publish"})
			require.NoError(t, err)
			require.False(t, created)
			require.Equal(t, 2, again.Version)
			history, err := b.ListPublishes(d.ID)
			require.NoError(t, err)
			require.Len(t, history, 2)
			require.ErrorIs(t, b.RetirePublished(t.Context(), d.ID, 1), ErrReleaseChanged)
			require.NoError(t, b.RetirePublished(t.Context(), d.ID, 2))
			require.NoError(t, b.Close(context.Background()))
			b = open()
			defer b.Close(context.Background())
			before, err := b.Retirements(t.Context())
			require.NoError(t, err)
			require.False(t, before[d.ID].IsZero())
			require.NoError(t, b.RetirePublished(t.Context(), d.ID, 2))
			d.Description = "Changed after retirement"
			_, err = b.SaveDraft(d)
			require.NoError(t, err)
			d, err = b.Publish(d.ID)
			require.NoError(t, err)
			require.Equal(t, 3, d.Version)
			for v := 0; v <= 3; v++ {
				snapshot, err := b.Get(d.ID, &v)
				require.NoError(t, err)
				require.Equal(t, v, snapshot.Version)
			}
			summaries, err := b.List()
			require.NoError(t, err)
			require.Len(t, summaries, 1)
			require.True(t, summaries[0].Retired)
			require.True(t, summaries[0].SchedulePausePending)
			require.NoError(t, b.CompleteSchedulePauses(t.Context(), d.ID))
			after, err := b.Retirements(t.Context())
			require.NoError(t, err)
			require.Equal(t, before[d.ID], after[d.ID])
			publishes, err := b.ListPublishes(d.ID)
			require.NoError(t, err)
			require.Len(t, publishes, 3)
			for i, c := range publishes {
				require.Equal(t, 3-i, *c.PublishedVersion)
				require.Nil(t, c.Body)
			}
			draft := d
			draft.ID = "unpublished"
			draft.Version = 0
			_, err = b.SaveDraft(draft)
			require.NoError(t, err)
			require.NoError(t, b.RetirePublished(t.Context(), draft.ID, 0))
			_, err = b.Publish(draft.ID)
			require.NoError(t, err)
			after, err = b.Retirements(t.Context())
			require.NoError(t, err)
			require.Contains(t, after, draft.ID)

		})
	}
}

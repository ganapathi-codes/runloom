package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
)

func TestRunTagSearch(t *testing.T) {
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			var b Backend
			var err error
			switch driver {
			case "file":
				b, err = New(t.TempDir())
			case "postgres":
				url := os.Getenv("RUNLOOM_TEST_POSTGRES_URL")
				if url == "" {
					t.Skip("opt-in PostgreSQL")
				}
				b, err = NewPostgresTeam(ctx, url, "tags_"+uuid.NewString()[:8])
			case "mongodb":
				url := os.Getenv("RUNLOOM_TEST_MONGODB_URL")
				if url == "" {
					t.Skip("opt-in MongoDB")
				}
				b, err = NewMongoTeam(ctx, url, "runloom_tags_tests", uuid.NewString()+"_")
			}
			require.NoError(t, err)
			defer b.Close(ctx)
			for i := 0; i < 205; i++ {
				m := &model.ExecutionMetadata{OrgID: "org-one", TeamID: "team-one", ProjectID: "project-common", DefinitionID: "sample", DefinitionVersion: 12, Source: "manual", IsTest: false, SnapshotID: "snapshot", RootExecutionID: fmt.Sprintf("run-%03d", i)}
				if i == 0 {
					m.ProjectID = "special.%_[]"
					m.IsTest = true
					m.Source = "draft_test"
					m.DefinitionVersion = 0
				}
				_, err = b.RecordRunStart(RunRecord{WorkflowID: fmt.Sprintf("run-%03d", i), DefinitionID: "sample", TemporalStatus: "completed", Tags: []string{"billing", "east", "priority"}, Metadata: m, Input: map[string]any{"hidden": "not-searchable-payload"}, CreatedAt: time.Date(2026, 1, 1, 0, i, 0, 0, time.UTC).Format(time.RFC3339Nano)})
				require.NoError(t, err)
			}
			_, err = b.RecordRunStart(RunRecord{WorkflowID: "legacy", DefinitionID: "legacy", TemporalStatus: "completed"})
			require.NoError(t, err)
			find := func(f RunFilter) []RunRecord {
				f.Limit = 200
				rows, err := b.SearchRuns(ctx, f)
				require.NoError(t, err)
				return rows
			}
			require.Len(t, find(RunFilter{Search: "SPECIAL.%_[]"}), 1, "literal case-insensitive search reaches runs beyond latest 200")
			require.Len(t, find(RunFilter{TagKey: "project_id", TagValue: "special.%_[]"}), 1)
			require.Empty(t, find(RunFilter{TagKey: "project_id", TagValue: "SPECIAL.%_[]"}), "exact tags are case sensitive")
			require.Len(t, find(RunFilter{TagKey: "is_test", TagValue: "false"}), 200)
			require.Len(t, find(RunFilter{TagKey: "is_test", TagValue: "true"}), 1)
			require.Len(t, find(RunFilter{TagKey: "definition_version", TagValue: "0"}), 1)
			require.Len(t, find(RunFilter{Search: "rue"}), 1, "typed tag text supports substring search")
			require.Len(t, find(RunFilter{Search: "2"}), 200)
			require.Empty(t, find(RunFilter{Search: "not-searchable-payload"}))
			require.Empty(t, find(RunFilter{TagKey: "org_id", TagValue: "org-other"}))
			require.Empty(t, find(RunFilter{Search: "special", TagKey: "source", TagValue: "manual"}))
			// Match get_run using current project assignments, including legacy
			// records without project metadata. Filter before applying the page size.
			catalog := ProjectCatalog{WorkflowProjects: map[string]string{"sample": "moved"}}
			f := RunFilter{}
			f.ScopeToProject(catalog, DefaultProjectID)
			legacy := find(f)
			require.Len(t, legacy, 1)
			require.Equal(t, "legacy", legacy[0].WorkflowID)
			f.ScopeToProject(catalog, "moved")
			require.Len(t, find(f), 200)
			f.ScopeToProject(catalog, "empty")
			require.Empty(t, find(f))
			f.ScopeToProject(ProjectCatalog{}, DefaultProjectID)
			require.Len(t, find(f), 200)
			first := find(RunFilter{TagKey: "project_id", TagValue: "project-common"})
			second := find(RunFilter{TagKey: "project_id", TagValue: "project-common", Offset: 200})
			require.Len(t, first, 200)
			require.Equal(t, []string{"billing", "east", "priority"}, first[0].Tags)
			stored, err := b.GetRun(first[0].WorkflowID)
			require.NoError(t, err)
			require.Equal(t, first[0].Tags, stored.Tags)
			require.Len(t, second, 4)
			ids := map[string]bool{}
			for _, r := range append(first, second...) {
				require.False(t, ids[r.WorkflowID])
				ids[r.WorkflowID] = true
			}
			require.Len(t, find(RunFilter{Search: "legacy"}), 1)
			for _, f := range []RunFilter{{TagKey: "input", TagValue: "secret"}, {TagKey: "is_test", TagValue: "yes"}, {TagKey: "definition_version", TagValue: "1 OR 1=1"}, {TagKey: "source"}, {Offset: -1}, {TagKey: "source'", TagValue: "x"}} {
				f.Limit = 200
				_, err := b.SearchRuns(ctx, f)
				require.Error(t, err)
			}
		})
	}
}

// Run history filters: every store must return exactly the runs a brute-force check finds, in
// newest-first order, across cursor pages, with run state encrypted at rest.
func TestRunHistoryFilters(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(key, []byte(strings.Repeat("k", 32)), 0600))
	t.Setenv("RUNLOOM_SECRETS_KEY_FILE", key)
	type spec struct {
		id, definition, temporal, sub, trigger string
		metadata                               *model.ExecutionMetadata
		stateTest                              bool
		created                                time.Time
	}
	temporals := []string{"completed", "failed", "running", "timedout", "running", "canceled"}
	subs := []string{"paused", "waiting_signal", "running", ""}
	specs := []spec{}
	for i := 0; i < 60; i++ {
		s := spec{
			id: fmt.Sprintf("run-%02d", i), definition: []string{"intake", "payoff", "lien"}[i%3], temporal: temporals[i%6],
			trigger: "manual", created: time.Date(2026, 10, 1+i/20, 9, i/2, 0, 0, time.UTC),
		}
		if i == 3 {
			s.temporal = "timed_out" // Historical spelling beside newer timedout runs.
		}
		if s.temporal == "running" {
			s.sub = subs[(i/6)%4]
		}
		if i%7 == 0 {
			s.trigger = "draft_test"
		}
		if i%5 == 0 {
			s.stateTest = i%10 == 0 // legacy run: no metadata, test flag only in its encrypted state
		} else {
			s.metadata = &model.ExecutionMetadata{DefinitionID: s.definition, Source: "manual", IsTest: i%4 == 1}
		}
		specs = append(specs, s)
	}
	displayed := func(s spec) string {
		if s.temporal == "timed_out" {
			return "timedout"
		}
		if s.temporal == "running" && s.sub != "" {
			return s.sub
		}
		return s.temporal
	}
	isTest := func(s spec) bool {
		return s.metadata != nil && s.metadata.IsTest || s.trigger == "draft_test" || s.stateTest
	}
	filters := []RunFilter{
		{}, {DefinitionID: "payoff"}, {Status: "paused"}, {Status: "running"}, {Status: "completed"}, {Status: "timedout"}, {Status: "timed_out"}, {Status: "waiting_signal", DefinitionID: "lien"},
		{RunType: "test"}, {RunType: "other"}, {From: "2026-10-02"}, {To: "2026-10-01"}, {From: "2026-10-02", To: "2026-10-02", RunType: "other"},
		{Status: "failed", RunType: "test"}, {Search: "payoff", Status: "paused"}, {TagKey: "source", TagValue: "manual", RunType: "test"}, {Status: "nothing"},
	}
	expected := func(f RunFilter) []spec {
		if f.Status == "timed_out" {
			f.Status = "timedout"
		}
		out := []spec{}
		for _, s := range specs {
			day := s.created.Format(time.DateOnly)
			if f.DefinitionID != "" && s.definition != f.DefinitionID || f.Status != "" && displayed(s) != f.Status ||
				f.RunType != "" && isTest(s) != (f.RunType == "test") || f.From != "" && day < f.From || f.To != "" && day > f.To ||
				f.Search != "" && !strings.Contains(s.id+s.definition, f.Search) && (s.metadata == nil || s.metadata.DefinitionID != f.Search) ||
				f.TagKey != "" && s.metadata == nil {
				continue
			}
			out = append(out, s)
		}
		sort.Slice(out, func(i, j int) bool {
			if out[i].created.Equal(out[j].created) {
				return out[i].id > out[j].id
			}
			return out[i].created.After(out[j].created)
		})
		return out
	}
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			var b Backend
			var err error
			switch driver {
			case "file":
				b, err = New(t.TempDir())
			case "postgres":
				url := os.Getenv("RUNLOOM_TEST_POSTGRES_URL")
				if url == "" {
					t.Skip("opt-in PostgreSQL")
				}
				b, err = NewPostgresTeam(ctx, url, "history_"+uuid.NewString()[:8])
			case "mongodb":
				url := os.Getenv("RUNLOOM_TEST_MONGODB_URL")
				if url == "" {
					t.Skip("opt-in MongoDB")
				}
				b, err = NewMongoTeam(ctx, url, "runloom_history_tests", uuid.NewString()+"_")
			}
			require.NoError(t, err)
			defer b.Close(ctx)
			for _, s := range specs {
				_, err = b.RecordRunStart(RunRecord{WorkflowID: s.id, DefinitionID: s.definition, TriggerType: s.trigger, TemporalStatus: "running", Metadata: s.metadata, Input: map[string]any{}, CreatedAt: s.created.Format(time.RFC3339Nano)})
				require.NoError(t, err)
				_, err = b.UpdateRun(s.id, s.temporal, &model.RunState{Status: s.sub, IsTest: s.stateTest})
				require.NoError(t, err)
			}
			for _, scan := range []int{5000, 7} {
				maxRunScan = scan
				for _, f := range filters {
					want := []string{}
					counts := RunCounts{}
					for _, s := range expected(f) {
						want = append(want, s.id)
						switch s.temporal {
						case "completed":
							counts.Completed++
						case "running":
							counts.Open++
						case "failed", "timedout", "timed_out":
							counts.Failed++
						}
						counts.Total++
					}
					got := []string{}
					f.Limit = 4
					for pages := 0; ; pages++ {
						require.Less(t, pages, 100, "cursor paging must end")
						page, err := b.SearchRunPage(ctx, f)
						require.NoError(t, err)
						require.LessOrEqual(t, len(page.Runs), 4)
						for _, r := range page.Runs {
							got = append(got, r.WorkflowID)
						}
						if page.Next == nil {
							break
						}
						cursor, err := DecodeRunCursor(page.Next.Encode())
						require.NoError(t, err)
						f.Cursor = cursor
					}
					require.Equal(t, want, got, "filter %+v, scan %d", f, scan)
					total, err := b.CountRuns(ctx, f)
					require.NoError(t, err)
					if total.Capped {
						require.LessOrEqual(t, total.Total, counts.Total, "capped counts are lower bounds")
					} else {
						require.Equal(t, counts, total, "counts for %+v, scan %d", f, scan)
					}
				}
			}
			maxRunScan = 5000
			for _, f := range []RunFilter{{Status: "Paused"}, {RunType: "both"}, {From: "10/01/2026"}, {Status: "paused", Offset: 4}, {Cursor: &RunCursor{WorkflowID: "x"}, Offset: 4}} {
				f.Limit = 4
				_, err := b.SearchRunPage(ctx, f)
				require.Error(t, err, "%+v", f)
			}
			_, err = DecodeRunCursor("not-a-cursor")
			require.Error(t, err)
		})
	}
}

// Sparse status matches must not cause the final batch to exceed the scan budget.
// The cursor must resume at the first unchecked row.
func TestRunHistoryScanBudget(t *testing.T) {
	scanned := 0
	fetch := func(after *RunCursor, offset, limit int) ([]RunRecord, error) {
		if scanned > 0 {
			require.NotNil(t, after)
			require.Equal(t, fmt.Sprint(scanned), after.WorkflowID)
		}
		var rows []RunRecord
		for i := 0; i < limit; i++ {
			scanned++
			status := "running"
			if scanned == maxRunScan+1 {
				status = "completed"
			}
			rows = append(rows, RunRecord{WorkflowID: fmt.Sprint(scanned), TemporalStatus: status})
		}
		return rows, nil
	}
	f := RunFilter{Limit: 10, Status: "completed"}
	page, err := pageRuns(t.Context(), f, fetch)
	require.NoError(t, err)
	require.Equal(t, maxRunScan, scanned)
	require.Empty(t, page.Runs)
	require.NotNil(t, page.Next)
	f.Cursor = page.Next
	page, err = pageRuns(t.Context(), f, fetch)
	require.NoError(t, err)
	require.Len(t, page.Runs, 1)
	require.Equal(t, fmt.Sprint(maxRunScan+1), page.Runs[0].WorkflowID)
}

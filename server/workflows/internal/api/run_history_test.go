package api

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/store"
	"github.com/stretchr/testify/require"
)

// Run history pages by cursor with server-side filters and reads totals from run-counts.
func TestRunHistoryAPI(t *testing.T) {
	b, err := store.New(t.TempDir())
	require.NoError(t, err)
	for i := 0; i < 25; i++ {
		id := fmt.Sprintf("run-%02d", i)
		status := []string{"completed", "failed", "running"}[i%3]
		_, err = b.RecordRunStart(store.RunRecord{WorkflowID: id, DefinitionID: "intake", TriggerType: "manual", TemporalStatus: "running", Input: map[string]any{}, CreatedAt: time.Date(2026, 10, 1, 9, i, 0, 0, time.UTC).Format(time.RFC3339Nano)})
		require.NoError(t, err)
		sub := ""
		if i%6 == 2 {
			sub = "paused"
		}
		_, err = b.UpdateRun(id, status, &model.RunState{Status: sub})
		require.NoError(t, err)
	}
	s := New(b, &childTestClient{}, "test")
	defer s.Close()
	get := func(path string, code int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("X-Runloom-Team", "team")
		r.Header.Set("X-Runloom-Actor", "viewer")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		require.Equal(t, code, w.Code, w.Body.String())
		return w
	}
	ids := func(w *httptest.ResponseRecorder) []string {
		var runs []store.RunRecord
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &runs))
		out := []string{}
		for _, r := range runs {
			out = append(out, r.WorkflowID)
		}
		return out
	}

	// Unfiltered: 10, 10 and 5 runs, then no cursor.
	seen := []string{}
	cursor := ""
	for _, size := range []int{10, 10, 5} {
		w := get("/api/v1/studio/runs?limit=10&cursor="+cursor, 200)
		page := ids(w)
		require.Len(t, page, size)
		seen = append(seen, page...)
		cursor = w.Header().Get("X-Runloom-Next-Cursor")
	}
	require.Empty(t, cursor)
	require.Equal(t, "run-24", seen[0])
	require.Equal(t, "run-00", seen[24])

	// paused is a running run's encrypted sub-status: runs 2, 8, 14, 20 (i%6 == 2).
	w := get("/api/v1/studio/runs?limit=3&status=paused", 200)
	require.Equal(t, []string{"run-20", "run-14", "run-08"}, ids(w))
	w = get("/api/v1/studio/runs?limit=3&status=paused&cursor="+w.Header().Get("X-Runloom-Next-Cursor"), 200)
	require.Equal(t, []string{"run-02"}, ids(w))
	require.Empty(t, w.Header().Get("X-Runloom-Next-Cursor"))

	var counts store.RunCounts
	require.NoError(t, json.Unmarshal(get("/api/v1/studio/run-counts?definition_id=intake", 200).Body.Bytes(), &counts))
	require.Equal(t, store.RunCounts{Total: 25, Completed: 9, Open: 8, Failed: 8}, counts)
	require.NoError(t, json.Unmarshal(get("/api/v1/studio/run-counts?status=paused", 200).Body.Bytes(), &counts))
	require.Equal(t, store.RunCounts{Total: 4, Open: 4}, counts)

	for _, path := range []string{
		"/api/v1/studio/runs?status=PAUSED", "/api/v1/studio/runs?run_type=all", "/api/v1/studio/runs?from=2026-13-01",
		"/api/v1/studio/runs?cursor=bad", "/api/v1/studio/runs?status=paused&offset=10", "/api/v1/studio/run-counts?cursor=bad",
		"/api/v1/studio/run-counts?offset=10",
	} {
		get(path, 400)
	}
}

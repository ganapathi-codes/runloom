package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const MaxRunOffset = 1000000

// RunFilter searches non-sensitive execution metadata, never payloads.
// Stores are already team scoped; these filters cannot broaden authorization.
type RunFilter struct {
	Search, TagKey, TagValue string
	// DefinitionID, Status, RunType ("test" or "other") and From/To (UTC days, YYYY-MM-DD,
	// inclusive) are the Studio Run history filters. Status is the displayed status: the Temporal
	// status, or a running run's own state status (paused, waiting_signal…).
	DefinitionID, Status, RunType, From, To string
	// Cursor continues after the last run of the previous page. Offset is the older paging; it
	// cannot be combined with Cursor, Status or RunType.
	Cursor             *RunCursor
	Limit, Offset      int
	definitions        []string
	excludeDefinitions bool
}

// ScopeToProject applies the same current assignment as ProjectCatalog.WorkflowProject
// before pagination. Runs can predate a project move or have no project metadata.
func (f *RunFilter) ScopeToProject(c ProjectCatalog, project string) {
	f.definitions = []string{}
	// Workflows without an explicit assignment belong to General.
	f.excludeDefinitions = project == DefaultProjectID
	for id := range c.WorkflowProjects {
		if (c.WorkflowProject(id) == project) != f.excludeDefinitions {
			f.definitions = append(f.definitions, id)
		}
	}
	slices.Sort(f.definitions)
}

// RunCursor is a position in newest-first order (created_at DESC, workflow_id DESC).
type RunCursor struct{ CreatedAt, WorkflowID string }

// RunPage holds one page of matching runs; Next is set while older matches may remain.
type RunPage struct {
	Runs []RunRecord
	Next *RunCursor
}

// RunCounts are totals for every run matching a filter. Capped means checking encrypted run
// state stopped at maxRunScan runs, so the counts are lower bounds.
type RunCounts struct {
	Total     int  `json:"total"`
	Completed int  `json:"completed"`
	Open      int  `json:"open"`
	Failed    int  `json:"failed"`
	Capped    bool `json:"capped"`
}

// Run state is encrypted at rest, so a running run's sub-status (and the legacy state.is_test)
// is checked after decryption. maxRunScan bounds the runs one request checks that way.
var maxRunScan = 5000

var (
	runTagKeys   = []string{"namespace", "org_id", "team_id", "project_id", "definition_id", "definition_version", "is_test", "source", "root_execution_id", "snapshot_id"}
	testTriggers = []string{"draft_test", "child_test"}
	statusToken  = regexp.MustCompile(`^[a-z_]{1,64}$`)
)

func (c RunCursor) Encode() string {
	raw, _ := json.Marshal([]string{c.CreatedAt, c.WorkflowID})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func DecodeRunCursor(value string) (*RunCursor, error) {
	invalid := errors.New("invalid run cursor")
	raw, err := base64.RawURLEncoding.DecodeString(value)
	var parts []string
	if err != nil || len(value) > 1024 || json.Unmarshal(raw, &parts) != nil || len(parts) != 2 || parts[1] == "" {
		return nil, invalid
	}
	if _, err := time.Parse(time.RFC3339Nano, parts[0]); err != nil && parts[0] != "" {
		return nil, invalid
	}
	return &RunCursor{CreatedAt: parts[0], WorkflowID: parts[1]}, nil
}

func cursorOf(r RunRecord) *RunCursor {
	return &RunCursor{CreatedAt: r.CreatedAt, WorkflowID: r.WorkflowID}
}

func (f RunFilter) Validate() error {
	if f.Limit < 1 || f.Limit > 200 || f.Offset < 0 || f.Offset > MaxRunOffset || len(f.Search) > 256 || len(f.TagValue) > 256 || len(f.DefinitionID) > 256 {
		return errors.New("invalid run search: limit 1–200, offset 0–1000000, search, tag value and definition_id at most 256 bytes")
	}
	if f.Offset > 0 && (f.Cursor != nil || f.Status != "" || f.RunType != "") {
		return errors.New("offset cannot be combined with cursor, status or run_type; page with cursor")
	}
	if f.Status != "" && !statusToken.MatchString(f.Status) {
		return errors.New("status must be lowercase letters and underscores")
	}
	if f.RunType != "" && f.RunType != "test" && f.RunType != "other" {
		return errors.New("run_type must be test or other")
	}
	for _, day := range []string{f.From, f.To} {
		if _, err := time.Parse(time.DateOnly, day); day != "" && err != nil {
			return errors.New("from and to must be dates (YYYY-MM-DD)")
		}
	}
	if (f.TagKey == "") != (f.TagValue == "") {
		return errors.New("tag_key and tag_value must be supplied together")
	}
	if f.TagKey == "" {
		return nil
	}
	valid := false
	for _, key := range runTagKeys {
		valid = valid || key == f.TagKey
	}
	if !valid {
		return errors.New("unsupported run tag key")
	}
	if f.TagKey == "is_test" && f.TagValue != "true" && f.TagValue != "false" {
		return errors.New("is_test must be true or false")
	}
	if f.TagKey == "definition_version" {
		n, err := strconv.Atoi(f.TagValue)
		if err != nil || n < 0 || strconv.Itoa(n) != f.TagValue {
			return errors.New("definition_version must be a non-negative integer")
		}
	}
	return nil
}

// countFilter is the filter without paging, for CountRuns.
func (f RunFilter) countFilter() RunFilter {
	f.Limit, f.Offset, f.Cursor = 1, 0, nil
	return f
}

func runTags(r RunRecord) map[string]string {
	if r.Metadata == nil {
		return nil
	}
	m := r.Metadata
	return map[string]string{"namespace": m.Namespace, "org_id": m.OrgID, "team_id": m.TeamID, "project_id": m.ProjectID, "definition_id": m.DefinitionID, "definition_version": strconv.Itoa(m.DefinitionVersion), "is_test": strconv.FormatBool(m.IsTest), "source": m.Source, "root_execution_id": m.RootExecutionID, "snapshot_id": m.SnapshotID}
}

// matches applies search and the exact tag (the file store; databases query them).
func (f RunFilter) matches(r RunRecord) bool {
	if f.definitions != nil {
		if _, listed := slices.BinarySearch(f.definitions, r.DefinitionID); listed == f.excludeDefinitions {
			return false
		}
	}
	tags := runTags(r)
	if f.TagKey != "" && tags[f.TagKey] != f.TagValue {
		return false
	}
	q := strings.ToLower(f.Search)
	if q == "" || strings.Contains(strings.ToLower(r.WorkflowID), q) || strings.Contains(strings.ToLower(r.DefinitionID), q) {
		return true
	}
	for _, v := range tags {
		if strings.Contains(strings.ToLower(v), q) {
			return true
		}
	}
	return false
}

// Older runs stored timed_out. Keep the stored record intact and accept either
// spelling for both the displayed status and incoming filters.
func historyStatus(status string) string {
	if status == "timed_out" {
		return "timedout"
	}
	return status
}

// RunStatus is the status Run history shows; it matches runStatus in the Studio.
func RunStatus(r RunRecord) string {
	if r.TemporalStatus == "running" && r.State != nil && r.State.Status != "" {
		return historyStatus(r.State.Status)
	}
	return historyStatus(r.TemporalStatus)
}

// RunIsTest matches isTest in the Studio.
func RunIsTest(r RunRecord) bool {
	return r.Metadata != nil && r.Metadata.IsTest || r.TriggerType == testTriggers[0] || r.TriggerType == testTriggers[1] || r.State != nil && r.State.IsTest
}

// days returns From's midnight and the midnight after To, in UTC.
func (f RunFilter) days() (time.Time, time.Time) {
	from, _ := time.Parse(time.DateOnly, f.From)
	to, _ := time.Parse(time.DateOnly, f.To)
	return from, to.AddDate(0, 0, 1)
}

// matchesFields is the exact check of the Run history filters on a decrypted run.
func (f RunFilter) matchesFields(r RunRecord) bool {
	if f.DefinitionID != "" && r.DefinitionID != f.DefinitionID ||
		f.Status != "" && RunStatus(r) != historyStatus(f.Status) ||
		f.RunType != "" && RunIsTest(r) != (f.RunType == "test") {
		return false
	}
	if f.From == "" && f.To == "" {
		return true
	}
	created, err := time.Parse(time.RFC3339Nano, r.CreatedAt)
	from, to := f.days()
	return err == nil && (f.From == "" || !created.Before(from)) && (f.To == "" || created.Before(to))
}

// The databases narrow runs with plain columns, then matchesFields checks what is encrypted.
// candidates: every run that may match; exact: runs whose plain columns settle the match;
// checked: the rest, which need their decrypted state.
type runQuery int

const (
	runCandidates runQuery = iota
	runExact
	runChecked
)

type runFetch func(after *RunCursor, offset, limit int) ([]RunRecord, error)

// pageRuns reads candidates newest first after the cursor and keeps exact matches, up to
// f.Limit. It reads one past the page to know whether more remain.
func pageRuns(ctx context.Context, f RunFilter, fetch runFetch) (RunPage, error) {
	page := RunPage{Runs: []RunRecord{}}
	if f.Offset > 0 {
		rows, err := fetch(nil, f.Offset, f.Limit)
		if err == nil {
			page.Runs = rows
		}
		return page, err
	}
	after, batch := f.Cursor, f.Limit+1
	for scanned := 0; scanned < maxRunScan; {
		if err := ctx.Err(); err != nil {
			return page, err
		}
		batch = min(batch, maxRunScan-scanned)
		rows, err := fetch(after, 0, batch)
		if err != nil {
			return page, err
		}
		for _, r := range rows {
			scanned++
			if f.matchesFields(r) {
				if len(page.Runs) == f.Limit {
					page.Next = cursorOf(page.Runs[f.Limit-1])
					return page, nil
				}
				page.Runs = append(page.Runs, r)
			}
			after = cursorOf(r)
		}
		if len(rows) < batch {
			return page, nil
		}
		batch = min(batch*4, 500)
	}
	page.Next = after
	return page, nil
}

func (c *RunCounts) add(r RunRecord) {
	c.Total++
	switch r.TemporalStatus {
	case "completed":
		c.Completed++
	case "running":
		c.Open++
	case "failed", "timedout", "timed_out":
		c.Failed++
	}
}

// countRuns adds the database count of runs settled by plain columns to the decrypted check of
// the rest (running runs under a status filter, runs without metadata under a run type filter).
func countRuns(ctx context.Context, f RunFilter, exact func() (RunCounts, error), checked runFetch) (RunCounts, error) {
	counts, err := exact()
	if err != nil || f.Status == "" && f.RunType == "" {
		return counts, err
	}
	var after *RunCursor
	for scanned := 0; ; {
		if scanned >= maxRunScan {
			counts.Capped = true
			return counts, nil
		}
		if err := ctx.Err(); err != nil {
			return counts, err
		}
		batch := min(500, maxRunScan-scanned)
		rows, err := checked(after, 0, batch)
		if err != nil {
			return counts, err
		}
		for _, r := range rows {
			scanned++
			after = cursorOf(r)
			if f.matchesFields(r) {
				counts.add(r)
			}
		}
		if len(rows) < batch {
			return counts, nil
		}
	}
}

func (s *Store) SearchRuns(ctx context.Context, f RunFilter) ([]RunRecord, error) {
	page, err := s.SearchRunPage(ctx, f)
	return page.Runs, err
}

func (s *Store) fileRuns(ctx context.Context, f RunFilter) ([]RunRecord, error) {
	rows, err := s.ListRuns(int(^uint(0) >> 1))
	if err != nil {
		return nil, err
	}
	result := []RunRecord{}
	for _, r := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if f.matches(r) {
			result = append(result, r)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].CreatedAt == result[j].CreatedAt {
			return result[i].WorkflowID > result[j].WorkflowID
		}
		return result[i].CreatedAt > result[j].CreatedAt
	})
	return result, nil
}

func (s *Store) SearchRunPage(ctx context.Context, f RunFilter) (RunPage, error) {
	if err := f.Validate(); err != nil {
		return RunPage{}, err
	}
	rows, err := s.fileRuns(ctx, f)
	if err != nil {
		return RunPage{}, err
	}
	return pageRuns(ctx, f, func(after *RunCursor, offset, limit int) ([]RunRecord, error) {
		start := min(offset, len(rows))
		if after != nil {
			start = sort.Search(len(rows), func(i int) bool {
				r := rows[i]
				return r.CreatedAt < after.CreatedAt || r.CreatedAt == after.CreatedAt && r.WorkflowID < after.WorkflowID
			})
		}
		return rows[start:min(start+limit, len(rows))], nil
	})
}

func (s *Store) CountRuns(ctx context.Context, f RunFilter) (RunCounts, error) {
	f = f.countFilter()
	if err := f.Validate(); err != nil {
		return RunCounts{}, err
	}
	rows, err := s.fileRuns(ctx, f)
	counts := RunCounts{}
	for _, r := range rows {
		if f.matchesFields(r) {
			counts.add(r)
		}
	}
	return counts, err
}

func (f RunFilter) postgresWhere(query runQuery, after *RunCursor, args *[]any) string {
	arg := func(v any) string {
		*args = append(*args, v)
		return fmt.Sprintf("$%d", len(*args))
	}
	conditions := []string{"TRUE"}
	if f.definitions != nil {
		clause := "definition_id = ANY(" + arg(f.definitions) + ")"
		if f.excludeDefinitions {
			clause = "NOT (" + clause + ")"
		}
		conditions = append(conditions, clause)
	}
	if f.Search != "" {
		search := arg(strings.ToLower(f.Search))
		parts := []string{}
		for _, field := range append([]string{"workflow_id", "definition_id"}, runTagFields()...) {
			parts = append(parts, "strpos(lower(COALESCE("+field+",'')), "+search+") > 0")
		}
		conditions = append(conditions, "("+strings.Join(parts, " OR ")+")")
	}
	if f.TagKey != "" {
		conditions = append(conditions, fmt.Sprintf("metadata->>'%s' = %s", f.TagKey, arg(f.TagValue)))
	}
	if f.DefinitionID != "" {
		conditions = append(conditions, "definition_id = "+arg(f.DefinitionID))
	}
	from, to := f.days()
	if f.From != "" {
		conditions = append(conditions, "created_at >= "+arg(from))
	}
	if f.To != "" {
		conditions = append(conditions, "created_at < "+arg(to))
	}
	if after != nil && after.CreatedAt == "" {
		conditions = append(conditions, "FALSE")
	} else if after != nil {
		conditions = append(conditions, "(created_at, workflow_id) < ("+arg(after.CreatedAt)+"::timestamptz, "+arg(after.WorkflowID)+")")
	}
	exactStatus, checkStatus := "TRUE", "FALSE"
	if historyStatus(f.Status) == "timedout" {
		exactStatus, checkStatus = "temporal_status IN ('timedout', 'timed_out')", "temporal_status = 'running'"
	} else if f.Status != "" {
		exactStatus, checkStatus = "temporal_status <> 'running' AND temporal_status = "+arg(f.Status), "temporal_status = 'running'"
	}
	noMetadata := "(metadata IS NULL OR jsonb_typeof(metadata) = 'null')"
	test := "(COALESCE(metadata->>'is_test', '') = 'true' OR trigger_type IN ('draft_test', 'child_test'))"
	exactType, checkType := "TRUE", "FALSE"
	if f.RunType == "test" {
		exactType, checkType = "NOT "+noMetadata+" AND "+test, noMetadata
	} else if f.RunType == "other" {
		exactType, checkType = "NOT "+noMetadata+" AND NOT "+test, noMetadata
	}
	switch query {
	case runExact:
		conditions = append(conditions, "("+exactStatus+")", "("+exactType+")")
	default:
		conditions = append(conditions, "("+exactStatus+" OR "+checkStatus+")", "("+exactType+" OR "+checkType+")")
		if query == runChecked {
			conditions = append(conditions, "("+checkStatus+" OR "+checkType+")")
		}
	}
	return strings.Join(conditions, " AND ")
}

func runTagFields() []string {
	fields := []string{}
	for _, key := range runTagKeys {
		fields = append(fields, "metadata->>'"+key+"'")
	}
	return fields
}

func (s *PostgresStore) runRows(ctx context.Context, f RunFilter, query runQuery, after *RunCursor, offset, limit int) ([]RunRecord, error) {
	args := []any{}
	where := f.postgresWhere(query, after, &args)
	args = append(args, limit, offset)
	rows, err := s.db.QueryContext(ctx, `SELECT workflow_id, temporal_run_id, definition_id, definition_version, trigger_type, input, temporal_status, state, output, created_at, updated_at, completed_at, metadata, tags FROM runloom_runs WHERE `+where+fmt.Sprintf(" ORDER BY created_at DESC, workflow_id DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args)), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []RunRecord{}
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

func (s *PostgresStore) SearchRuns(ctx context.Context, f RunFilter) ([]RunRecord, error) {
	page, err := s.SearchRunPage(ctx, f)
	return page.Runs, err
}

func (s *PostgresStore) SearchRunPage(ctx context.Context, f RunFilter) (RunPage, error) {
	if err := f.Validate(); err != nil {
		return RunPage{}, err
	}
	return pageRuns(ctx, f, func(after *RunCursor, offset, limit int) ([]RunRecord, error) {
		return s.runRows(ctx, f, runCandidates, after, offset, limit)
	})
}

func (s *PostgresStore) CountRuns(ctx context.Context, f RunFilter) (RunCounts, error) {
	f = f.countFilter()
	if err := f.Validate(); err != nil {
		return RunCounts{}, err
	}
	return countRuns(ctx, f, func() (RunCounts, error) {
		args := []any{}
		where := f.postgresWhere(runExact, nil, &args)
		var c RunCounts
		err := s.db.QueryRowContext(ctx, `SELECT count(*), count(*) FILTER (WHERE temporal_status = 'completed'), count(*) FILTER (WHERE temporal_status = 'running'), count(*) FILTER (WHERE temporal_status IN ('failed', 'timedout', 'timed_out')) FROM runloom_runs WHERE `+where, args...).Scan(&c.Total, &c.Completed, &c.Open, &c.Failed)
		return c, err
	}, func(after *RunCursor, offset, limit int) ([]RunRecord, error) {
		return s.runRows(ctx, f, runChecked, after, offset, limit)
	})
}

func (f RunFilter) mongoFilter(query runQuery, after *RunCursor) bson.M {
	and := bson.A{}
	if f.definitions != nil {
		op := "$in"
		if f.excludeDefinitions {
			op = "$nin"
		}
		and = append(and, bson.M{"definition_id": bson.M{op: f.definitions}})
	}
	if f.Search != "" {
		pattern := bson.Regex{Pattern: regexp.QuoteMeta(f.Search), Options: "i"}
		parts := bson.A{bson.M{"workflow_id": pattern}, bson.M{"definition_id": pattern}}
		for _, key := range runTagKeys {
			if key == "definition_version" || key == "is_test" {
				parts = append(parts, bson.M{"$expr": bson.M{"$regexMatch": bson.M{"input": bson.M{"$convert": bson.M{"input": "$metadata." + key, "to": "string", "onNull": "", "onError": ""}}, "regex": regexp.QuoteMeta(f.Search), "options": "i"}}})
			} else {
				parts = append(parts, bson.M{"metadata." + key: pattern})
			}
		}
		and = append(and, bson.M{"$or": parts})
	}
	if f.TagKey != "" {
		var value any = f.TagValue
		if f.TagKey == "is_test" {
			value = f.TagValue == "true"
		}
		if f.TagKey == "definition_version" {
			value, _ = strconv.Atoi(f.TagValue)
		}
		and = append(and, bson.M{"metadata." + f.TagKey: value})
	}
	if f.DefinitionID != "" {
		and = append(and, bson.M{"definition_id": f.DefinitionID})
	}
	// created_at is an RFC 3339 UTC string here: a day prefix bounds it, matchesFields is exact.
	from, to := f.days()
	if f.From != "" {
		and = append(and, bson.M{"created_at": bson.M{"$gte": from.Format(time.DateOnly)}})
	}
	if f.To != "" {
		and = append(and, bson.M{"created_at": bson.M{"$lt": to.Format(time.DateOnly)}})
	}
	if after != nil {
		and = append(and, bson.M{"$or": bson.A{bson.M{"created_at": bson.M{"$lt": after.CreatedAt}}, bson.M{"created_at": after.CreatedAt, "workflow_id": bson.M{"$lt": after.WorkflowID}}}})
	}
	never := bson.M{"_id": bson.M{"$exists": false}}
	exactStatus, checkStatus := bson.M{}, never
	if historyStatus(f.Status) == "timedout" {
		exactStatus, checkStatus = bson.M{"temporal_status": bson.M{"$in": []string{"timedout", "timed_out"}}}, bson.M{"temporal_status": "running"}
	} else if f.Status != "" {
		exactStatus, checkStatus = bson.M{"temporal_status": bson.M{"$eq": f.Status, "$ne": "running"}}, bson.M{"temporal_status": "running"}
	}
	test := bson.A{bson.M{"metadata.is_test": true}, bson.M{"trigger_type": bson.M{"$in": testTriggers}}}
	hasMetadata := bson.M{"metadata": bson.M{"$ne": nil}}
	exactType, checkType := bson.M{}, never
	if f.RunType == "test" {
		exactType, checkType = bson.M{"$and": bson.A{hasMetadata, bson.M{"$or": test}}}, bson.M{"metadata": nil}
	} else if f.RunType == "other" {
		exactType, checkType = bson.M{"$and": bson.A{hasMetadata, bson.M{"$nor": test}}}, bson.M{"metadata": nil}
	}
	switch query {
	case runExact:
		and = append(and, exactStatus, exactType)
	default:
		and = append(and, bson.M{"$or": bson.A{exactStatus, checkStatus}}, bson.M{"$or": bson.A{exactType, checkType}})
		if query == runChecked {
			and = append(and, bson.M{"$or": bson.A{checkStatus, checkType}})
		}
	}
	return bson.M{"$and": and}
}

func (s *MongoStore) runRows(ctx context.Context, f RunFilter, query runQuery, after *RunCursor, offset, limit int) ([]RunRecord, error) {
	find := options.Find().SetSort(bson.D{{Key: "created_at", Value: -1}, {Key: "workflow_id", Value: -1}}).SetLimit(int64(limit))
	if offset > 0 {
		find.SetSkip(int64(offset))
	}
	cursor, err := s.runs.Find(ctx, f.mongoFilter(query, after), find)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	result := []RunRecord{}
	for cursor.Next(ctx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		var r RunRecord
		if err := readProtectedRun(doc, &r); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, cursor.Err()
}

func (s *MongoStore) SearchRuns(ctx context.Context, f RunFilter) ([]RunRecord, error) {
	page, err := s.SearchRunPage(ctx, f)
	return page.Runs, err
}

func (s *MongoStore) SearchRunPage(ctx context.Context, f RunFilter) (RunPage, error) {
	if err := f.Validate(); err != nil {
		return RunPage{}, err
	}
	return pageRuns(ctx, f, func(after *RunCursor, offset, limit int) ([]RunRecord, error) {
		return s.runRows(ctx, f, runCandidates, after, offset, limit)
	})
}

func (s *MongoStore) CountRuns(ctx context.Context, f RunFilter) (RunCounts, error) {
	f = f.countFilter()
	if err := f.Validate(); err != nil {
		return RunCounts{}, err
	}
	return countRuns(ctx, f, func() (RunCounts, error) {
		is := func(statuses ...string) bson.M {
			return bson.M{"$sum": bson.M{"$cond": bson.A{bson.M{"$in": bson.A{"$temporal_status", statuses}}, 1, 0}}}
		}
		cursor, err := s.runs.Aggregate(ctx, bson.A{
			bson.M{"$match": f.mongoFilter(runExact, nil)},
			bson.M{"$group": bson.M{"_id": nil, "total": bson.M{"$sum": 1}, "completed": is("completed"), "open": is("running"), "failed": is("failed", "timedout", "timed_out")}},
		})
		if err != nil {
			return RunCounts{}, err
		}
		defer cursor.Close(ctx)
		var c RunCounts
		if cursor.Next(ctx) {
			err = cursor.Decode(&c)
		}
		if err == nil {
			err = cursor.Err()
		}
		return c, err
	}, func(after *RunCursor, offset, limit int) ([]RunRecord, error) {
		return s.runRows(ctx, f, runChecked, after, offset, limit)
	})
}

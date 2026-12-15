package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	runloomauth "github.com/itsneel/runloom/sdk/go-auth"
	"github.com/itsneel/runloom/workflows/internal/consumer"
	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/mcp"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/store"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"golang.org/x/sync/errgroup"
)

type consumerError struct {
	Status        int
	Code, Message string
}

func (e *consumerError) Error() string              { return e.Message }
func cerror(status int, code, message string) error { return &consumerError{status, code, message} }
func consumerFailure(w http.ResponseWriter, err error) {
	value := &consumerError{503, "unavailable", "Service unavailable; retry with the same idempotency key."}
	var known *consumerError
	if errors.As(err, &known) {
		value = known
	}
	if value.Status == 429 {
		w.Header().Set("Retry-After", "60")
	}
	if value.Status == 401 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="runloom-execution"`)
	}
	writeJSON(w, value.Status, map[string]any{"error": map[string]string{"code": value.Code, "message": value.Message}})
}
func (g *Gateway) reconcileInterval() time.Duration {
	if g.ConsumerReconcileInterval < 0 {
		return 0
	}
	if g.ConsumerReconcileInterval == 0 {
		return time.Second
	}
	return g.ConsumerReconcileInterval
}
func (g *Gateway) consumerRequest(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Pragma", "no-cache")
	if r.Method == "GET" && r.URL.Path == "/api/v1/openapi.json" {
		w.Header().Set("Content-Type", "application/json")
		w.Write(consumerOpenAPI)
		return
	}
	if g.ConsumerVerifier == nil || g.ConsumerStore == nil {
		consumerFailure(w, cerror(503, "not_configured", "Consumer execution is not configured."))
		return
	}
	token, tokenErr := runloomauth.Bearer(r)
	if tokenErr != nil {
		consumerFailure(w, cerror(401, "unauthorized", "Service account access token required."))
		return
	}
	timeout := 20 * time.Second
	if isCallbackRoute(r.Method, strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v1/"), "/")) {
		timeout = 5 * time.Minute
		controller := http.NewResponseController(w)
		_ = controller.SetReadDeadline(time.Now().Add(timeout))
		_ = controller.SetWriteDeadline(time.Now().Add(timeout))
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	r = r.WithContext(ctx)
	identity, err := g.ConsumerVerifier.Verify(ctx, token)
	if err != nil {
		consumerFailure(w, cerror(401, "unauthorized", "Invalid consumer access token."))
		return
	}
	directory, _, err := g.Directory.Repo.Read(ctx)
	if err != nil {
		consumerFailure(w, err)
		return
	}
	a, ok := directory.ServiceAccounts[identity.ClientID]
	if !ok || a.Status != "active" || a.Subject != identity.Subject || a.Generation != identity.Generation {
		consumerFailure(w, cerror(401, "revoked", "Service account is inactive or credentials have been rotated."))
		return
	}
	// A request cannot choose another team or impersonate a human actor.
	if team := r.Header.Get("X-Runloom-Team"); team != "" && team != a.TeamID {
		consumerFailure(w, cerror(403, "forbidden", "Service account belongs to another team."))
		return
	}
	r.Header.Set("X-Runloom-Team", a.TeamID)
	r.Header.Set("X-Runloom-Actor", "service-account:"+a.ClientID)
	g.serveAccountExecution(w, r, a, identity.Scopes)
}
func (g *Gateway) serveAccountExecution(w http.ResponseWriter, r *http.Request, a consumer.Account, scopes []string) {
	ctx := r.Context()
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
	parts := strings.Split(path, "/")
	scope := ""
	switch {
	case r.Method == "GET" && (path == "workflows" || strings.HasPrefix(path, "workflows/")):
		scope = "workflows:read"
	case path == "runs" && r.Method == "POST":
		scope = "runs:start"
	case r.Method == "GET" && (path == "runs" || strings.HasPrefix(path, "runs/")):
		scope = "runs:read"
	case isCallbackRoute(r.Method, parts):
		scope = "runs:callback"
	case r.Method == "POST" && len(parts) == 3 && parts[0] == "runs" && parts[2] == "cancel":
		scope = "runs:cancel"
	default:
		consumerFailure(w, cerror(404, "not_found", "Consumer endpoint not found."))
		return
	}
	if !slices.Contains(a.Scopes, scope) || !slices.Contains(scopes, scope) {
		consumerFailure(w, cerror(403, "insufficient_scope", "Required execution scope is not granted."))
		return
	}
	// Rate counters are updated atomically per account, independent of run admission.
	allowed, err := g.ConsumerStore.Hit(ctx, a.ClientID, time.Now().Unix()/60, a.RequestsPerMinute)
	if err != nil {
		consumerFailure(w, err)
		return
	}
	if !allowed {
		consumerFailure(w, cerror(429, "rate_limit", "Request quota exceeded."))
		return
	}
	tenant, err := g.tenant(ctx, a.TeamID)
	if err != nil {
		consumerFailure(w, err)
		return
	}
	tenant.server.auditRequest(w, r, "consumer:"+scope, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case scope == "workflows:read":
			err = g.consumerWorkflows(w, r, tenant.server, a, path)
		case path == "runs" && r.Method == "POST":
			err = g.consumerStart(w, r, tenant.server, a)
		case path == "runs":
			err = g.consumerRuns(w, r, tenant.server, a)
		default:
			err = g.consumerRun(w, r, tenant.server, a, parts, scope, scopes)
		}
		if err != nil {
			consumerFailure(w, err)
		}
	}))
}
func pageOptions(r *http.Request) (int, int64, error) {
	limit := 50
	var after int64
	var err error
	if s := r.URL.Query().Get("limit"); s != "" {
		limit, err = strconv.Atoi(s)
		if err != nil || limit < 1 || limit > 100 {
			return 0, 0, cerror(422, "invalid_pagination", "limit must be 1..100")
		}
	}
	if s := r.URL.Query().Get("after"); s != "" {
		after, err = strconv.ParseInt(s, 10, 64)
		if err != nil || after < 0 {
			return 0, 0, cerror(422, "invalid_pagination", "after must be a nonnegative cursor")
		}
	}
	return limit, after, nil
}

// Resolve team-wide coverage from the tenant's published catalog at request time.
func publishedGrants(s *Server, account consumer.Account) ([]consumer.Grant, error) {
	if !account.AllWorkflows {
		return slices.Clone(account.Grants), nil
	}
	items, err := s.modules.Catalog.List()
	if err != nil {
		return nil, err
	}
	grants := make([]consumer.Grant, 0, len(items))
	for _, item := range items {
		versions := item.PublishedVersions
		if account.AllowDraftRuns && item.HasDraft && item.DraftKind != "child" {
			versions = append(slices.Clone(versions), 0)
		}
		if len(versions) > 0 {
			grants = append(grants, consumer.Grant{DefinitionID: item.ID, Versions: versions, FullRunData: true})
		}
	}
	return grants, nil
}

func (g *Gateway) consumerWorkflows(w http.ResponseWriter, r *http.Request, s *Server, a consumer.Account, path string) error {
	limit, after, err := pageOptions(r)
	if err != nil {
		return err
	}
	selected := ""
	if path != "workflows" {
		selected = strings.TrimPrefix(path, "workflows/")
		if strings.Contains(selected, "/") {
			return cerror(404, "not_found", "Workflow not found.")
		}
	}
	retired, err := s.modules.Catalog.Retirements(r.Context())
	if err != nil {
		return err
	}
	items := []map[string]any{}
	var matched int64
	next := ""
	grants, err := publishedGrants(s, a)
	if err != nil {
		return err
	}
	sort.Slice(grants, func(i, j int) bool { return grants[i].DefinitionID < grants[j].DefinitionID })
scan:
	for _, grant := range grants {
		if _, ok := retired[grant.DefinitionID]; ok {
			continue
		}
		if selected != "" && selected != grant.DefinitionID {
			continue
		}
		versions := append([]int(nil), grant.Versions...)
		sort.Ints(versions)
		versions = slices.Compact(versions)
		for _, v := range versions {
			d, err := s.modules.Catalog.Get(grant.DefinitionID, &v)
			if err != nil {
				return err
			}
			if d.Kind == "child" {
				continue
			}
			if matched < after {
				matched++
				continue
			}
			if len(items) == limit {
				next = strconv.FormatInt(matched, 10)
				break scan
			}
			matched++
			items = append(items, map[string]any{"id": d.ID, "name": d.Name, "version": v, "input_schema": safeSchema(d.InputSchema), "full_run_data": grant.FullRunData, "exposed_input_fields": grant.InputFields, "exposed_output_fields": grant.OutputFields})
		}
	}
	if selected != "" && matched == 0 {
		return cerror(404, "not_found", "Workflow not found.")
	}
	writeJSON(w, 200, map[string]any{"items": items, "next_cursor": next})
	return nil
}
func safeSchema(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, val := range x {
			if k != "default" && k != "examples" {
				out[k] = safeSchema(val)
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = safeSchema(val)
		}
		return out
	}
	return v
}
func hashValue(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
func (g *Gateway) consumerStart(w http.ResponseWriter, r *http.Request, s *Server, a consumer.Account) error {
	var body struct {
		DefinitionID string         `json:"definition_id"`
		Version      *int           `json:"version"`
		Input        map[string]any `json:"input"`
		Tags         []string       `json:"tags,omitempty"`
	}
	if decodeJSON(w, r, &body) != nil || body.Version == nil {
		return cerror(422, "invalid_request", "Provide definition_id, an explicit workflow version and a JSON input object.")
	}
	version := *body.Version
	if len(body.Tags) > 3 {
		return cerror(422, "invalid_tags", "Provide at most three tags.")
	}
	for i, tag := range body.Tags {
		if strings.IndexFunc(tag, unicode.IsControl) >= 0 {
			return cerror(422, "invalid_tags", "Tags cannot contain control characters.")
		}
		tag = strings.TrimSpace(tag)
		if tag == "" || utf8.RuneCountInString(tag) > 64 || slices.Contains(body.Tags[:i], tag) {
			return cerror(422, "invalid_tags", "Each tag must be distinct and contain 1–64 characters.")
		}
		body.Tags[i] = tag
	}
	sort.Strings(body.Tags)
	if body.Input == nil {
		body.Input = map[string]any{}
	}
	if _, ok := a.Grant(body.DefinitionID, version); !ok {
		return cerror(403, "workflow_forbidden", "Workflow version is not granted.")
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 8 || len(key) > 200 || strings.TrimSpace(key) != key {
		return cerror(422, "idempotency_key_required", "Idempotency-Key must contain 8..200 characters.")
	}
	fingerprint, keyHash := hashValue(body), hashValue(key)
	id := a.TeamID + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+keyHash)).String()
	existing, found, err := g.ConsumerStore.Get(r.Context(), a.ClientID, id)
	if err != nil {
		return err
	}
	if !found {
		pruned, err := g.ConsumerStore.IsPruned(r.Context(), a.ClientID, id)
		if err != nil {
			return err
		}
		if pruned {
			return cerror(409, "idempotency_key_expired", "Idempotency key has expired after retention pruning.")
		}
	}
	if found && existing.Fingerprint != fingerprint {
		return cerror(409, "idempotency_conflict", "This key was already used for a different request.")
	}
	source := consumerTriggerType(version)
	// recordStart writes the run record and the workflow.started audit. Both writes are
	// idempotent, so a retry repairs either one after an earlier storage failure.
	recordStart := func(run consumer.Run, loadInput func() (model.RunInput, error)) error {
		if _, err := s.modules.Runs.GetRun(id); errors.Is(err, store.ErrNotFound) {
			input, err := loadInput()
			if err != nil {
				return err
			}
			_, err = s.modules.Runs.RecordRunStart(store.RunRecord{Tags: body.Tags, Metadata: input.Metadata, WorkflowID: id, TemporalRunID: run.TemporalRunID, DefinitionID: body.DefinitionID, DefinitionVersion: version, TriggerType: source, Input: input.Input, TemporalStatus: run.Status})
			if err != nil {
				if _, readErr := s.modules.Runs.GetRun(id); readErr != nil {
					return err
				}
			}
		} else if err != nil {
			return err
		}
		_, err := s.modules.Audits.AppendAudit(consumerStartAudit(id, body.DefinitionID, a.ClientID, version, requestActor(r, "service-account:"+a.ClientID)))
		return err
	}
	if found && existing.TemporalRunID != "" && consumer.Terminal(existing.Status) {
		err = recordStart(existing, func() (model.RunInput, error) {
			var stored model.RunInput
			_, err := g.ConsumerStore.Read(r.Context(), "payload_"+id, &stored)
			return stored, err
		})
		if err != nil {
			return err
		}
		w.Header().Set("Location", "/api/v1/runs/"+id)
		writeJSON(w, 202, map[string]any{"id": id, "definition_id": body.DefinitionID, "version": version, "status": existing.Status})
		return nil
	}
	if found && existing.TemporalRunID == "" && consumer.Terminal(existing.Status) {
		return cerror(409, "start_uncertain", "Start outcome is uncertain; operator review required.")
	}
	// A retry after a draft edit must use the snapshot from the original admission.
	var prepared model.RunInput
	haveSnapshot := false
	if version == 0 && found {
		_, err = g.ConsumerStore.Read(r.Context(), "payload_"+id, &prepared)
		if err != nil && !errors.Is(err, consumer.ErrNotFound) {
			return err
		}
		haveSnapshot = err == nil
	}
	if !haveSnapshot {
		prepared, err = s.prepareConsumerInput(r, body.DefinitionID, version, body.Input)
		if err == nil {
			tagRun(&prepared, id, source, version == 0)
		}
	} else {
		var retired map[string]time.Time
		retired, err = s.modules.Catalog.Retirements(r.Context())
		if err == nil {
			if _, ok := retired[body.DefinitionID]; ok {
				err = store.ErrRetired
			}
			for _, child := range prepared.Definitions {
				if _, ok := retired[child.ID]; ok {
					err = store.ErrRetired
					break
				}
			}
		}
	}
	if errors.Is(err, store.ErrRetired) {
		if found && existing.TemporalRunID != "" {
			writeJSON(w, 202, map[string]any{"id": id, "definition_id": body.DefinitionID, "version": version, "status": existing.Status})
			return nil
		}
		if pruned, pErr := g.ConsumerStore.IsPruned(r.Context(), a.ClientID, id); pErr != nil {
			return pErr
		} else if pruned {
			return cerror(409, "idempotency_key_expired", "Idempotency key has expired after retention pruning.")
		}
		return cerror(409, "workflow_retired", "The workflow or a pinned child is retired.")
	}
	if err != nil {
		return err
	}
	if prepared.Definition.RequiresCallbackFiles() && !slices.Contains(a.Scopes, "runs:callback") {
		return cerror(403, "insufficient_scope", "This workflow requires a service account granted runs:callback.")
	}
	candidate := consumer.Run{
		ID:           id,
		KeyHash:      keyHash,
		Fingerprint:  fingerprint,
		DefinitionID: body.DefinitionID,
		Version:      version,
		CreatedAt:    time.Now().UTC(),
		Status:       "pending",
		Tags:         body.Tags,
	}
	run, res, err := g.ConsumerStore.Reserve(r.Context(), a.ClientID, candidate, a.MaxConcurrentRuns)
	if err != nil {
		return err
	}
	if res == consumer.ReservationFull {
		claimed, err := g.reconcileConsumerQuotaCoalesced(r.Context(), s, a)
		if err != nil {
			return err
		}
		if !claimed {
			// Another replica recently claimed reconciliation for this account; pause briefly before retrying.
			select {
			case <-time.After(300 * time.Millisecond):
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}
		run, res, err = g.ConsumerStore.Reserve(r.Context(), a.ClientID, candidate, a.MaxConcurrentRuns)
		if err != nil {
			return err
		}
	}
	switch res {
	case consumer.ReservationExisting:
		if run.Fingerprint != fingerprint {
			return cerror(409, "idempotency_conflict", "This key was already used for a different request.")
		}
	case consumer.ReservationExpired:
		return cerror(409, "idempotency_key_expired", "Idempotency key has expired after retention pruning.")
	case consumer.ReservationFull:
		return cerror(429, "concurrency_limit", "Concurrent run quota exceeded.")
	}
	var input model.RunInput
	ensurePayload := func() error {
		if input.Definition.ID != "" {
			return nil
		}
		_, err := g.ConsumerStore.Read(r.Context(), "payload_"+id, &input)
		if errors.Is(err, consumer.ErrNotFound) {
			_, err = g.ConsumerStore.Swap(r.Context(), "payload_"+id, -1, prepared)
			if err != nil {
				return err
			}
			_, err = g.ConsumerStore.Read(r.Context(), "payload_"+id, &input)
		}
		return err
	}
	if run.TemporalRunID == "" && !consumer.Terminal(run.Status) {
		// Never resubmit an old ambiguous start after Temporal retention may expire.
		if !run.AttemptedAt.IsZero() && time.Since(run.AttemptedAt) > 5*time.Minute {
			return cerror(409, "start_uncertain", "Start outcome is uncertain. Inspect this run; do not use a new key without operator review.")
		}
		namespace := s.namespace
		if namespace == "" {
			namespace = g.TemporalNamespace
		}
		if namespace == "" {
			namespace = "default"
		}
		desc, err := s.temporal.WorkflowService().DescribeNamespace(r.Context(), &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
		if err != nil {
			return err
		}
		if desc.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration() < time.Hour {
			return cerror(503, "retention_unsafe", "Execution API requires Temporal retention of at least one hour.")
		}
		// Mark AttemptedAt before creating payload_<id> so ReleaseUnattempted can never
		// race with payload creation and leave an orphaned payload for a future reservation.
		run, err = g.ConsumerStore.Update(r.Context(), a.ClientID, id, func(current *consumer.Run) error {
			// Reconciliation may release this unattempted reservation and another request
			// may reserve the key with a different body; never start that run with this input.
			if current.Fingerprint != fingerprint {
				return cerror(409, "idempotency_conflict", "This key was already used for a different request.")
			}
			if current.AttemptedAt.IsZero() {
				current.AttemptedAt = time.Now().UTC()
			}
			return nil
		})
		if err != nil {
			return err
		}
		// Store immutable payload separately so the admission ledger stays bounded.
		// Insert-only CAS (rev -1) pins the winning snapshot permanently for this reservation;
		// concurrent retries observe that same snapshot even if a draft changes mid-flight.
		if err = ensurePayload(); err != nil {
			return err
		}
		if run.TemporalRunID == "" && !consumer.Terminal(run.Status) {
			if time.Since(run.AttemptedAt) > 5*time.Minute {
				return cerror(409, "start_uncertain", "Start outcome is uncertain; operator review required.")
			}
			started, startErr := s.temporal.ExecuteWorkflow(r.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: s.taskQueue, TypedSearchAttributes: input.Metadata.SearchAttributes(), WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL, WorkflowExecutionErrorWhenAlreadyStarted: true}, model.WorkflowType("RunloomWorkflow", input), input)
			if startErr != nil {
				var duplicate *serviceerror.WorkflowExecutionAlreadyStarted
				if !errors.As(startErr, &duplicate) {
					return startErr
				}
				run.TemporalRunID = duplicate.RunId
			} else {
				run.TemporalRunID = started.GetRunID()
			}
			if run.TemporalRunID == "" {
				return fmt.Errorf("missing Temporal run identity")
			}
			temporalID := run.TemporalRunID
			run, err = g.ConsumerStore.Update(r.Context(), a.ClientID, id, func(current *consumer.Run) error {
				if current.Status == "pending" || (current.Status == "failed" && current.TemporalRunID == "") {
					current.Status = "running"
				}
				current.TemporalRunID = temporalID
				return nil
			})
			if err != nil {
				return err
			}
		}
	}
	if run.TemporalRunID == "" && consumer.Terminal(run.Status) {
		return cerror(409, "start_uncertain", "Start outcome is uncertain; operator review required.")
	}
	err = recordStart(run, func() (model.RunInput, error) {
		err := ensurePayload()
		return input, err
	})
	if err != nil {
		return err
	}
	w.Header().Set("Location", "/api/v1/runs/"+id)
	writeJSON(w, 202, map[string]any{"id": id, "definition_id": body.DefinitionID, "version": version, "status": run.Status})
	return nil
}

func (s *Server) prepareConsumerInput(r *http.Request, id string, version int, fields map[string]any) (model.RunInput, error) {
	var out model.RunInput
	value, err := s.modules.Catalog.Get(id, &version)
	if errors.Is(err, store.ErrNotFound) {
		return out, cerror(404, "not_found", "Workflow version not found.")
	}
	if err != nil {
		return out, err
	}
	if value.Kind == "child" {
		return out, cerror(422, "child_only", "Child workflows require a parent.")
	}
	if version == 0 {
		value, err = s.hydratePrompts(r, value)
		if err == nil {
			value, err = definition.NormalizeDraftSnapshot(value)
		}
		if err != nil {
			return out, cerror(422, "invalid_workflow", "The saved workflow draft is invalid.")
		}
	}
	if definition.ValidateInput(value.InputSchema, fields) != nil {
		return out, cerror(422, "invalid_input", "Input does not match the workflow schema.")
	}
	if err := s.validateCallbackStorage(r, value); err != nil {
		return out, cerror(422, "invalid_destination", err.Error())
	}
	out, err = s.runSnapshots(r, value, fields, false, version == 0)
	if errors.Is(err, store.ErrRetired) {
		return out, err
	}
	if errors.Is(err, definition.ErrMissingEnvironment) {
		return out, cerror(422, "invalid_workflow", err.Error())
	}
	if err != nil {
		return out, cerror(422, "invalid_workflow", "Workflow or pinned dependencies are invalid.")
	}
	return out, nil
}

// ensureRunRecord writes the team run record when the start path could not, with the
// stored input, metadata and tags. A Temporal run ID proves the start was accepted, so
// it also repairs a missing workflow.started audit: that repair must not depend on a
// client retry, which retirement or retention pruning can block.
func (g *Gateway) ensureRunRecord(ctx context.Context, s *Server, clientID string, run consumer.Run, status, temporalID string) error {
	if temporalID == "" {
		temporalID = run.TemporalRunID
	}
	if temporalID == "" && run.AttemptedAt.IsZero() {
		return nil
	}
	source := consumerTriggerType(run.Version)
	// Reconcile can run long after the start, so keep the start time, not the repair time.
	startedAt := run.AttemptedAt
	if startedAt.IsZero() {
		startedAt = run.CreatedAt
	}
	createdAt := ""
	if !startedAt.IsZero() {
		createdAt = startedAt.UTC().Format(time.RFC3339Nano)
	}
	if _, err := s.modules.Runs.GetRun(run.ID); errors.Is(err, store.ErrNotFound) {
		var input model.RunInput
		if _, err := g.ConsumerStore.Read(ctx, "payload_"+run.ID, &input); err != nil && !errors.Is(err, consumer.ErrNotFound) {
			return err
		}
		_, recErr := s.modules.Runs.RecordRunStart(store.RunRecord{
			Tags:              run.Tags,
			Metadata:          input.Metadata,
			Input:             input.Input,
			WorkflowID:        run.ID,
			TemporalRunID:     temporalID,
			DefinitionID:      run.DefinitionID,
			DefinitionVersion: run.Version,
			TriggerType:       source,
			TemporalStatus:    status,
			CreatedAt:         createdAt,
			UpdatedAt:         time.Now().UTC().Format(time.RFC3339Nano),
		})
		if recErr != nil {
			if _, readErr := s.modules.Runs.GetRun(run.ID); readErr != nil {
				return recErr
			}
		}
	} else if err != nil {
		return err
	}
	if temporalID == "" {
		return nil
	}
	event := consumerStartAudit(run.ID, run.DefinitionID, clientID, run.Version, "service-account:"+clientID)
	event.CreatedAt = createdAt
	_, err := s.modules.Audits.AppendAudit(event)
	return err
}

func consumerTriggerType(version int) string {
	if version == 0 {
		return "consumer_draft"
	}
	return "consumer"
}

// consumerStartAudit has a stable event ID, so the start path and reconciliation can
// both write it without creating a duplicate.
func consumerStartAudit(id, definitionID, clientID string, version int, actor string) store.AuditEvent {
	return store.AuditEvent{EventID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(id+":consumer-started")).String(), WorkflowID: id, DefinitionID: definitionID, EventType: "workflow.started", Actor: actor, Payload: map[string]any{"client_id": clientID, "definition_version": version, "trigger_type": consumerTriggerType(version)}}
}

func (g *Gateway) temporalNamespace(s *Server) string {
	if s.namespace != "" {
		return s.namespace
	}
	if g.TemporalNamespace != "" {
		return g.TemporalNamespace
	}
	return "default"
}

// ReconcileActiveAccounts sweeps accounts with active consumer runs in the
// background so completed Temporal workflows settle and become eligible for
// retention pruning even when an account never hits its concurrency ceiling.
func (g *Gateway) ReconcileActiveAccounts(ctx context.Context) {
	if g.ConsumerStore == nil || g.Directory == nil {
		return
	}
	clients, err := g.ConsumerStore.ActiveClients(ctx, 64)
	if err != nil || len(clients) == 0 {
		if err != nil && ctx.Err() == nil {
			log.Printf("consumer background reconcile list failed: %v", err)
		}
		return
	}
	dir, _, err := g.Directory.Repo.Read(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("consumer background reconcile directory read failed: %v", err)
		}
		return
	}
	for _, clientID := range clients {
		if ctx.Err() != nil {
			return
		}
		a, ok := dir.ServiceAccounts[clientID]
		if !ok || a.TeamID == "" {
			// Advance reconcile_at so deleted accounts rotate behind live accounts.
			_, _ = g.ConsumerStore.Claim(ctx, clientID, g.reconcileInterval())
			continue
		}
		tenant, tErr := g.tenant(ctx, a.TeamID)
		if tErr != nil {
			_, _ = g.ConsumerStore.Claim(ctx, clientID, g.reconcileInterval())
			continue
		}
		_, recErr := g.reconcileConsumerQuotaCoalesced(ctx, tenant.server, a)
		if recErr != nil && ctx.Err() == nil {
			log.Printf("consumer background reconcile failed: client_id=%s err=%v", clientID, recErr)
		}
	}
}

func (g *Gateway) reconcileConsumerQuotaCoalesced(ctx context.Context, s *Server, a consumer.Account) (bool, error) {
	type result struct {
		claimed bool
	}
	ch := g.reconcileFlights.DoChan(a.ClientID, func() (any, error) {
		recCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		claimed, err := g.reconcileConsumerQuota(recCtx, s, a)
		return result{claimed: claimed}, err
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return false, res.Err
		}
		return res.Val.(result).claimed, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (g *Gateway) reconcileConsumerQuota(ctx context.Context, s *Server, a consumer.Account) (bool, error) {
	claimed, err := g.ConsumerStore.Claim(ctx, a.ClientID, g.reconcileInterval())
	if err != nil || !claimed {
		return false, err
	}
	recCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	candidates, err := g.ConsumerStore.Stalest(recCtx, a.ClientID, 256)
	if err != nil || len(candidates) == 0 {
		return true, err
	}
	var retention time.Duration
	nsCtx, nsCancel := context.WithTimeout(recCtx, time.Second)
	if desc, descErr := s.temporal.WorkflowService().DescribeNamespace(nsCtx, &workflowservice.DescribeNamespaceRequest{Namespace: g.temporalNamespace(s)}); descErr == nil {
		retention = desc.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration()
	}
	nsCancel()
	var mu sync.Mutex
	var touched []string
	var settledCount, okCount int
	var firstErr error
	// Keep the reservation, but move a failed check behind unchecked runs.
	// Otherwise a full batch of failed repairs can block every later completion.
	rotateFailedCheck := func(id string, err error) {
		if errors.Is(ctx.Err(), context.Canceled) {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		touched = append(touched, id)
		if recCtx.Err() == nil && firstErr == nil {
			firstErr = err
		}
	}
	const reconcileDescribeTimeout = 2 * time.Second
	var eg errgroup.Group
	eg.SetLimit(16)
	for _, entry := range candidates {
		if recCtx.Err() != nil {
			break
		}
		entry := entry
		eg.Go(func() error {
			if recCtx.Err() != nil {
				return nil
			}
			descCtx, descCancel := context.WithTimeout(recCtx, reconcileDescribeTimeout)
			d, err := s.temporal.DescribeWorkflowExecution(descCtx, entry.ID, entry.TemporalRunID)
			descCancel()
			if err != nil {
				var missing *serviceerror.NotFound
				if errors.As(err, &missing) {
					if isAbandonedUnattempted(entry) {
						released, rErr := g.ConsumerStore.ReleaseUnattempted(recCtx, a.ClientID, entry.ID, entry.CreatedAt)
						if rErr == nil && released {
							mu.Lock()
							settledCount++
							okCount++
							mu.Unlock()
							return nil
						}
					} else if settleStatus := expiredNotFoundStatus(s, entry, retention); settleStatus != "" {
						var settled bool
						var sErr error
						if entry.TemporalRunID == "" {
							if recErr := g.ensureRunRecord(recCtx, s, a.ClientID, entry, settleStatus, ""); recErr != nil {
								sErr = recErr
							} else {
								// Conditional update prevents overwriting a concurrent retry that started the workflow.
								_, sErr = g.ConsumerStore.Update(recCtx, a.ClientID, entry.ID, func(current *consumer.Run) error {
									settled = false
									if consumer.Terminal(current.Status) || current.TemporalRunID != "" || !current.AttemptedAt.Equal(entry.AttemptedAt) {
										return nil
									}
									current.Status = settleStatus
									settled = true
									return nil
								})
							}
						} else {
							if recErr := g.ensureRunRecord(recCtx, s, a.ClientID, entry, settleStatus, entry.TemporalRunID); recErr != nil {
								sErr = recErr
							} else {
								settled, sErr = g.ConsumerStore.Settle(recCtx, a.ClientID, entry.ID, settleStatus, entry.TemporalRunID)
							}
						}
						if sErr == nil && settled {
							mu.Lock()
							settledCount++
							okCount++
							mu.Unlock()
							return nil
						}
					}
					// Retain the slot while within retention; rotate checked_at so it does not starve other runs.
					mu.Lock()
					okCount++
					touched = append(touched, entry.ID)
					mu.Unlock()
					return nil
				}
				rotateFailedCheck(entry.ID, err)
				if recCtx.Err() == nil {
					log.Printf("consumer reconcile describe failed: client_id=%s run_id=%s err=%v", a.ClientID, entry.ID, err)
				}
				return nil
			}
			status := strings.ToLower(d.GetWorkflowExecutionInfo().GetStatus().String())
			temporalID := d.GetWorkflowExecutionInfo().GetExecution().GetRunId()
			// Repair missing start records and workflow.started audits whenever Temporal
			// confirms an execution, including still-running runs whose status matches.
			if recErr := g.ensureRunRecord(recCtx, s, a.ClientID, entry, status, temporalID); recErr != nil {
				rotateFailedCheck(entry.ID, recErr)
				return nil
			}
			if consumer.Terminal(status) {
				settled, sErr := g.ConsumerStore.Settle(recCtx, a.ClientID, entry.ID, status, temporalID)
				if sErr != nil {
					rotateFailedCheck(entry.ID, sErr)
					return nil
				}
				mu.Lock()
				okCount++
				if settled {
					settledCount++
				}
				mu.Unlock()
				return nil
			}
			if entry.Status != status || entry.TemporalRunID != temporalID {
				if _, uErr := g.ConsumerStore.Update(recCtx, a.ClientID, entry.ID, func(current *consumer.Run) error {
					if !consumer.Terminal(current.Status) {
						current.Status = status
						if temporalID != "" {
							current.TemporalRunID = temporalID
						}
					}
					return nil
				}); uErr != nil && !errors.Is(uErr, consumer.ErrNotFound) {
					rotateFailedCheck(entry.ID, uErr)
					return nil
				}
				mu.Lock()
				okCount++
				mu.Unlock()
				return nil
			}
			mu.Lock()
			okCount++
			touched = append(touched, entry.ID)
			mu.Unlock()
			return nil
		})
	}
	_ = eg.Wait()
	if len(touched) > 0 {
		// The describes may have spent the whole budget. Persist the rotation with its own
		// short deadline, or the next pass describes the same runs again and never settles
		// the runs behind them.
		touchCtx, touchCancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		if touchErr := g.ConsumerStore.Touch(touchCtx, a.ClientID, touched); touchErr != nil && firstErr == nil {
			firstErr = touchErr
		}
		touchCancel()
	}
	if settledCount > 0 || okCount > 0 {
		return true, nil
	}
	if firstErr != nil {
		return true, firstErr
	}
	return true, recCtx.Err()
}

func isAbandonedUnattempted(entry consumer.Run) bool {
	return entry.TemporalRunID == "" && entry.AttemptedAt.IsZero() && !entry.CreatedAt.IsZero() && time.Now().UTC().Sub(entry.CreatedAt) > 10*time.Minute
}

// expiredNotFoundStatus determines when a Temporal NotFound reservation can safely
// release its concurrency slot without risking duplicate starts or outage leaks.
func expiredNotFoundStatus(s *Server, entry consumer.Run, retention time.Duration) string {
	now := time.Now().UTC()
	if entry.TemporalRunID == "" {
		// Once past the 5-minute start_uncertain window plus a 3-minute RPC/SDK retry margin,
		// automatic resubmission is blocked and any in-flight start has ended.
		// A NotFound response therefore proves the slot can be safely released.
		if !entry.AttemptedAt.IsZero() && now.Sub(entry.AttemptedAt) > 8*time.Minute {
			return "failed"
		}
		return ""
	}
	if retention >= time.Hour && !entry.CreatedAt.IsZero() && now.Sub(entry.CreatedAt) > retention+time.Hour {
		if saved, err := s.modules.Runs.GetRun(entry.ID); err == nil && consumer.Terminal(saved.TemporalStatus) {
			return saved.TemporalStatus
		}
		return "timedout"
	}
	return ""
}

func (g *Gateway) refreshConsumerRun(ctx context.Context, s *Server, a consumer.Account, run consumer.Run) (consumer.Run, error) {
	if consumer.Terminal(run.Status) {
		return run, nil
	}
	d, err := s.temporal.DescribeWorkflowExecution(ctx, run.ID, run.TemporalRunID)
	if err != nil {
		var missing *serviceerror.NotFound
		if errors.As(err, &missing) {
			return run, nil
		}
		return run, err
	}
	status := strings.ToLower(d.GetWorkflowExecutionInfo().GetStatus().String())
	temporalID := d.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	if consumer.Terminal(status) {
		if recErr := g.ensureRunRecord(ctx, s, a.ClientID, run, status, temporalID); recErr != nil {
			return run, recErr
		}
		settled, err := g.ConsumerStore.Settle(ctx, a.ClientID, run.ID, status, temporalID)
		if err != nil {
			return run, err
		}
		if settled {
			run.Status = status
			if temporalID != "" {
				run.TemporalRunID = temporalID
			}
			return run, nil
		}
		latest, ok, err := g.ConsumerStore.Get(ctx, a.ClientID, run.ID)
		if err != nil {
			return run, err
		}
		if !ok {
			return run, consumer.ErrNotFound
		}
		return latest, nil
	}
	if run.Status == status && run.TemporalRunID == temporalID {
		return run, nil
	}
	return g.ConsumerStore.Update(ctx, a.ClientID, run.ID, func(current *consumer.Run) error {
		if !consumer.Terminal(current.Status) {
			current.Status = status
			if temporalID != "" {
				current.TemporalRunID = temporalID
			}
		}
		return nil
	})
}
func (g *Gateway) consumerRuns(w http.ResponseWriter, r *http.Request, s *Server, a consumer.Account) error {
	limit, after, err := pageOptions(r)
	if err != nil {
		return err
	}
	// Only the verified personal MCP adapter sets this identity. Keep the
	// shared rate limit and audit boundary, but list Studio runs for people.
	if id, ok := r.Context().Value(mcpIdentityKey{}).(mcp.Identity); ok && id.Client == "" {
		return s.personalMCPRuns(w, r, id.Project, limit, int(after))
	}
	filterDef := r.URL.Query().Get("definition_id")
	const (
		batchSize  = 200
		maxBatches = 10
	)
	items := []map[string]any{}
	cursor := after
	next := ""
scan:
	for batch := 0; batch < maxBatches; batch++ {
		rows, err := g.ConsumerStore.List(r.Context(), a.ClientID, cursor, batchSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			next = ""
			break
		}
		for _, run := range rows {
			if _, ok := a.Grant(run.DefinitionID, run.Version); !ok {
				cursor = run.Sequence
				continue
			}
			if filterDef != "" && run.DefinitionID != filterDef {
				cursor = run.Sequence
				continue
			}
			if len(items) == limit {
				next = strconv.FormatInt(cursor, 10)
				break scan
			}
			items = append(items, map[string]any{"id": run.ID, "definition_id": run.DefinitionID, "version": run.Version, "status": run.Status, "created_at": run.CreatedAt})
			cursor = run.Sequence
		}
		if len(rows) < batchSize {
			next = ""
			break
		}
		next = strconv.FormatInt(cursor, 10)
	}
	writeJSON(w, 200, map[string]any{"items": items, "next_cursor": next})
	return nil
}
func (g *Gateway) consumerRun(w http.ResponseWriter, r *http.Request, s *Server, a consumer.Account, parts []string, scope string, scopes []string) error {
	if len(parts) < 2 || (scope == "runs:read" && len(parts) != 2) {
		return cerror(404, "not_found", "Run not found.")
	}
	id := parts[1]
	if !consumer.ValidKey(id) {
		return cerror(404, "not_found", "Run not found.")
	}
	run, ok, err := g.ConsumerStore.Get(r.Context(), a.ClientID, id)
	if err != nil {
		return err
	}
	if !ok {
		return cerror(404, "not_found", "Run not found.")
	}
	grant, ok := a.Grant(run.DefinitionID, run.Version)
	if !ok {
		return cerror(404, "not_found", "Run not found.")
	}
	run, err = g.refreshConsumerRun(r.Context(), s, a, run)
	if errors.Is(err, consumer.ErrNotFound) {
		return cerror(404, "not_found", "Run not found.")
	}
	if err != nil {
		return err
	}
	if scope == "runs:callback" {
		return g.consumerCallback(w, r, s, run, parts, a)
	}
	if scope == "runs:cancel" {
		if run.TemporalRunID == "" {
			return cerror(409, "start_pending", "Run has not been confirmed; retry status before canceling.")
		}
		_, err = s.modules.Audits.AppendAudit(store.AuditEvent{WorkflowID: id, DefinitionID: run.DefinitionID, EventType: "workflow.cancel_requested", Actor: requestActor(r, "service-account:"+a.ClientID), Payload: map[string]any{"client_id": a.ClientID}})
		if err != nil {
			return err
		}
		if !consumer.Terminal(run.Status) {
			if err = s.temporal.CancelWorkflow(r.Context(), id, run.TemporalRunID); err != nil {
				return err
			}
		}
		writeJSON(w, 202, map[string]any{"id": id, "cancel_requested": true})
		return nil
	}
	response := map[string]any{"id": id, "definition_id": run.DefinitionID, "version": run.Version, "status": run.Status, "created_at": run.CreatedAt}
	// Budget pauses remain nonterminal in Temporal. Expose only a safe reason,
	// never policy names, project spend, node data or another consumer's usage.
	if run.TemporalRunID != "" && !consumer.Terminal(run.Status) {
		encoded, queryErr := s.temporal.QueryWorkflow(r.Context(), id, run.TemporalRunID, "status")
		var state model.RunState
		if queryErr == nil && encoded.Get(&state) == nil {
			if slices.Contains(a.Scopes, "runs:callback") && slices.Contains(scopes, "runs:callback") {
				if waiting := waitingFileCallbacks(state); len(waiting) > 0 {
					response["waiting_callbacks"] = waiting
				}
			}
			if state.Status == "paused" && state.PausedStep != nil && state.PausedStep.Budget != nil {
				response["status"] = "paused"
				response["pause_reason"] = "llm_budget_limit"
				if state.PausedStep.Budget.Reason == "budget_accounting_unavailable" {
					response["pause_reason"] = "llm_budget_accounting_unavailable"
				}
			}
		}
	}
	if grant.FullRunData || len(grant.InputFields) > 0 {
		var input model.RunInput
		if _, err = g.ConsumerStore.Read(r.Context(), "payload_"+id, &input); err != nil {
			if errors.Is(err, consumer.ErrNotFound) && consumer.Terminal(run.Status) {
				return cerror(404, "not_found", "Run not found.")
			}
			return err
		}
		response["input"] = runData(input.Input, grant.FullRunData, grant.InputFields)
	}
	// Never return raw state, node data, errors, child IDs or arbitrary outputs.
	if (grant.FullRunData || len(grant.OutputFields) > 0) && run.TemporalRunID != "" {
		encoded, queryErr := s.temporal.QueryWorkflow(r.Context(), id, run.TemporalRunID, "status")
		var state model.RunState
		if queryErr == nil && encoded.Get(&state) == nil {
			response["output"] = runData(state.Output, grant.FullRunData, grant.OutputFields)
		} else if saved, readErr := s.modules.Runs.GetRun(id); readErr == nil {
			response["output"] = runData(saved.Output, grant.FullRunData, grant.OutputFields)
		}
	}
	writeJSON(w, 200, response)
	return nil
}

// Only expose addressing data, never the gate's prompt or storage configuration.
type waitingFileCallback struct {
	StepID    string `json:"step_id"`
	NodeID    string `json:"node_id"`
	Iteration *int   `json:"iteration,omitempty"`
	Required  bool   `json:"required"`
}

func waitingFileCallbacks(state model.RunState) []waitingFileCallback {
	var waiting []waitingFileCallback
	for _, gate := range state.WaitingCallbacks {
		if gate.Upload == nil {
			continue
		}
		node := gate.NodeID
		if node == "" {
			node = gate.StepID
		}
		waiting = append(waiting, waitingFileCallback{StepID: gate.StepID, NodeID: node, Iteration: gate.Iteration, Required: gate.Upload.Required})
	}
	sort.Slice(waiting, func(i, j int) bool { return waiting[i].StepID < waiting[j].StepID })
	return waiting
}

// Deliver only to the active callback gate in the confirmed, account-owned execution.
func (g *Gateway) consumerCallback(w http.ResponseWriter, r *http.Request, s *Server, run consumer.Run, parts []string, a consumer.Account) error {
	step, clientID := parts[3], a.ClientID
	scope := uploadScope{Run: run.ID, Execution: run.TemporalRunID, Step: step, Team: a.TeamID, Client: clientID, Generation: a.Generation}
	if len(parts) > 4 {
		return g.callbackUpload(w, r, s, scope, parts, consumer.Terminal(run.Status))
	}
	var body struct {
		Payload json.RawMessage `json:"payload"`
		Files   []string        `json:"files,omitempty"`
	}
	var payload any
	if decodeJSON(w, r, &body) != nil || json.Unmarshal(body.Payload, &payload) != nil {
		return cerror(422, "invalid_request", "Provide a JSON payload.")
	}
	if len(body.Files) > 0 {
		return g.finishCallback(w, r, s, scope, run, body.Files, body.Payload, payload)
	}
	if run.TemporalRunID == "" || consumer.Terminal(run.Status) {
		return cerror(409, "callback_not_waiting", "Run is not waiting for this callback.")
	}
	result, err := s.temporal.QueryWorkflow(r.Context(), run.ID, run.TemporalRunID, "status")
	if err != nil {
		return err
	}
	var state model.RunState
	if err := result.Get(&state); err != nil {
		return err
	}
	if _, ok := state.WaitingCallbacks[step]; !ok && (state.WaitingCallback == nil || state.WaitingCallback.StepID != step) {
		return cerror(409, "callback_not_waiting", "Run is not waiting for this callback.")
	}
	if requiresCallbackFiles(state, step) {
		return cerror(422, "files_required", "This callback requires uploaded files.")
	}
	event := model.WorkflowEvent{StepID: step, Actor: "service-account:" + clientID, Payload: payload}
	if err := s.temporal.SignalWorkflow(r.Context(), run.ID, run.TemporalRunID, "callback", event); err != nil {
		return err
	}
	s.audit(store.AuditEvent{WorkflowID: run.ID, DefinitionID: run.DefinitionID, EventType: "callback.received", StepID: step, Actor: event.Actor})
	writeJSON(w, 202, map[string]bool{"accepted": true})
	return nil
}
func runData(v any, full bool, fields []string) any {
	if full {
		return redact("", v)
	}
	result := map[string]any{}
	object, ok := v.(map[string]any)
	if !ok {
		return result
	}
	for _, key := range fields {
		if val, exists := object[key]; exists {
			result[key] = redact(key, val)
		}
	}
	return result
}
func redact(key string, v any) any {
	lower := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(key, "_", ""), "-", ""))
	for _, s := range []string{"password", "secret", "token", "authorization", "apikey", "cookie"} {
		if strings.Contains(lower, s) {
			return "[REDACTED]"
		}
	}
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, val := range x {
			out[k] = redact(k, val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = redact("", val)
		}
		return out
	}
	return v
}

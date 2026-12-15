package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/access"
	"github.com/itsneel/runloom/workflows/internal/consumer"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/store"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
)

type machineVerifier map[string]consumer.Identity

func (v machineVerifier) Verify(_ context.Context, token string) (consumer.Identity, error) {
	a, ok := v[token]
	if !ok {
		return a, errors.New("invalid token")
	}
	return a, nil
}

type fakeNamespace struct {
	workflowservice.WorkflowServiceClient
}

func (f fakeNamespace) DescribeNamespace(context.Context, *workflowservice.DescribeNamespaceRequest, ...grpc.CallOption) (*workflowservice.DescribeNamespaceResponse, error) {
	return &workflowservice.DescribeNamespaceResponse{Config: &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(24 * time.Hour)}}, nil
}

type executionClient struct {
	client.Client
	mu           sync.Mutex
	runs         map[string]enumspb.WorkflowExecutionStatus
	starts       int
	lostResponse bool
	options      client.StartWorkflowOptions
}
type executionValue struct{ payload *commonpb.Payload }

func (v executionValue) HasValue() bool { return v.payload != nil }
func (v executionValue) Get(value any) error {
	return converter.GetDefaultDataConverter().FromPayload(v.payload, value)
}

func (c *executionClient) WorkflowService() workflowservice.WorkflowServiceClient {
	return fakeNamespace{}
}
func (c *executionClient) ExecuteWorkflow(_ context.Context, o client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.options = o
	if _, ok := c.runs[o.ID]; ok {
		return nil, &serviceerror.WorkflowExecutionAlreadyStarted{RunId: "22222222-2222-4222-8222-222222222222"}
	}
	c.runs[o.ID] = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	c.starts++
	if c.lostResponse {
		c.lostResponse = false
		return nil, errors.New("simulated lost response with secret material")
	}
	return documentedRun{id: o.ID}, nil
}
func (c *executionClient) DescribeWorkflowExecution(_ context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	status, ok := c.runs[id]
	if !ok {
		return nil, &serviceerror.NotFound{}
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: "22222222-2222-4222-8222-222222222222"}, Status: status}}, nil
}
func (c *executionClient) QueryWorkflow(context.Context, string, string, string, ...any) (converter.EncodedValue, error) {
	payload, err := converter.GetDefaultDataConverter().ToPayload(model.RunState{Output: map[string]any{"public": "ok", "private": "hidden", "details": map[string]any{"api_key": "never-expose", "safe": "visible"}}})
	if err != nil {
		return nil, err
	}
	return executionValue{payload}, nil
}
func (c *executionClient) CancelWorkflow(_ context.Context, id, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED
	return nil
}

type fakeProvider struct {
	secret     string
	generation string
	fail       bool
}

func (p *fakeProvider) Create(_ context.Context, id, generation, secret string, _ []string) (string, string, error) {
	p.secret, p.generation = secret, generation
	return "provider-" + id, "subject-" + id, nil
}
func (p *fakeProvider) Rotate(_ context.Context, id, generation, secret string, _ []string) error {
	p.secret, p.generation = secret, generation
	if p.fail {
		return errors.New("provider unavailable")
	}
	return nil
}
func (p *fakeProvider) Disable(context.Context, string) error {
	if p.fail {
		return errors.New("provider unavailable")
	}
	return nil
}

type consumerFixture struct {
	g         *Gateway
	c         *executionClient
	team, org string
	verifier  machineVerifier
	provider  *fakeProvider
	directory *access.Directory
	t         *testing.T
}

func newConsumerFixture(t *testing.T) *consumerFixture {
	return newConsumerFixtureClient(t, nil, "queue")
}

func TestConsumerRejectsAmbiguousAuthorization(t *testing.T) {
	f := newConsumerFixture(t)
	r := httptest.NewRequest("GET", "/api/v1/workflows", nil)
	r.Header.Add("Authorization", "Bearer first")
	r.Header.Add("Authorization", "Bearer second")
	w := httptest.NewRecorder()
	f.g.ServeHTTP(w, r)
	require.Equal(t, 401, w.Code)
}
func newConsumerFixtureClient(t *testing.T, temporalClient client.Client, queue string) *consumerFixture {
	ctx := context.Background()
	dir := t.TempDir()
	repo, err := access.Open(ctx, "file", "", "", dir)
	require.NoError(t, err)
	t.Cleanup(func() { repo.Close(ctx) })
	d := &access.Directory{Repo: repo}
	u := access.User{ID: "admin", Email: "admin@example.test"}
	_, err = d.Bind(ctx, u)
	require.NoError(t, err)
	org, err := d.CreateOrg(ctx, u, "Organization")
	require.NoError(t, err)
	state, _, err := repo.Read(ctx)
	require.NoError(t, err)
	team := ""
	for id := range state.Orgs[org].Teams {
		team = id
	}
	base, err := store.New(t.TempDir())
	require.NoError(t, err)
	c := &executionClient{runs: map[string]enumspb.WorkflowExecutionStatus{}}
	if temporalClient == nil {
		temporalClient = c
	}
	g := NewGateway(New(base, temporalClient, queue), d, testVerifier{"admin": u}, access.Config{}, func(ctx context.Context, id string) (store.Backend, error) {
		return store.OpenTeam(ctx, "file", "", "", dir, id)
	}, temporalClient, queue)
	t.Cleanup(g.Close)
	g.ConsumerStore, err = consumer.Open(ctx, "file", "", "", dir)
	require.NoError(t, err)
	t.Cleanup(func() { g.ConsumerStore.Close(ctx) })
	g.ConsumerReconcileInterval = -1
	verifier := machineVerifier{}
	provider := &fakeProvider{}
	g.ConsumerVerifier, g.ConsumerProvider = verifier, provider
	tenant, err := g.tenant(ctx, team)
	require.NoError(t, err)
	for _, kind := range []string{"main", "child"} {
		_, err = tenant.backend.SaveDraft(model.Definition{SchemaVersion: "1.0", ID: kind, Name: kind, Kind: kind, InputSchema: map[string]any{"type": "object", "required": []any{"name"}}, Steps: []model.Step{{ID: "echo", Type: "activity", Activity: "runloom.echo"}}})
		require.NoError(t, err)
		_, err = tenant.backend.Publish(kind)
		require.NoError(t, err)
	}
	return &consumerFixture{g: g, c: c, team: team, org: org, verifier: verifier, provider: provider, directory: d, t: t}
}
func (f *consumerFixture) call(method, path, token, key string, body any) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(body)
	r := httptest.NewRequest(method, path, strings.NewReader(string(raw)))
	r.Header.Set("Authorization", "Bearer "+token)
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	f.g.ServeHTTP(w, r)
	return w
}
func (f *consumerFixture) adminPath() string {
	return "/api/v1/studio/orgs/" + f.org + "/teams/" + f.team + "/service-accounts"
}
func (f *consumerFixture) account() consumer.Account {
	policy := consumer.Policy{Name: "Integration", Scopes: consumer.Scopes, RequestsPerMinute: 1000, MaxConcurrentRuns: 2, Grants: []consumer.Grant{{DefinitionID: "main", Versions: []int{1}, OutputFields: []string{"public", "details"}}}}
	w := f.call("POST", f.adminPath(), "admin", "", policy)
	require.Equal(f.t, 201, w.Code, w.Body.String())
	var response struct {
		Account consumer.Account `json:"account"`
		Secret  string           `json:"client_secret"`
	}
	require.NoError(f.t, json.Unmarshal(w.Body.Bytes(), &response))
	require.Len(f.t, response.Secret, 43)
	a := response.Account
	f.verifier[a.ClientID] = consumer.Identity{ClientID: a.ClientID, Subject: a.Subject, Generation: a.Generation, Scopes: a.Scopes}
	return a
}
func TestServiceAccountScopesImmutable(t *testing.T) {
	f := newConsumerFixture(t)
	policy := consumer.Policy{Name: "Integration", Scopes: []string{"workflows:read", "runs:read"}, RequestsPerMinute: 60, MaxConcurrentRuns: 2, Grants: []consumer.Grant{{DefinitionID: "main", Versions: []int{1}}}}
	w := f.call("POST", f.adminPath(), "admin", "", policy)
	require.Equal(t, 201, w.Code, w.Body.String())
	var created struct {
		Account consumer.Account `json:"account"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	path := f.adminPath() + "/" + created.Account.ClientID
	before, _, err := f.directory.Repo.Read(context.Background())
	require.NoError(t, err)
	for _, scopes := range [][]string{
		{"workflows:read"},
		{"workflows:read", "runs:read", "runs:start"},
		{"workflows:read", "runs:start"},
		nil,
	} {
		changed := policy
		changed.Scopes = scopes
		changed.Name = "Must not persist"
		w = f.call("PUT", path, "admin", "", changed)
		require.Equal(t, 422, w.Code, w.Body.String())
		after, _, err := f.directory.Repo.Read(context.Background())
		require.NoError(t, err)
		require.Equal(t, before.ServiceAccounts, after.ServiceAccounts)
		require.Equal(t, before.Events, after.Events)
	}
	policy.Name = "Renamed integration"
	policy.RequestsPerMinute = 30
	policy.Scopes = []string{"runs:read", "workflows:read"}
	w = f.call("PUT", path, "admin", "", policy)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "client_secret")
	after, _, err := f.directory.Repo.Read(context.Background())
	require.NoError(t, err)
	saved := after.ServiceAccounts[created.Account.ClientID]
	require.Equal(t, policy.Name, saved.Name)
	require.Equal(t, 30, saved.RequestsPerMinute)
	require.Equal(t, created.Account.Scopes, saved.Scopes)
	require.Equal(t, "service_account.policy_updated", after.Events[len(after.Events)-1].Action)
}

func startBody() map[string]any {
	return map[string]any{"definition_id": "main", "version": 1, "input": map[string]any{"name": "Avery", "password": "hidden"}}
}
func responseID(t *testing.T, w *httptest.ResponseRecorder) string {
	var v struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
	require.NotEmpty(t, v.ID)
	return v.ID
}

func TestConsumerAuthorizationRedactionAndSecrets(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	b := f.account()
	listing := f.call("GET", f.adminPath(), "admin", "", nil)
	require.NotContains(t, listing.Body.String(), f.provider.secret)
	require.NotContains(t, listing.Body.String(), "client_secret")
	for _, path := range []string{"/api/v1/studio/me", "/api/v1/studio/definitions", "/api/v1/studio/orgs/private/llm-analytics", "/api/v1/studio/runs/private/llm-usage", "/api/v1/studio/definitions/child/test", "/api/v1/studio/code/test", f.adminPath()} {
		w := f.call("POST", path, a.ClientID, "", map[string]any{})
		require.Equal(t, 401, w.Code, path)
	}
	require.Equal(t, 401, f.call("GET", "/api/v1/workflows", "admin", "", nil).Code)
	w := f.call("GET", "/api/v1/workflows", a.ClientID, "", nil)
	require.Equal(t, 200, w.Code)
	require.NotContains(t, w.Body.String(), "steps")
	require.NotContains(t, w.Body.String(), "child")
	require.Equal(t, 422, f.call("POST", "/api/v1/runs", a.ClientID, "", startBody()).Code)
	invalid := startBody()
	invalid["input"] = map[string]any{}
	require.Equal(t, 422, f.call("POST", "/api/v1/runs", a.ClientID, "invalid-input", invalid).Code)
	w = f.call("POST", "/api/v1/runs", a.ClientID, "one-start", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	id := responseID(t, w)
	require.Equal(t, 404, f.call("GET", "/api/v1/runs/"+id, b.ClientID, "", nil).Code)
	require.Equal(t, 404, f.call("POST", "/api/v1/runs/"+id+"/cancel", b.ClientID, "", nil).Code)
	require.NotContains(t, f.call("GET", "/api/v1/runs", b.ClientID, "", nil).Body.String(), id)
	w = f.call("GET", "/api/v1/runs/"+id, a.ClientID, "", nil)
	require.Equal(t, 200, w.Code)
	require.NotContains(t, w.Body.String(), "hidden")
	require.NotContains(t, w.Body.String(), "never-expose")
	require.NotContains(t, w.Body.String(), `"input"`)
	require.Contains(t, w.Body.String(), "[REDACTED]")
	require.Contains(t, w.Body.String(), "visible")
	state, _, err := f.directory.Repo.Read(context.Background())
	require.NoError(t, err)
	encoded, _ := json.Marshal(state)
	require.NotContains(t, string(encoded), f.provider.secret)
	old := f.verifier[a.ClientID]
	w = f.call("POST", f.adminPath()+"/"+a.ClientID+"/rotate", "admin", "", map[string]any{})
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Equal(t, 401, f.call("GET", "/api/v1/runs", a.ClientID, "", nil).Code)
	old.Generation = f.provider.generation
	f.verifier[a.ClientID] = old
	require.Equal(t, 200, f.call("GET", "/api/v1/runs", a.ClientID, "", nil).Code)
	f.provider.fail = true
	w = f.call("POST", f.adminPath()+"/"+a.ClientID+"/revoke", "admin", "", map[string]any{})
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"provider_disabled":false`)
	require.Equal(t, 401, f.call("GET", "/api/v1/runs", a.ClientID, "", nil).Code)
}
func TestConsumerIdempotencyConcurrencyAndQuotas(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	var wg sync.WaitGroup
	responses := make(chan *httptest.ResponseRecorder, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			responses <- f.call("POST", "/api/v1/runs", a.ClientID, "parallel-key", startBody())
		}()
	}
	wg.Wait()
	close(responses)
	id := ""
	for w := range responses {
		require.Equal(t, 202, w.Code, w.Body.String())
		got := responseID(t, w)
		if id == "" {
			id = got
		}
		require.Equal(t, id, got)
	}
	require.Equal(t, 1, f.c.starts)
	require.Equal(t, enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, f.c.options.WorkflowIDReusePolicy)
	require.True(t, f.c.options.WorkflowExecutionErrorWhenAlreadyStarted)
	changed := startBody()
	changed["input"] = map[string]any{"name": "Different"}
	require.Equal(t, 409, f.call("POST", "/api/v1/runs", a.ClientID, "parallel-key", changed).Code)
	require.Equal(t, 202, f.call("POST", "/api/v1/runs", a.ClientID, "second-key", startBody()).Code)
	require.Equal(t, 429, f.call("POST", "/api/v1/runs", a.ClientID, "third-key", startBody()).Code)
	require.Equal(t, 202, f.call("POST", "/api/v1/runs/"+id+"/cancel", a.ClientID, "", nil).Code)
	require.Equal(t, 202, f.call("POST", "/api/v1/runs", a.ClientID, "third-key", startBody()).Code)
	starts := f.c.starts
	require.Equal(t, 202, f.call("POST", "/api/v1/runs", a.ClientID, "parallel-key", startBody()).Code)
	require.Equal(t, starts, f.c.starts)
	w := f.call("GET", "/api/v1/runs?limit=1", a.ClientID, "", nil)
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"next_cursor":"1"`)
	require.NoError(t, f.directory.UpdateModule(context.Background(), "consumers", func(s *access.State) error {
		v := s.ServiceAccounts[a.ClientID]
		v.RequestsPerMinute = 1
		s.ServiceAccounts[a.ClientID] = v
		return nil
	}))
	require.Equal(t, 429, f.call("GET", "/api/v1/runs", a.ClientID, "", nil).Code)
}
func TestConsumerLostResponseAndStaleStart(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	f.c.lostResponse = true
	w := f.call("POST", "/api/v1/runs", a.ClientID, "lost-key", startBody())
	require.Equal(t, 503, w.Code)
	require.NotContains(t, w.Body.String(), "secret material")
	w = f.call("POST", "/api/v1/runs", a.ClientID, "lost-key", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	require.Equal(t, 1, f.c.starts)
	key := "stale-key"
	id := f.team + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(key))).String()
	request := struct {
		DefinitionID string         `json:"definition_id"`
		Version      int            `json:"version"`
		Input        map[string]any `json:"input"`
	}{"main", 1, map[string]any{"name": "Avery", "password": "hidden"}}
	_, res, err := f.g.ConsumerStore.Reserve(context.Background(), a.ClientID, consumer.Run{
		ID: id, Fingerprint: hashValue(request), DefinitionID: "main", Version: 1, Status: "pending", AttemptedAt: time.Now().Add(-time.Hour),
	}, a.MaxConcurrentRuns)
	require.NoError(t, err)
	require.Equal(t, consumer.ReservationCreated, res)
	w = f.call("POST", "/api/v1/runs", a.ClientID, key, startBody())
	require.Equal(t, 409, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), "start_uncertain")
	require.Equal(t, 1, f.c.starts)
}

func TestConsumerScopesGrantsAndAdminRoles(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	ctx := context.Background()
	humanTokens := f.g.Verifier.(testVerifier)
	for _, role := range []string{"viewer", "editor"} {
		u := access.User{ID: role, Email: role + "@example.test"}
		humanTokens[role] = u
		_, err := f.directory.Bind(ctx, u)
		require.NoError(t, err)
		admin := humanTokens["admin"]
		require.NoError(t, f.directory.SetMember(ctx, admin, f.org, "", u.Email, "member", false))
		require.NoError(t, f.directory.SetMember(ctx, admin, f.org, f.team, u.Email, role, false))
		_, err = f.directory.Bind(ctx, u)
		require.NoError(t, err)
		require.Equal(t, 403, f.call("GET", f.adminPath(), role, "", nil).Code)
		require.Equal(t, 403, f.call("POST", f.adminPath()+"/"+a.ClientID+"/rotate", role, "", map[string]any{}).Code)
	}
	policy := a.Policy
	policy.Grants = []consumer.Grant{{DefinitionID: "child", Versions: []int{1}}}
	require.Equal(t, 422, f.call("POST", f.adminPath(), "admin", "", policy).Code)
	require.Equal(t, 403, f.call("POST", "/api/v1/runs", a.ClientID, "child-key", map[string]any{"definition_id": "child", "version": 1, "input": map[string]any{"name": "Avery"}}).Code)
	identity := f.verifier[a.ClientID]
	identity.Scopes = []string{"runs:read"}
	f.verifier[a.ClientID] = identity
	require.Equal(t, 403, f.call("POST", "/api/v1/runs", a.ClientID, "scope-key", startBody()).Code)
	identity.Scopes = a.Scopes
	f.verifier[a.ClientID] = identity
	w := f.call("POST", "/api/v1/runs", a.ClientID, "grant-key", startBody())
	require.Equal(t, 202, w.Code)
	id := responseID(t, w)
	tenant, err := f.g.tenant(ctx, f.team)
	require.NoError(t, err)
	events, err := tenant.backend.ListAudit(id, "", 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "service-account:"+a.ClientID, events[0].Actor)
	request := httptest.NewRequest("GET", "/api/v1/runs/"+id, nil)
	request.Header.Set("Authorization", "Bearer "+a.ClientID)
	request.Header.Set("X-Runloom-Team", uuid.NewString())
	response := httptest.NewRecorder()
	f.g.ServeHTTP(response, request)
	require.Equal(t, 403, response.Code)
	require.NoError(t, f.directory.UpdateModule(ctx, "consumers", func(s *access.State) error {
		v := s.ServiceAccounts[a.ClientID]
		v.Grants = nil
		s.ServiceAccounts[a.ClientID] = v
		return nil
	}))
	require.Equal(t, 404, f.call("GET", "/api/v1/runs/"+id, a.ClientID, "", nil).Code)
	require.Equal(t, 404, f.call("POST", "/api/v1/runs/"+id+"/cancel", a.ClientID, "", nil).Code)
}

func TestConsumerParallelDistinctKeysCannotExceedQuota(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	var wg sync.WaitGroup
	responses := make(chan int, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			responses <- f.call("POST", "/api/v1/runs", a.ClientID, uuid.NewString(), startBody()).Code
		}()
	}
	wg.Wait()
	close(responses)
	accepted := 0
	for code := range responses {
		if code == 202 {
			accepted++
		} else {
			require.Equal(t, 429, code)
		}
	}
	require.Equal(t, 2, accepted)
	require.Equal(t, 2, f.c.starts)
}

type faultConsumerStore struct {
	consumer.Repository
	failed bool
}

func (f *faultConsumerStore) Update(ctx context.Context, clientID, runID string, fn func(*consumer.Run) error) (consumer.Run, error) {
	return f.Repository.Update(ctx, clientID, runID, func(r *consumer.Run) error {
		before := r.TemporalRunID
		if err := fn(r); err != nil {
			return err
		}
		if before == "" && r.TemporalRunID != "" && !f.failed {
			f.failed = true
			return errors.New("simulated persistence failure after acceptance")
		}
		return nil
	})
}
func TestConsumerPersistenceFailureNeverCancelsOrRestarts(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	underlying := f.g.ConsumerStore
	f.g.ConsumerStore = &faultConsumerStore{Repository: underlying}
	response := f.call("POST", "/api/v1/runs", a.ClientID, "durable-key", startBody())
	require.Equal(t, 503, response.Code)
	require.Equal(t, 1, f.c.starts)
	// A fresh handler/storage adapter recovers the same accepted execution.
	f.g.ConsumerStore = underlying
	response = f.call("POST", "/api/v1/runs", a.ClientID, "durable-key", startBody())
	require.Equal(t, 202, response.Code, response.Body.String())
	require.Equal(t, 1, f.c.starts)
	id := responseID(t, response)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, f.c.runs[id])
	f.c.mu.Lock()
	f.c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	require.Equal(t, 200, f.call("GET", "/api/v1/runs/"+id, a.ClientID, "", nil).Code)
	f.c.mu.Lock()
	delete(f.c.runs, id) // Temporal retention expires; durable mapping must still win.
	f.c.mu.Unlock()
	response = f.call("POST", "/api/v1/runs", a.ClientID, "durable-key", startBody())
	require.Equal(t, 202, response.Code, response.Body.String())
	require.Equal(t, 1, f.c.starts)
}

func TestConsumerCallbackRequiresOwnedRunAndWaitingStep(t *testing.T) {
	f := newConsumerFixture(t)
	owner, other := f.account(), f.account()
	start := f.call("POST", "/api/v1/runs", owner.ClientID, "callback-scope-test", startBody())
	require.Equal(t, 202, start.Code)
	path := "/api/v1/runs/" + responseID(t, start) + "/callbacks/decision"
	body := map[string]any{"payload": true}
	require.Equal(t, 404, f.call("POST", path, other.ClientID, "", body).Code)
	require.Equal(t, 409, f.call("POST", path, owner.ClientID, "", body).Code)
	require.Equal(t, 422, f.call("POST", path, owner.ClientID, "", map[string]any{"actor": "admin"}).Code)
	identity := f.verifier[owner.ClientID]
	identity.Scopes = []string{"runs:start", "runs:read"}
	f.verifier["limited"] = identity
	require.Equal(t, 403, f.call("POST", path, "limited", "", body).Code)
	require.NoError(t, f.directory.UpdateModule(t.Context(), "consumers", func(s *access.State) error {
		account := s.ServiceAccounts[owner.ClientID]
		account.Scopes = []string{"runs:start", "runs:read"}
		s.ServiceAccounts[owner.ClientID] = account
		return nil
	}))
	require.Equal(t, 403, f.call("POST", path, owner.ClientID, "", body).Code)
}

func TestConsumerOpenAPI(t *testing.T) {
	var spec map[string]any
	require.NoError(t, json.Unmarshal(consumerOpenAPI, &spec))
	require.Equal(t, "3.0.3", spec["openapi"])
	paths := spec["paths"].(map[string]any)
	require.Len(t, paths, 8)
	for _, path := range []string{"/workflows", "/workflows/{id}", "/runs", "/runs/{id}", "/runs/{id}/cancel", "/runs/{id}/callbacks/{step}", "/runs/{id}/callbacks/{step}/uploads", "/runs/{id}/callbacks/{step}/uploads/{file}"} {
		require.Contains(t, paths, path)
	}
	f := newConsumerFixture(t)
	response := f.call("GET", "/api/v1/openapi.json", "", "", nil)
	require.Equal(t, 200, response.Code)
	require.JSONEq(t, string(consumerOpenAPI), response.Body.String())
}

func TestConsumerRetirementPreservesExistingRun(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	start := f.call("POST", "/api/v1/runs", a.ClientID, "before-retirement", startBody())
	require.Equal(t, 202, start.Code)
	id := responseID(t, start)
	tenant, err := f.g.tenant(t.Context(), f.team)
	require.NoError(t, err)
	latest, err := tenant.backend.Get("main", nil)
	require.NoError(t, err)
	require.NoError(t, tenant.backend.RetirePublished(t.Context(), "main", latest.Version))
	newer := f.call("POST", "/api/v1/runs", a.ClientID, "after-retirement", startBody())
	require.Equal(t, 409, newer.Code)
	require.Contains(t, newer.Body.String(), "workflow_retired")
	repeated := f.call("POST", "/api/v1/runs", a.ClientID, "before-retirement", startBody())
	require.Equal(t, 202, repeated.Code)
	require.Equal(t, id, responseID(t, repeated))
	require.Equal(t, 1, f.c.starts)
	require.Equal(t, 200, f.call("GET", "/api/v1/runs/"+id, a.ClientID, "", nil).Code)
}

func TestNewWorkflowGrantReturnsFullRunData(t *testing.T) {
	f := newConsumerFixture(t)
	policy := consumer.Policy{Name: "Order service", Scopes: consumer.Scopes, RequestsPerMinute: 60, MaxConcurrentRuns: 2, Grants: []consumer.Grant{{DefinitionID: "main", Versions: []int{1}}}}
	w := f.call("POST", f.adminPath(), "admin", "", policy)
	require.Equal(t, 201, w.Code, w.Body.String())
	var created struct {
		Account consumer.Account `json:"account"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	a := created.Account
	require.True(t, a.Grants[0].FullRunData)
	f.verifier[a.ClientID] = consumer.Identity{ClientID: a.ClientID, Subject: a.Subject, Generation: a.Generation, Scopes: a.Scopes}
	w = f.call("POST", "/api/v1/runs", a.ClientID, "full-run-data", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	id := responseID(t, w)
	w = f.call("GET", "/api/v1/runs/"+id, a.ClientID, "", nil)
	require.Equal(t, 200, w.Code, w.Body.String())
	var run struct{ Input, Output map[string]any }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &run))
	require.Equal(t, map[string]any{"name": "Avery", "password": "[REDACTED]"}, run.Input)
	require.Equal(t, map[string]any{"public": "ok", "private": "hidden", "details": map[string]any{"api_key": "[REDACTED]", "safe": "visible"}}, run.Output)
	require.Equal(t, 404, f.call("GET", "/api/v1/runs/"+id, f.account().ClientID, "", nil).Code)
	require.Equal(t, []any{"done", map[string]any{"token": "[REDACTED]"}}, runData([]any{"done", map[string]any{"token": "value"}}, true, nil))
	require.Equal(t, "complete", runData("complete", true, nil))
}

func TestAllWorkflowsReplacesGrantsAndTracksTeamPublications(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	accountPath := f.adminPath() + "/" + a.ClientID
	policy := a.Policy
	policy.AllWorkflows = true
	// An existing client can send the old list during conversion. Persist only the new policy.
	w := f.call("PUT", accountPath, "admin", "", policy)
	require.Equal(t, 200, w.Code, w.Body.String())
	state, _, err := f.directory.Repo.Read(t.Context())
	require.NoError(t, err)
	stored := state.ServiceAccounts[a.ClientID]
	require.True(t, stored.AllWorkflows)
	require.Empty(t, stored.Grants)
	require.Equal(t, a.Generation, stored.Generation)
	tenant, err := f.g.tenant(t.Context(), f.team)
	require.NoError(t, err)
	d, err := tenant.backend.Get("main", nil)
	require.NoError(t, err)
	d.ID, d.Name = "orders", "Orders"
	_, err = tenant.backend.SaveDraft(d)
	require.NoError(t, err)
	list := func(path string) *httptest.ResponseRecorder {
		return f.call("GET", "/api/v1/workflows"+path, a.ClientID, "", nil)
	}
	require.Equal(t, 404, list("/orders").Code)
	otherTeam, err := f.directory.CreateTeam(t.Context(), access.User{ID: "admin", Email: "admin@example.test"}, f.org, "Other team")
	require.NoError(t, err)
	otherTenant, err := f.g.tenant(t.Context(), otherTeam)
	require.NoError(t, err)
	foreign := d
	foreign.ID = "other-team-only"
	_, err = otherTenant.backend.SaveDraft(foreign)
	require.NoError(t, err)
	_, err = otherTenant.backend.Publish(foreign.ID)
	require.NoError(t, err)
	require.Equal(t, 404, list("/"+foreign.ID).Code)
	foreignInput := startBody()
	foreignInput["definition_id"] = foreign.ID
	require.Equal(t, 404, f.call("POST", "/api/v1/runs", a.ClientID, "other-team-start", foreignInput).Code)
	_, err = tenant.backend.Publish(d.ID)
	require.NoError(t, err)
	d.Name = "Updated orders"
	_, err = tenant.backend.SaveDraft(d)
	require.NoError(t, err)
	_, err = tenant.backend.Publish(d.ID)
	require.NoError(t, err)
	w = list("/orders?limit=1")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"next_cursor":"1"`)
	require.Contains(t, w.Body.String(), `"full_run_data":true`)
	require.Contains(t, list("/orders?limit=1&after=1").Body.String(), `"version":2`)
	require.Equal(t, 404, list("/child").Code)
	body := startBody()
	body["definition_id"], body["version"] = "orders", 2
	start := f.call("POST", "/api/v1/runs", a.ClientID, "all-orders-start", body)
	require.Equal(t, 202, start.Code, start.Body.String())
	runPath := "/api/v1/runs/" + responseID(t, start)
	require.Equal(t, 200, f.call("GET", runPath, a.ClientID, "", nil).Code)
	other := f.account()
	other.AllWorkflows = true
	require.Equal(t, 200, f.call("PUT", f.adminPath()+"/"+other.ClientID, "admin", "", other.Policy).Code)
	require.Equal(t, 404, f.call("GET", runPath, other.ClientID, "", nil).Code)
	body["definition_id"] = "child"
	body["version"] = 1
	require.Equal(t, 422, f.call("POST", "/api/v1/runs", a.ClientID, "all-child-start", body).Code)
	body["version"] = 0
	require.Equal(t, 403, f.call("POST", "/api/v1/runs", a.ClientID, "all-draft-start", body).Code)
	require.NoError(t, tenant.backend.RetirePublished(t.Context(), d.ID, 2))
	require.Equal(t, 404, list("/orders").Code)
	body["definition_id"], body["version"] = "orders", 2
	require.Equal(t, 409, f.call("POST", "/api/v1/runs", a.ClientID, "retired-orders-start", body).Code)
	require.Equal(t, 200, f.call("GET", runPath, a.ClientID, "", nil).Code)
	require.Equal(t, 200, f.call("PUT", accountPath, "admin", "", a.Policy).Code)
	require.Equal(t, 404, f.call("GET", runPath, a.ClientID, "", nil).Code)
	require.Equal(t, 403, f.call("POST", "/api/v1/runs", a.ClientID, "selected-orders-start", body).Code)
}

func TestCreateAllWorkflowsWithoutExplicitGrants(t *testing.T) {
	f := newConsumerFixture(t)
	policy := consumer.Policy{Name: "Read team catalog", Scopes: []string{"workflows:read"}, AllWorkflows: true, RequestsPerMinute: 60, MaxConcurrentRuns: 1}
	w := f.call("POST", f.adminPath(), "admin", "", policy)
	require.Equal(t, 201, w.Code, w.Body.String())
	var result struct {
		Account consumer.Account `json:"account"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	a := result.Account
	require.True(t, a.AllWorkflows)
	require.Empty(t, a.Grants)
	f.verifier[a.ClientID] = consumer.Identity{ClientID: a.ClientID, Subject: a.Subject, Generation: a.Generation, Scopes: a.Scopes}
	require.Equal(t, 200, f.call("GET", "/api/v1/workflows/main", a.ClientID, "", nil).Code)
	require.Equal(t, 403, f.call("POST", "/api/v1/runs", a.ClientID, "read-only-start", startBody()).Code)
}

func TestConsumerCustomRunTags(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	body := startBody()
	for _, tags := range [][]string{{"a", "b", "c", "d"}, {" "}, {"a", " a "}, {strings.Repeat("x", 65)}, {"a\nb"}} {
		body["tags"] = tags
		require.Equal(t, 422, f.call("POST", "/api/v1/runs", a.ClientID, "custom-tags", body).Code)
	}
	body["tags"] = []string{"customer", " east ", "invoice"}
	w := f.call("POST", "/api/v1/runs", a.ClientID, "custom-tags", body)
	require.Equal(t, 202, w.Code, w.Body.String())
	id := responseID(t, w)
	tenant, err := f.g.tenant(context.Background(), f.team)
	require.NoError(t, err)
	record, err := tenant.backend.GetRun(id)
	require.NoError(t, err)
	require.Equal(t, []string{"customer", "east", "invoice"}, record.Tags)
	body["tags"] = []string{"invoice", "east", "customer"}
	require.Equal(t, 202, f.call("POST", "/api/v1/runs", a.ClientID, "custom-tags", body).Code)
	body["tags"] = []string{"east"}
	require.Equal(t, 409, f.call("POST", "/api/v1/runs", a.ClientID, "custom-tags", body).Code)
}

func TestConsumerDraftRunAccess(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	admin := f.adminPath() + "/" + a.ClientID
	body := startBody()
	body["version"] = 0
	start := func(key string) *httptest.ResponseRecorder {
		return f.call("POST", "/api/v1/runs", a.ClientID, key, body)
	}
	require.Equal(t, 403, start("default-denied").Code)
	policy := a.Policy
	policy.AllowDraftRuns = true
	update := func() {
		t.Helper()
		w := f.call("PUT", admin, "admin", "", policy)
		require.Equal(t, 200, w.Code, w.Body.String())
	}
	update()
	require.Equal(t, 403, start("unlisted-draft").Code)
	policy.Grants[0].Versions = []int{0, 1}
	update()
	delete(body, "version")
	require.Equal(t, 422, start("missing-version").Code)
	body["version"] = 0
	started := start("draft-original")
	require.Equal(t, 202, started.Code, started.Body.String())
	id := responseID(t, started)
	tenant, err := f.g.tenant(context.Background(), f.team)
	require.NoError(t, err)
	record, err := tenant.backend.GetRun(id)
	require.NoError(t, err)
	require.Equal(t, "consumer_draft", record.TriggerType)
	zero := 0
	draft, err := tenant.backend.Get("main", &zero)
	require.NoError(t, err)
	draft.InputSchema = map[string]any{"type": "object", "required": []string{"new_field"}}
	_, err = tenant.backend.SaveDraft(draft)
	require.NoError(t, err)
	retry := start("draft-original")
	require.Equal(t, 202, retry.Code, retry.Body.String())
	require.Equal(t, id, responseID(t, retry))
	require.Equal(t, 422, start("draft-after-edit").Code)
	policy.AllWorkflows = true
	policy.Grants = nil
	update()
	listed := f.call("GET", "/api/v1/workflows/main", a.ClientID, "", nil)
	require.Equal(t, 200, listed.Code, listed.Body.String())
	require.Contains(t, listed.Body.String(), `"version":0`)
	body["definition_id"] = "child"
	require.Equal(t, 422, start("direct-child").Code)
	body["definition_id"] = "main"
	policy.AllowDraftRuns = false
	update()
	require.Equal(t, 403, start("disabled-draft").Code)
	require.Equal(t, 404, f.call("GET", "/api/v1/runs/"+id, a.ClientID, "", nil).Code)
}

func TestConsumerMaxConcurrentRuns10000AndMonotonicSequence(t *testing.T) {
	require.Equal(t, 10000, consumer.MaxConcurrentRunsLimit)
	f := newConsumerFixture(t)
	policy := consumer.Policy{Name: "High concurrency", Scopes: consumer.Scopes, RequestsPerMinute: 1000, MaxConcurrentRuns: consumer.MaxConcurrentRunsLimit, Grants: []consumer.Grant{{DefinitionID: "main", Versions: []int{1}}}}
	w := f.call("POST", f.adminPath(), "admin", "", policy)
	require.Equal(t, 201, w.Code, w.Body.String())
	var created struct {
		Account consumer.Account `json:"account"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	a := created.Account
	require.Equal(t, 10000, a.MaxConcurrentRuns)
	f.verifier[a.ClientID] = consumer.Identity{ClientID: a.ClientID, Subject: a.Subject, Generation: a.Generation, Scopes: a.Scopes}

	policy.MaxConcurrentRuns = consumer.MaxConcurrentRunsLimit + 1
	over := f.call("POST", f.adminPath(), "admin", "", policy)
	require.Equal(t, 422, over.Code)
	require.Contains(t, over.Body.String(), "max_concurrent_runs 1..10000")

	w = f.call("POST", "/api/v1/runs", a.ClientID, "high-conc-key-1", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	id1 := responseID(t, w)
	f.c.mu.Lock()
	f.c.runs[id1] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	require.Equal(t, 200, f.call("GET", "/api/v1/runs/"+id1, a.ClientID, "", nil).Code)

	w = f.call("POST", "/api/v1/runs", a.ClientID, "high-conc-key-2", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	id2 := responseID(t, w)
	run2, ok, err := f.g.ConsumerStore.Get(context.Background(), a.ClientID, id2)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(2), run2.Sequence)
}

func TestConsumerReconcileThrottleAndLegacyMigration(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	// Seed a legacy ledger_<clientID> record before any new admission call touches this account.
	legacyKey := "legacy-migrated-key"
	legacyID := f.team + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(legacyKey))).String()
	request := struct {
		DefinitionID string         `json:"definition_id"`
		Version      int            `json:"version"`
		Input        map[string]any `json:"input"`
	}{"main", 1, map[string]any{"name": "Avery", "password": "hidden"}}
	legacy := consumer.NewLedger()
	legacy.Runs[legacyID] = consumer.Run{
		ID: legacyID, KeyHash: hashValue(legacyKey), Fingerprint: hashValue(request),
		DefinitionID: "main", Version: 1, Sequence: 7, CreatedAt: time.Now().UTC().Add(-time.Hour),
		TemporalRunID: "legacy-temporal-run", Status: "running",
	}
	f.c.mu.Lock()
	f.c.runs[legacyID] = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	f.c.mu.Unlock()
	ok, err := f.g.ConsumerStore.Swap(context.Background(), "ledger_"+a.ClientID, -1, legacy)
	require.NoError(t, err)
	require.True(t, ok)

	// Retry of the legacy key succeeds idempotently without starting a duplicate Temporal run.
	w := f.call("POST", "/api/v1/runs", a.ClientID, legacyKey, startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	require.Equal(t, legacyID, responseID(t, w))
	require.Equal(t, 0, f.c.starts)

	// Next new run gets sequence 8 (strictly greater than legacy max 7) and fills quota (active == 2).
	w = f.call("POST", "/api/v1/runs", a.ClientID, "post-migration-key", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	id2 := responseID(t, w)
	run2, found, err := f.g.ConsumerStore.Get(context.Background(), a.ClientID, id2)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(8), run2.Sequence)

	// Verify reconcile throttling: with a 1-hour interval, first full-quota call reconciles and claims;
	// cancelling after claim is still throttled until interval elapses.
	f.g.ConsumerReconcileInterval = time.Hour
	require.Equal(t, 429, f.call("POST", "/api/v1/runs", a.ClientID, "over-limit-1", startBody()).Code)
	f.c.mu.Lock()
	f.c.runs[id2] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	// Still within the 1-hour reconcile throttle, so a start does not hammer Temporal again.
	require.Equal(t, 429, f.call("POST", "/api/v1/runs", a.ClientID, "over-limit-2", startBody()).Code)
	// Clearing the throttle lets reconcile settle id2 and admit the new run.
	f.g.ConsumerReconcileInterval = -1
	require.Equal(t, 202, f.call("POST", "/api/v1/runs", a.ClientID, "over-limit-2", startBody()).Code)
}

func TestConsumerInvalidRunIDAndAbandonedNotFoundSlotRelease(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()

	// Malformed or overlong run IDs must return 404, never 503.
	require.Equal(t, 404, f.call("GET", "/api/v1/runs/a.b", a.ClientID, "", nil).Code)
	require.Equal(t, 404, f.call("GET", "/api/v1/runs/"+strings.Repeat("x", 201), a.ClientID, "", nil).Code)

	request := struct {
		DefinitionID string         `json:"definition_id"`
		Version      int            `json:"version"`
		Input        map[string]any `json:"input"`
	}{"main", 1, map[string]any{"name": "Avery", "password": "hidden"}}

	// Fill quota (2) with:
	// 1. An unattempted reservation (>10m old, AttemptedAt zero — never sent to Temporal).
	// 2. An attempted outage failure (>8m old, AttemptedAt set, TemporalRunID empty).
	unattemptedKey := "unattempted-key-1"
	unattemptedID := f.team + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(unattemptedKey))).String()
	_, res, err := f.g.ConsumerStore.Reserve(context.Background(), a.ClientID, consumer.Run{
		ID: unattemptedID, Fingerprint: hashValue(request), DefinitionID: "main", Version: 1,
		Status: "pending", CreatedAt: time.Now().UTC().Add(-20 * time.Minute),
	}, a.MaxConcurrentRuns)
	require.NoError(t, err)
	require.Equal(t, consumer.ReservationCreated, res)
	// Seed a stale payload for the unattempted orphan to prove reusing the key with a new body never runs stale input.
	swapped, err := f.g.ConsumerStore.Swap(context.Background(), "payload_"+unattemptedID, -1, model.RunInput{Input: map[string]any{"name": "STALE", "password": "old"}})
	require.NoError(t, err)
	require.True(t, swapped)

	outageKey := "outage-attempted-key-1"
	outageID := f.team + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(outageKey))).String()
	_, res, err = f.g.ConsumerStore.Reserve(context.Background(), a.ClientID, consumer.Run{
		ID: outageID, Fingerprint: hashValue(request), DefinitionID: "main", Version: 1,
		Status: "pending", CreatedAt: time.Now().UTC().Add(-12 * time.Minute),
		AttemptedAt: time.Now().UTC().Add(-9 * time.Minute),
	}, a.MaxConcurrentRuns)
	require.NoError(t, err)
	require.Equal(t, consumer.ReservationCreated, res)
	// Verify a 7m30s attempted run (within the 8m grace margin) is not prematurely released.
	require.Empty(t, expiredNotFoundStatus(nil, consumer.Run{AttemptedAt: time.Now().UTC().Add(-7*time.Minute - 30*time.Second)}, 24*time.Hour))

	// Neither exists in Temporal (NotFound); reconcile releases both slots immediately
	// (8m for outage failure, NOT retention+1h!) so a fresh start succeeds.
	w := f.call("POST", "/api/v1/runs", a.ClientID, "fresh-after-notfound", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())

	// Unattempted orphan and its payload were deleted cleanly, so reusing its key with a DIFFERENT body runs the NEW payload.
	_, ok, err := f.g.ConsumerStore.Get(context.Background(), a.ClientID, unattemptedID)
	require.NoError(t, err)
	require.False(t, ok)
	freshBody := map[string]any{"definition_id": "main", "version": 1, "input": map[string]any{"name": "FRESH", "password": "new"}}
	retryUnattempted := f.call("POST", "/api/v1/runs", a.ClientID, unattemptedKey, freshBody)
	require.Equal(t, 202, retryUnattempted.Code, retryUnattempted.Body.String())
	var storedPayload model.RunInput
	_, err = f.g.ConsumerStore.Read(context.Background(), "payload_"+unattemptedID, &storedPayload)
	require.NoError(t, err)
	require.Equal(t, "FRESH", storedPayload.Input["name"])

	// Outage-attempted key was settled as failed and retrying it still fails closed with 409 start_uncertain.
	outageRun, ok, err := f.g.ConsumerStore.Get(context.Background(), a.ClientID, outageID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "failed", outageRun.Status)
	retryOutage := f.call("POST", "/api/v1/runs", a.ClientID, outageKey, startBody())
	require.Equal(t, 409, retryOutage.Code, retryOutage.Body.String())
	require.Contains(t, retryOutage.Body.String(), "start_uncertain")
}

func TestConsumerConcurrentStartsAtFullQuotaWithDefaultThrottle(t *testing.T) {
	f := newConsumerFixture(t)
	// Use default reconcile interval (0 -> 1s) with limit 5.
	policy := consumer.Policy{
		Name: "Burst limit 5", Scopes: consumer.Scopes, RequestsPerMinute: 1000, MaxConcurrentRuns: 5,
		Grants: []consumer.Grant{{DefinitionID: "main", Versions: []int{1}}},
	}
	w := f.call("POST", f.adminPath(), "admin", "", policy)
	require.Equal(t, 201, w.Code, w.Body.String())
	var created struct {
		Account consumer.Account `json:"account"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	a := created.Account
	f.verifier[a.ClientID] = consumer.Identity{ClientID: a.ClientID, Subject: a.Subject, Generation: a.Generation, Scopes: a.Scopes}

	// Start 5 runs and mark all 5 completed in Temporal without polling them.
	for i := 0; i < 5; i++ {
		r := f.call("POST", "/api/v1/runs", a.ClientID, fmt.Sprintf("fill-key-%d", i), startBody())
		require.Equal(t, 202, r.Code, r.Body.String())
		id := responseID(t, r)
		f.c.mu.Lock()
		f.c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		f.c.mu.Unlock()
	}

	// Fire 3 concurrent starts while default 1s reconcile throttle is active:
	// coalesced reconciliation must settle all 5 finished runs so all 3 succeed 202 (no false 429).
	codes := make([]int, 3)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r := f.call("POST", "/api/v1/runs", a.ClientID, fmt.Sprintf("burst-after-done-%d", idx), startBody())
			codes[idx] = r.Code
		}(i)
	}
	wg.Wait()
	require.Equal(t, []int{202, 202, 202}, codes)
}

func TestConsumerBackgroundReconcileSettlesQuietAccount(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account() // limit 2

	// Start 1 run (account never hits Full) and mark it completed in Temporal without polling.
	w := f.call("POST", "/api/v1/runs", a.ClientID, "bg-reconcile-key", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	id := responseID(t, w)
	f.c.mu.Lock()
	f.c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()

	// Background sweep settles the completed run even though quota was never full.
	f.g.ReconcileActiveAccounts(context.Background())
	settled, ok, err := f.g.ConsumerStore.Get(context.Background(), a.ClientID, id)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "completed", settled.Status)

	// Idempotent retry on completed run returns 202 immediately without re-reserving or starting Temporal.
	retryCompleted := f.call("POST", "/api/v1/runs", a.ClientID, "bg-reconcile-key", startBody())
	require.Equal(t, 202, retryCompleted.Code, retryCompleted.Body.String())
	require.Equal(t, 1, f.c.starts)
}

type reserveBarrierRepo struct {
	consumer.Repository
	reserved chan struct{}
	resume   chan struct{}
}

func (b *reserveBarrierRepo) Reserve(ctx context.Context, id string, run consumer.Run, limit int) (consumer.Run, consumer.Reservation, error) {
	r, res, err := b.Repository.Reserve(ctx, id, run, limit)
	if err == nil && res == consumer.ReservationCreated {
		close(b.reserved)
		select {
		case <-b.resume:
		case <-ctx.Done():
			return r, res, ctx.Err()
		}
	}
	return r, res, err
}

func TestConsumerConcurrentDraftRemainsPinned(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	a.Policy.AllowDraftRuns = true
	a.Policy.Grants[0].Versions = []int{0, 1}
	require.Equal(t, 200, f.call("PUT", f.adminPath()+"/"+a.ClientID, "admin", "", a.Policy).Code)
	body := startBody()
	body["version"] = 0
	ctx := t.Context()
	original := f.g.ConsumerStore
	b := &reserveBarrierRepo{original, make(chan struct{}), make(chan struct{})}
	f.g.ConsumerStore = b
	start := func() *httptest.ResponseRecorder {
		return f.call("POST", "/api/v1/runs", a.ClientID, "same-request-key", body)
	}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- start() }()
	defer func() {
		select {
		case <-b.resume:
		default:
			close(b.resume)
		}
	}()
	select {
	case <-b.reserved:
	case <-time.After(5 * time.Second):
		t.Fatal("start did not reserve")
	}
	tenant, err := f.g.tenant(ctx, f.team)
	require.NoError(t, err)
	zero := 0
	draft, err := tenant.backend.Get("main", &zero)
	require.NoError(t, err)
	draft.Name = "Edited while first request was open"
	_, err = tenant.backend.SaveDraft(draft)
	require.NoError(t, err)
	second := start()
	require.Equal(t, 202, second.Code, second.Body.String())
	id := responseID(t, second)
	var before, after model.RunInput
	_, err = original.Read(ctx, "payload_"+id, &before)
	require.NoError(t, err)
	require.Equal(t, draft.Name, before.Definition.Name)
	close(b.resume)
	first := <-done
	require.Equal(t, 202, first.Code, first.Body.String())
	_, err = original.Read(ctx, "payload_"+id, &after)
	require.NoError(t, err)
	require.Equal(t, before.Definition.Name, after.Definition.Name, "stored snapshot must remain immutable after retry started execution")
}

type existingReserveBarrierRepo struct {
	consumer.Repository
	reserved chan struct{}
	resume   chan struct{}
}

func (b *existingReserveBarrierRepo) Reserve(ctx context.Context, id string, run consumer.Run, limit int) (consumer.Run, consumer.Reservation, error) {
	r, res, err := b.Repository.Reserve(ctx, id, run, limit)
	if err == nil && res == consumer.ReservationExisting {
		close(b.reserved)
		select {
		case <-b.resume:
		case <-ctx.Done():
			return r, res, ctx.Err()
		}
	}
	return r, res, err
}

func TestConsumerReleaseRaceDoesNotLeaveOrphanPayload(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	ctx := t.Context()

	// Seed an old unattempted reservation (>10m) with no payload yet.
	key := "release-race-key"
	id := f.team + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(key))).String()
	oldReq := struct {
		DefinitionID string         `json:"definition_id"`
		Version      int            `json:"version"`
		Input        map[string]any `json:"input"`
	}{"main", 1, map[string]any{"name": "OLD", "password": "old"}}
	oldCreated := time.Now().UTC().Add(-20 * time.Minute)
	_, res, err := f.g.ConsumerStore.Reserve(ctx, a.ClientID, consumer.Run{
		ID: id, Fingerprint: hashValue(oldReq), DefinitionID: "main", Version: 1, Status: "pending", CreatedAt: oldCreated,
	}, a.MaxConcurrentRuns)
	require.NoError(t, err)
	require.Equal(t, consumer.ReservationCreated, res)

	// Retry A observes ReservationExisting and pauses before Update(AttemptedAt).
	original := f.g.ConsumerStore
	b := &existingReserveBarrierRepo{original, make(chan struct{}), make(chan struct{})}
	f.g.ConsumerStore = b
	oldBody := map[string]any{"definition_id": "main", "version": 1, "input": map[string]any{"name": "OLD", "password": "old"}}
	retryDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		retryDone <- f.call("POST", "/api/v1/runs", a.ClientID, key, oldBody)
	}()
	select {
	case <-b.reserved:
	case <-time.After(5 * time.Second):
		t.Fatal("retry did not hit Reserve")
	}

	// While Retry A is paused, reconciliation releases the unattempted reservation.
	released, err := original.ReleaseUnattempted(ctx, a.ClientID, id, oldCreated)
	require.NoError(t, err)
	require.True(t, released)

	// Resume Retry A: Update must fail with ErrNotFound before writing payload_<id>.
	close(b.resume)
	retryResp := <-retryDone
	require.NotEqual(t, 202, retryResp.Code)
	var orphan model.RunInput
	_, err = original.Read(ctx, "payload_"+id, &orphan)
	require.ErrorIs(t, err, consumer.ErrNotFound, "failed retry must never write an orphaned payload after release")

	// A new start reusing the key with different input must pin and execute the fresh input.
	f.g.ConsumerStore = original
	freshBody := map[string]any{"definition_id": "main", "version": 1, "input": map[string]any{"name": "FRESH", "password": "new"}}
	freshResp := f.call("POST", "/api/v1/runs", a.ClientID, key, freshBody)
	require.Equal(t, 202, freshResp.Code, freshResp.Body.String())
	var stored model.RunInput
	_, err = original.Read(ctx, "payload_"+id, &stored)
	require.NoError(t, err)
	require.Equal(t, "FRESH", stored.Input["name"])
}

type replacingReserveStore struct {
	consumer.Repository
	afterExisting func(consumer.Run)
}

func (r replacingReserveStore) Reserve(ctx context.Context, clientID string, run consumer.Run, limit int) (consumer.Run, consumer.Reservation, error) {
	prior, result, err := r.Repository.Reserve(ctx, clientID, run, limit)
	if err == nil && result == consumer.ReservationExisting {
		r.afterExisting(prior)
	}
	return prior, result, err
}

func TestConsumerStaleReservationCannotStartReplacement(t *testing.T) {
	f := newConsumerFixture(t)
	a, ctx, key := f.account(), t.Context(), "test-reservation-key"
	id := a.TeamID + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(key))).String()
	body := startBody()
	payload := struct {
		DefinitionID string         `json:"definition_id"`
		Version      int            `json:"version"`
		Input        map[string]any `json:"input"`
	}{"main", 1, body["input"].(map[string]any)}
	// 1. An old unattempted reservation exists for this key and body.
	initial := consumer.Run{ID: id, Fingerprint: hashValue(payload), DefinitionID: "main", Version: 1, Status: "pending", CreatedAt: time.Now().Add(-20 * time.Minute)}
	repo := f.g.ConsumerStore
	_, result, err := repo.Reserve(ctx, a.ClientID, initial, a.MaxConcurrentRuns)
	require.NoError(t, err)
	require.Equal(t, consumer.ReservationCreated, result)
	// 2. While this request runs, reconciliation releases it and a different body reserves the key.
	f.g.ConsumerStore = replacingReserveStore{repo, func(prior consumer.Run) {
		released, err := repo.ReleaseUnattempted(ctx, a.ClientID, id, prior.CreatedAt)
		require.NoError(t, err)
		require.True(t, released)
		payload.Input = map[string]any{"name": "replacement"}
		fresh := consumer.Run{ID: id, Fingerprint: hashValue(payload), DefinitionID: "main", Version: 1, Status: "pending"}
		_, result, err := repo.Reserve(ctx, a.ClientID, fresh, a.MaxConcurrentRuns)
		require.NoError(t, err)
		require.Equal(t, consumer.ReservationCreated, result)
	}}
	// 3. The stale request must not pin its payload or start the replacement run.
	response := f.call("POST", "/api/v1/runs", a.ClientID, key, body)
	require.Equal(t, 409, response.Code, response.Body.String())
	require.Contains(t, response.Body.String(), "idempotency_conflict")
	require.Zero(t, f.c.starts)
	var stored model.RunInput
	_, err = repo.Read(ctx, "payload_"+id, &stored)
	require.ErrorIs(t, err, consumer.ErrNotFound)
	run, found, err := repo.Get(ctx, a.ClientID, id)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, run.AttemptedAt.IsZero())
}

type failStartAudit struct{ store.Audits }

func (a failStartAudit) AppendAudit(event store.AuditEvent) (store.AuditEvent, error) {
	if event.EventType == "workflow.started" {
		return event, errors.New("injected audit write failure")
	}
	return a.Audits.AppendAudit(event)
}

func TestConsumerTerminalRetryRepairsStartAudit(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	tenant, err := f.g.tenant(t.Context(), a.TeamID)
	require.NoError(t, err)
	audits := tenant.server.modules.Audits
	// 1. Temporal accepts the start, but the workflow.started audit write fails.
	tenant.server.modules.Audits = failStartAudit{audits}
	key := "test-start-audit-key"
	start := func() int { return f.call("POST", "/api/v1/runs", a.ClientID, key, startBody()).Code }
	require.Equal(t, 503, start())
	tenant.server.modules.Audits = audits
	// 2. Reconciliation settles the run before the caller retries.
	id := a.TeamID + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(key))).String()
	f.c.mu.Lock()
	f.c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	f.g.ReconcileActiveAccounts(t.Context())
	run, found, err := f.g.ConsumerStore.Get(t.Context(), a.ClientID, id)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "completed", run.Status)
	// 3. Each terminal retry answers 202 and leaves exactly one start audit.
	require.Equal(t, 202, start())
	require.Equal(t, 202, start())
	events, err := audits.ListAudit(id, "", 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "workflow.started", events[0].EventType)
	require.Equal(t, 1, f.c.starts)
}

type failRunStart struct {
	store.Runs
	fail *bool
}

func (r failRunStart) RecordRunStart(v store.RunRecord) (store.RunRecord, error) {
	if *r.fail {
		return v, errors.New("injected run record failure")
	}
	return r.Runs.RecordRunStart(v)
}

// Temporal accepts the start, the run record write fails, and the run finishes before
// any retry: reconciliation writes the full record and the start audit by itself.
func TestConsumerReconcileWritesCompleteRunRecordAndStartAudit(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()
	tenant, err := f.g.tenant(t.Context(), a.TeamID)
	require.NoError(t, err)
	fail := true
	tenant.server.modules.Runs = failRunStart{tenant.server.modules.Runs, &fail}
	key, body := "reconcile-record-key", startBody()
	body["tags"] = []string{"billing"}
	require.Equal(t, 503, f.call("POST", "/api/v1/runs", a.ClientID, key, body).Code)
	startedBy := time.Now().UTC()
	time.Sleep(20 * time.Millisecond)
	fail = false
	id := a.TeamID + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(key))).String()
	f.c.mu.Lock()
	f.c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	f.g.ReconcileActiveAccounts(t.Context())
	saved, err := tenant.server.modules.Runs.GetRun(id)
	require.NoError(t, err)
	require.Equal(t, []string{"billing"}, saved.Tags)
	require.NotEmpty(t, saved.Input)
	// The repaired record and audit keep the start time, not the reconcile time.
	notAfterStart := func(value string) {
		at, err := time.Parse(time.RFC3339Nano, value)
		require.NoError(t, err)
		require.False(t, at.After(startedBy), "%s is after the start (%s)", value, startedBy)
	}
	notAfterStart(saved.CreatedAt)
	starts := func() int {
		events, err := tenant.server.modules.Audits.ListAudit(id, "", 50)
		require.NoError(t, err)
		n := 0
		for _, e := range events {
			if e.EventType == "workflow.started" {
				n++
				notAfterStart(e.CreatedAt)
			}
		}
		return n
	}
	require.Equal(t, 1, starts())
	require.Equal(t, 202, f.call("POST", "/api/v1/runs", a.ClientID, key, body).Code)
	require.Equal(t, 1, starts())
}

// A timed-out batch of describes must rotate behind unchecked runs so later passes
// still reach completed runs behind them, while keeping timed-out slots reserved.
func TestConsumerReconcileRotatesWhenOneDescribeUsesBudget(t *testing.T) {
	inner := &executionClient{runs: map[string]enumspb.WorkflowExecutionStatus{}}
	fast := ""
	f := newConsumerFixtureClient(t, slowFirstBatchDescribe{inner, &fast}, "queue")
	f.g.ConsumerReconcileInterval = -1
	a := f.account()
	tenant, err := f.g.tenant(t.Context(), a.TeamID)
	require.NoError(t, err)
	ctx := t.Context()
	for i := 0; i < 17; i++ {
		id := fmt.Sprintf("%s-consumer-rotate-%03d", a.TeamID, i)
		_, _, err := f.g.ConsumerStore.Reserve(ctx, a.ClientID, consumer.Run{ID: id, Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "running", TemporalRunID: "22222222-2222-4222-8222-222222222222", CreatedAt: time.Now().UTC()}, 17)
		require.NoError(t, err)
		fast = id
	}
	inner.runs[fast] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	// Pass 1 uses a deadline shorter than the per-call describe timeout so the shared
	// pass context expires while all 16 workers are blocked.
	shortCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err = f.g.reconcileConsumerQuota(shortCtx, tenant.server, a)
	cancel()
	require.Error(t, err)
	first, err := f.g.ConsumerStore.Stalest(ctx, a.ClientID, 1)
	require.NoError(t, err)
	require.Equal(t, fast, first[0].ID, "timed-out batch rotates behind the unchecked fast run")

	// Pass 2 checks the fast run immediately and settles it while timed-out runs stay active.
	passCtx, cancel2 := context.WithTimeout(ctx, 100*time.Millisecond)
	_, _ = f.g.reconcileConsumerQuota(passCtx, tenant.server, a)
	cancel2()
	row, ok, err := f.g.ConsumerStore.Get(ctx, a.ClientID, fast)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "completed", row.Status)
	for i := 0; i < 16; i++ {
		id := fmt.Sprintf("%s-consumer-rotate-%03d", a.TeamID, i)
		slowRow, found, gErr := f.g.ConsumerStore.Get(ctx, a.ClientID, id)
		require.NoError(t, gErr)
		require.True(t, found)
		require.Equal(t, "running", slowRow.Status)
	}
}

type slowFirstBatchDescribe struct {
	*executionClient
	fast *string
}

func (c slowFirstBatchDescribe) DescribeWorkflowExecution(ctx context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if id == *c.fast {
		return c.executionClient.DescribeWorkflowExecution(ctx, id, runID)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// With a full 5-second pass budget, the per-call describe deadline lets a fast
// completed run behind 16 hung describes settle without waiting on client polls.
func TestConsumerReconcileAdvancesPastTimedOutBatch(t *testing.T) {
	inner := &executionClient{runs: map[string]enumspb.WorkflowExecutionStatus{}}
	fast := ""
	f := newConsumerFixtureClient(t, slowFirstBatchDescribe{inner, &fast}, "queue")
	a := f.account()
	tenant, err := f.g.tenant(t.Context(), a.TeamID)
	require.NoError(t, err)
	for i := 0; i < 17; i++ {
		id := fmt.Sprintf("%s-consumer-batch-%03d", a.TeamID, i)
		_, _, err := f.g.ConsumerStore.Reserve(t.Context(), a.ClientID, consumer.Run{
			ID: id, Fingerprint: "fp", DefinitionID: "main", Version: 1,
			Status: "running", TemporalRunID: "22222222-2222-4222-8222-222222222222",
			CreatedAt: time.Now().UTC(),
		}, 17)
		require.NoError(t, err)
		fast = id
	}
	inner.runs[fast] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, _ = f.g.reconcileConsumerQuota(ctx, tenant.server, a)
		cancel()
		if row, ok, gErr := f.g.ConsumerStore.Get(t.Context(), a.ClientID, fast); gErr == nil && ok && row.Status == "completed" {
			break
		}
	}
	row, ok, err := f.g.ConsumerStore.Get(t.Context(), a.ClientID, fast)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "completed", row.Status)
}

// Keep the real admission ordering and rotation, but fill a batch with one failed repair.
type singleRunBatchStore struct{ consumer.Repository }

func (s singleRunBatchStore) Stalest(ctx context.Context, clientID string, limit int) ([]consumer.Run, error) {
	return s.Repository.Stalest(ctx, clientID, min(limit, 1))
}

func TestConsumerReconcileAdvancesPastFailedRunRepair(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account() // two concurrent runs
	tenant, err := f.g.tenant(t.Context(), a.TeamID)
	require.NoError(t, err)
	f.g.ConsumerStore = singleRunBatchStore{f.g.ConsumerStore}

	// Temporal starts both runs, but only the second has a history record.
	fail := true
	tenant.server.modules.Runs = failRunStart{tenant.server.modules.Runs, &fail}
	require.Equal(t, 503, f.call("POST", "/api/v1/runs", a.ClientID, "missing-history", startBody()).Code)
	first := f.c.options.ID
	fail = false
	w := f.call("POST", "/api/v1/runs", a.ClientID, "recorded-run", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	second := responseID(t, w)
	f.c.runs[second] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED

	// Keep the repair broken across both passes. Only the completed run may free a slot.
	fail = true
	_, err = f.g.reconcileConsumerQuota(t.Context(), tenant.server, a)
	require.ErrorContains(t, err, "injected run record failure")
	_, err = f.g.reconcileConsumerQuota(t.Context(), tenant.server, a)
	require.NoError(t, err)
	row, ok, err := f.g.ConsumerStore.Get(t.Context(), a.ClientID, second)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "completed", row.Status)

	// The first run is still eligible for repair and still counts against the limit.
	fail = false
	_, err = f.g.reconcileConsumerQuota(t.Context(), tenant.server, a)
	require.NoError(t, err)
	_, err = tenant.server.modules.Runs.GetRun(first)
	require.NoError(t, err)
	require.Equal(t, 202, f.call("POST", "/api/v1/runs", a.ClientID, "use-freed-slot", startBody()).Code)
	full := f.call("POST", "/api/v1/runs", a.ClientID, "over-quota", startBody())
	require.Equal(t, 429, full.Code, full.Body.String())
	require.Contains(t, full.Body.String(), "concurrency_limit")
}

// When Temporal confirms a still-running execution whose RecordRunStart failed on the
// start request, reconciliation writes the run record and workflow.started audit
// immediately (without waiting for completion), preserves the start time, and avoids
// duplicates across repeated passes.
func TestConsumerReconcileRepairsRunningRunAndAudit(t *testing.T) {
	f := newConsumerFixture(t)
	f.g.ConsumerReconcileInterval = -1
	a := f.account()
	tenant, err := f.g.tenant(t.Context(), a.TeamID)
	require.NoError(t, err)
	fail := true
	tenant.server.modules.Runs = failRunStart{tenant.server.modules.Runs, &fail}
	require.Equal(t, 503, f.call("POST", "/api/v1/runs", a.ClientID, "test-running-record-repair", startBody()).Code)
	startedBy := time.Now().UTC()
	time.Sleep(20 * time.Millisecond)
	fail = false
	id := f.c.options.ID
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, f.c.runs[id])

	f.g.ReconcileActiveAccounts(t.Context())
	f.g.ReconcileActiveAccounts(t.Context())
	record, err := tenant.server.modules.Runs.GetRun(id)
	require.NoError(t, err)
	require.Equal(t, id, record.WorkflowID)
	require.Equal(t, "running", record.TemporalStatus)
	recAt, err := time.Parse(time.RFC3339Nano, record.CreatedAt)
	require.NoError(t, err)
	require.False(t, recAt.After(startedBy), "repaired record time %s is after start %s", recAt, startedBy)

	countStarts := func() int {
		events, listErr := tenant.server.modules.Audits.ListAudit(id, "", 50)
		require.NoError(t, listErr)
		n := 0
		for _, e := range events {
			if e.EventType == "workflow.started" {
				n++
				evAt, pErr := time.Parse(time.RFC3339Nano, e.CreatedAt)
				require.NoError(t, pErr)
				require.False(t, evAt.After(startedBy))
			}
		}
		return n
	}
	require.Equal(t, 1, countStarts())

	f.c.mu.Lock()
	f.c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	f.g.ReconcileActiveAccounts(t.Context())
	require.Equal(t, 1, countStarts())
}

func TestConsumerRetentionPruneAndTombstoneExpiry(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()

	// 1. Start a run, settle it via background reconcile, prune it, and verify 409 idempotency_key_expired.
	w := f.call("POST", "/api/v1/runs", a.ClientID, "prunable-key-1", startBody())
	require.Equal(t, 202, w.Code, w.Body.String())
	id1 := responseID(t, w)
	f.c.mu.Lock()
	f.c.runs[id1] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	f.g.ReconcileActiveAccounts(context.Background())

	pruned, err := f.g.ConsumerStore.Prune(context.Background(), time.Now().UTC().Add(time.Minute), 100)
	require.NoError(t, err)
	require.Equal(t, 1, pruned)

	var payload model.RunInput
	_, err = f.g.ConsumerStore.Read(context.Background(), "payload_"+id1, &payload)
	require.ErrorIs(t, err, consumer.ErrNotFound)
	require.Equal(t, 404, f.call("GET", "/api/v1/runs/"+id1, a.ClientID, "", nil).Code)

	retry := f.call("POST", "/api/v1/runs", a.ClientID, "prunable-key-1", startBody())
	require.Equal(t, 409, retry.Code, retry.Body.String())
	require.Contains(t, retry.Body.String(), "idempotency_key_expired")
	require.Equal(t, 1, f.c.starts)

	// 2. A pruned legacy terminal run that has no team Runs record must still return 409 idempotency_key_expired via tombstone.
	legacyKey := "legacy-no-run-record-key"
	legacyID := f.team + "-consumer-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(a.ClientID+":"+hashValue(legacyKey))).String()
	_, res, err := f.g.ConsumerStore.Reserve(context.Background(), a.ClientID, consumer.Run{
		ID: legacyID, KeyHash: hashValue(legacyKey), Fingerprint: hashValue(map[string]any{"definition_id": "main", "version": 1}),
		DefinitionID: "main", Version: 1, Status: "completed", TemporalRunID: "tr-legacy",
	}, a.MaxConcurrentRuns)
	require.NoError(t, err)
	require.Equal(t, consumer.ReservationCreated, res)
	prunedLegacy, err := f.g.ConsumerStore.Prune(context.Background(), time.Now().UTC().Add(time.Minute), 100)
	require.NoError(t, err)
	require.Equal(t, 1, prunedLegacy)

	retryLegacy := f.call("POST", "/api/v1/runs", a.ClientID, legacyKey, startBody())
	require.Equal(t, 409, retryLegacy.Code, retryLegacy.Body.String())
	require.Contains(t, retryLegacy.Body.String(), "idempotency_key_expired")
	require.Equal(t, 1, f.c.starts)
}

func TestConsumerPrunedKeyPrecedesWorkflowRetirement(t *testing.T) {
	f := newConsumerFixture(t)
	a := f.account()

	// 1. Start a run, settle it to completed, and prune its consumer record.
	start := f.call("POST", "/api/v1/runs", a.ClientID, "pruned-before-retire", startBody())
	require.Equal(t, 202, start.Code, start.Body.String())
	id := responseID(t, start)
	f.c.mu.Lock()
	f.c.runs[id] = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.c.mu.Unlock()
	f.g.ReconcileActiveAccounts(context.Background())

	pruned, err := f.g.ConsumerStore.Prune(context.Background(), time.Now().UTC().Add(time.Minute), 100)
	require.NoError(t, err)
	require.Equal(t, 1, pruned)

	// 2. Retire the published workflow while keeping the service account's grant.
	tenant, err := f.g.tenant(t.Context(), f.team)
	require.NoError(t, err)
	latest, err := tenant.backend.Get("main", nil)
	require.NoError(t, err)
	require.NoError(t, tenant.backend.RetirePublished(t.Context(), "main", latest.Version))

	// 3. Replaying the pruned key must return 409 idempotency_key_expired, not workflow_retired.
	retry := f.call("POST", "/api/v1/runs", a.ClientID, "pruned-before-retire", startBody())
	require.Equal(t, 409, retry.Code, retry.Body.String())
	require.Contains(t, retry.Body.String(), "idempotency_key_expired")
	require.Equal(t, 1, f.c.starts)

	// 4. A fresh key against the retired workflow still returns 409 workflow_retired.
	fresh := f.call("POST", "/api/v1/runs", a.ClientID, "fresh-after-retire", startBody())
	require.Equal(t, 409, fresh.Code, fresh.Body.String())
	require.Contains(t, fresh.Body.String(), "workflow_retired")
	require.Equal(t, 1, f.c.starts)

	// 5. Authorization still runs before the pruned marker check.
	ungranted := startBody()
	ungranted["definition_id"] = "other-workflow"
	forbidden := f.call("POST", "/api/v1/runs", a.ClientID, "pruned-before-retire", ungranted)
	require.Equal(t, 403, forbidden.Code, forbidden.Body.String())
	require.Contains(t, forbidden.Body.String(), "workflow_forbidden")
}

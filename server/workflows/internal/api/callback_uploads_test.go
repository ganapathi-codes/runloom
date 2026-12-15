package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/access"
	"github.com/itsneel/runloom/workflows/internal/consumer"
	"github.com/itsneel/runloom/workflows/internal/engine"
	"github.com/itsneel/runloom/workflows/internal/filenode"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

type liveFileRun struct {
	ctx        context.Context
	c          client.Client
	f          *consumerFixture
	tenant     tenantServer
	account    consumer.Account
	volume, id string
}

func startFileRun(t *testing.T, parallel, terminateOnUpdate bool) liveFileRun {
	t.Helper()
	address := os.Getenv("RUNLOOM_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("set RUNLOOM_TEST_TEMPORAL_ADDRESS to run with disposable Temporal")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	c, err := client.Dial(client.Options{HostPort: address})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	queue := "files-" + uuid.NewString()
	gatewayClient := c
	if terminateOnUpdate {
		gatewayClient = terminateCallbackClient{c}
	}
	f := newConsumerFixtureClient(t, gatewayClient, queue)
	tenant, err := f.g.tenant(ctx, f.team)
	require.NoError(t, err)
	root := t.TempDir()
	tenant.server.fileStorage.root = root
	volume := filepath.Join(root, f.team, "volume")
	require.NoError(t, os.MkdirAll(volume, 0700))
	require.NoError(t, f.directory.UpdateModule(ctx, "secrets", func(s *access.State) error {
		if s.StorageConnections == nil {
			s.StorageConnections = map[string]access.StoredStorageConnection{}
		}
		s.StorageConnections[f.team+"/files"] = access.StoredStorageConnection{TeamID: f.team, Connection: filenode.Connection{ID: "files", Provider: "nfs", Container: "volume", Writable: true}}
		return nil
	}))
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflow(engine.RunloomWorkflowWithCallbackFiles)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	a := f.account()
	draft, err := tenant.backend.Get("main", nil)
	require.NoError(t, err)
	draft.Version = 0
	draft.Steps = []model.Step{{ID: "evidence", Type: "callback", CallbackKey: "decision", Prompt: "Send evidence", OnTimeout: "fail", CallbackUpload: &model.CallbackUpload{Required: true, MaxFiles: 2, ReviewUpload: model.ReviewUpload{ConnectionID: "files", MaxBytes: 3 << 20, Extensions: []string{".pdf"}}}}}
	draft.Output = "${steps.evidence.output}"
	if parallel {
		draft.Steps = []model.Step{{ID: "batch", Type: "foreach", ForEach: &model.ForEach{Items: []any{"A", "B"}, Output: "${steps.evidence.output.file.path}", Concurrency: 2}, Branches: []model.Branch{{ID: "body", Steps: draft.Steps}}}}
		draft.Output = "${steps.batch.output}"
	}
	_, err = tenant.backend.SaveDraft(draft)
	require.NoError(t, err)
	_, err = tenant.backend.Publish("main")
	require.NoError(t, err)
	require.NoError(t, f.directory.UpdateModule(ctx, "consumers", func(s *access.State) error {
		account := s.ServiceAccounts[a.ClientID]
		account.Grants[0].Versions = []int{2}
		s.ServiceAccounts[a.ClientID] = account
		return nil
	}))
	start := startBody()
	start["version"] = 2
	resp := f.call("POST", "/api/v1/runs", a.ClientID, "callback-files", start)
	require.Equal(t, 202, resp.Code, resp.Body.String())
	return liveFileRun{ctx, c, f, tenant, a, volume, responseID(t, resp)}
}

func TestCallbackFilesLive(t *testing.T) {
	run := startFileRun(t, false, false)
	ctx, c, f, tenant, a, volume, id := run.ctx, run.c, run.f, run.tenant, run.account, run.volume, run.id
	callback := "/api/v1/runs/" + id + "/callbacks/evidence"
	post := func(value any) *httptest.ResponseRecorder { return f.call("POST", callback, a.ClientID, "", value) }
	body := map[string]any{"payload": map[string]any{"status": "done"}}
	require.Eventually(t, func() bool { return post(body).Code == 422 }, 4*time.Second, 100*time.Millisecond)
	for _, route := range []struct{ path, body string }{
		{"/api/v1/studio/callbacks/" + id + "/evidence", `{"payload":true}`},
		{"/api/v1/studio/runs/" + id + "/callbacks", `{"step_id":"evidence","payload":true}`},
	} {
		req := httptest.NewRequest("POST", route.path, bytes.NewBufferString(route.body))
		req.Header.Set("Authorization", "Bearer admin")
		req.Header.Set("X-Runloom-Team", f.team)
		rec := httptest.NewRecorder()
		f.g.ServeHTTP(rec, req)
		require.Equal(t, 422, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "requires uploaded files")
	}
	data := bytes.Repeat([]byte("synthetic evidence"), 110000)
	meta := uploadRequest{Name: "evidence.pdf", Size: int64(len(data)), ContentType: "application/pdf", SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	issue := func(meta uploadRequest) *httptest.ResponseRecorder {
		return f.call("POST", callback+"/uploads", a.ClientID, "", meta)
	}
	other := f.account()
	require.Equal(t, 404, f.call("POST", callback+"/uploads", other.ClientID, "", meta).Code)
	invalid := meta
	invalid.Name = "../wrong.pdf"
	require.Equal(t, 422, issue(invalid).Code)
	invalid.Name = "x.exe"
	require.Equal(t, 422, issue(invalid).Code)
	invalid = meta
	invalid.Size = 4 << 20
	require.Equal(t, 413, issue(invalid).Code)
	resp := issue(meta)
	require.Equal(t, 201, resp.Code, resp.Body.String())
	var target struct {
		URL  string `json:"upload_url"`
		ID   string `json:"file_id"`
		Mode string `json:"mode"`
	}
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &target))
	require.Equal(t, "proxy", target.Mode)
	put := func(token string, file []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest("PUT", target.URL, bytes.NewReader(file))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", meta.ContentType)
		rec := httptest.NewRecorder()
		f.g.ServeHTTP(rec, req)
		return rec
	}
	require.Equal(t, 404, put(other.ClientID, data).Code)
	require.Equal(t, 422, put(a.ClientID, data[1:]).Code)
	body["files"] = []string{target.ID}
	require.Equal(t, 409, post(body).Code)
	corrupt := bytes.Clone(data)
	corrupt[0] ^= 1
	require.Equal(t, 422, put(a.ClientID, corrupt).Code)
	resp = put(a.ClientID, data)
	require.Equal(t, 204, resp.Code, resp.Body.String())
	body["files"] = []string{target.ID, target.ID}
	require.Equal(t, 409, post(body).Code)
	body["files"] = []string{target.ID}
	// Storage can change independently after the PUT. Verify again before delivery.
	runRec, ok, err := f.g.ConsumerStore.Get(ctx, a.ClientID, id)
	require.NoError(t, err)
	require.True(t, ok)
	staged := filepath.Join(volume, runRec.TemporalRunID, filenode.StagingPath(target.ID))
	require.NoError(t, os.WriteFile(staged, corrupt, 0600))
	require.Equal(t, 422, post(body).Code)
	require.NoError(t, os.WriteFile(staged, data, 0600))
	first := target
	resp = issue(meta)
	require.Equal(t, 201, resp.Code)
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &target))
	require.NotEqual(t, first.ID, target.ID)
	require.Equal(t, 204, put(a.ClientID, data).Code)
	secondID := target.ID
	target = first
	body["files"] = []string{target.ID, secondID}
	resp = post(body)
	require.Equal(t, 202, resp.Code, resp.Body.String())
	var result model.RunResult
	require.NoError(t, c.GetWorkflow(ctx, id, "").Get(ctx, &result))
	output := result.Output.(map[string]any)
	file := output["file"].(map[string]any)
	require.Equal(t, "callbacks/"+target.ID+".pdf", file["path"])
	require.Equal(t, meta.SHA256, file["sha256"])
	refs := output["files"].([]any)
	require.Len(t, refs, 2)
	require.Equal(t, file, refs[0])
	require.Equal(t, secondID, refs[1].(map[string]any)["id"])
	require.Equal(t, 202, post(body).Code)
	// Lose only the database acknowledgment, as in a process restart.
	require.NoError(t, f.g.changeUploads(ctx, uploadScope{Run: id}.key(), func(items map[string]uploadTicket) error {
		ticket := items[target.ID]
		ticket.Receipt = ""
		items[target.ID] = ticket
		return nil
	}))
	require.Equal(t, 202, post(body).Code)
	body["payload"] = "changed"
	require.Equal(t, 409, post(body).Code)
	q, err := c.QueryWorkflow(ctx, id, "", "status")
	require.NoError(t, err)
	var state model.RunState
	require.NoError(t, q.Get(&state))
	require.Len(t, state.Files, 2)
	runRec, ok, err = f.g.ConsumerStore.Get(ctx, a.ClientID, id)
	require.NoError(t, err)
	require.True(t, ok)
	base := filepath.Join(volume, runRec.TemporalRunID)
	key := uploadScope{Run: id}.key()
	f.g.cleanUploads(ctx, tenant.server.fileStorage, key, time.Now().Add(2*time.Hour))
	require.NoFileExists(t, filepath.Join(base, filenode.StagingPath(target.ID)))
	got, err := os.ReadFile(filepath.Join(base, file["path"].(string)))
	require.NoError(t, err)
	require.Equal(t, len(data), len(got))
	require.Equal(t, sha256.Sum256(data), sha256.Sum256(got))
	req := httptest.NewRequest("GET", "/api/v1/studio/runs/"+id, nil)
	req.Header.Set("Authorization", "Bearer admin")
	req.Header.Set("X-Runloom-Team", f.team)
	res := httptest.NewRecorder()
	f.g.ServeHTTP(res, req)
	require.Equal(t, 200, res.Code, res.Body.String())
	archive := downloadArchive(t, f, id)
	require.Len(t, archive, 2)
	require.Equal(t, sha256.Sum256(data), sha256.Sum256([]byte(archive["storage/files/"+file["path"].(string)])))
}

type terminateCallbackClient struct{ client.Client }

func (c terminateCallbackClient) UpdateWorkflow(ctx context.Context, opts client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	if err := c.TerminateWorkflow(ctx, opts.WorkflowID, opts.RunID, "closed during delivery"); err != nil {
		return nil, err
	}
	return c.Client.UpdateWorkflow(ctx, opts)
}

func (run liveFileRun) wait(t *testing.T, count int) []waitingFileCallback {
	t.Helper()
	var status struct {
		Waiting []waitingFileCallback `json:"waiting_callbacks"`
	}
	require.Eventually(t, func() bool {
		res := run.f.call("GET", "/api/v1/runs/"+run.id, run.account.ClientID, "", nil)
		return res.Code == 200 && json.Unmarshal(res.Body.Bytes(), &status) == nil && len(status.Waiting) == count
	}, 6*time.Second, 100*time.Millisecond)
	return status.Waiting
}

func (run liveFileRun) upload(t *testing.T, step string) (string, func() *httptest.ResponseRecorder) {
	t.Helper()
	path := "/api/v1/runs/" + run.id + "/callbacks/" + step
	clientID := run.account.ClientID
	data := []byte("file for " + step)
	meta := uploadRequest{Name: "test.pdf", ContentType: "application/pdf", Size: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	issue := run.f.call("POST", path+"/uploads", clientID, "", meta)
	require.Equal(t, 201, issue.Code, issue.Body.String())
	var target struct {
		URL string `json:"upload_url"`
		ID  string `json:"file_id"`
	}
	require.NoError(t, json.Unmarshal(issue.Body.Bytes(), &target))
	req := httptest.NewRequest("PUT", target.URL, bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+clientID)
	req.Header.Set("Content-Type", meta.ContentType)
	rec := httptest.NewRecorder()
	run.f.g.ServeHTTP(rec, req)
	require.Equal(t, 204, rec.Code, rec.Body.String())
	return target.ID, func() *httptest.ResponseRecorder {
		return run.f.call("POST", path, clientID, "", map[string]any{"payload": true, "files": []string{target.ID}})
	}
}

func TestCallbackFilesTerminatedLive(t *testing.T) {
	for _, during := range []bool{false, true} {
		t.Run(fmt.Sprintf("during_update=%t", during), func(t *testing.T) {
			run := startFileRun(t, false, during)
			gate := run.wait(t, 1)[0]
			require.Equal(t, "evidence", gate.StepID)
			require.Nil(t, gate.Iteration)
			file, deliver := run.upload(t, gate.StepID)
			runRec, ok, err := run.f.g.ConsumerStore.Get(run.ctx, run.account.ClientID, run.id)
			require.NoError(t, err)
			require.True(t, ok)
			exec := runRec.TemporalRunID
			if !during {
				require.NoError(t, run.c.TerminateWorkflow(run.ctx, run.id, exec, "closed after upload"))
			}
			res := deliver()
			require.Equal(t, 409, res.Code, res.Body.String())
			require.Contains(t, res.Body.String(), "callback_not_waiting")
			base := filepath.Join(run.volume, exec)
			require.NoFileExists(t, filepath.Join(base, "callbacks", file+".pdf"))
			run.f.g.cleanUploads(run.ctx, run.tenant.server.fileStorage, uploadScope{Run: run.id}.key(), time.Now().Add(26*time.Hour))
			require.NoFileExists(t, filepath.Join(base, filenode.StagingPath(file)))
		})
	}
}

func TestCallbackFilesParallelLive(t *testing.T) {
	run := startFileRun(t, true, false)
	waiting := run.wait(t, 2)
	read := run.f.verifier[run.account.ClientID]
	read.Scopes = []string{"runs:read"}
	run.f.verifier["read-only"] = read
	path := "/api/v1/runs/" + run.id
	res := run.f.call("GET", path, "read-only", "", nil)
	require.Equal(t, 200, res.Code)
	require.NotContains(t, res.Body.String(), "waiting_callbacks")
	require.Equal(t, 404, run.f.call("GET", path, run.f.account().ClientID, "", nil).Code)
	steps := make(map[int]string)
	for _, gate := range waiting {
		require.Equal(t, "evidence", gate.NodeID)
		require.True(t, gate.Required)
		require.NotNil(t, gate.Iteration)
		steps[*gate.Iteration] = gate.StepID
	}
	require.NotEmpty(t, steps[0])
	require.NotEmpty(t, steps[1])
	require.NotEqual(t, steps[0], steps[1])
	want := make([]any, 2)
	for _, i := range []int{1, 0} {
		id, deliver := run.upload(t, steps[i])
		resp := deliver()
		require.Equal(t, 202, resp.Code, resp.Body.String())
		want[i] = "callbacks/" + id + ".pdf"
	}
	var result model.RunResult
	require.NoError(t, run.c.GetWorkflow(run.ctx, run.id, "").Get(run.ctx, &result))
	require.Equal(t, want, result.Output)
}

func TestWaitingFileCallbackAddresses(t *testing.T) {
	index := 0
	state := model.RunState{WaitingCallbacks: map[string]model.CallbackGate{
		"action-2": {StepID: "action-2", NodeID: "evidence", Iteration: &index, Upload: &model.CallbackUpload{Required: true}, Prompt: "private prompt"},
		"action-1": {StepID: "action-1", NodeID: "optional", Upload: &model.CallbackUpload{}},
		"ordinary": {StepID: "ordinary"},
	}}
	raw, err := json.Marshal(waitingFileCallbacks(state))
	require.NoError(t, err)
	require.JSONEq(t, `[{"step_id":"action-1","node_id":"optional","required":false},{"step_id":"action-2","node_id":"evidence","iteration":0,"required":true}]`, string(raw))
	require.True(t, requiresCallbackFiles(state, "evidence"))
	require.True(t, requiresCallbackFiles(state, "action-2"))
	require.False(t, requiresCallbackFiles(state, "action-1"))
	require.False(t, requiresCallbackFiles(state, "ordinary"))
}

func TestCallbackUploadClaimAndExpiry(t *testing.T) {
	f := newConsumerFixture(t)
	ctx := t.Context()
	scope := uploadScope{Run: uuid.NewString(), Step: "proof", Team: f.team, Client: "caller"}
	one, two := uuid.NewString(), uuid.NewString()
	require.NoError(t, f.g.changeUploads(ctx, scope.key(), func(items map[string]uploadTicket) error {
		for _, id := range []string{one, two} {
			items[id] = uploadTicket{Scope: scope, Instance: 4, Expires: time.Now().Add(time.Minute), File: model.CallbackFile{ID: id}}
		}
		return nil
	}))
	_, release, err := f.g.claimDelivery(ctx, scope, 4, []string{one})
	require.NoError(t, err)
	_, _, err = f.g.claimDelivery(ctx, scope, 4, []string{two})
	require.Error(t, err)
	release()
	until, release, err := f.g.claimDelivery(ctx, scope, 4, []string{two})
	require.NoError(t, err)
	defer release()
	require.NoError(t, f.g.changeUploads(ctx, scope.key(), func(items map[string]uploadTicket) error {
		ticket := items[two]
		ticket.Expires = time.Now().Add(-time.Second)
		items[two] = ticket
		return nil
	}))
	require.ErrorContains(t, f.g.markDeliveryAttempt(ctx, scope, []string{two}, "hash", until), "new upload URL")
}

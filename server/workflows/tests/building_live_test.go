package workflows_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/authoring"
	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/engine"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func buildingSample(t *testing.T) model.Definition {
	t.Helper()
	raw, err := os.ReadFile("../testdata/examples/data-building.json")
	require.NoError(t, err)
	var value any
	require.NoError(t, json.Unmarshal(raw, &value))
	compiler := jsonschema.NewCompiler()
	schema, err := compiler.Compile("../testdata/spec/workflow.schema.json")
	require.NoError(t, err)
	require.NoError(t, schema.Validate(value))
	var d model.Definition
	require.NoError(t, json.Unmarshal(raw, &d))
	d, err = definition.Normalize(d)
	require.NoError(t, err)
	return d
}

func TestBuildingSampleAndAuthoring(t *testing.T) {
	d := buildingSample(t)
	scope := authoring.Context{RootID: "parent"}
	root := model.Definition{SchemaVersion: "1.0", ID: "parent", Name: "Parent", Steps: []model.Step{}}
	updated, child, err := authoring.Build(root, scope, "child-data", authoring.Proposal{Name: "Prepare data", Steps: d.Steps})
	require.NoError(t, err)
	require.Equal(t, "child", child.Kind)
	require.Equal(t, "child-data", updated.Steps[0].DefinitionID)
}

// Opt in with an isolated local Temporal server. No real external systems are called.
func TestBuildingLiveReplay(t *testing.T) {
	address := os.Getenv("RUNLOOM_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("set RUNLOOM_TEST_TEMPORAL_ADDRESS to a disposable local server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := client.Dial(client.Options{HostPort: address})
	require.NoError(t, err)
	defer c.Close()
	queue := "building-test-" + uuid.NewString()
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflow(engine.RunloomWorkflow)
	require.NoError(t, w.Start())
	defer w.Stop()
	d := buildingSample(t)
	// A durable timer per item ensures replay crosses workflow tasks, not just
	// one synchronous in-memory evaluation.
	d.Steps[1].Branches[0].Steps = append([]model.Step{{ID: "delay", Type: "wait", Seconds: 1}}, d.Steps[1].Branches[0].Steps...)
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue, TaskQueue: queue}, engine.RunloomWorkflow, model.RunInput{
		Definition: d,
		Input: map[string]any{"customers": []any{
			map[string]any{"name": "Ada", "active": true},
			map[string]any{"name": "Grace", "email": "grace@example.test", "active": true},
			map[string]any{"name": "Inactive", "active": false},
		}},
	})
	require.NoError(t, err)
	var result model.RunResult
	require.NoError(t, run.Get(ctx, &result))
	require.Equal(t, "completed", result.Status)
	require.Equal(t, map[string]any{"count": float64(2), "customers": []any{
		map[string]any{"name": "Ada", "email": ""},
		map[string]any{"name": "Grace", "email": "grace@example.test"},
	}}, result.Output)
	replayHistory(t, ctx, c, run)
}

func replayHistory(t *testing.T, ctx context.Context, c client.Client, run client.WorkflowRun) {
	t.Helper()
	history := &historypb.History{}
	iter := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(t, err)
		history.Events = append(history.Events, event)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(engine.RunloomWorkflow)
	require.NoError(t, replayer.ReplayWorkflowHistory(nil, history))
}

// The activity stands in for the upstream API. Scheduling, retry timers and replay use Temporal.
func TestBuildingLiveReplayRecovery(t *testing.T) {
	address := os.Getenv("RUNLOOM_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("requires a disposable Temporal server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := client.Dial(client.Options{HostPort: address})
	require.NoError(t, err)
	defer c.Close()
	queue := "recovery-test-" + uuid.NewString()
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflow(engine.RunloomWorkflow)
	w.RegisterActivityWithOptions(func(_ context.Context, in model.HTTPActivityInput) (map[string]any, error) {
		switch in.Request.Headers["X-Attempt"] {
		case "attempt-0":
			return map[string]any{"status_code": 409}, nil
		case "attempt-1":
			return map[string]any{"status_code": 200}, nil
		default:
			return nil, fmt.Errorf("unexpected attempt header")
		}
	}, activity.RegisterOptions{Name: "runloom.internal.http"})
	require.NoError(t, w.Start())
	defer w.Stop()
	for _, tc := range []struct {
		name  string
		limit int
	}{{"resolved", 3}, {"exhausted", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			call := model.Step{ID: "claim", Type: "http", HTTP: &model.HTTPRequest{Method: "POST", URL: "https://example.com/claim", Headers: map[string]string{"X-Attempt": "attempt-${loop.index}"}, HandledStatuses: []int{409}}}
			poll := model.Step{ID: "poll", Type: "repeat", Repeat: &model.Repeat{MaxIterations: tc.limit, WaitSeconds: 1, Until: &model.ConditionExpression{Left: "${steps.claim.output.status_code}", Operator: "equals", Right: 200}, Output: "${steps.claim.output.status_code}"}, Branches: []model.Branch{{ID: "body", Steps: []model.Step{call}}}}
			d, err := definition.Normalize(model.Definition{SchemaVersion: "1.0", ID: "guard-test", Name: "Recovery", Steps: []model.Step{{ID: "protect", Type: "guard", Branches: []model.Branch{{ID: "body", Steps: []model.Step{poll}}, {ID: "on_error", Steps: []model.Step{{ID: "cleanup", Type: "wait", Seconds: 1}}}}}}, Output: "${steps.poll.output}"})
			require.NoError(t, err)
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue + "-" + tc.name, TaskQueue: queue}, engine.RunloomWorkflow, model.RunInput{Definition: d})
			require.NoError(t, err)
			var result model.RunResult
			err = run.Get(ctx, &result)
			if tc.limit == 1 {
				require.ErrorContains(t, err, "IterationLimit")
			} else {
				require.NoError(t, err)
				require.Equal(t, map[string]any{"iterations": float64(2), "result": float64(200)}, result.Output)
			}
			replayHistory(t, ctx, c, run)
		})
	}
}

func TestBuildingLiveReplayContinueOnError(t *testing.T) {
	address := os.Getenv("RUNLOOM_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("requires a disposable Temporal server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := client.Dial(client.Options{HostPort: address})
	require.NoError(t, err)
	defer c.Close()
	queue := "coe-test-" + uuid.NewString()
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflow(engine.RunloomWorkflow)
	w.RegisterActivityWithOptions(func(_ context.Context, in model.HTTPActivityInput) (map[string]any, error) {
		if in.Request.URL == "https://example.com/item/bad" {
			return nil, fmt.Errorf("upstream failed")
		}
		return map[string]any{"status_code": 200, "body": map[string]any{"url": in.Request.URL}}, nil
	}, activity.RegisterOptions{Name: "runloom.internal.http"})
	require.NoError(t, w.Start())
	defer w.Stop()

	d, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "coe-live", Name: "ContinueOnError",
		Steps: []model.Step{
			{
				ID: "fe", Type: "foreach", ContinueOnError: true,
				ForEach:  &model.ForEach{Items: []any{"ok", "bad"}, Concurrency: 2, Output: "${steps.call.output.body.url}"},
				Branches: []model.Branch{{ID: "body", Steps: []model.Step{{ID: "call", Type: "http", HTTP: &model.HTTPRequest{Method: "GET", URL: "https://example.com/item/${loop.item}"}}}}},
			},
			{
				ID: "par", Type: "parallel", ContinueOnError: true,
				Branches: []model.Branch{
					{ID: "good", Steps: []model.Step{{ID: "p-ok", Type: "wait", Seconds: 1}}},
					{ID: "bad", Steps: []model.Step{{ID: "p-bad", Type: "fail", Message: "branch failed"}}},
				},
			},
		},
		Output: map[string]any{"fe": "${steps.fe.output}", "par": "${steps.par.output}"},
	})
	require.NoError(t, err)
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue, TaskQueue: queue}, engine.RunloomWorkflow, model.RunInput{Definition: d})
	require.NoError(t, err)
	var result model.RunResult
	require.NoError(t, run.Get(ctx, &result))
	out := result.Output.(map[string]any)
	feOut := out["fe"].([]any)
	require.Len(t, feOut, 2)
	require.Equal(t, "completed", feOut[0].(map[string]any)["status"])
	require.Equal(t, "failed", feOut[1].(map[string]any)["status"])
	parOut := out["par"].(map[string]any)
	require.Equal(t, "completed", parOut["good"].(map[string]any)["status"])
	require.Equal(t, "failed", parOut["bad"].(map[string]any)["status"])
	replayHistory(t, ctx, c, run)
}

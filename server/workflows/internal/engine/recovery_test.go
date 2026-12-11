package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestGuardNotifiesAfterRetriesAndPreservesFailure(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	var calls []string
	env.RegisterActivityWithOptions(func(_ context.Context, input model.HTTPActivityInput) (map[string]any, error) {
		calls = append(calls, input.Request.URL)
		if input.Request.Method == "GET" {
			return nil, temporal.NewApplicationError("original failure", "UpstreamUnavailable")
		}
		require.Equal(t, "UpstreamUnavailable", input.Request.Headers["X-Failure"])
		require.Equal(t, "order-one", input.Request.Headers["Idempotency-Key"])
		return nil, temporal.NewNonRetryableApplicationError("notification failed", "SecondaryFailure", nil)
	}, activity.RegisterOptions{Name: "runloom.internal.http"})
	primary := model.Step{ID: "fetch", Type: "http", HTTP: &model.HTTPRequest{URL: "https://example.com/fetch", Method: "GET"}, Retry: &model.RetryPolicy{MaximumAttempts: 2}}
	notify := model.Step{ID: "notify", Type: "http", HTTP: &model.HTTPRequest{URL: "https://example.com/notify", Method: "POST", Headers: map[string]string{"X-Failure": "${failure.type}", "Idempotency-Key": "order-${input.id}"}}}
	d, err := definition.Normalize(model.Definition{SchemaVersion: "1.0", ID: "test", Name: "Recovery", Steps: []model.Step{{ID: "protect", Type: "guard", Branches: []model.Branch{{ID: "body", Steps: []model.Step{primary}}, {ID: "on_error", Steps: []model.Step{notify}}}}}})
	require.NoError(t, err)
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d, Input: map[string]any{"id": "one"}})
	require.ErrorContains(t, env.GetWorkflowError(), "original failure")
	require.Equal(t, []string{primary.HTTP.URL, primary.HTTP.URL, notify.HTTP.URL}, calls)
}

func TestGuardSkipsHandlerOnCancellation(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
	d := model.Definition{Steps: []model.Step{{ID: "protect", Type: "guard", Branches: []model.Branch{
		{ID: "body", Steps: []model.Step{{ID: "delay", Type: "wait", Seconds: 60}}},
		{ID: "on_error", Steps: []model.Step{{ID: "notify", Type: "activity", Activity: "must-never-run"}}},
	}}}}
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
	require.True(t, temporal.IsCanceledError(env.GetWorkflowError()))
}

func TestRepeatUntilMatchAndExhaustion(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		fail  bool
	}{{"match", 4, false}, {"limit", 1, true}} {
		t.Run(tc.name, func(t *testing.T) {
			suite := testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			d, err := definition.Normalize(model.Definition{SchemaVersion: "1.0", ID: "test", Name: "Repeat", Steps: []model.Step{{ID: "poll", Type: "repeat", Repeat: &model.Repeat{
				Until: &model.ConditionExpression{Left: "${loop.index}", Operator: "equals", Right: 1}, MaxIterations: tc.limit, WaitSeconds: 4, Output: "${steps.pause.output.waited_seconds}",
			}, Branches: []model.Branch{{ID: "body", Steps: []model.Step{{ID: "pause", Type: "wait", Seconds: 1}}}}}}, Output: "${steps.poll.output}"})
			require.NoError(t, err)
			start := env.Now()
			env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
			if tc.fail {
				require.ErrorContains(t, env.GetWorkflowError(), "IterationLimit")
				require.Equal(t, time.Second, env.Now().Sub(start))
				return
			}
			require.NoError(t, env.GetWorkflowError())
			var result model.RunResult
			require.NoError(t, env.GetWorkflowResult(&result))
			require.Equal(t, map[string]any{"iterations": float64(2), "result": float64(1)}, result.Output)
			require.Equal(t, 6*time.Second, env.Now().Sub(start))
		})
	}
}

func TestForEachContinueOnErrorIsolatesItemFailures(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(_ context.Context, input model.HTTPActivityInput) (map[string]any, error) {
		if input.Request.URL == "https://example.com/cat/3" {
			return nil, temporal.NewNonRetryableApplicationError("category 3 failed", "CategoryFailure", nil)
		}
		return map[string]any{"status_code": 200, "body": map[string]any{"url": input.Request.URL}}, nil
	}, activity.RegisterOptions{Name: "runloom.internal.http"})

	items := []any{"1", "2", "3", "4", "5", "6", "7", "8", "9"}
	d, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "wave", Name: "Wave",
		Steps: []model.Step{{
			ID: "fan", Type: "foreach", ContinueOnError: true,
			ForEach: &model.ForEach{Items: "${input.items}", Concurrency: 9, Output: "${steps.call.output.body.url}"},
			Branches: []model.Branch{{ID: "body", Steps: []model.Step{
				{ID: "call", Type: "http", HTTP: &model.HTTPRequest{Method: "GET", URL: "https://example.com/cat/${loop.item}"}},
			}}},
		}},
		Output: "${steps.fan.output}",
	})
	require.NoError(t, err)
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d, Input: map[string]any{"items": items}})
	require.NoError(t, env.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, env.GetWorkflowResult(&result))
	got := result.Output.([]any)
	require.Len(t, got, 9)
	for i := range items {
		entry := got[i].(map[string]any)
		if i == 2 {
			require.Equal(t, "failed", entry["status"])
			errObj := entry["error"].(map[string]any)
			require.Equal(t, map[string]any{"type": "CategoryFailure"}, errObj)
		} else {
			require.Equal(t, "completed", entry["status"])
			require.Equal(t, "https://example.com/cat/"+items[i].(string), entry["output"])
		}
	}
}

func TestParallelContinueOnErrorIsolatesBranchFailures(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(_ context.Context, input model.HTTPActivityInput) (map[string]any, error) {
		if input.Request.URL == "https://example.com/fail" {
			return nil, temporal.NewNonRetryableApplicationError("boom", "BranchBoom", nil)
		}
		return map[string]any{"status_code": 200, "body": map[string]any{"ok": true}}, nil
	}, activity.RegisterOptions{Name: "runloom.internal.http"})

	d, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "par-wave", Name: "ParallelWave",
		Steps: []model.Step{{
			ID: "fan", Type: "parallel", ContinueOnError: true,
			Branches: []model.Branch{
				{ID: "good", Steps: []model.Step{{ID: "ok-call", Type: "http", HTTP: &model.HTTPRequest{Method: "GET", URL: "https://example.com/ok"}}}},
				{ID: "bad", Steps: []model.Step{
					{ID: "pre", Type: "wait", Seconds: 1},
					{ID: "bad-call", Type: "http", HTTP: &model.HTTPRequest{Method: "GET", URL: "https://example.com/fail"}},
				}},
			},
		}},
		Output: map[string]any{"fan": "${steps.fan.output}", "ok": "${steps.ok-call.output.body.ok}", "pre": "${steps.pre.output.waited_seconds}"},
	})
	require.NoError(t, err)
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
	require.NoError(t, env.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, env.GetWorkflowResult(&result))
	out := result.Output.(map[string]any)
	require.Equal(t, true, out["ok"])
	require.Equal(t, float64(1), out["pre"])
	fan := out["fan"].(map[string]any)
	require.Equal(t, "completed", fan["good"].(map[string]any)["status"])
	badBranch := fan["bad"].(map[string]any)
	require.Equal(t, "failed", badBranch["status"])
	require.Equal(t, "BranchBoom", badBranch["error"].(map[string]any)["type"])
}

func TestContinueOnErrorStillPropagatesRunCancellation(t *testing.T) {
	for _, kind := range []string{"foreach", "parallel"} {
		t.Run(kind, func(t *testing.T) {
			suite := testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
			var step model.Step
			if kind == "foreach" {
				step = model.Step{
					ID: "fan", Type: "foreach", ContinueOnError: true,
					ForEach:  &model.ForEach{Items: []any{"a", "b"}, Concurrency: 2, Output: "${loop.item}"},
					Branches: []model.Branch{{ID: "body", Steps: []model.Step{{ID: "delay", Type: "wait", Seconds: 60}}}},
				}
			} else {
				step = model.Step{
					ID: "fan", Type: "parallel", ContinueOnError: true,
					Branches: []model.Branch{
						{ID: "b1", Steps: []model.Step{{ID: "w1", Type: "wait", Seconds: 60}}},
						{ID: "b2", Steps: []model.Step{{ID: "w2", Type: "wait", Seconds: 60}}},
					},
				}
			}
			d, err := definition.Normalize(model.Definition{SchemaVersion: "1.0", ID: "cancel-" + kind, Name: "Cancel", Steps: []model.Step{step}})
			require.NoError(t, err)
			env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
			require.True(t, temporal.IsCanceledError(env.GetWorkflowError()))
		})
	}
}

func TestClassifyStepErrorTypeOnly(t *testing.T) {
	appErr := temporal.NewNonRetryableApplicationError("upstream rejected", "ItemFailed", nil)
	require.Equal(t, map[string]any{"type": "ItemFailed"}, classifyStepError(appErr))

	// Reflected stdlib/driver Go error struct names and SDK wrappers map to StepFailed without message leakage.
	for _, internalErr := range []error{
		temporal.NewApplicationError("http 503", "errorString"),
		temporal.NewApplicationError("dial tcp 10.0.0.1:5432", "OpError"),
		&temporal.PanicError{},
		&temporal.ServerError{},
		&temporal.WorkflowExecutionError{},
	} {
		require.Equal(t, map[string]any{"type": "StepFailed"}, classifyStepError(internalErr))
	}

	// Outer TimeoutError wrapping an inner retry ApplicationError must classify as Timeout.
	require.Equal(t, map[string]any{"type": "Timeout"}, classifyStepError(temporal.NewTimeoutError(1, appErr)))
	require.Equal(t, map[string]any{"type": "Cancelled"}, classifyStepError(temporal.NewCanceledError()))
}

func TestForEachContinueOnErrorFailsOnOutputViolations(t *testing.T) {
	t.Run("oversized_item_output", func(t *testing.T) {
		suite := testsuite.WorkflowTestSuite{}
		env := suite.NewTestWorkflowEnvironment()
		oversized := strings.Repeat("x", 260*1024)
		env.RegisterActivityWithOptions(func(_ context.Context, _ model.HTTPActivityInput) (map[string]any, error) {
			return map[string]any{"status_code": 200, "body": map[string]any{"blob": oversized}}, nil
		}, activity.RegisterOptions{Name: "runloom.internal.http"})
		d, err := definition.Normalize(model.Definition{
			SchemaVersion: "1.0", ID: "fe-oversized", Name: "ForEachOversized",
			Steps: []model.Step{{
				ID: "fan", Type: "foreach", ContinueOnError: true,
				ForEach: &model.ForEach{Items: []any{"a", "b"}, Concurrency: 2, Output: "${steps.call.output.body.blob}"},
				Branches: []model.Branch{{ID: "body", Steps: []model.Step{
					{ID: "call", Type: "http", HTTP: &model.HTTPRequest{Method: "GET", URL: "https://example.com/${loop.item}"}},
				}}},
			}},
		})
		require.NoError(t, err)
		env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
		require.Error(t, env.GetWorkflowError())
		require.ErrorContains(t, env.GetWorkflowError(), "256 KiB")
	})

	t.Run("unresolvable_output_expression", func(t *testing.T) {
		suite := testsuite.WorkflowTestSuite{}
		env := suite.NewTestWorkflowEnvironment()
		env.RegisterActivityWithOptions(func(_ context.Context, _ model.HTTPActivityInput) (map[string]any, error) {
			return map[string]any{"status_code": 200, "body": map[string]any{"ok": true}}, nil
		}, activity.RegisterOptions{Name: "runloom.internal.http"})
		d, err := definition.Normalize(model.Definition{
			SchemaVersion: "1.0", ID: "fe-bad-out", Name: "ForEachBadOut",
			Steps: []model.Step{{
				ID: "fan", Type: "foreach", ContinueOnError: true,
				ForEach: &model.ForEach{Items: []any{"a"}, Concurrency: 1, Output: "${steps.call.output.body.missing_field}"},
				Branches: []model.Branch{{ID: "body", Steps: []model.Step{
					{ID: "call", Type: "http", HTTP: &model.HTTPRequest{Method: "GET", URL: "https://example.com/${loop.item}"}},
				}}},
			}},
		})
		require.NoError(t, err)
		env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
		require.Error(t, env.GetWorkflowError())
		require.ErrorContains(t, env.GetWorkflowError(), "missing_field")
	})
}

func TestContinueOnErrorPropagatesSignalHandlerFailure(t *testing.T) {
	for _, kind := range []string{"foreach", "parallel"} {
		t.Run(kind, func(t *testing.T) {
			suite := testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(func(_ context.Context, _ model.HTTPActivityInput) (map[string]any, error) {
				return nil, temporal.NewNonRetryableApplicationError("handler exploded", "HandlerBoom", nil)
			}, activity.RegisterOptions{Name: "runloom.internal.http"})
			env.RegisterDelayedCallback(func() {
				env.SignalWorkflow("abort", map[string]any{"payload": map[string]any{"reason": "stop"}})
			}, time.Second)

			var step model.Step
			if kind == "foreach" {
				step = model.Step{
					ID: "fan", Type: "foreach", ContinueOnError: true,
					ForEach:  &model.ForEach{Items: []any{"a", "b"}, Concurrency: 2, Output: "${loop.item}"},
					Branches: []model.Branch{{ID: "body", Steps: []model.Step{{ID: "delay", Type: "wait", Seconds: 60}}}},
				}
			} else {
				step = model.Step{
					ID: "fan", Type: "parallel", ContinueOnError: true,
					Branches: []model.Branch{
						{ID: "b1", Steps: []model.Step{{ID: "w1", Type: "wait", Seconds: 60}}},
						{ID: "b2", Steps: []model.Step{{ID: "w2", Type: "wait", Seconds: 60}}},
					},
				}
			}
			d, err := definition.Normalize(model.Definition{
				SchemaVersion: "1.0", ID: "sig-fail-" + kind, Name: "SignalFail",
				Steps: []model.Step{step},
				SignalHandlers: []model.SignalHandler{{
					ID: "on-abort", SignalName: "abort",
					Steps: []model.Step{{ID: "boom", Type: "http", HTTP: &model.HTTPRequest{Method: "POST", URL: "https://example.com/abort"}}},
				}},
			})
			require.NoError(t, err)
			env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
			require.Error(t, env.GetWorkflowError())
			require.ErrorContains(t, env.GetWorkflowError(), "signal handler on-abort failed")
		})
	}
}

func TestForEachDefaultPreservesFirstStepFailureOverLaterOutputError(t *testing.T) {
	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	firstReturned := make(chan struct{})
	var guardFailureType string
	env.RegisterActivityWithOptions(func(_ context.Context, input model.HTTPActivityInput) (map[string]any, error) {
		switch input.Request.URL {
		case "https://example.com/fail-first":
			close(firstReturned)
			return nil, temporal.NewNonRetryableApplicationError("first step boom", "FirstStepBoom", nil)
		case "https://example.com/slow-bad-output":
			<-firstReturned
			time.Sleep(25 * time.Millisecond)
			return map[string]any{"status_code": 200, "body": map[string]any{"ok": true}}, nil
		case "https://example.com/guard":
			guardFailureType = input.Request.Headers["X-Failure"]
			return map[string]any{"status_code": 200, "body": map[string]any{"notified": true}}, nil
		default:
			return map[string]any{"status_code": 200, "body": map[string]any{}}, nil
		}
	}, activity.RegisterOptions{Name: "runloom.internal.http"})

	d, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "fe-default-order", Name: "ForEachDefaultOrder",
		Steps: []model.Step{{
			ID: "protect", Type: "guard",
			Branches: []model.Branch{
				{ID: "body", Steps: []model.Step{{
					ID: "fan", Type: "foreach",
					ForEach: &model.ForEach{Items: []any{"fail-first", "slow-bad-output"}, Concurrency: 2, Output: "${steps.call.output.body.missing_field}"},
					Branches: []model.Branch{{ID: "body", Steps: []model.Step{
						{ID: "call", Type: "http", HTTP: &model.HTTPRequest{Method: "GET", URL: "https://example.com/${loop.item}"}},
					}}},
				}}},
				{ID: "on_error", Steps: []model.Step{{
					ID: "notify", Type: "http", HTTP: &model.HTTPRequest{
						Method: "POST", URL: "https://example.com/guard",
						Headers: map[string]string{"X-Failure": "${failure.type}"},
					},
				}}},
			},
		}},
	})
	require.NoError(t, err)
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d})
	require.ErrorContains(t, env.GetWorkflowError(), "first step boom")
	require.Equal(t, "FirstStepBoom", guardFailureType)
}

func TestRepeatWithDynamicExpressionsAndBoundsEnforcement(t *testing.T) {
	d, err := definition.Normalize(model.Definition{
		SchemaVersion: "1.0", ID: "dyn-rep", Name: "DynamicRepeat",
		Steps: []model.Step{{
			ID: "poll", Type: "repeat",
			Repeat: &model.Repeat{
				Until:         &model.ConditionExpression{Left: "${loop.index}", Operator: "equals", Right: 2},
				MaxIterations: "${input.max_iterations}",
				WaitSeconds:   "${input.wait_seconds}",
				Output:        "${loop.index}",
			},
			Branches: []model.Branch{{ID: "body", Steps: []model.Step{{ID: "pause", Type: "wait", Seconds: 1}}}},
		}},
		Output: "${steps.poll.output}",
	})
	require.NoError(t, err)

	suite := testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	start := env.Now()
	env.ExecuteWorkflow(RunloomWorkflow, model.RunInput{
		Definition: d,
		Input:      map[string]any{"max_iterations": float64(4), "wait_seconds": float64(5)},
	})
	require.NoError(t, env.GetWorkflowError())
	var result model.RunResult
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, map[string]any{"iterations": float64(3), "result": float64(2)}, result.Output)
	// 3 body waits (1s each) + 2 inter-iteration sleeps (5s each) = 13s.
	require.Equal(t, 13*time.Second, env.Now().Sub(start))

	for _, tc := range []struct {
		name  string
		input map[string]any
	}{
		{"over_max_iterations", map[string]any{"max_iterations": float64(101), "wait_seconds": float64(1)}},
		{"negative_wait", map[string]any{"max_iterations": float64(2), "wait_seconds": float64(-1)}},
		{"fractional", map[string]any{"max_iterations": 2.5, "wait_seconds": float64(1)}},
		{"non_number", map[string]any{"max_iterations": "3", "wait_seconds": float64(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := suite.NewTestWorkflowEnvironment()
			e.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d, Input: tc.input})
			require.ErrorContains(t, e.GetWorkflowError(), "IterationLimit")
		})
	}

	t.Run("missing_expression_path_not_wrapped_as_iteration_limit", func(t *testing.T) {
		e := suite.NewTestWorkflowEnvironment()
		e.ExecuteWorkflow(RunloomWorkflow, model.RunInput{Definition: d, Input: map[string]any{"wait_seconds": float64(1)}})
		err := e.GetWorkflowError()
		require.Error(t, err)
		require.ErrorContains(t, err, "value reference not found")
		require.NotContains(t, err.Error(), "IterationLimit")
	})
}

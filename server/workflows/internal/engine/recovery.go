package engine

import (
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func (r *interpreter) executeGuard(ctx workflow.Context, step model.Step, values *definition.Context, track bool) (any, error) {
	if len(step.Branches) != 2 {
		return nil, fmt.Errorf("failure handler requires body and on_error paths")
	}
	err := r.executeSteps(ctx, step.Branches[0].Steps, values, track)
	if err == nil {
		return map[string]any{"completed": true}, nil
	}
	if ctx.Err() != nil || temporal.IsCanceledError(err) {
		return nil, err
	}
	kind := "StepFailed"
	var app *temporal.ApplicationError
	if errors.As(err, &app) && app.Type() != "" {
		kind = app.Type()
	}
	recovery := *values
	recovery.Failure = map[string]any{"type": kind}
	// Both paths appear in the node trace. Preserve the first failure even if notifying also fails.
	if cleanupErr := r.executeSteps(ctx, step.Branches[1].Steps, &recovery, track); cleanupErr != nil {
		workflow.GetLogger(ctx).Warn("Workflow failure handler also failed", "guard", step.ID)
	}
	return nil, err
}

func (r *interpreter) executeRepeat(ctx workflow.Context, step model.Step, values *definition.Context) (any, error) {
	c := step.Repeat
	if c == nil || len(step.Branches) != 1 {
		return nil, fmt.Errorf("invalid Repeat until configuration")
	}
	resolvedCtx := values.Value()
	maxIterations, maxExpr, err := definition.ResolveRepeatBound(c.MaxIterations, resolvedCtx, 1, 100, false)
	if err != nil {
		if errors.Is(err, definition.ErrRepeatBound) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "IterationLimit", nil)
		}
		return nil, err
	}
	waitSeconds, waitExpr, err := definition.ResolveRepeatBound(c.WaitSeconds, resolvedCtx, 0, 86400, true)
	if err != nil {
		if errors.Is(err, definition.ErrRepeatBound) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "IterationLimit", nil)
		}
		return nil, err
	}
	if maxExpr || waitExpr {
		r.recordInput(ctx, map[string]any{"max_iterations": maxIterations, "wait_seconds": waitSeconds})
	}
	body := step.Branches[0].Steps
	if countIterationSteps(body)*maxIterations > 1000 {
		return nil, temporal.NewNonRetryableApplicationError("Repeat until exceeds 1000 body-node executions", "IterationLimit", nil)
	}
	for i := 0; i < maxIterations; i++ {
		child := *r
		child.scope = fmt.Sprintf("%s/repeat/%d", step.ID, i)
		child.handlerRoot = false
		local := *values
		local.Steps = maps.Clone(values.Steps)
		local.Loop = map[string]any{"index": i}
		if err := child.executeSteps(ctx, body, &local, false); err != nil {
			return nil, err
		}
		done, err := definition.Evaluate(c.Until, local.Value())
		if err != nil {
			return nil, err
		}
		if done {
			output, err := definition.Resolve(c.Output, local.Value())
			if err != nil {
				return nil, err
			}
			return definition.DataResultBound(map[string]any{"iterations": i + 1, "result": output})
		}
		if i+1 < maxIterations && waitSeconds > 0 {
			if err := workflow.Sleep(ctx, time.Duration(waitSeconds)*time.Second); err != nil {
				return nil, err
			}
		}
	}
	return nil, temporal.NewNonRetryableApplicationError("Repeat until exhausted its maximum iterations", "IterationLimit", nil)
}

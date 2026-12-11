package definition

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/itsneel/runloom/workflows/internal/model"
)

func validateBuildingNode(step model.Step) error {
	allowed := map[string]bool{"id": true, "name": true, "type": true, "output_schema": true}
	switch step.Type {
	case "integration":
		allowed["integration"] = true
		if err := ValidateIntegration(step.Integration, false); err != nil {
			return err
		}
	case "transform", "collection", "merge":
		allowed["data"] = true
		if err := ValidateData(step.Data, step.Type); err != nil {
			return err
		}
	case "guard":
		allowed["branches"] = true
		if len(step.Branches) != 2 || step.Branches[0].ID != "body" || step.Branches[1].ID != "on_error" || len(step.Branches[0].Steps) == 0 || len(step.Branches[1].Steps) == 0 {
			return fmt.Errorf("Failure handler requires nonempty body and on_error branches, in that order")
		}
	case "repeat":
		allowed["branches"], allowed["repeat"] = true, true
		c := step.Repeat
		if c == nil || c.Until == nil || !operators[c.Until.Operator] || c.Until.Left == nil ||
			validateRepeatBound(c.MaxIterations, 1, 100, false) != nil ||
			validateRepeatBound(c.WaitSeconds, 0, 86400, true) != nil {
			return fmt.Errorf("Repeat until requires a condition, 1 to 100 iterations and a wait of 0 to 86400 seconds")
		}
		if len(step.Branches) != 1 || step.Branches[0].ID != "body" || len(step.Branches[0].Steps) == 0 {
			return fmt.Errorf("Repeat until requires one nonempty body branch")
		}
	case "foreach":
		allowed["foreach"], allowed["branches"], allowed["continue_on_error"] = true, true, true
		if step.ForEach == nil || step.ForEach.Items == nil {
			return fmt.Errorf("For Each requires items")
		}
		if step.ForEach.Concurrency < 1 || step.ForEach.Concurrency > 10 {
			return fmt.Errorf("For Each concurrency must be 1 to 10")
		}
		if len(step.Branches) != 1 || step.Branches[0].ID != "body" || len(step.Branches[0].Steps) == 0 {
			return fmt.Errorf("For Each requires one nonempty body branch named body")
		}
	case "fail":
		allowed["message"] = true
		if strings.TrimSpace(step.Message) == "" || len(step.Message) > 2000 {
			return fmt.Errorf("failure message is required and must be at most 2000 characters")
		}
	}
	raw, err := json.Marshal(step)
	if err != nil {
		return err
	}
	fields := map[string]any{}
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for key := range fields {
		if !allowed[key] {
			return fmt.Errorf("%s does not support field %s", step.Type, key)
		}
	}
	return nil
}

func validateRepeatBound(value any, minVal, maxVal int, allowNil bool) error {
	if value == nil {
		if allowNil {
			return nil
		}
		return fmt.Errorf("missing repeat bound")
	}
	if text, ok := value.(string); ok {
		if !IsSingleReference(text) {
			return fmt.Errorf("repeat bound expression must be a single reference")
		}
		return nil
	}
	n, err := wholeInt(value, minVal, maxVal)
	if err != nil {
		return fmt.Errorf("repeat bound out of range")
	}
	_ = n
	return nil
}

func ResolveRepeatBound(value any, context map[string]any, minVal, maxVal int, allowNil bool) (int, bool, error) {
	if value == nil {
		if allowNil {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("missing repeat bound")
	}
	expr := false
	resolved := value
	if text, ok := value.(string); ok {
		if !IsSingleReference(text) {
			return 0, true, fmt.Errorf("repeat bound expression must be a single reference")
		}
		expr = true
		var err error
		resolved, err = Resolve(text, context)
		if err != nil {
			return 0, true, err
		}
	}
	n, err := wholeInt(resolved, minVal, maxVal)
	if err != nil {
		return 0, expr, fmt.Errorf("repeat bound must resolve to an integer from %d to %d", minVal, maxVal)
	}
	return n, expr, nil
}

func wholeInt(value any, minVal, maxVal int) (int, error) {
	var n int
	switch v := value.(type) {
	case int:
		n = v
	case int32:
		n = int(v)
	case int64:
		if v < int64(minVal) || v > int64(maxVal) {
			return 0, fmt.Errorf("out of range")
		}
		n = int(v)
	case float32:
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f || f < float64(minVal) || f > float64(maxVal) {
			return 0, fmt.Errorf("not a whole integer in range")
		}
		n = int(f)
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v || v < float64(minVal) || v > float64(maxVal) {
			return 0, fmt.Errorf("not a whole integer in range")
		}
		n = int(v)
	case json.Number:
		i, err := v.Int64()
		if err != nil || i < int64(minVal) || i > int64(maxVal) {
			return 0, fmt.Errorf("not an integer in range")
		}
		n = int(i)
	default:
		return 0, fmt.Errorf("not an integer")
	}
	if n < minVal || n > maxVal {
		return 0, fmt.Errorf("out of range")
	}
	return n, nil
}

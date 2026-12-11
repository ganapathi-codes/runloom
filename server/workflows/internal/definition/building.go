package definition

import (
	"encoding/json"
	"fmt"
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
		if c == nil || c.Until == nil || !operators[c.Until.Operator] || c.Until.Left == nil || c.MaxIterations < 1 || c.MaxIterations > 100 || c.WaitSeconds < 0 || c.WaitSeconds > 86400 {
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

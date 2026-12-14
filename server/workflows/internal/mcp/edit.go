package mcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/strictjson"
)

// EditNode operates on an in-memory draft. The adapter sends the complete result
// through the same validation, revision check and write reservation as save_draft.
func EditNode(d *model.Definition, action, anchor string, raw json.RawMessage) error {
	var node model.Step
	if action != "remove_node" {
		if err := strictjson.Decode(raw, &node); err != nil {
			return fmt.Errorf("invalid node: %w", err)
		}
		if node.ID == "" || node.Type == "" {
			return errors.New("provide a complete node with id and type")
		}
	}
	if action == "add_node" && anchor == "" {
		d.Steps = append(d.Steps, node)
		return nil
	}
	if action == "update_node" && node.ID != anchor {
		return errors.New("the replacement node must retain its ID")
	}
	var edit func(*[]model.Step) bool
	edit = func(steps *[]model.Step) bool {
		for i := range *steps {
			s := &(*steps)[i]
			if s.ID == anchor {
				switch action {
				case "add_node":
					*steps = slices.Insert(*steps, i+1, node)
				case "update_node":
					*s = node
				case "remove_node":
					*steps = slices.Delete(*steps, i, i+1)
				}
				return true
			}
			if edit(&s.Then) || edit(&s.Else) {
				return true
			}
			for j := range s.Branches {
				if edit(&s.Branches[j].Steps) {
					return true
				}
			}
		}
		return false
	}
	if edit(&d.Steps) {
		return nil
	}
	for i := range d.SignalHandlers {
		if edit(&d.SignalHandlers[i].Steps) {
			return nil
		}
	}
	return errors.New("node not found in draft")
}

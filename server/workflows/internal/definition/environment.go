package definition

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/itsneel/runloom/workflows/internal/model"
)

var ErrMissingEnvironment = errors.New("missing team workflow variable")

// EnvironmentRequest examines executable fields only. Code, SQL, names and schemas are literal; secret header selectors may reference env variables.
func EnvironmentRequest(root model.Definition, children map[string]model.Definition) *model.EnvironmentRequest {
	paths, optionalPaths, bases := map[string]bool{}, map[string]bool{}, map[string]bool{}
	scan := func(value any, optional bool) {
		for _, text := range promptMappingStrings(value) {
			for _, m := range referencePattern.FindAllStringSubmatch(text, -1) {
				if m[1] == "env" || strings.HasPrefix(m[1], "env.") {
					if optional {
						optionalPaths[m[1]] = true
					} else {
						paths[m[1]] = true
					}
				}
			}
		}
	}
	predicate := func(c *model.ConditionExpression) {
		if c != nil {
			scan(c.Left, c.Operator == "exists")
			if c.Operator != "exists" {
				scan(c.Right, false)
			}
		}
	}
	var walk func([]model.Step)
	walk = func(steps []model.Step) {
		for _, s := range steps {
			for _, field := range s.ReviewFields {
				scan(field.Source, false)
			}
			for _, v := range []any{s.With, s.PromptInputs, s.Prompt, s.ReviewEvidence, s.SystemPrompt, s.Model} {
				scan(v, false)
			}
			if s.Type == "pause" || s.Type == "fail" {
				scan(s.Message, false)
			}
			predicate(s.If)
			if h := s.HTTP; h != nil {
				scan(h.URL, false)
				scan(h.Body, false)
				for _, header := range h.Headers {
					scan(header, false)
				}
				for _, header := range h.SecretHeaders {
					scan(header.Secret, false)
				}
				if m := environmentBase.FindStringSubmatch(h.URL); m != nil {
					bases[m[1]] = true
				}
			}
			if in := s.Integration; in != nil {
				scan(in.Parameters, false)
			}
			if config := s.Repeat; config != nil {
				predicate(config.Until)
				scan(config.MaxIterations, false)
				scan(config.WaitSeconds, false)
				scan(config.Output, false)
			}
			if f := s.ForEach; f != nil {
				scan(f.Items, false)
				scan(f.Output, false)
			}
			if d := s.Data; d != nil {
				scan(d.Source, false)
				scan(d.Other, false)
				predicate(d.Predicate)
				for _, f := range d.Fields {
					scan(f.Value, f.UseDefault)
					if f.UseDefault {
						scan(f.Default, false)
					}
				}
			}
			if mail := s.Email; mail != nil {
				for _, list := range [][]string{mail.To, mail.CC, mail.BCC, {mail.Subject, mail.Text, mail.HTML, mail.ReplyTo}} {
					for _, v := range list {
						scan(v, false)
					}
				}
			}
			if f := s.File; f != nil {
				scan(f.Path, false)
				scan(f.Content, false)
			}
			if db := s.Database; db != nil {
				for _, v := range db.Parameters {
					scan(v, false)
				}
				scan(db.Values, false)
				scan(db.Filter, false)
				for _, v := range db.Pipeline {
					scan(v, false)
				}
			}
			walk(s.Then)
			walk(s.Else)
			for _, branch := range s.Branches {
				walk(branch.Steps)
			}
		}
	}
	visit := func(d model.Definition) {
		walk(model.ExecutionSteps(d))
		scan(d.Output, false)
	}
	visit(root)
	for _, child := range children {
		visit(child)
	}
	if len(paths) == 0 && len(optionalPaths) == 0 {
		return nil
	}
	return &model.EnvironmentRequest{Paths: slices.Sorted(maps.Keys(paths)), OptionalPaths: slices.Sorted(maps.Keys(optionalPaths)), URLBases: slices.Sorted(maps.Keys(bases))}
}

func SnapshotEnvironment(req model.EnvironmentRequest, values map[string]any) (map[string]any, error) {
	if values == nil {
		values = map[string]any{}
	}
	context := map[string]any{"env": values}
	for _, path := range req.Paths {
		if _, err := Lookup(path, context); err != nil {
			return nil, fmt.Errorf("%w %s", ErrMissingEnvironment, path)
		}
	}
	for _, path := range req.URLBases {
		v, _ := Lookup(path, context)
		base, ok := v.(string)
		if !ok || strings.ContainsAny(base, "{}") {
			return nil, fmt.Errorf("%s must be a literal HTTPS base URL", path)
		}
		if _, err := HTTPOrigin(base); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	snapshot := map[string]any{}
	for _, path := range slices.Concat(req.Paths, req.OptionalPaths) {
		if path == "env" {
			snapshot = values
			break
		}
		key, _, _ := strings.Cut(strings.TrimPrefix(path, "env."), ".")
		if value, ok := values[key]; ok {
			snapshot[key] = value
		}
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	if len(raw) > req.MaxBytes {
		return nil, fmt.Errorf("run input, workflow variables and pinned definitions exceed 1 MiB")
	}
	return snapshot, nil
}

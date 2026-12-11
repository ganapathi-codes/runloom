package definition

import (
	"maps"
	"slices"
	"strings"

	"github.com/itsneel/runloom/workflows/internal/model"
)

// A whole-environment mapping consumes every key, including optional values.
func UsesEnvironmentVariable(d model.Definition, name string) bool {
	req := EnvironmentRequest(d, nil)
	if req == nil {
		return false
	}
	uses := func(path string) bool {
		key, _, _ := strings.Cut(strings.TrimPrefix(path, "env."), ".")
		return path == "env" || key == name
	}
	return slices.ContainsFunc(req.Paths, uses) || slices.ContainsFunc(req.OptionalPaths, uses)
}

func UsesSecret(d model.Definition, name string) bool {
	return slices.Contains(SecretNames(d), name)
}

func SecretNames(d model.Definition) []string {
	set := map[string]bool{}
	collectSecretNames(model.ExecutionSteps(d), set)
	return slices.Sorted(maps.Keys(set))
}

func collectSecretNames(steps []model.Step, set map[string]bool) {
	for _, step := range steps {
		if step.Integration != nil && step.Integration.Secret != "" {
			set[step.Integration.Secret] = true
		}
		if step.HTTP != nil {
			for _, header := range step.HTTP.SecretHeaders {
				if len(header.AllowedSecrets) > 0 {
					for _, allowed := range header.AllowedSecrets {
						if allowed != "" {
							set[allowed] = true
						}
					}
				} else if header.Secret != "" && !IsSingleReference(header.Secret) {
					set[header.Secret] = true
				}
			}
		}
		collectSecretNames(step.Then, set)
		collectSecretNames(step.Else, set)
		for _, branch := range step.Branches {
			collectSecretNames(branch.Steps, set)
		}
	}
}

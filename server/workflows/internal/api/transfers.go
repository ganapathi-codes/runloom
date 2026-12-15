package api

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/access"
	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/store"
	"github.com/itsneel/runloom/workflows/internal/strictjson"
)

const releaseFormat = "runloom.workflow-release/v1"

var transferID = regexp.MustCompile("^[a-z][a-z0-9-]{0,63}$")

type workflowRelease struct {
	SourceTeam   string                      `json:"source_team"`
	Format       string                      `json:"format"`
	Root         model.Definition            `json:"root"`
	Children     map[string]model.Definition `json:"children"`
	Requirements []string                    `json:"requirements"`
}

func sortedReferenceNames(set map[string]bool) []string {
	return append([]string{}, slices.Sorted(maps.Keys(set))...)
}

func exportRelease(s *Server, id string, version int) (workflowRelease, error) {
	root, err := s.modules.Catalog.Get(id, &version)
	if err != nil {
		return workflowRelease{}, err
	}
	children, err := definition.ResolveDependencies(root, s.modules.Catalog.Get)
	if err != nil {
		return workflowRelease{}, err
	}
	refs := make(map[string]bool)
	for _, d := range append(slices.Collect(maps.Values(children)), root) {
		allRefs(d, func(kind, name string) { refs[kind+" "+name] = true })
	}
	return workflowRelease{Format: releaseFormat, Root: root, Children: children, Requirements: sortedReferenceNames(refs)}, nil
}

func allRefs(d model.Definition, visit func(string, string)) {
	if env := definition.EnvironmentRequest(d, nil); env != nil {
		for _, path := range env.Paths {
			visit("variable", path)
		}
		for _, path := range env.OptionalPaths {
			visit("optional variable", path)
		}
	}
	for _, secret := range definition.SecretNames(d) {
		visit("secret", secret)
	}
	var walk func([]model.Step)
	walk = func(steps []model.Step) {
		for _, step := range steps {
			if step.Integration != nil && step.Integration.ConnectionID != "" {
				visit("slack connection", step.Integration.ConnectionID)
			}
			if step.CallbackUpload != nil {
				visit("callback storage", step.CallbackUpload.ConnectionID)
			}
			if step.ReviewUpload != nil && step.ReviewUpload.ConnectionID != "" {
				visit("review storage", step.ReviewUpload.ConnectionID)
			}
			if step.File != nil {
				visit("storage", step.File.ConnectionID)
			}
			if step.Database != nil {
				visit("connection", step.Database.ConnectionID)
			}
			if p := step.PromptRef; p != nil {
				visit("prompt", definition.DefinitionKey(p.ID, p.Version))
			}
			if step.Type == "subworkflow" {
				visit("child", definition.DefinitionKey(step.DefinitionID, step.Version))
			}
			walk(step.Then)
			walk(step.Else)
			for _, b := range step.Branches {
				walk(b.Steps)
			}
		}
	}
	walk(model.ExecutionSteps(d))
}

func (s *Server) workflowRelease(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	v, err := strconv.Atoi(r.URL.Query().Get("version"))
	if !transferID.MatchString(id) || err != nil || v < 1 {
		writeError(w, 400, fmt.Errorf("select an exact published workflow version"))
		return
	}
	p, err := exportRelease(s, id, v)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	p.SourceTeam = r.Header.Get("X-Runloom-Team")
	writeJSON(w, 200, p)
}

type transferRequest struct {
	DestinationAction string           `json:"destination_action,omitempty"`
	ImportAction      string           `json:"import_action,omitempty"`
	Mode              string           `json:"mode"`
	SourceID          string           `json:"source_id"`
	Version           int              `json:"version"`
	Release           *workflowRelease `json:"release,omitempty"`
	Team              string           `json:"team"`
	Project           string           `json:"project"`
	ID                string           `json:"id"`
	Name              string           `json:"name"`
	// The destination administrator can map references in the proposed definition.
	Candidate *model.Definition `json:"candidate,omitempty"`
	Expected  string            `json:"expected,omitempty"`
}

func digest(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	} // Only decoded JSON or JSON-backed store records reach this helper.
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func (p workflowRelease) selectVersion(id string, version int) (model.Definition, error) {
	if p.SourceTeam == "" || len(p.SourceTeam) > 128 || p.Format != releaseFormat || p.Root.Version < 1 || version < 1 || len(p.Children) > definition.MaxSubworkflowDefinitions {
		return model.Definition{}, fmt.Errorf("invalid workflow release format or version")
	}
	deps, err := definition.ResolveDependencies(p.Root, func(id string, v *int) (model.Definition, error) {
		d, ok := p.Children[definition.DefinitionKey(id, *v)]
		if !ok || d.ID != id || d.Version != *v {
			return d, fmt.Errorf("missing or mismatched packaged child")
		}
		return d, nil
	})
	if err != nil {
		return model.Definition{}, err
	}
	if len(deps) != len(p.Children) {
		return model.Definition{}, fmt.Errorf("release contains unrelated definitions")
	}
	if id == p.Root.ID && version == p.Root.Version {
		return p.Root, nil
	}
	if d, ok := deps[definition.DefinitionKey(id, version)]; ok {
		return d, nil
	}
	return model.Definition{}, fmt.Errorf("select a packaged workflow version")
}

// Check references against destination data without exposing vault values or running activities.
func (g *Gateway) reviewTransferReferences(r *http.Request, s *Server, b transferRequest, d model.Definition, crossTeam bool) (model.Definition, map[string]model.Definition, map[string]bool, map[string]bool, error) {
	importing := b.Mode == "import"
	problems := map[string]bool{}
	warnings := map[string]bool{}
	if importing || crossTeam {
		beforePrompts := digest(d)
		candidate, err := s.hydratePrompts(r, d)
		if err != nil {
			problems[err.Error()] = true
		} else {
			d = candidate
			if digest(d) != beforePrompts {
				warnings["The destination prompt library supplies different prompt content. Review the proposed definition."] = true
			}
		}
	}
	deps, depErr := definition.ResolveDependencies(d, s.modules.Catalog.Get)
	if depErr != nil {
		if importing || (crossTeam && b.Version > 0) {
			problems[depErr.Error()] = true
		} else {
			warnings[depErr.Error()] = true
		}
	}
	if importing {
		for key, local := range deps {
			if packaged, ok := b.Release.Children[key]; !ok || digest(packaged) != digest(local) {
				warnings["Review destination child "+key+": its published definition differs from the release."] = true
			}
		}
	}
	if importing || crossTeam {
		refs, _, err := g.Directory.Repo.Module("secrets").ReadOwned(r.Context())
		if err != nil {
			return d, nil, nil, nil, fmt.Errorf("destination configuration unavailable")
		}
		values, err := s.modules.Projects.Environment(r.Context())
		if err != nil {
			return d, nil, nil, nil, fmt.Errorf("destination variables unavailable")
		}
		if env := definition.EnvironmentRequest(d, deps); env != nil {
			env.MaxBytes = definition.MaxDefinitionBytes
			if _, err := definition.SnapshotEnvironment(*env, values); err != nil {
				problems[err.Error()] = true
			}
		}
		for _, item := range append(slices.Collect(maps.Values(deps)), d) {
			allRefs(item, func(kind, name string) {
				key := b.Team + "/" + name
				switch kind {
				case "secret":
					if _, ok := refs.Secrets[key]; !ok {
						problems["Missing secret "+name] = true
					}
				case "review storage", "callback storage":
					if c, ok := refs.ResolveStorage(b.Team, name); !ok || !c.Connection.Writable {
						problems["Missing writable storage connection "+name] = true
					}
				case "storage":
					if _, ok := refs.ResolveStorage(b.Team, name); !ok {
						problems["Missing storage connection "+name] = true
					}
				case "connection", "slack connection":
					if c, ok := refs.Connections[key]; !ok || !c.Connection.Enabled || (kind == "slack connection") != (c.Connection.Provider == "slack") {
						problems["Missing or disabled connection "+name] = true
					}
				}
			})
		}
	}
	return d, deps, problems, warnings, nil
}

type transferDirectoryKey struct{}

// Called only after verifying a Studio bearer token and binding its principal.
func (g *Gateway) transfer(w http.ResponseWriter, r *http.Request) {
	state, ok := r.Context().Value(transferDirectoryKey{}).(access.State)
	if !ok {
		accessError(w, access.ErrForbidden)
		return
	}
	sourceTeam := r.Header.Get("X-Runloom-Team")
	_, role := access.TeamRole(state, sourceTeam, principal(r).ID)
	var b transferRequest
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4*definition.MaxDefinitionBytes))
	if err == nil {
		err = strictjson.Decode(data, &b)
	}
	if err != nil {
		writeError(w, 400, fmt.Errorf("invalid workflow transfer request: %w", err))
		return
	}
	apply := r.URL.Path == "/api/v1/studio/transfers/apply"
	action := b.DestinationAction
	if b.ImportAction != "" {
		if b.Mode != "import" || (action != "" && action != b.ImportAction) {
			writeError(w, 422, fmt.Errorf("invalid import action"))
			return
		}
		action = b.ImportAction
	}
	if action != "" && action != "create" && action != "upgrade" {
		writeError(w, 422, fmt.Errorf("invalid destination action"))
		return
	}
	if action == "create" && b.ID == "" && !apply {
		b.ID = "workflow-" + uuid.NewString()
	}
	if !transferID.MatchString(b.ID) || !transferID.MatchString(b.SourceID) || b.Version < 0 || b.Project == "" {
		writeError(w, 422, fmt.Errorf("invalid workflow ID, project or version"))
		return
	}
	u := principal(r)
	_, destRole := access.TeamRole(state, b.Team, u.ID)
	crossTeam := sourceTeam != b.Team
	importing := b.Mode == "import"
	if importing {
		if crossTeam || role != "admin" {
			accessError(w, access.ErrForbidden)
			return
		}
	} else if b.Mode != "duplicate" {
		writeError(w, 422, fmt.Errorf("unknown transfer mode"))
		return
	} else if (crossTeam && (role != "admin" || destRole != "admin")) || (!crossTeam && role != "admin" && role != "editor") {
		accessError(w, access.ErrForbidden)
		return
	}
	dest, err := g.tenant(r.Context(), b.Team)
	if err != nil {
		writeError(w, 503, fmt.Errorf("destination unavailable"))
		return
	}
	var source model.Definition
	if importing {
		if b.Release == nil {
			writeError(w, 422, fmt.Errorf("workflow release is required"))
			return
		}
		source, err = b.Release.selectVersion(b.SourceID, b.Version)
	} else {
		if b.Release != nil || (b.ID == b.SourceID && !crossTeam) {
			writeError(w, 422, fmt.Errorf("a duplicate requires an independent workflow ID"))
			return
		}
		from, e := g.tenant(r.Context(), sourceTeam)
		if e != nil {
			writeError(w, 503, fmt.Errorf("source unavailable"))
			return
		}
		source, err = from.server.modules.Catalog.Get(b.SourceID, &b.Version)
	}
	if err != nil {
		writeStoreError(w, err)
		return
	}
	s := dest.server
	sourceKey := ""
	var link store.ReleaseTarget
	if importing {
		sourceKey = digest([]string{b.Release.SourceTeam, source.ID})
		catalog, e := s.modules.Projects.ProjectCatalog(r.Context())
		if e != nil {
			writeProjectError(w, e)
			return
		}
		link = catalog.ReleaseTargets[sourceKey]
		if action == "" && link.DefinitionID != "" {
			b.ID = link.DefinitionID
		} else if action != "" && link.DefinitionID != b.ID {
			// Explicit targets have independent import histories. Honor a legacy
			// link only when it belongs to the selected workflow.
			sourceKey = digest([]string{b.Release.SourceTeam, source.ID, b.ID})
			link = catalog.ReleaseTargets[sourceKey]
		}
	}
	d := source
	if b.Candidate != nil {
		d = *b.Candidate
	}
	d.ID = b.ID
	d.Version = 0
	d.Name = strings.TrimSpace(b.Name)
	if d.Name == "" || len(d.Name) > 120 {
		writeError(w, 422, fmt.Errorf("workflow name must contain 1–120 bytes"))
		return
	}
	d, err = definition.Draft(d)
	if err != nil {
		writeError(w, 422, err)
		return
	}
	if apply {
		finish, ok := s.guardDefinitionWrite(w, r, b.ID)
		if !ok {
			return
		}
		defer finish()
	}
	projects, err := s.modules.Projects.ProjectCatalog(r.Context())
	if err != nil {
		writeProjectError(w, err)
		return
	}
	if _, ok := projects.Projects[b.Project]; !ok {
		writeProjectError(w, store.ErrProjectNotFound)
		return
	}
	zero := 0
	existing, err := s.modules.Catalog.Get(b.ID, &zero)
	if errors.Is(err, store.ErrNotFound) {
		existing, err = s.modules.Catalog.Get(b.ID, nil)
	}
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		writeStoreError(w, err)
		return
	}
	hasTarget := err == nil
	commits, err := s.modules.Catalog.ListCommits(b.ID, 1)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	head := ""
	if len(commits) > 0 {
		head = commits[0].CommitID
	}
	d, deps, problems, warnings, err := g.reviewTransferReferences(r, s, b, d, crossTeam)
	if err != nil {
		writeError(w, 503, err)
		return
	}
	if importing && link.LastHash != "" && (!hasTarget || digest(existing) != link.LastHash) {
		warnings["The production draft has changed since its last import. Review local edits before saving."] = true
	}
	type comparison struct {
		Current   *model.Definition `json:"current"`
		Proposed  model.Definition  `json:"proposed"`
		Expected  string            `json:"expected"`
		Warnings  []string          `json:"warnings"`
		Problems  []string          `json:"problems"`
		Unchanged bool              `json:"unchanged"`
	}
	currentProject := projects.WorkflowProject(b.ID)
	// Include the reviewed destination head and the selected source snapshot.
	token := digest([]any{sourceTeam, b.SourceID, b.Version, b.Mode, b.Team, b.Project, head, currentProject, existing, source, d, deps})
	message := fmt.Sprintf("%s %s@%d to %s [%s]", b.Mode, source.ID, b.Version, b.Project, digest(d)[:16])
	if action != "" {
		token = digest([]string{token, action})
		message = action + ": " + message
	}
	same := hasTarget && digest(existing) == digest(d)
	ownRetry := same && len(commits) > 0 && commits[0].Message == message
	if (action == "create" || (!importing && action == "")) && (hasTarget || head != "") && !ownRetry {
		problems["A workflow with this ID already exists. Select Upgrade existing workflow to update its draft."] = true
	}
	if action == "upgrade" && !hasTarget {
		problems["The selected workflow no longer exists. Select another workflow."] = true
	}
	if (importing || action == "upgrade") && hasTarget && currentProject != b.Project && (!ownRetry || action == "upgrade") {
		problems["Select the project that contains the destination workflow"] = true
	}
	result := comparison{Warnings: sortedReferenceNames(warnings), Proposed: d, Expected: token, Problems: sortedReferenceNames(problems), Unchanged: same && currentProject == b.Project}
	if hasTarget {
		result.Current = &existing
	}
	if !apply {
		writeJSON(w, 200, result)
		return
	}
	if len(problems) > 0 {
		writeError(w, 422, fmt.Errorf("%s", strings.Join(result.Problems, "; ")))
		return
	}
	if b.Expected == "" || (b.Expected != token && !(ownRetry && currentProject == b.Project)) {
		writeError(w, 409, fmt.Errorf("source or destination changed; preview the transfer again"))
		return
	}
	if importing && link.DefinitionID == "" {
		if err := s.modules.Projects.LinkRelease(r.Context(), sourceKey, b.ID, ""); err != nil {
			if errors.Is(err, store.ErrReleaseTargetConflict) {
				writeError(w, 409, err)
			} else {
				writeProjectError(w, err)
			}
			return
		}
	}
	if !same {
		if _, _, err = s.modules.Catalog.CommitDraft(d, store.CommitMeta{Actor: u.ID, ActorName: actorDisplayName(r), Source: b.Mode, Origin: definition.DefinitionKey(source.ID, b.Version), Message: message}); err != nil {
			writeStoreError(w, err)
			return
		}
	}
	if currentProject != b.Project {
		if err := s.modules.Projects.AssignProject(r.Context(), b.ID, b.Project); err != nil {
			writeError(w, 503, fmt.Errorf("draft saved; preview again to retry project assignment"))
			return
		}
	}
	if importing && link.LastHash != digest(d) {
		if err := s.modules.Projects.LinkRelease(r.Context(), sourceKey, b.ID, digest(d)); err != nil {
			writeError(w, 503, fmt.Errorf("draft saved; preview again to finish recording the import"))
			return
		}
	}
	if !result.Unchanged {
		s.audit(store.AuditEvent{DefinitionID: b.ID, EventType: "definition." + b.Mode, Actor: u.ID, Payload: map[string]any{"source_id": source.ID, "source_version": b.Version, "destination_project": b.Project}})
	}
	writeJSON(w, 200, map[string]any{"id": b.ID, "unchanged": result.Unchanged})
}

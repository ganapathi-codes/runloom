package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/access"
	"github.com/itsneel/runloom/workflows/internal/mcp"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/store"
	"github.com/itsneel/runloom/workflows/internal/strictjson"
)

func (c mcpCall) workflow() (any, error) {
	a := c.a
	switch c.tool.Name {
	case "list_projects":
		cat, err := c.s.modules.Projects.ProjectCatalog(c.ctx)
		if err != nil {
			return nil, err
		}
		items := []store.Project{}
		for id, p := range cat.Projects {
			if c.id.Project == "" || c.id.Project == id {
				items = append(items, p)
			}
		}
		return items, nil
	case "list_workflows":
		project := ""
		if a.Project != "" || c.id.Project != "" {
			var err error
			project, err = c.project(a.Project)
			if err != nil {
				return nil, err
			}
		}
		items, err := c.s.modules.Catalog.List()
		if err != nil {
			return nil, err
		}
		cat, err := c.s.modules.Projects.ProjectCatalog(c.ctx)
		if err != nil {
			return nil, err
		}
		selected := []store.Summary{}
		for _, item := range items {
			item.ProjectID = cat.WorkflowProject(item.ID)
			if project == "" || item.ProjectID == project {
				selected = append(selected, item)
			}
		}
		return selected, nil
	case "validate_draft":
		return c.studio("POST", "definitions/validate", a.Definition)
	case "create_draft":
		project, err := c.project(a.Project)
		if err != nil {
			return nil, err
		}
		return c.save("workflow-"+uuid.NewString(), project, true)
	}
	id, err := c.findWorkflow(a.Workflow)
	if err != nil {
		return nil, err
	}
	if c.tool.Name == "export_release" {
		if a.Version < 1 {
			return nil, errors.New("select a published version")
		}
		release, err := exportRelease(c.s, id, a.Version)
		if err != nil {
			return nil, err
		}
		for _, child := range release.Children {
			if err := c.scoped(child.ID); err != nil {
				return nil, err
			}
		}
		release.SourceTeam = c.id.Team
		return release, nil
	}
	if c.tool.Name == "get_draft" {
		return c.draft(id)
	}
	switch c.tool.Name {
	case "add_node", "update_node", "remove_node":
		d, err := c.draft(id)
		if err != nil {
			return nil, err
		}
		if err = mcp.EditNode(&d.Definition, c.tool.Name, a.NodeID, a.Node); err != nil {
			return nil, err
		}
		c.a.Definition, err = json.Marshal(d.Definition)
		if err != nil {
			return nil, err
		}
		return c.save(id, "", false)
	}
	if c.tool.Name == "save_draft" {
		return c.save(id, "", false)
	}
	return c.reviewed(id, func(token string, d model.Definition) (any, error) {
		switch c.tool.Name {
		case "publish_draft":
			r, err := c.request("POST", "/api/v1/studio/"+wfPath(id)+"/publish", nil)
			if err != nil {
				return nil, err
			}
			r.Header.Set(editTokenHeader, token)
			return mcpResponse(r, c.s.Handler())
		case "test_draft":
			return c.studio("POST", wfPath(id)+"/test", map[string]any{"definition": d, "input": a.Input})
		}
		return nil, errors.New("unknown workflow tool")
	})
}

type reviewedDraft struct {
	Commit     string           `json:"commit_id"`
	Definition model.Definition `json:"definition"`
	Revision   string           `json:"revision"`
}

func (c mcpCall) draft(id string) (reviewedDraft, error) {
	zero := 0
	d, e := c.s.modules.Catalog.Get(id, &zero)
	if e != nil {
		return reviewedDraft{}, e
	}
	commits, err := c.s.modules.Catalog.ListCommits(id, 1)
	if err != nil {
		return reviewedDraft{}, err
	}
	head := ""
	if len(commits) > 0 {
		head = commits[0].CommitID
	}
	return reviewedDraft{Commit: head, Definition: d, Revision: digest([]any{head, d})}, nil
}
func (c mcpCall) reviewed(id string, fn func(string, model.Definition) (any, error)) (any, error) {
	token := uuid.NewString()
	_, err := c.s.modules.Projects.ChangeEditLock(c.ctx, id, c.id.Actor, c.id.Name, token, "acquire")
	if err != nil {
		return nil, err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = c.s.modules.Projects.ChangeEditLock(ctx, id, c.id.Actor, c.id.Name, token, "release")
	}()
	if err := c.scoped(id); err != nil {
		return nil, err
	}
	d, err := c.draft(id)
	if err != nil {
		return nil, err
	}
	if c.a.Revision == "" || c.a.Revision != d.Revision {
		return nil, errors.New("draft revision changed; get_draft and review again")
	}
	return fn(token, d.Definition)
}
func (c mcpCall) save(id, project string, create bool) (any, error) {
	// The map below keeps the last of two repeated top-level keys, and the API sees
	// only the re-encoded map, so check the definition as sent.
	if err := strictjson.CheckAs[model.Definition](c.a.Definition); err != nil {
		return nil, fmt.Errorf("invalid definition: %w", err)
	}
	var d map[string]json.RawMessage
	if json.Unmarshal(c.a.Definition, &d) != nil || d == nil {
		return nil, errors.New("definition must be a workflow object")
	}
	d["id"], _ = json.Marshal(id)
	d["version"] = json.RawMessage("0")
	save := func(token string, _ model.Definition) (any, error) {
		r, err := c.request("POST", "/api/v1/studio/definitions", d)
		if err != nil {
			return nil, err
		}
		r.Header.Set(editTokenHeader, token)
		if project != "" {
			r.Header.Set("X-Runloom-Project", project)
		}
		if _, err := mcpResponse(r, c.s.Handler()); err != nil {
			return nil, err
		}
		return c.draft(id)
	}
	if create {
		return save("", model.Definition{})
	}
	return c.reviewed(id, save)
}
func (c mcpCall) transfer() (any, error) {
	var b transferRequest
	// The API sees only the re-encoded request, so read it as strictly as the API does.
	if err := strictjson.Decode(c.a.Transfer, &b); err != nil {
		return nil, fmt.Errorf("invalid transfer: %w", err)
	}
	if !slices.Contains([]string{"duplicate", "import"}, b.Mode) || !slices.Contains([]string{"upgrade", "create"}, b.DestinationAction) {
		return nil, errors.New("provide mode and explicit destination_action")
	}
	if b.Team != "" && b.Team != c.id.Team {
		return nil, access.ErrForbidden
	}
	b.Team = c.id.Team
	project, err := c.project(b.Project)
	if err != nil {
		return nil, err
	}
	b.Project = project
	if b.Mode == "duplicate" {
		b.SourceID, err = c.findWorkflow(b.SourceID)
		if err != nil {
			return nil, err
		}
	}
	if b.DestinationAction == "upgrade" {
		b.ID, err = c.findWorkflow(b.ID)
		if err != nil {
			return nil, err
		}
	}
	if b.DestinationAction == "create" && c.tool.Name == "preview_transfer" {
		b.ID = ""
	}
	// The transfer handler checks team roles itself. Supply only a projection of the verified role.
	state := access.State{Orgs: map[string]access.Organization{c.id.Org: {ID: c.id.Org, Members: map[string]access.Member{"actor": {UserID: c.id.Actor, Role: "member"}}, Teams: map[string]access.Team{c.id.Team: {ID: c.id.Team, Members: map[string]access.Member{"actor": {UserID: c.id.Actor, Role: c.id.Role}}}}}}}
	action := "preview"
	if c.tool.Name == "apply_transfer" {
		action = "apply"
	}
	r, err := c.request("POST", "/api/v1/studio/transfers/"+action, b)
	if err != nil {
		return nil, err
	}
	return mcpResponse(r.WithContext(context.WithValue(r.Context(), transferDirectoryKey{}, state)), http.HandlerFunc(c.g.transfer))
}

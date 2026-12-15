package api

import (
	"context"
	"fmt"
	"github.com/itsneel/runloom/workflows/internal/access"
	"github.com/itsneel/runloom/workflows/internal/filenode"
	"github.com/itsneel/runloom/workflows/internal/model"
	"net/http"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// teamStorageList applies the same visibility and default selection to Studio and MCP.
func teamStorageList(state access.State, team string) (items []storageListItem, defaultID string, count int) {
	items = []storageListItem{}
	for _, record := range state.StorageConnections {
		if record.TeamID == team {
			count++
		}
		if record.TeamID != team && !(record.PlatformManaged && record.TeamID == "") {
			continue
		}
		c, ok := state.ResolveStorage(team, record.Connection.ID)
		if !ok {
			continue
		}
		items = append(items, storageListItem{Connection: c.Connection, PlatformManaged: c.PlatformManaged, ExistingFiles: c.ExistingFiles})
		if record.Default && (defaultID == "" || record.TeamID == team) {
			defaultID = c.Connection.ID
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, defaultID, count
}

func (g *Gateway) storageConnections(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	org, team, id := r.PathValue("org"), r.PathValue("team"), r.PathValue("connection")
	actor := principal(r).ID
	state, _, err := g.Directory.Repo.Read(ctx)
	if err != nil {
		accessError(w, err)
		return
	}
	actual, role := access.TeamRole(state, team, actor)
	if actual != org || role == "" {
		accessError(w, access.ErrForbidden)
		return
	}
	if r.Method == "GET" {
		items, defaultID, count := teamStorageList(state, team)
		usage, err := teamCredentialUsage("RUNLOOM_MAX_STORAGE_CONNECTIONS_PER_TEAM", count)
		if err != nil {
			accessError(w, err)
			return
		}
		response := map[string]any{"items": items, "usage": usage}
		if defaultID != "" {
			response["default_id"] = defaultID
		}
		writeJSON(w, 200, response)
		return
	}
	if role != "admin" {
		accessError(w, access.ErrForbidden)
		return
	}
	if r.Method == http.MethodPost {
		stored, ok := state.ResolveStorage(team, id)
		if !ok || stored.TeamID != team {
			accessError(w, access.ErrNotFound)
			return
		}
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		var secret string
		if stored.Connection.Secret != "" {
			if g.Secrets == nil {
				writeError(w, 503, fmt.Errorf("storage credentials unavailable"))
				return
			}
			secret, err = g.Secrets.Resolve(ctx, team, stored.Connection.Secret)
			if err != nil {
				writeError(w, 422, fmt.Errorf("could not read the saved storage credential"))
				return
			}
		}
		t, err := g.tenant(ctx, team)
		if err != nil {
			accessError(w, err)
			return
		}
		if err := filenode.Probe(ctx, stored.Connection, team, secret, t.server.fileStorage.root); err != nil {
			writeError(w, 422, filenode.ProbeError(err, stored.Connection.Provider))
			return
		}
		writeJSON(w, 200, map[string]bool{"ok": true})
		return
	}
	if strings.HasPrefix(id, access.PlatformStoragePrefix) {
		accessError(w, access.ErrForbidden)
		return
	}
	if r.Method == "DELETE" {
		tenant, err := g.tenant(ctx, team)
		if err != nil {
			writeError(w, 503, err)
			return
		}
		release, ok := tenant.server.guardConfigurationDelete(w, r, "storage connection", id, func(d model.Definition, id string) bool {
			used := false
			allRefs(d, func(kind, name string) {
				if (kind == "storage" || kind == "review storage" || kind == "callback storage") && name == id {
					used = true
				}
			})
			return used
		})
		if !ok {
			return
		}
		defer release()
	}
	var c filenode.Connection
	if r.Method == "PUT" {
		if err := decodeJSON(w, r, &c); err != nil {
			writeError(w, 400, fmt.Errorf("invalid storage connection"))
			return
		}
		c.Name = strings.TrimSpace(c.Name)
		if utf8.RuneCountInString(c.Name) > 120 {
			writeError(w, 400, fmt.Errorf("storage connection name must be at most 120 characters"))
			return
		}
		c.ID = id
		if strings.Contains(c.Prefix, "//") {
			writeError(w, 400, fmt.Errorf("invalid storage base path"))
			return
		}
		c.Prefix = strings.Trim(c.Prefix, "/")
		if err := c.AuthorizeIdentity(team); err != nil {
			writeError(w, 403, err)
			return
		}
		if err := c.Validate(); err != nil {
			writeError(w, 400, err)
			return
		}
	}
	err = g.Directory.UpdateModule(ctx, "secrets", func(s *access.State) error {
		actual, role := access.TeamRole(*s, team, actor)
		if actual != org || role != "admin" {
			return access.ErrForbidden
		}
		key := team + "/" + id
		action := "storage_connection.saved"
		if r.Method == "DELETE" {
			if _, ok := s.StorageConnections[key]; !ok {
				return access.ErrNotFound
			}
			delete(s.StorageConnections, key)
			action = "storage_connection.deleted"
		} else {
			if s.StorageConnections == nil {
				s.StorageConnections = map[string]access.StoredStorageConnection{}
			}
			if c.Secret != "" {
				if _, ok := s.Secrets[team+"/"+c.Secret]; !ok {
					return &access.ValidationError{Message: "credential secret does not exist"}
				}
			}
			if _, exists := s.StorageConnections[key]; !exists {
				if err := access.CheckCredentialLimit("RUNLOOM_MAX_STORAGE_CONNECTIONS_PER_TEAM", "storage connections", s.StorageConnections, func(saved access.StoredStorageConnection) bool {
					return saved.TeamID == team
				}); err != nil {
					return err
				}
			}
			s.StorageConnections[key] = access.StoredStorageConnection{TeamID: team, Connection: c}
		}
		s.Events = append(s.Events, access.Event{OrgID: org, Actor: actor, Action: action, Target: key, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)})
		return nil
	})
	if err != nil {
		accessError(w, err)
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}

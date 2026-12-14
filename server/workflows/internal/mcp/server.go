// Package mcp is the Streamable HTTP protocol boundary. Tool adapters receive only
// the verified connection and typed arguments; callers cannot supply routes or headers.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	runloomauth "github.com/itsneel/runloom/sdk/go-auth"
	"github.com/itsneel/runloom/workflows/internal/strictjson"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type Identity struct {
	ID, Name, Team, Project, Org, Role, Actor, Client, Generation string
	Permissions, Scopes                                           []string
}
type Arguments struct {
	Project    string          `json:"project"`
	Workflow   string          `json:"workflow"`
	Revision   string          `json:"revision"`
	Type       string          `json:"type"`
	Name       string          `json:"name"`
	Limit      int             `json:"limit"`
	After      string          `json:"after"`
	Version    int             `json:"version"`
	Run        string          `json:"run"`
	Key        string          `json:"idempotency_key"`
	Definition json.RawMessage `json:"definition"`
	Input      json.RawMessage `json:"input"`
	Value      json.RawMessage `json:"value"`
	NodeID     string          `json:"node_id"`
	Node       json.RawMessage `json:"node"`
	Transfer   json.RawMessage `json:"transfer"`
}
type Tool struct {
	Name, Permission, Description string
	Fields                        []string
}
type Execute func(context.Context, Identity, Tool, Arguments) (any, error)
type Verify func(context.Context, string) (Identity, error)

var ErrUnauthorized = errors.New("MCP credential is invalid or expired")

func New(verify Verify, execute Execute) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, err := runloomauth.Bearer(r)
		if err != nil || !strings.HasPrefix(token, "rlmcp_") {
			w.Header().Set("WWW-Authenticate", `Bearer realm="runloom-mcp"`)
			http.Error(w, "MCP bearer credential required", 401)
			return
		}
		id, err := verify(r.Context(), token)
		if err != nil {
			status := 503
			if errors.Is(err, ErrUnauthorized) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="runloom-mcp"`)
				status = 401
			}
			http.Error(w, http.StatusText(status), status)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
		server := sdk.NewServer(&sdk.Implementation{Name: "runloom", Version: "1"}, nil)
		for _, t := range tools {
			server.AddTool(&sdk.Tool{Name: t.Name, Description: t.Description, InputSchema: schema(t.Fields)}, func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				var a Arguments
				var fields map[string]json.RawMessage
				if len(req.Params.Arguments) > 0 && string(req.Params.Arguments) != "null" {
					// A repeated argument (two "definition" values) would keep only the last.
					if err := strictjson.CheckAs[Arguments](req.Params.Arguments); err != nil {
						return failure("Invalid tool arguments: " + err.Error()), nil
					}
					if json.Unmarshal(req.Params.Arguments, &fields) != nil || fields == nil || json.Unmarshal(req.Params.Arguments, &a) != nil {
						return failure("Invalid tool arguments"), nil
					}
				}
				for _, f := range t.Fields {
					if !strings.HasSuffix(f, "?") && len(fields[f]) == 0 {
						return failure("Missing argument: " + f), nil
					}
					delete(fields, strings.TrimSuffix(f, "?"))
				}
				if len(fields) > 0 {
					return failure("Unknown tool argument"), nil
				}
				v, err := execute(ctx, id, t, a)
				if err != nil {
					return failure(err.Error()), nil
				}
				raw, err := json.Marshal(v)
				if err != nil {
					return nil, err
				}
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: string(raw)}}}, nil
			})
		}
		sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, &sdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true}).ServeHTTP(w, r)
	})
}
func failure(message string) *sdk.CallToolResult {
	return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: message}}}
}
func (i Identity) Allows(t Tool) bool {
	return t.Permission == "" || slices.Contains(i.Permissions, t.Permission)
}

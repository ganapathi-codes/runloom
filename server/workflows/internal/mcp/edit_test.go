package mcp

import (
	"encoding/json"
	"testing"

	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
)

// add_node and update_node read the node as strictly as save_draft reads a
// definition, and say which key they refused.
func TestEditNodeRejectsAmbiguousKeys(t *testing.T) {
	var d model.Definition
	for node, want := range map[string]string{
		`{"id":"call","type":"http","http":{"method":"GET","url":"https://api.example.com","secret_headers":{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"],"ALLOWED_SECRETS":["beta"]}}}}`: `invalid node: http.secret_headers.Authorization: unknown key "ALLOWED_SECRETS" (property names are case-sensitive)`,
		`{"id":"call","type":"http","http":{"method":"GET","url":"https://api.example.com"},"HTTP":{"method":"POST","url":"https://api.example.com"}}`:                                                               `invalid node: top level: unknown key "HTTP" (property names are case-sensitive)`,
		`{"id":"call","type":"http","id":"other"}`: `invalid node: top level: repeated key "id"`,
	} {
		require.EqualError(t, EditNode(&d, "add_node", "", json.RawMessage(node)), want)
	}
	require.EqualError(t, EditNode(&d, "add_node", "", json.RawMessage(`{"type":"http"}`)), "provide a complete node with id and type")
	require.Empty(t, d.Steps)
}

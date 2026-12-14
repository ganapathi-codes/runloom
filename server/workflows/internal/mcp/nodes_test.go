package mcp

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/strictjson"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/require"
)

func TestEveryDiscoveredNodeHasAValidExample(t *testing.T) {
	spec, err := os.ReadFile("../api/studio.openapi.json")
	require.NoError(t, err)
	n, err := LoadNodes(spec)
	require.NoError(t, err)
	require.Equal(t, len(n.examples), len(n.list))
	for _, node := range n.list {
		t.Run(node.Type, func(t *testing.T) {
			value, err := n.Tool("get_node_definition", node.Type)
			require.NoError(t, err)
			schema := value.(map[string]any)["schema"]
			var document, example any
			raw, err := json.Marshal(schema)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(raw, &document))
			raw, err = json.Marshal(n.examples[node.Type])
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(raw, &example))
			compiler := jsonschema.NewCompiler()
			require.NoError(t, compiler.AddResource("urn:runloom:node", document))
			compiled, err := compiler.Compile("urn:runloom:node")
			require.NoError(t, err)
			require.NoError(t, compiled.Validate(example))
		})
	}
}

func TestHTTPSecretHeaderSchemaAndServerParity(t *testing.T) {
	spec, err := os.ReadFile("../api/studio.openapi.json")
	require.NoError(t, err)
	n, err := LoadNodes(spec)
	require.NoError(t, err)

	var contractDoc any
	require.NoError(t, json.Unmarshal(n.contract, &contractDoc))
	compiler := jsonschema.NewCompiler()
	require.NoError(t, compiler.AddResource("urn:runloom:workflow", contractDoc))
	compiled, err := compiler.Compile("urn:runloom:workflow")
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		headerRaw string
		valid     bool
	}{
		{
			name:      "fixed_without_allowed_secrets",
			headerRaw: `{"secret":"billing-api-key","prefix":"Bearer "}`,
			valid:     true,
		},
		{
			name:      "fixed_secret_only",
			headerRaw: `{"secret":"billing-api-key"}`,
			valid:     true,
		},
		{
			name:      "dynamic_with_allowed_secrets",
			headerRaw: `{"secret":"${input.api_secret}","prefix":"Bearer ","allowed_secrets":["billing-api-key","orders-api-key"]}`,
			valid:     true,
		},
		{
			name:      "dynamic_without_allowed_secrets",
			headerRaw: `{"secret":"${input.api_secret}","prefix":"Bearer "}`,
			valid:     false,
		},
		{
			name:      "fixed_with_allowed_secrets",
			headerRaw: `{"secret":"billing-api-key","prefix":"Bearer ","allowed_secrets":["billing-api-key"]}`,
			valid:     false,
		},
		{
			name:      "fixed_with_empty_allowed_secrets",
			headerRaw: `{"secret":"billing-api-key","prefix":"Bearer ","allowed_secrets":[]}`,
			valid:     false,
		},
		{
			name:      "fixed_with_null_allowed_secrets",
			headerRaw: `{"secret":"billing-api-key","allowed_secrets":null}`,
			valid:     false,
		},
		{
			name:      "dynamic_with_null_allowed_secrets",
			headerRaw: `{"secret":"${input.api_secret}","allowed_secrets":null}`,
			valid:     false,
		},
		{
			name:      "fixed_with_null_prefix",
			headerRaw: `{"secret":"billing-api-key","prefix":null}`,
			valid:     false,
		},
		{
			name:      "dynamic_with_empty_allowed_secrets",
			headerRaw: `{"secret":"${input.api_secret}","prefix":"Bearer ","allowed_secrets":[]}`,
			valid:     false,
		},
		{
			name:      "dynamic_with_null_entry_in_allowed_secrets",
			headerRaw: `{"secret":"${input.api_secret}","prefix":"Bearer ","allowed_secrets":["billing-api-key",null]}`,
			valid:     false,
		},
		{
			name:      "dynamic_with_bad_identifier",
			headerRaw: `{"secret":"${input.api_secret}","prefix":"Bearer ","allowed_secrets":["Bad_Name"]}`,
			valid:     false,
		},
		// Property names are exact: encoding/json alone would read ALLOWED_SECRETS as
		// allowed_secrets and publish only the last list.
		{
			name:      "uppercase_allowed_secrets",
			headerRaw: `{"secret":"${input.choice}","ALLOWED_SECRETS":["beta"]}`,
			valid:     false,
		},
		{
			name:      "conflicting_case_allowed_secrets",
			headerRaw: `{"secret":"${input.choice}","allowed_secrets":["alpha"],"ALLOWED_SECRETS":["beta"]}`,
			valid:     false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := secretParityWorkflow(tc.headerRaw)
			var doc any
			require.NoError(t, json.Unmarshal(raw, &doc))

			schemaErr := compiled.Validate(doc)
			var def model.Definition
			serverErr := json.Unmarshal(raw, &def)
			if serverErr == nil {
				serverErr = definition.ValidateHTTPTemplate(def.Steps[0].HTTP)
			}
			if tc.valid {
				require.NoError(t, schemaErr)
				require.NoError(t, serverErr)
			} else {
				require.Error(t, schemaErr)
				require.ErrorContains(t, schemaErr, "secret_headers/Authorization")
				require.Error(t, serverErr)
			}
		})
	}

	// A parsed document keeps only the last of two repeated property names, so the
	// schema cannot see the repeat. The server must reject it instead of choosing one.
	for _, headerRaw := range []string{
		`{"secret":"alpha","secret":"beta"}`,
		`{"secret":"${input.choice}","allowed_secrets":["alpha"],"allowed_secrets":["beta"]}`,
	} {
		var def model.Definition
		require.ErrorContains(t, json.Unmarshal(secretParityWorkflow(headerRaw), &def), "repeats field", headerRaw)
	}

	// The API reads request bodies with strictjson.Decode, which applies the same rule
	// one level out. The schema rejects case variants of http, secret_headers and url,
	// and sees only the last of two repeated keys. The server rejects both.
	alpha := `{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"]}}`
	beta := `{"Authorization":{"secret":"${input.choice}","allowed_secrets":["beta"]}}`
	request := `"method":"POST","url":"https://api.example.com/jobs",`
	for _, tc := range []struct {
		http       string
		valid      bool
		schemaSees bool
	}{
		{http: `"http":{` + request + `"secret_headers":` + alpha + `}`, valid: true},
		{http: `"http":{` + request + `"secret_headers":` + alpha + `,"SECRET_HEADERS":` + beta + `}`, schemaSees: true},
		{http: `"http":{` + request + `"secret_headers":` + alpha + `},"HTTP":{` + request + `"secret_headers":` + beta + `}`, schemaSees: true},
		{http: `"http":{"method":"POST","URL":"https://api.example.com/jobs"}`, schemaSees: true},
		{http: `"http":{` + request + `"secret_headers":` + alpha + `,"secret_headers":` + beta + `}`},
		{http: `"http":{` + request + `"secret_headers":{"Authorization":{"secret":"alpha"},"Authorization":{"secret":"beta"}}}`},
	} {
		raw := []byte(`{"schema_version":"1.0","id":"secret-parity","name":"Secret parity","kind":"main","trigger":{"type":"manual"},"input_schema":{"type":"object"},"steps":[{"id":"call-api","name":"Call API","type":"http",` + tc.http + `}]}`)
		var doc any
		require.NoError(t, json.Unmarshal(raw, &doc))
		schemaErr := compiled.Validate(doc)
		var def model.Definition
		serverErr := strictjson.Decode(raw, &def)
		if tc.valid {
			require.NoError(t, schemaErr, tc.http)
			require.NoError(t, serverErr, tc.http)
			continue
		}
		require.Equal(t, tc.schemaSees, schemaErr != nil, tc.http)
		require.Error(t, serverErr, tc.http)
	}
}

func secretParityWorkflow(headerRaw string) []byte {
	return []byte(`{"schema_version":"1.0","id":"secret-parity","name":"Secret parity","kind":"main","trigger":{"type":"manual"},"input_schema":{"type":"object"},"steps":[{"id":"call-api","name":"Call API","type":"http","http":{"method":"POST","url":"https://api.example.com/jobs","secret_headers":{"Authorization":` + headerRaw + `}}}]}`)
}

package strictjson

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
)

const (
	alpha = `{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"]}}`
	beta  = `{"Authorization":{"secret":"${input.choice}","allowed_secrets":["beta"]}}`
)

func workflow(http string) string {
	return `{"schema_version":"1.0","id":"call","name":"Call","input_schema":{"type":"object"},"steps":[{"id":"call","type":"http",` + http + `}]}`
}

func request(rest string) string {
	return `"method":"POST","url":"https://api.example.com/jobs",` + rest
}

func TestDecodeRejectsCaseVariantsAndRepeatsAtEveryLevel(t *testing.T) {
	for name, tc := range map[string]struct{ raw, want string }{
		"case variant of secret_headers":     {workflow(`"http":{` + request(`"secret_headers":`+alpha+`,"SECRET_HEADERS":`+beta) + `}`), `steps[].http: unknown key "SECRET_HEADERS"`},
		"repeated secret_headers":            {workflow(`"http":{` + request(`"secret_headers":`+alpha+`,"secret_headers":`+beta) + `}`), `steps[].http: repeated key "secret_headers"`},
		"repeated header name":               {workflow(`"http":{` + request(`"secret_headers":{"Authorization":{"secret":"alpha"},"Authorization":{"secret":"beta"}}`) + `}`), `steps[].http.secret_headers: repeated key "Authorization"`},
		"case variant of http":               {workflow(`"http":{` + request(`"secret_headers":`+alpha) + `},"HTTP":{` + request(`"secret_headers":`+beta) + `}`), `steps[]: unknown key "HTTP"`},
		"case variant of url":                {workflow(`"http":{"method":"GET","URL":"https://api.example.com"}`), `steps[].http: unknown key "URL"`},
		"long s folds to s in encoding/json": {workflow(`"http":{` + request(`"ſecret_headerſ":`+alpha) + `}`), `steps[].http: unknown key "ſecret_headerſ"`},
		"case variant inside a header":       {workflow(`"http":{` + request(`"secret_headers":{"Authorization":{"secret":"${input.choice}","allowed_secrets":["alpha"],"ALLOWED_SECRETS":["beta"]}}`) + `}`), `steps[].http.secret_headers.Authorization: unknown key "ALLOWED_SECRETS"`},
		"escaped repeat":                     {workflow(`"http":{` + request(`"secret_headers":{"Authorization":{"secret":"alpha","secret":"beta"}}`) + `}`), `repeated key "secret"`},
		"repeated steps":                     {`{"schema_version":"1.0","id":"call","name":"Call","steps":[],"steps":[]}`, `top level: repeated key "steps"`},
		"repeat inside a free-form object":   {`{"schema_version":"1.0","id":"call","name":"Call","input_schema":{"type":"object","type":"string"},"steps":[]}`, `input_schema: repeated key "type"`},
	} {
		t.Run(name, func(t *testing.T) {
			var value model.Definition
			require.ErrorContains(t, Decode([]byte(tc.raw), &value), tc.want)
		})
	}
}

func TestDecodeAcceptsWhatTheServerWrites(t *testing.T) {
	var value model.Definition
	require.NoError(t, Decode([]byte(workflow(`"http":{`+request(`"headers":{"Accept":"application/json"},"secret_headers":`+alpha)+`}`)), &value))
	require.Equal(t, []string{"alpha"}, value.Steps[0].HTTP.SecretHeaders["Authorization"].AllowedSecrets)
	// Stored and exported definitions are json.Marshal output, so they must pass again.
	written, err := json.Marshal(value)
	require.NoError(t, err)
	var again model.Definition
	require.NoError(t, Decode(written, &again))
	require.Equal(t, value, again)
}

func TestDecodeFieldRules(t *testing.T) {
	type inner struct {
		Kept   string `json:"kept"`
		Hidden string `json:"shadowed"`
	}
	type target struct {
		inner
		Shadowed int             `json:"shadowed"`
		Loose    string          // no tag: encoding/json matches it without regard to case
		Skipped  string          `json:"-"`
		Raw      json.RawMessage `json:"raw"`
	}
	var value target
	require.NoError(t, Decode([]byte(`{"kept":"a","shadowed":1,"loose":"b","raw":{"x":1}}`), &value))
	require.Equal(t, target{inner: inner{Kept: "a"}, Shadowed: 1, Loose: "b", Raw: json.RawMessage(`{"x":1}`)}, value)
	require.ErrorContains(t, Decode([]byte(`{"Skipped":"a"}`), &value), `unknown key "Skipped"`)
	require.ErrorContains(t, Decode([]byte(`{"KEPT":"a"}`), &value), `unknown key "KEPT"`)
	require.ErrorContains(t, Decode([]byte(`{"raw":{"x":1,"x":2}}`), &value), `raw: repeated key "x"`)
	require.True(t, errors.Is(Decode([]byte(`{"kept":"a"} {}`), &value), ErrTrailingData))
	require.Error(t, Decode([]byte(`{"kept":"a"`), &value))
}

// The walk recurses once per nesting level, so it runs only on JSON that json.Valid
// accepts; that check stops at the same depth as encoding/json.
func TestDecodeDeepNestingFailsWithoutRecursing(t *testing.T) {
	deep := []byte(strings.Repeat("[", 2_000_000))
	require.NoError(t, Check(deep, reflect.TypeFor[model.Definition]()), "Check leaves invalid JSON to the decoder")
	var value model.Definition
	require.ErrorContains(t, Decode(deep, &value), "exceeded max depth")
	nested := []byte(`{"output":` + strings.Repeat("[", 10_001) + strings.Repeat("]", 10_001) + `}`)
	require.ErrorContains(t, Decode(nested, &value), "exceeded max depth")
}

func TestDecodeNamesUnknownKeys(t *testing.T) {
	var value model.Definition
	require.EqualError(t, Decode([]byte(`{"nope":1}`), &value), `top level: unknown key "nope"`)
	require.EqualError(t, Decode([]byte(`{"Name":"a"}`), &value), `top level: unknown key "Name" (property names are case-sensitive)`)
}

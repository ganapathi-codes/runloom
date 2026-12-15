package mcp

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"sort"
	"strings"

	"github.com/itsneel/runloom/workflows/internal/definition"
	"github.com/itsneel/runloom/workflows/internal/model"
)

//go:embed node_examples.json
var examples []byte

var labels = map[string]string{"activity": "Activity", "approval": "Approval", "callback": "Callback", "code": "JavaScript", "collection": "Collection", "condition": "Condition", "file": "File operation", "database": "Database", "decision": "AI Decision", "email": "Email", "end": "End", "fail": "Fail", "guard": "Failure handler", "repeat": "Repeat until", "foreach": "For Each", "http": "External API", "integration": "Integration", "llm": "LLM", "merge": "Merge", "parallel": "Parallel", "pause": "Pause", "signal": "Signal", "subworkflow": "Subworkflow", "transform": "Transform", "wait": "Wait"}
var expressions = map[string][]string{
	"activity": {"with"}, "approval": {"prompt", "review_evidence", "review_fields[].source"}, "callback": {"prompt"}, "code": {"with"},
	"collection": {"data.source", "data.predicate.left", "data.predicate.right"}, "condition": {"if.left", "if.right"},
	"file":     {"file.path", "file.content", "file.source_path"},
	"database": {"database.parameters", "database.values", "database.filter", "database.pipeline"},
	"decision": {"model", "system_prompt", "prompt", "prompt_inputs"}, "email": {"email.to", "email.cc", "email.bcc", "email.reply_to", "email.subject", "email.text", "email.html"},
	"end": {"with"}, "fail": {"message"}, "foreach": {"foreach.items", "foreach.output"}, "repeat": {"repeat.until.left", "repeat.until.right", "repeat.max_iterations", "repeat.wait_seconds", "repeat.output"}, "http": {"http.url", "http.headers", "http.secret_headers.*.secret", "http.body"},
	"integration": {"integration.parameters"}, "llm": {"model", "system_prompt", "prompt", "prompt_inputs"}, "merge": {"data.source", "data.other"},
	"pause": {"message"}, "signal": {"prompt"}, "subworkflow": {"with"}, "transform": {"data.source", "data.fields[].value", "data.fields[].default"},
}

type Node struct {
	Type        string `json:"type"`
	Name        string `json:"name"`
	Description string `json:"description"`
}
type Nodes struct {
	contract json.RawMessage
	defs     map[string]json.RawMessage
	keys     map[string]string
	examples map[string]json.RawMessage
	list     []Node
}

func LoadNodes(spec []byte) (*Nodes, error) {
	var doc struct {
		Components struct {
			Schemas map[string]json.RawMessage
		}
	}
	// OpenAPI embeds this standalone schema under components/schemas.
	spec = bytes.ReplaceAll(spec, []byte(`"#/components/schemas/WorkflowDefinition/$defs/`), []byte(`"#/$defs/`))
	if err := json.Unmarshal(spec, &doc); err != nil {
		return nil, err
	}
	contract := doc.Components.Schemas["WorkflowDefinition"]
	var root struct {
		Defs map[string]json.RawMessage `json:"$defs"`
	}
	if err := json.Unmarshal(contract, &root); err != nil {
		return nil, err
	}
	n := &Nodes{contract: contract, defs: root.Defs, keys: map[string]string{}}
	var step struct {
		OneOf []struct {
			Ref string `json:"$ref"`
		}
	}
	if err := json.Unmarshal(n.defs["step"], &step); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(examples, &n.examples); err != nil {
		return nil, err
	}
	for _, ref := range step.OneOf {
		key := strings.TrimPrefix(ref.Ref, "#/$defs/")
		var desc struct {
			Description string
			Properties  struct {
				Type struct {
					Const string
					Enum  []string
				}
			}
		}
		if err := json.Unmarshal(n.defs[key], &desc); err != nil {
			return nil, err
		}
		names := desc.Properties.Type.Enum
		if desc.Properties.Type.Const != "" {
			names = []string{desc.Properties.Type.Const}
		}
		for _, kind := range names {
			n.keys[kind] = key
			d := desc.Description
			if d == "" {
				var example model.Step
				if err := json.Unmarshal(n.examples[kind], &example); err != nil {
					return nil, err
				}
				d = example.Name
			}
			if d == "" {
				d = labels[kind] + " workflow step"
			}
			n.list = append(n.list, Node{kind, labels[kind], d})
		}
	}
	sort.Slice(n.list, func(i, j int) bool { return n.list[i].Type < n.list[j].Type })
	return n, nil
}
func (n *Nodes) Tool(name, kind string) (any, error) {
	if name == "get_workflow_contract" {
		return n.contract, nil
	}
	if name == "list_node_types" {
		return n.list, nil
	}
	key, ok := n.keys[kind]
	if !ok {
		return nil, errors.New("unknown step type; use list_node_types")
	}
	raw := n.examples[kind]
	var example model.Step
	if err := json.Unmarshal(raw, &example); err != nil {
		return nil, err
	}
	// Include reference definitions so recursive and nested schemas resolve locally.
	result := map[string]any{"type": kind, "name": labels[kind], "schema": map[string]any{"$ref": "#/$defs/" + key, "$defs": n.defs}, "example": raw, "expression_fields": expressions[kind], "expression_roots": []string{"input", "steps", "env", "run"}, "expression_examples": []string{"${input.order_id}", "${steps.lookup.output}", "${env.ORDERS_API_URL}", "${run.workflow_id}", "${run.root_workflow_id}"}, "contextual_roots": map[string]string{"signal": "inside a signal handler", "item": "inside collection expressions", "loop": "inside iteration bodies; loop.index starts at zero", "failure": "inside the failure handler path"}, "example_output_schema": definition.StepOutputSchema(example)}
	if kind == "callback" {
		result["authoring_hints"] = []string{"To receive documents from a service account, set callback_upload.connection_id to a writable ID from list_storage_connections and set extensions, for example [.pdf]. Use a main workflow started by that account.", "Request one upload per file and then submit the file IDs with the callback payload. Read output.file.path for the first attachment and output.files for all attachments."}
	}
	if kind == "approval" {
		result["authoring_hints"] = []string{"Replace the example review_group with a name returned by list_review_groups.", "For an optional deadline handoff, use a different active team group from list_review_groups in review_deadline.escalate_to.", "For a connection-backed upload, replace the example review_upload.connection_id with a writable ID returned by list_storage_connections. Omit review_upload for a review without files."}
	}
	return result, nil
}

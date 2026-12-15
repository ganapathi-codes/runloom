package engine

import (
	"encoding/hex"
	"strings"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/model"
	"go.temporal.io/sdk/workflow"
)

func RunloomWorkflowWithCallbackFiles(ctx workflow.Context, input model.RunInput) (model.RunResult, error) {
	return RunloomWorkflow(ctx, input)
}
func RunloomDraftTestWorkflowWithCallbackFiles(ctx workflow.Context, input model.RunInput) (model.RunResult, error) {
	return RunloomDraftTestWorkflow(ctx, input)
}

// A synchronous update consumes exactly this occurrence of the step. A late
// delivery cannot satisfy the next iteration of a repeated callback.
func (r *interpreter) deliverCallbackFiles(_ workflow.Context, d model.CallbackDelivery) (bool, error) {
	gate, ok := r.state.WaitingCallbacks[d.StepID]
	_, pending := r.callbacks[d.StepID]
	u := gate.Upload
	if !ok || pending || u == nil || gate.Instance != d.Instance || d.Location == "" || !strings.HasPrefix(d.Actor, "service-account:") || len(d.Files) == 0 || len(d.Files) > u.Limit() {
		return false, nil
	}
	files := make([]any, 0, len(d.Files))
	seen := map[string]bool{}
	for _, f := range d.Files {
		ext := u.Extension(f.Name)
		id, err := uuid.Parse(f.ID)
		digest, hashErr := hex.DecodeString(f.SHA256)
		if err != nil || id.String() != f.ID || seen[f.ID] || ext == "" || f.ConnectionID != u.ConnectionID || f.Path != u.FilePath(f.ID, ext) || f.Size < 1 || (u.MaxBytes > 0 && f.Size > u.MaxBytes) || hashErr != nil || len(digest) != 32 {
			return false, nil
		}
		seen[f.ID] = true
		files = append(files, map[string]any{"id": f.ID, "name": f.Name, "connection_id": f.ConnectionID, "path": f.Path, "size_bytes": f.Size, "content_type": f.ContentType, "sha256": f.SHA256})
	}
	for _, f := range d.Files {
		ref := f.Reference(d.Location, u.Extension(f.Name))
		if !r.fileRefs[ref] {
			r.state.Files = append(r.state.Files, ref)
			r.fileRefs[ref] = true
		}
	}
	r.callbackFiles[d.StepID] = files
	r.callbacks[d.StepID] = model.WorkflowEvent{StepID: d.StepID, Actor: d.Actor, Payload: d.Payload}
	return true, nil
}

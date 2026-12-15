package engine

import (
	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/filenode"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestFileCallbackIsBoundToOneOccurrence(t *testing.T) {
	policy := &model.CallbackUpload{ReviewUpload: model.ReviewUpload{ConnectionID: "reports", Extensions: []string{".pdf"}, MaxBytes: 50}, Required: true}
	gate := model.CallbackGate{StepID: "report", Instance: 2, Upload: policy}
	r := interpreter{state: &model.RunState{WaitingCallbacks: map[string]model.CallbackGate{"report": gate}}, fileRefs: map[filenode.Reference]bool{}, callbacks: map[string]model.WorkflowEvent{}, callbackFiles: map[string][]any{}}
	id := uuid.NewString()
	f := model.CallbackFile{ID: id, ContentType: "application/pdf", ReviewFile: model.ReviewFile{ConnectionID: "reports", Path: policy.FilePath(id, ".pdf"), Name: "receipt.pdf", Size: 50, SHA256: strings.Repeat("a", 64)}}
	delivery := model.CallbackDelivery{StepID: "report", Instance: 1, Actor: "service-account:caller", Files: []model.CallbackFile{f}, Location: "bucket"}
	apply := func(want bool) {
		ok, err := r.deliverCallbackFiles(nil, delivery)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	apply(false)
	delivery.Instance = 2
	delivery.Files[0].Path = "../untrusted.pdf"
	apply(false)
	delivery.Files = []model.CallbackFile{f, f}
	apply(false)
	delivery.Files = []model.CallbackFile{f}
	delivery.Files[0].Size = 51
	apply(false)
	require.Empty(t, r.state.Files)
	delivery.Files[0] = f
	apply(true)
	apply(false)
	require.Len(t, r.state.Files, 1)
	require.Len(t, r.callbackFiles["report"], 1)
}

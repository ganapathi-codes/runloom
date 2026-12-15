package definition

import (
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/strictjson"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestCallbackUploadContract(t *testing.T) {
	var d model.Definition
	require.NoError(t, strictjson.Decode([]byte(`{"schema_version":"1.0","id":"main","name":"Main","steps":[{"id":"response","type":"callback","callback_key":"external.done","prompt":"Wait for report","callback_upload":{"connection_id":"reports","extensions":[".pdf"],"required":true}}]}`), &d))
	normalized, err := NormalizeDraftSnapshot(d)
	require.NoError(t, err)
	u := normalized.Steps[0].CallbackUpload
	require.True(t, u.Required)
	require.Equal(t, 900, u.TTL())
	require.Equal(t, 10, u.Limit())
	require.Equal(t, "RunloomWorkflowWithCallbackFiles", model.WorkflowType("RunloomWorkflow", model.RunInput{Definition: normalized}))
	for _, bad := range []func(*model.CallbackUpload){
		func(v *model.CallbackUpload) { v.ConnectionID = "" },
		func(v *model.CallbackUpload) { v.Extensions = nil },
		func(v *model.CallbackUpload) { v.MaxBytes = -1 },
		func(v *model.CallbackUpload) { v.Folder = "../oops" },
		func(v *model.CallbackUpload) { v.Folder = ".runloom-uploads" },
		func(v *model.CallbackUpload) { v.Mode = "unsupported" },
		func(v *model.CallbackUpload) { v.MaxFiles = 11 },
		func(v *model.CallbackUpload) { v.ExpiresSeconds = 3601 },
	} {
		copy := *u
		bad(&copy)
		require.False(t, copy.Valid())
	}
	d.Kind = "child"
	_, err = NormalizeDraftSnapshot(d)
	require.Error(t, err)
	d.Kind = "main"
	d.Steps[0].Type = "approval"
	_, err = NormalizeDraftSnapshot(d)
	require.ErrorContains(t, err, "callback_upload")
}

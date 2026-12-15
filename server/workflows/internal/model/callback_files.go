package model

import (
	"path"
	"strings"

	"github.com/itsneel/runloom/workflows/internal/filenode"
)

// CallbackUpload is pinned with the workflow. Clients never select a destination.
type CallbackUpload struct {
	ReviewUpload
	Mode           string `json:"mode,omitempty"`
	MaxFiles       int    `json:"max_files,omitempty"`
	Required       bool   `json:"required,omitempty"`
	ExpiresSeconds int    `json:"expires_seconds,omitempty"`
}

func (u CallbackUpload) Valid() bool {
	return u.ConnectionID != "" && u.ReviewUpload.Valid() && u.Folder != "." && !strings.Contains(u.Folder, ":") &&
		!strings.HasPrefix(strings.ToLower(u.Folder)+"/", ".runloom-uploads/") &&
		(u.Mode == "" || u.Mode == "auto" || u.Mode == "direct" || u.Mode == "proxy") &&
		u.MaxFiles >= 0 && u.MaxFiles <= 10 && (u.ExpiresSeconds == 0 || (u.ExpiresSeconds >= 60 && u.ExpiresSeconds <= 3600))
}
func (u CallbackUpload) Limit() int {
	if u.MaxFiles == 0 {
		return 10
	}
	return u.MaxFiles
}
func (u CallbackUpload) TTL() int {
	if u.ExpiresSeconds == 0 {
		return 900
	}
	return u.ExpiresSeconds
}
func (u CallbackUpload) FilePath(id, ext string) string {
	folder := u.Folder
	if folder == "" {
		folder = "callbacks"
	}
	return path.Join(folder, id+ext)
}

// CallbackUploads includes nested branches and independent signal handlers.
func (d Definition) CallbackUploads() []*CallbackUpload {
	var out []*CallbackUpload
	var walk func([]Step)
	walk = func(steps []Step) {
		for i := range steps {
			step := &steps[i]
			if step.CallbackUpload != nil {
				out = append(out, step.CallbackUpload)
			}
			walk(step.Then)
			walk(step.Else)
			for _, b := range step.Branches {
				walk(b.Steps)
			}
		}
	}
	walk(ExecutionSteps(d))
	return out
}
func (d Definition) RequiresCallbackFiles() bool {
	for _, u := range d.CallbackUploads() {
		if u.Required {
			return true
		}
	}
	return false
}

type CallbackFile struct {
	ReviewFile
	ID          string `json:"id"`
	ContentType string `json:"content_type"`
}

// Only the authenticated API can assemble this update after verifying the
// staged bytes. Neither a consumer payload nor an ordinary signal carries paths.
type CallbackDelivery struct {
	StepID   string         `json:"step_id"`
	Instance uint64         `json:"instance"`
	Actor    string         `json:"actor"`
	Payload  any            `json:"payload"`
	Files    []CallbackFile `json:"files"`
	Location string         `json:"location"`
}

func (f CallbackFile) Reference(location, ext string) filenode.Reference {
	return filenode.Reference{ConnectionID: f.ConnectionID, Location: location, Path: f.Path, Extension: ext, MaxBytes: f.Size}
}

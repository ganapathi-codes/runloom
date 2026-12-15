package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/config"
	"github.com/itsneel/runloom/workflows/internal/consumer"
	"github.com/itsneel/runloom/workflows/internal/filenode"
	"github.com/itsneel/runloom/workflows/internal/model"
)

func isCallbackRoute(method string, parts []string) bool {
	if len(parts) < 4 || parts[0] != "runs" || parts[1] == "" || parts[2] != "callbacks" || parts[3] == "" {
		return false
	}
	return method == "POST" && (len(parts) == 4 || len(parts) == 5 && parts[4] == "uploads") ||
		method == "PUT" && len(parts) == 6 && parts[4] == "uploads" && parts[5] != ""
}

type uploadScope struct{ Team, Client, Generation, Run, Execution, Step string }
type uploadRequest struct {
	Name        string `json:"name"`
	Size        int64  `json:"size_bytes"`
	ContentType string `json:"content_type"`
	SHA256      string `json:"sha256"`
}
type uploadTicket struct {
	Scope        uploadScope
	Instance     uint64
	File         model.CallbackFile
	Location     string
	Expires      time.Time
	Proxy        bool
	Receipt      string
	Attempt      string
	WritingUntil time.Time
}

// Keep bounded, independently revisioned records across API replicas. Neither
// credentials, signed URLs, callback payloads nor file bytes belong here.
type uploadIndex struct {
	Tickets map[string]uploadTicket `json:"tickets"`
}

const uploadShards = 32

func uploadKey(n byte) string     { return fmt.Sprintf("callback_uploads_%02d", n%uploadShards) }
func (s uploadScope) key() string { return uploadKey(sha256.Sum256([]byte(s.Run))[0]) }
func (g *Gateway) uploads(ctx context.Context, key string) (map[string]uploadTicket, int64, error) {
	index := uploadIndex{Tickets: map[string]uploadTicket{}}
	rev, err := g.ConsumerStore.Read(ctx, key, &index)
	if errors.Is(err, consumer.ErrNotFound) {
		return index.Tickets, -1, nil
	}
	if index.Tickets == nil {
		index.Tickets = map[string]uploadTicket{}
	}
	return index.Tickets, rev, err
}
func (g *Gateway) changeUploads(ctx context.Context, key string, fn func(map[string]uploadTicket) error) error {
	for range 16 {
		items, rev, err := g.uploads(ctx, key)
		if err != nil {
			return err
		}
		if err := fn(items); err != nil {
			return err
		}
		saved, err := g.ConsumerStore.Swap(ctx, key, rev, uploadIndex{items})
		if err != nil || saved {
			return err
		}
	}
	return errors.New("upload storage contention")
}

func requiresCallbackFiles(state model.RunState, step string) bool {
	if gate, ok := state.WaitingCallbacks[step]; ok {
		return gate.Upload != nil && gate.Upload.Required
	}
	if gate := state.WaitingCallback; gate != nil && gate.StepID == step {
		return gate.Upload != nil && gate.Upload.Required
	}
	// Studio callers may know only the original node ID inside a loop.
	for _, gate := range state.WaitingCallbacks {
		if gate.NodeID == step && gate.Upload != nil && gate.Upload.Required {
			return true
		}
	}
	return false
}
func (s *Server) uploadGate(ctx context.Context, scope uploadScope) (model.CallbackGate, error) {
	var state model.RunState
	var gate model.CallbackGate
	if scope.Execution != "" {
		result, err := s.temporal.QueryWorkflow(ctx, scope.Run, scope.Execution, "status")
		if err != nil {
			return gate, err
		}
		if err = result.Get(&state); err != nil {
			return gate, err
		}
		gate = state.WaitingCallbacks[scope.Step]
	}
	if gate.Upload == nil || !gate.Upload.Valid() || gate.Instance == 0 {
		return gate, cerror(409, "upload_not_waiting", "This callback is not accepting file uploads.")
	}
	return gate, nil
}

func (s *Server) validateCallbackStorage(r *http.Request, d model.Definition) error {
	policies := d.CallbackUploads()
	if len(policies) == 0 {
		return nil
	}
	if s.fileStorage == nil {
		return errors.New("callback storage unavailable")
	}
	state, _, err := s.fileStorage.repo.Module("secrets").ReadOwned(r.Context())
	if err != nil {
		return errors.New("callback storage unavailable")
	}
	team := r.Header.Get("X-Runloom-Team")
	for _, u := range policies {
		dst, ok := state.ResolveStorage(team, u.ConnectionID)
		if !ok || !dst.Connection.Writable || dst.Connection.AuthorizeIdentity(team) != nil {
			return fmt.Errorf("choose a writable callback storage connection for this team (%s)", u.ConnectionID)
		}
		if dst.Connection.Provider == "nfs" && u.Mode == "direct" {
			return errors.New("mounted storage requires automatic or proxy uploads")
		}
	}
	return nil
}

type uploadStorage struct {
	conn               filenode.Connection
	team, secret, root string
	limit              int64
}

func (svc *runFileStorage) uploadStorage(ctx context.Context, scope uploadScope, id string) (uploadStorage, error) {
	var dst uploadStorage
	unavailable := cerror(503, "storage_unavailable", "Check callback storage credentials and permissions.")
	if svc == nil {
		return dst, unavailable
	}
	state, _, err := svc.repo.Module("secrets").ReadOwned(ctx)
	if err != nil {
		return dst, unavailable
	}
	rec, ok := state.ResolveStorage(scope.Team, id)
	if !ok || !rec.Connection.Writable {
		return dst, cerror(409, "invalid_destination", "Callback storage is missing or read-only.")
	}
	dst.conn, err = rec.Connection.ForRun(scope.Execution)
	if err != nil || dst.conn.AuthorizeIdentity(scope.Team) != nil {
		return dst, unavailable
	}
	dst.team, dst.root = scope.Team, svc.root
	if dst.conn.Secret != "" {
		if svc.vault == nil {
			return dst, unavailable
		}
		dst.secret, err = svc.vault.Resolve(ctx, scope.Team, dst.conn.Secret)
		if err != nil {
			return dst, unavailable
		}
	}
	dst.limit, err = filenode.DeploymentLimit(config.Value("RUNLOOM_FILE_MAX_SIZE_MB"))
	if err != nil {
		return dst, unavailable
	}
	return dst, nil
}

func (g *Gateway) callbackUpload(w http.ResponseWriter, r *http.Request, s *Server, scope uploadScope, parts []string, terminal bool) error {
	ctx := r.Context()
	if terminal {
		return cerror(409, "callback_not_waiting", "Run has ended.")
	}
	gate, err := s.uploadGate(ctx, scope)
	if err != nil {
		return err
	}
	u := gate.Upload
	dst, err := s.fileStorage.uploadStorage(ctx, scope, u.ConnectionID)
	if err != nil {
		return err
	}
	if u.MaxBytes > 0 {
		dst.limit = min(dst.limit, u.MaxBytes)
	}
	if r.Method == "PUT" {
		items, _, err := g.uploads(ctx, scope.key())
		if err != nil {
			return err
		}
		t := items[parts[5]]
		if t.Scope != scope || !t.Proxy || t.File.ID != parts[5] || t.Receipt != "" || t.Instance != gate.Instance || t.Location != dst.conn.Location() {
			return badTicket()
		}
		if time.Now().After(t.Expires) {
			return expiredTicket()
		}
		if t.File.Size > dst.limit || r.ContentLength > t.File.Size {
			return tooLarge()
		}
		if r.Header.Get("Content-Type") != t.File.ContentType {
			return cerror(415, "wrong_type", "Use the issued Content-Type.")
		}
		err = dst.stage(ctx, t, r.Body)
		if err == nil {
			w.WriteHeader(http.StatusNoContent)
		}
		return err
	}
	var b uploadRequest
	if decodeStrictJSON(w, r, &b) != nil {
		return cerror(422, "invalid_file", "Provide file metadata.")
	}
	ext := u.Extension(b.Name)
	sum, hashErr := hex.DecodeString(b.SHA256)
	if ext == "" || len(b.Name) > 200 || strings.ContainsAny(b.Name, "/\\") || strings.IndexFunc(b.Name, unicode.IsControl) >= 0 || b.Size <= 0 || hashErr != nil || len(sum) != 32 {
		return cerror(422, "invalid_file", "Provide an allowed filename, positive size_bytes and hexadecimal SHA-256 digest.")
	}
	if b.Size > dst.limit {
		return tooLarge()
	}
	if b.ContentType == "" {
		b.ContentType = "application/octet-stream"
	}
	media, params, err := mime.ParseMediaType(b.ContentType)
	if err != nil || len(params) > 0 || media != b.ContentType || len(media) > 120 || !strings.Contains(media, "/") || strings.Contains(media, "*") {
		return cerror(422, "invalid_file", "Use a lowercase media type without parameters.")
	}
	id := uuid.NewString()
	ttl := time.Duration(u.TTL()) * time.Second
	ticket := uploadTicket{
		Scope: scope, Instance: gate.Instance, Location: dst.conn.Location(), Expires: time.Now().UTC().Add(ttl),
		File: model.CallbackFile{ID: id, ContentType: media, ReviewFile: model.ReviewFile{
			Name: b.Name, ConnectionID: u.ConnectionID, Path: u.FilePath(id, ext),
			Size: b.Size, SHA256: strings.ToLower(b.SHA256),
		}},
	}
	var target filenode.UploadTarget
	if u.Mode != "proxy" {
		signCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		target, err = filenode.SignUpload(signCtx, dst.conn, scope.Team, dst.secret, id, media, b.Size, ttl)
		cancel()
		if err != nil && u.Mode == "direct" {
			return cerror(503, "signing_unavailable", "Storage cannot issue a direct upload URL.")
		}
	}
	mode := "direct"
	if target.URL == "" {
		mode = "proxy"
		ticket.Proxy = true
		target.URL = "/api/v1/runs/" + scope.Run + "/callbacks/" + scope.Step + "/uploads/" + id
		target.Headers = map[string]string{"Content-Type": media}
	}
	err = g.changeUploads(ctx, scope.key(), func(items map[string]uploadTicket) error {
		count := 0
		for _, other := range items {
			if other.Scope == scope && other.Instance == gate.Instance && time.Now().Before(other.Expires) {
				count++
			}
		}
		if count >= 2*u.Limit()+2 || len(items) >= 2048 {
			return cerror(429, "upload_limit", "Too many pending uploads. Reuse an issued URL or wait for expiry.")
		}
		items[id] = ticket
		return nil
	})
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 201, map[string]any{"file_id": id, "mode": mode, "method": "PUT", "upload_url": target.URL, "headers": target.Headers, "expires_at": ticket.Expires})
	return nil
}

func badTicket() error {
	return cerror(409, "invalid_upload", "File IDs must belong to this active callback and destination.")
}
func expiredTicket() error { return cerror(410, "upload_expired", "Request a new upload URL.") }
func tooLarge() error      { return cerror(413, "file_too_large", "Upload exceeds the file size limit.") }
func mismatch() error {
	return cerror(422, "file_mismatch", "Uploaded size or SHA-256 does not match the declared file.")
}
func (d uploadStorage) operation(action, id string) filenode.Operation {
	return filenode.Operation{ConnectionID: d.conn.ID, Action: action, Path: filenode.StagingPath(id), AllowedExtensions: []string{".part"}}
}

func (d uploadStorage) stage(ctx context.Context, t uploadTicket, src io.Reader) error {
	tmp, err := os.CreateTemp("", "callback-part-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(src, t.File.Size+1))
	if err != nil || n != t.File.Size || hex.EncodeToString(h.Sum(nil)) != t.File.SHA256 {
		return mismatch()
	}
	if time.Now().After(t.Expires) {
		return expiredTicket()
	}
	return filenode.Upload(ctx, d.conn, d.team, d.secret, d.root, d.operation("write", t.File.ID), t.File.Size, tmp)
}

package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/itsneel/runloom/workflows/internal/consumer"
	"github.com/itsneel/runloom/workflows/internal/filenode"
	"github.com/itsneel/runloom/workflows/internal/model"
	"github.com/itsneel/runloom/workflows/internal/store"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

type deliveryBatch struct {
	scope   uploadScope
	tickets []uploadTicket
	policy  *model.CallbackUpload
	update  model.CallbackDelivery
	ids     []string
	digest  string
	until   time.Time
}

func (s *Server) callbackUpdateResult(ctx context.Context, scope uploadScope, digest string) (bool, error) {
	lookup, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	handle := s.temporal.GetWorkflowUpdateHandle(client.GetWorkflowUpdateHandleOptions{WorkflowID: scope.Run, RunID: scope.Execution, UpdateID: "callback-" + digest})
	var applied bool
	err := handle.Get(lookup, &applied)
	return applied, err
}

func (g *Gateway) finishCallback(w http.ResponseWriter, r *http.Request, s *Server, scope uploadScope, run consumer.Run, ids []string, raw json.RawMessage, payload any) error {
	ctx := r.Context()
	if len(ids) > 10 {
		return badTicket()
	}
	items, _, err := g.uploads(ctx, scope.key())
	if err != nil {
		return err
	}
	data, err := json.Marshal([]any{ids, raw})
	if err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	seen := map[string]bool{}
	tickets := make([]uploadTicket, 0, len(ids))
	for _, id := range ids {
		t, ok := items[id]
		if !ok || t.Scope != scope || t.File.ID != id || seen[id] || t.Receipt != "" && t.Receipt != digest {
			return badTicket()
		}
		if !time.Now().Before(t.Expires) {
			return expiredTicket()
		}
		seen[id] = true
		tickets = append(tickets, t)
	}
	if tickets[0].Receipt == digest {
		writeJSON(w, 202, map[string]bool{"accepted": true})
		return nil
	}
	// The server may have crashed after Temporal accepted the update but before
	// writing its receipt. Recover the result without writing either object again.
	if tickets[0].Attempt == digest {
		if applied, e := s.callbackUpdateResult(ctx, scope, digest); e == nil && applied {
			if err := g.recordDelivery(ctx, scope, ids, digest); err != nil {
				return err
			}
			writeJSON(w, 202, map[string]bool{"accepted": true})
			return nil
		}
	}
	// A closed execution can still answer queries with its last waiting gate.
	if run.TemporalRunID == "" || consumer.Terminal(run.Status) {
		return cerror(409, "callback_not_waiting", "Run is not waiting for this callback.")
	}
	gate, err := s.uploadGate(ctx, scope)
	if err != nil {
		return err
	}
	u := gate.Upload
	if len(ids) > u.Limit() {
		return cerror(422, "too_many_files", "Too many files for this callback.")
	}
	dst, err := s.fileStorage.uploadStorage(ctx, scope, u.ConnectionID)
	if err != nil {
		return err
	}
	delivery := model.CallbackDelivery{StepID: scope.Step, Instance: gate.Instance, Actor: "service-account:" + scope.Client, Payload: payload, Location: dst.conn.Location()}
	remaining := dst.limit
	for _, t := range tickets {
		if t.Instance != gate.Instance || t.Location != delivery.Location || t.File.ConnectionID != u.ConnectionID {
			return badTicket()
		}
		if t.File.Size > remaining || u.MaxBytes > 0 && t.File.Size > u.MaxBytes {
			return tooLarge()
		}
		remaining -= t.File.Size
		delivery.Files = append(delivery.Files, t.File)
	}
	until, release, err := g.claimDelivery(ctx, scope, gate.Instance, ids)
	if err != nil {
		return err
	}
	defer release()
	batch := deliveryBatch{scope: scope, tickets: tickets, policy: u, update: delivery, ids: ids, digest: digest, until: until}
	err = dst.withVerifiedFiles(ctx, tickets, func(verified []*os.File) error {
		return g.promoteDelivery(ctx, s, dst, batch, verified)
	})
	if err != nil {
		return err
	}
	if err = g.recordDelivery(ctx, scope, ids, digest); err != nil {
		return err
	}
	s.audit(store.AuditEvent{WorkflowID: scope.Run, DefinitionID: run.DefinitionID, EventType: "callback.received", StepID: scope.Step, Actor: delivery.Actor})
	writeJSON(w, 202, map[string]bool{"accepted": true})
	return nil
}

func (g *Gateway) claimDelivery(ctx context.Context, scope uploadScope, instance uint64, ids []string) (time.Time, func(), error) {
	// Only one replica can promote files for an occurrence. Release on return
	// and expire the reservation if the process dies mid-transfer.
	until := time.Now().Add(5 * time.Minute)
	err := g.changeUploads(ctx, scope.key(), func(current map[string]uploadTicket) error {
		for _, t := range current {
			if t.Scope == scope && t.Instance == instance && (t.Receipt != "" || time.Now().Before(t.WritingUntil)) {
				return cerror(409, "delivery_in_progress", "Callback delivery is in progress or already accepted. Check the run before retrying.")
			}
		}
		for _, id := range ids {
			t := current[id]
			if t.Scope != scope || t.Instance != instance {
				return badTicket()
			}
			t.WritingUntil = until
			current[id] = t
		}
		return nil
	})
	if err != nil {
		return time.Time{}, nil, err
	}
	return until, func() {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = g.changeUploads(release, scope.key(), func(items map[string]uploadTicket) error {
			for _, id := range ids {
				if t := items[id]; t.WritingUntil.Equal(until) {
					t.WritingUntil = time.Time{}
					items[id] = t
				}
			}
			return nil
		})
	}, nil
}

func (dst uploadStorage) withVerifiedFiles(ctx context.Context, tickets []uploadTicket, deliver func([]*os.File) error) error {
	verified := make([]*os.File, 0, len(tickets))
	// Check every upload before promoting any file. A delegated staging URL
	// must never point at a path that can change accepted workflow evidence.
	for _, t := range tickets {
		tmp, err := os.CreateTemp("", "callback-verify-*")
		if err != nil {
			return err
		}
		defer os.Remove(tmp.Name())
		defer tmp.Close()
		h := sha256.New()
		err = filenode.Download(ctx, dst.conn, dst.team, dst.secret, dst.root, dst.operation("read", t.File.ID), t.File.Size, io.MultiWriter(tmp, h))
		if err != nil {
			return cerror(409, "upload_unavailable", "Check the uploaded object, its size and storage read access.")
		}
		size, err := tmp.Seek(0, io.SeekCurrent)
		if err != nil || size != t.File.Size || hex.EncodeToString(h.Sum(nil)) != t.File.SHA256 {
			return mismatch()
		}
		verified = append(verified, tmp)
	}

	return deliver(verified)
}

func (g *Gateway) markDeliveryAttempt(ctx context.Context, scope uploadScope, ids []string, digest string, until time.Time) error {
	return g.changeUploads(ctx, scope.key(), func(items map[string]uploadTicket) error {
		for _, id := range ids {
			t := items[id]
			if !t.WritingUntil.Equal(until) || time.Now().After(t.Expires) {
				return expiredTicket()
			}
			t.Attempt = digest
			items[id] = t
		}
		return nil
	})
}

func (g *Gateway) promoteDelivery(ctx context.Context, s *Server, dst uploadStorage, batch deliveryBatch, verified []*os.File) error {
	u := batch.policy
	// Failures before dispatch can discard the new objects. An uncertain
	// Temporal result must never trigger deletion of possibly accepted evidence.
	var promoted []filenode.Operation
	dispatched := false
	defer func() {
		if dispatched || len(promoted) == 0 {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		for _, op := range promoted {
			op.Action = "delete"
			_, _ = filenode.Execute(cleanup, dst.conn, dst.team, dst.secret, dst.root, op, dst.limit)
		}
	}()
	for i, t := range batch.tickets {
		if !time.Now().Before(t.Expires) {
			return expiredTicket()
		}
		op := filenode.Operation{Action: "write", ConnectionID: u.ConnectionID, Path: t.File.Path, AllowedExtensions: []string{u.Extension(t.File.Name)}}
		if err := filenode.Upload(ctx, dst.conn, dst.team, dst.secret, dst.root, op, t.File.Size, verified[i]); err != nil {
			return err
		}
		if t.Attempt == "" {
			promoted = append(promoted, op)
		}
	}

	if err := g.markDeliveryAttempt(ctx, batch.scope, batch.ids, batch.digest, batch.until); err != nil {
		return err
	}
	dispatched = true
	h, err := s.temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: batch.scope.Run, RunID: batch.scope.Execution, UpdateName: "callback-files",
		UpdateID: "callback-" + batch.digest, Args: []any{batch.update},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	var applied bool
	if err == nil {
		err = h.Get(ctx, &applied)
	}
	if err != nil {
		// A run can close while files are being promoted. Confirm that the
		// update wasn't committed before rolling back any final objects.
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		desc, describeErr := s.temporal.DescribeWorkflowExecution(check, batch.scope.Run, batch.scope.Execution)
		if describeErr != nil || desc.GetWorkflowExecutionInfo().GetCloseTime() == nil {
			return err
		}
		accepted, lookupErr := s.callbackUpdateResult(check, batch.scope, batch.digest)
		if lookupErr == nil && accepted {
			return nil
		}
		var missing *serviceerror.NotFound
		if lookupErr != nil && !errors.As(lookupErr, &missing) {
			return err
		}
		dispatched = false
		return cerror(409, "callback_not_waiting", "Run is not waiting for this callback.")
	}
	if !applied {
		dispatched = false
		return badTicket()
	}

	return nil
}
func (g *Gateway) recordDelivery(ctx context.Context, scope uploadScope, ids []string, digest string) error {
	return g.changeUploads(ctx, scope.key(), func(items map[string]uploadTicket) error {
		for _, id := range ids {
			t := items[id]
			if t.Scope != scope {
				return badTicket()
			}
			t.Receipt = digest
			items[id] = t
		}
		return nil
	})
}

// Sweep one bounded shard at a time. Re-read the team connection and compare
// its physical location before deleting anything. Never delete accepted paths.
func (g *Gateway) SweepCallbackUploads() {
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	svc := &runFileStorage{repo: g.Directory.Repo, vault: g.Secrets, root: filenode.MountRoot}
	for i := byte(0); ; i++ {
		select {
		case <-g.done:
			return
		case <-tick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			g.cleanUploads(ctx, svc, uploadKey(i), time.Now())
			cancel()
		}
	}
}
func (g *Gateway) cleanUploads(ctx context.Context, svc *runFileStorage, key string, now time.Time) {
	items, _, err := g.uploads(ctx, key)
	if err != nil {
		return
	}
	removed := map[string]bool{}
	for id, t := range items {
		if now.Before(t.Expires.Add(5 * time.Minute)) {
			continue
		}
		dst, err := svc.uploadStorage(ctx, t.Scope, t.File.ConnectionID)
		if err == nil && dst.conn.Location() == t.Location {
			_, err = filenode.Execute(ctx, dst.conn, dst.team, dst.secret, dst.root, dst.operation("delete", id), dst.limit)
			if err == nil || os.IsNotExist(err) {
				removed[id] = true
			}
		}
		// An abandoned URL may never have created an object. Storage lifecycle
		// rules remain the backstop for disconnected or read-only destinations.
		if now.After(t.Expires.Add(24 * time.Hour)) {
			removed[id] = true
		}
	}
	if len(removed) > 0 {
		_ = g.changeUploads(ctx, key, func(current map[string]uploadTicket) error {
			for id := range removed {
				delete(current, id)
			}
			return nil
		})
	}
}

package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type fileHead struct {
	Active       int       `json:"active"`
	NextSequence int64     `json:"next_sequence"`
	ReconcileAt  time.Time `json:"reconcile_at"`
}

type fileRate struct {
	Minute   int64 `json:"minute"`
	Requests int   `json:"requests"`
}

type fileRunRecord struct {
	RunID      string     `json:"run_id"`
	Sequence   int64      `json:"sequence"`
	TerminalAt *time.Time `json:"terminal_at,omitempty"`
	CheckedAt  time.Time  `json:"checked_at"`
	Revision   int64      `json:"revision"`
	Body       string     `json:"body"`
}

type fileRunEntry struct {
	run        Run
	terminalAt *time.Time
	checkedAt  time.Time
	revision   int64
}

type fileAccount struct {
	head fileHead
	runs map[string]*fileRunEntry
}

func (r *repository) accountDir(clientID string) string {
	return filepath.Join(r.dir, "admission", clientID)
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".adm-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// loadFileAccountLocked loads or lazily migrates one client's per-run directory.
// Caller must hold fileMu.
func (r *repository) loadFileAccountLocked(ctx context.Context, clientID string) (*fileAccount, error) {
	if r.fileAccounts == nil {
		r.fileAccounts = map[string]*fileAccount{}
	}
	if acc, ok := r.fileAccounts[clientID]; ok {
		return acc, nil
	}
	headPath := filepath.Join(r.accountDir(clientID), "head.json")
	runsDir := filepath.Join(r.accountDir(clientID), "runs")
	rawHead, err := os.ReadFile(headPath)
	if errors.Is(err, os.ErrNotExist) {
		// Release fileMu briefly if legacy ledger needs reading via r.read? No, call r.read directly while holding fileMu!
		legacyRuns, active, nextSeq, migErr := r.readLegacyFileLocked(clientID)
		if migErr != nil {
			return nil, migErr
		}
		acc := &fileAccount{
			head: fileHead{Active: active, NextSequence: nextSeq},
			runs: make(map[string]*fileRunEntry, len(legacyRuns)),
		}
		for _, run := range legacyRuns {
			checked := run.CreatedAt
			if checked.IsZero() {
				checked = time.Now().UTC()
			}
			var term *time.Time
			if Terminal(run.Status) {
				t := checked
				term = &t
			}
			entry := &fileRunEntry{run: run, terminalAt: term, checkedAt: checked, revision: 1}
			if err := r.saveFileRunLocked(clientID, entry); err != nil {
				return nil, err
			}
			acc.runs[run.ID] = entry
		}
		if err := r.saveFileHeadLocked(clientID, acc.head); err != nil {
			return nil, err
		}
		r.fileAccounts[clientID] = acc
		return acc, nil
	}
	if err != nil {
		return nil, err
	}
	var head fileHead
	if err := json.Unmarshal(rawHead, &head); err != nil {
		return nil, err
	}
	if head.NextSequence < 1 {
		head.NextSequence = 1
	}
	acc := &fileAccount{head: head, runs: map[string]*fileRunEntry{}}
	entries, err := os.ReadDir(runsDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, de := range entries {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") || strings.HasPrefix(de.Name(), ".") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(runsDir, de.Name()))
		if err != nil {
			return nil, err
		}
		var rec fileRunRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, rec.RunID, []byte(rec.Body))
		if err != nil {
			return nil, err
		}
		acc.runs[rec.RunID] = &fileRunEntry{run: run, terminalAt: rec.TerminalAt, checkedAt: rec.CheckedAt, revision: rec.Revision}
	}
	r.fileAccounts[clientID] = acc
	return acc, nil
}

func (r *repository) readLegacyFileLocked(clientID string) ([]Run, int, int64, error) {
	d, err := r.read(context.Background(), "ledger_"+clientID)
	if errors.Is(err, ErrNotFound) {
		return nil, 0, 1, nil
	}
	if err != nil {
		return nil, 0, 0, err
	}
	l := NewLedger()
	if err := unmarshalLegacy("admission/ledger_"+clientID, []byte(d.Body), &l); err != nil {
		return nil, 0, 0, err
	}
	runs := make([]Run, 0, len(l.Runs))
	active := 0
	var maxSeq int64
	for id, run := range l.Runs {
		if run.ID == "" {
			run.ID = id
		}
		if run.Sequence > maxSeq {
			maxSeq = run.Sequence
		}
		if !Terminal(run.Status) {
			active++
		}
		runs = append(runs, run)
	}
	sort.Slice(runs, func(i, j int) bool {
		if runs[i].Sequence != runs[j].Sequence {
			return runs[i].Sequence < runs[j].Sequence
		}
		return runs[i].ID < runs[j].ID
	})
	nextSeq := maxSeq + 1
	if nextSeq < 1 {
		nextSeq = 1
	}
	for i := range runs {
		if runs[i].Sequence <= 0 {
			runs[i].Sequence = nextSeq
			nextSeq++
		}
	}
	return runs, active, nextSeq, nil
}

func (r *repository) saveFileHeadLocked(clientID string, head fileHead) error {
	raw, err := json.Marshal(head)
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(r.accountDir(clientID), "head.json"), raw)
}

func (r *repository) saveFileRunLocked(clientID string, entry *fileRunEntry) error {
	body, err := sealRun(clientID, entry.run.ID, entry.run)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(fileRunRecord{
		RunID: entry.run.ID, Sequence: entry.run.Sequence,
		TerminalAt: entry.terminalAt, CheckedAt: entry.checkedAt,
		Revision: entry.revision, Body: string(body),
	})
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(r.accountDir(clientID), "runs", entry.run.ID+".json"), raw)
}

func (r *repository) getFile(ctx context.Context, clientID, runID string) (Run, bool, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return Run{}, false, err
	}
	entry, ok := acc.runs[runID]
	if !ok {
		return Run{}, false, nil
	}
	return entry.run, true, nil
}

func (r *repository) reserveFile(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return Run{}, 0, err
	}
	if existing, ok := acc.runs[run.ID]; ok {
		return existing.run, ReservationExisting, nil
	}
	if !Terminal(run.Status) && acc.head.Active >= limit {
		return Run{}, ReservationFull, nil
	}
	now := time.Now().UTC()
	if run.CreatedAt.IsZero() {
		run.CreatedAt = now
	}
	run.Sequence = acc.head.NextSequence
	var term *time.Time
	activeDelta := 1
	if Terminal(run.Status) {
		t := now
		term = &t
		activeDelta = 0
	}
	entry := &fileRunEntry{run: run, terminalAt: term, checkedAt: now, revision: 1}
	if err := r.saveFileRunLocked(clientID, entry); err != nil {
		return Run{}, 0, err
	}
	nextHead := acc.head
	nextHead.Active += activeDelta
	nextHead.NextSequence++
	if err := r.saveFileHeadLocked(clientID, nextHead); err != nil {
		return Run{}, 0, err
	}
	acc.head = nextHead
	acc.runs[run.ID] = entry
	return run, ReservationCreated, nil
}

func (r *repository) updateFile(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return Run{}, err
	}
	entry, ok := acc.runs[runID]
	if !ok {
		return Run{}, ErrNotFound
	}
	updated := entry.run
	if err := fn(&updated); err != nil {
		return Run{}, err
	}
	if equalRun(entry.run, updated) {
		return entry.run, nil
	}
	now := time.Now().UTC()
	term := entry.terminalAt
	transitioned := false
	if term == nil && !Terminal(entry.run.Status) && Terminal(updated.Status) {
		t := now
		term = &t
		transitioned = true
	}
	nextEntry := &fileRunEntry{run: updated, terminalAt: term, checkedAt: now, revision: entry.revision + 1}
	if err := r.saveFileRunLocked(clientID, nextEntry); err != nil {
		return Run{}, err
	}
	if transitioned && acc.head.Active > 0 {
		nextHead := acc.head
		nextHead.Active--
		if err := r.saveFileHeadLocked(clientID, nextHead); err != nil {
			return Run{}, err
		}
		acc.head = nextHead
	}
	acc.runs[runID] = nextEntry
	return updated, nil
}

func (r *repository) settleFile(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error) {
	if !Terminal(status) {
		return false, fmt.Errorf("settle requires a terminal status")
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return false, err
	}
	entry, ok := acc.runs[runID]
	if !ok || entry.terminalAt != nil || Terminal(entry.run.Status) {
		return false, nil
	}
	now := time.Now().UTC()
	updated := entry.run
	updated.Status = status
	if temporalRunID != "" {
		updated.TemporalRunID = temporalRunID
	}
	nextEntry := &fileRunEntry{run: updated, terminalAt: &now, checkedAt: now, revision: entry.revision + 1}
	if err := r.saveFileRunLocked(clientID, nextEntry); err != nil {
		return false, err
	}
	nextHead := acc.head
	if nextHead.Active > 0 {
		nextHead.Active--
	}
	if err := r.saveFileHeadLocked(clientID, nextHead); err != nil {
		return false, err
	}
	acc.head = nextHead
	acc.runs[runID] = nextEntry
	return true, nil
}

func (r *repository) stalestFile(ctx context.Context, clientID string, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return nil, err
	}
	active := make([]*fileRunEntry, 0, acc.head.Active)
	for _, entry := range acc.runs {
		if entry.terminalAt == nil && !Terminal(entry.run.Status) {
			active = append(active, entry)
		}
	}
	sort.Slice(active, func(i, j int) bool {
		if !active[i].checkedAt.Equal(active[j].checkedAt) {
			return active[i].checkedAt.Before(active[j].checkedAt)
		}
		return active[i].run.Sequence < active[j].run.Sequence
	})
	if len(active) > limit {
		active = active[:limit]
	}
	out := make([]Run, len(active))
	for i, e := range active {
		out[i] = e.run
	}
	return out, nil
}

func (r *repository) touchFile(ctx context.Context, clientID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, id := range ids {
		entry, ok := acc.runs[id]
		if !ok || entry.terminalAt != nil {
			continue
		}
		entry.checkedAt = now
		if err := r.saveFileRunLocked(clientID, entry); err != nil {
			return err
		}
	}
	return nil
}

func (r *repository) listFile(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return nil, err
	}
	matched := make([]Run, 0)
	for _, entry := range acc.runs {
		if entry.run.Sequence > afterSeq {
			matched = append(matched, entry.run)
		}
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].Sequence < matched[j].Sequence })
	if len(matched) > limit {
		matched = matched[:limit]
	}
	return matched, nil
}

func (r *repository) claimFile(ctx context.Context, clientID string, every time.Duration) (bool, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := r.loadFileAccountLocked(ctx, clientID)
	if err != nil {
		return false, err
	}
	if every <= 0 {
		return true, nil
	}
	now := time.Now().UTC()
	if now.Sub(acc.head.ReconcileAt) < every {
		return false, nil
	}
	nextHead := acc.head
	nextHead.ReconcileAt = now
	if err := r.saveFileHeadLocked(clientID, nextHead); err != nil {
		return false, err
	}
	acc.head = nextHead
	return true, nil
}

func (r *repository) hitFile(ctx context.Context, clientID string, minute int64, limit int) (bool, error) {
	if limit <= 0 {
		return false, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	ratePath := filepath.Join(r.accountDir(clientID), "rate.json")
	var rate fileRate
	if raw, err := os.ReadFile(ratePath); err == nil {
		_ = json.Unmarshal(raw, &rate)
	}
	if rate.Minute != minute {
		rate.Minute, rate.Requests = minute, 0
	}
	if rate.Requests >= limit {
		return false, nil
	}
	rate.Requests++
	raw, err := json.Marshal(rate)
	if err != nil {
		return false, err
	}
	return true, writeFileAtomic(ratePath, raw)
}

func (r *repository) pruneFile(ctx context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	root := filepath.Join(r.dir, "admission")
	clients, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	cutoff := before.UTC()
	type doomedItem struct {
		clientID string
		runID    string
		term     time.Time
	}
	var doomed []doomedItem
	for _, c := range clients {
		if !c.IsDir() || !keyPattern.MatchString(c.Name()) {
			continue
		}
		acc, err := r.loadFileAccountLocked(ctx, c.Name())
		if err != nil {
			return 0, err
		}
		for runID, entry := range acc.runs {
			if entry.terminalAt != nil && entry.terminalAt.Before(cutoff) {
				doomed = append(doomed, doomedItem{clientID: c.Name(), runID: runID, term: *entry.terminalAt})
			}
		}
	}
	sort.Slice(doomed, func(i, j int) bool { return doomed[i].term.Before(doomed[j].term) })
	if len(doomed) > limit {
		doomed = doomed[:limit]
	}
	for _, item := range doomed {
		if err := os.Remove(filepath.Join(r.accountDir(item.clientID), "runs", item.runID+".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
		_ = os.Remove(filepath.Join(r.dir, "payload_"+item.runID+".json"))
		if acc, ok := r.fileAccounts[item.clientID]; ok {
			delete(acc.runs, item.runID)
		}
	}
	return len(doomed), nil
}

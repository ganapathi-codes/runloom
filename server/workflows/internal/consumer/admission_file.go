package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/itsneel/runloom/workflows/internal/protection"
)

type fileHead struct {
	Active       int       `json:"active"`
	NextSequence int64     `json:"next_sequence"`
	ReconcileAt  time.Time `json:"reconcile_at"`
}

type fileRunRecord struct {
	Sequence   int64      `json:"sequence"`
	Terminal   bool       `json:"terminal"`
	CheckedAt  time.Time  `json:"checked_at"`
	TerminalAt *time.Time `json:"terminal_at,omitempty"`
	Payload    string     `json:"payload"`
}

type fileRunEntry struct {
	run        Run
	checkedAt  time.Time
	terminalAt *time.Time
}

type fileAccount struct {
	head   fileHead
	runs   map[string]*fileRunEntry
	pruned map[string]struct{}
}

type fileRate struct {
	Minute   int64 `json:"minute"`
	Requests int   `json:"requests"`
}

type fileAdmissions struct {
	*repository
}

func (f *fileAdmissions) accountDir(clientID string) string {
	return filepath.Join(f.dir, "admission", clientID)
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}

func (f *fileAdmissions) loadAccountLocked(clientID string) (*fileAccount, error) {
	if acc, ok := f.fileCache[clientID]; ok {
		return acc, nil
	}
	accDir := f.accountDir(clientID)
	runsDir := filepath.Join(accDir, "runs")
	headPath := filepath.Join(accDir, "head.json")
	rawHead, err := os.ReadFile(headPath)
	headMissing := errors.Is(err, os.ErrNotExist)
	if headMissing {
		rawHead = []byte(`{}`)
		err = nil
	}
	if err != nil {
		return nil, err
	}
	var head fileHead
	if err := json.Unmarshal(rawHead, &head); err != nil {
		return nil, err
	}
	if headMissing {
		head.ReconcileAt = time.Unix(0, 0).UTC()
	}
	acc := &fileAccount{head: head, runs: map[string]*fileRunEntry{}, pruned: map[string]struct{}{}}
	if prunedEntries, pErr := os.ReadDir(filepath.Join(accDir, "pruned")); pErr == nil {
		for _, de := range prunedEntries {
			if !de.IsDir() {
				acc.pruned[de.Name()] = struct{}{}
			}
		}
	} else if !errors.Is(pErr, os.ErrNotExist) {
		return nil, pErr
	}
	entries, err := os.ReadDir(runsDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	usedSeq := map[int64]bool{}
	var maxSeq int64
	for _, de := range entries {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		runID := strings.TrimSuffix(de.Name(), ".json")
		if _, isPruned := acc.pruned[runID]; isPruned {
			continue
		}
		raw, rErr := os.ReadFile(filepath.Join(runsDir, de.Name()))
		if rErr != nil {
			return nil, rErr
		}
		var rec fileRunRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, runID, []byte(rec.Payload))
		if err != nil {
			return nil, err
		}
		if run.Sequence > 0 {
			usedSeq[run.Sequence] = true
			if run.Sequence > maxSeq {
				maxSeq = run.Sequence
			}
		}
		acc.runs[runID] = &fileRunEntry{run: run, checkedAt: rec.CheckedAt, terminalAt: rec.TerminalAt}
	}
	// head.json durably marks migration completion. While absent, resume importing
	// any legacy ledger records not yet written to runs/ before committing head.json.
	if headMissing {
		legacyRuns, _, _, lErr := f.readLegacyLocked(clientID)
		if lErr != nil {
			return nil, lErr
		}
		if len(legacyRuns) > 0 {
			if err := os.MkdirAll(runsDir, 0700); err != nil {
				return nil, err
			}
			now := time.Now().UTC()
			for _, run := range legacyRuns {
				if _, exists := acc.runs[run.ID]; exists {
					continue
				}
				if _, pruned := acc.pruned[run.ID]; pruned {
					continue
				}
				if run.Sequence <= 0 || usedSeq[run.Sequence] {
					maxSeq++
					run.Sequence = maxSeq
				}
				usedSeq[run.Sequence] = true
				if run.Sequence > maxSeq {
					maxSeq = run.Sequence
				}
				entry := &fileRunEntry{run: run, checkedAt: run.CreatedAt}
				if entry.checkedAt.IsZero() {
					entry.checkedAt = now
				}
				if Terminal(run.Status) {
					t := now
					entry.terminalAt = &t
				}
				if err := f.saveRunLocked(clientID, entry); err != nil {
					return nil, err
				}
				acc.runs[run.ID] = entry
			}
		}
	}
	computedActive := 0
	for _, entry := range acc.runs {
		if !Terminal(entry.run.Status) {
			computedActive++
		}
		if entry.run.Sequence > maxSeq {
			maxSeq = entry.run.Sequence
		}
	}
	// Rebuild counters if head.json was missing or a prior process crashed between a run write and head.json update.
	repaired := headMissing
	if acc.head.Active != computedActive {
		acc.head.Active = computedActive
		repaired = true
	}
	if acc.head.NextSequence <= maxSeq {
		acc.head.NextSequence = maxSeq + 1
		repaired = true
	}
	if acc.head.NextSequence < 1 {
		acc.head.NextSequence = 1
		repaired = true
	}
	if repaired {
		if err := f.saveHeadLocked(clientID, acc.head); err != nil {
			return nil, err
		}
	}
	f.fileCache[clientID] = acc
	return acc, nil
}

func (f *fileAdmissions) readLegacyLocked(clientID string) ([]Run, int, int64, error) {
	d, err := f.read(context.Background(), "ledger_"+clientID)
	if errors.Is(err, ErrNotFound) {
		return nil, 0, 1, nil
	}
	if err != nil {
		return nil, 0, 0, err
	}
	l := NewLedger()
	if err := protection.Unmarshal("admission/ledger_"+clientID, []byte(d.Body), &l); err != nil {
		return nil, 0, 0, err
	}
	runs, active, nextSeq := normalizeLegacyLedger(l)
	return runs, active, nextSeq, nil
}

// accountRunIDsLocked lists the run IDs an account can still use without parsing its
// files, so an account that fails to load protects only its own shared payloads.
func (f *fileAdmissions) accountRunIDsLocked(clientID string) ([]string, error) {
	accDir := f.accountDir(clientID)
	entries, err := os.ReadDir(filepath.Join(accDir, "runs"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	var ids []string
	for _, de := range entries {
		if !de.IsDir() && strings.HasSuffix(de.Name(), ".json") {
			ids = append(ids, strings.TrimSuffix(de.Name(), ".json"))
		}
	}
	// Until head.json exists, the legacy ledger can still hold runs that are not in runs/.
	if _, err := os.Stat(filepath.Join(accDir, "head.json")); errors.Is(err, os.ErrNotExist) {
		legacy, _, _, lErr := f.readLegacyLocked(clientID)
		if lErr != nil {
			return nil, lErr
		}
		for _, run := range legacy {
			ids = append(ids, run.ID)
		}
	} else if err != nil {
		return nil, err
	}
	return ids, nil
}

func (f *fileAdmissions) saveHeadLocked(clientID string, head fileHead) error {
	raw, err := json.Marshal(head)
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(f.accountDir(clientID), "head.json"), raw)
}

// dropAccountLocked forgets the cached account after a failed write, so the next call
// rebuilds the active count and next sequence from the files that reached disk.
func (f *fileAdmissions) dropAccountLocked(clientID string) {
	delete(f.fileCache, clientID)
}

func (f *fileAdmissions) saveRunLocked(clientID string, entry *fileRunEntry) error {
	sealed, err := sealRun(clientID, entry.run.ID, entry.run)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(fileRunRecord{
		Sequence:   entry.run.Sequence,
		Terminal:   Terminal(entry.run.Status),
		CheckedAt:  entry.checkedAt,
		TerminalAt: entry.terminalAt,
		Payload:    string(sealed),
	})
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(f.accountDir(clientID), "runs", entry.run.ID+".json"), raw)
}

func (f *fileAdmissions) Get(_ context.Context, clientID, runID string) (Run, bool, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return Run{}, false, err
	}
	entry, ok := acc.runs[runID]
	if !ok {
		return Run{}, false, nil
	}
	return entry.run, true, nil
}

func (f *fileAdmissions) IsPruned(_ context.Context, clientID, runID string) (bool, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return false, err
	}
	_, pruned := acc.pruned[runID]
	return pruned, nil
}

func (f *fileAdmissions) Reserve(_ context.Context, clientID string, run Run, limit int) (Run, Reservation, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return Run{}, 0, err
	}
	if _, expired := acc.pruned[run.ID]; expired {
		return Run{}, ReservationExpired, nil
	}
	if existing, ok := acc.runs[run.ID]; ok {
		return existing.run, ReservationExisting, nil
	}
	if acc.head.Active >= limit {
		return Run{}, ReservationFull, nil
	}
	now := time.Now().UTC()
	if run.CreatedAt.IsZero() {
		run.CreatedAt = now
	}
	run.Sequence = acc.head.NextSequence
	entry := &fileRunEntry{run: run, checkedAt: now}
	if Terminal(run.Status) {
		t := now
		entry.terminalAt = &t
	}
	if err := f.saveRunLocked(clientID, entry); err != nil {
		f.dropAccountLocked(clientID)
		return Run{}, 0, err
	}
	nextHead := acc.head
	nextHead.NextSequence++
	if !Terminal(run.Status) {
		nextHead.Active++
	}
	if err := f.saveHeadLocked(clientID, nextHead); err != nil {
		f.dropAccountLocked(clientID)
		return Run{}, 0, err
	}
	acc.head = nextHead
	acc.runs[run.ID] = entry
	return run, ReservationCreated, nil
}

func (f *fileAdmissions) Update(_ context.Context, clientID, runID string, fn func(*Run) error) (Run, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return Run{}, err
	}
	entry, ok := acc.runs[runID]
	if !ok {
		return Run{}, ErrNotFound
	}
	next, activeDelta, changed, err := applyRunUpdate(entry.run, fn)
	if err != nil || !changed {
		return next, err
	}
	now := time.Now().UTC()
	updated := &fileRunEntry{run: next, checkedAt: now, terminalAt: entry.terminalAt}
	if activeDelta < 0 {
		t := now
		updated.terminalAt = &t
	} else if activeDelta > 0 {
		updated.terminalAt = nil
	}
	if err := f.saveRunLocked(clientID, updated); err != nil {
		f.dropAccountLocked(clientID)
		return Run{}, err
	}
	if activeDelta != 0 {
		nextHead := acc.head
		nextHead.Active = max(0, nextHead.Active+activeDelta)
		if err := f.saveHeadLocked(clientID, nextHead); err != nil {
			f.dropAccountLocked(clientID)
			return Run{}, err
		}
		acc.head = nextHead
	}
	acc.runs[runID] = updated
	return next, nil
}

func (f *fileAdmissions) Settle(_ context.Context, clientID, runID, status, temporalRunID string) (bool, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return false, err
	}
	entry, ok := acc.runs[runID]
	if !ok {
		return false, nil
	}
	next, changed := applySettle(entry.run, status, temporalRunID)
	if !changed {
		return false, nil
	}
	now := time.Now().UTC()
	t := now
	updated := &fileRunEntry{run: next, checkedAt: now, terminalAt: &t}
	if err := f.saveRunLocked(clientID, updated); err != nil {
		f.dropAccountLocked(clientID)
		return false, err
	}
	nextHead := acc.head
	nextHead.Active = max(0, nextHead.Active-1)
	if err := f.saveHeadLocked(clientID, nextHead); err != nil {
		f.dropAccountLocked(clientID)
		return false, err
	}
	acc.head = nextHead
	acc.runs[runID] = updated
	return true, nil
}

func (f *fileAdmissions) ReleaseUnattempted(_ context.Context, clientID, runID string, createdAt time.Time) (bool, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return false, err
	}
	entry, ok := acc.runs[runID]
	if !ok || !canReleaseUnattempted(entry.run, createdAt) {
		return false, nil
	}
	// Remove the unattempted payload durably before releasing the run file so a future
	// reservation for the same key never observes a stale payload snapshot.
	if err := os.Remove(filepath.Join(f.dir, "payload_"+runID+".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := syncDir(f.dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	runsDir := filepath.Join(f.accountDir(clientID), "runs")
	if err := os.Remove(filepath.Join(runsDir, runID+".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		f.dropAccountLocked(clientID)
		return false, err
	}
	if err := syncDir(runsDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		f.dropAccountLocked(clientID)
		return false, err
	}
	nextHead := acc.head
	nextHead.Active = max(0, nextHead.Active-1)
	if err := f.saveHeadLocked(clientID, nextHead); err != nil {
		f.dropAccountLocked(clientID)
		return false, err
	}
	acc.head = nextHead
	delete(acc.runs, runID)
	return true, nil
}

func (f *fileAdmissions) Stalest(_ context.Context, clientID string, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return nil, err
	}
	active := make([]*fileRunEntry, 0)
	for _, entry := range acc.runs {
		if !Terminal(entry.run.Status) {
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
	for i, entry := range active {
		out[i] = entry.run
	}
	return out, nil
}

func (f *fileAdmissions) Touch(_ context.Context, clientID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, id := range ids {
		entry, ok := acc.runs[id]
		if !ok || Terminal(entry.run.Status) {
			continue
		}
		entry.checkedAt = now
		if err := f.saveRunLocked(clientID, entry); err != nil {
			return err
		}
	}
	return nil
}

func (f *fileAdmissions) List(_ context.Context, clientID string, afterSeq int64, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return nil, err
	}
	rows := make([]Run, 0)
	for _, entry := range acc.runs {
		if entry.run.Sequence > afterSeq {
			rows = append(rows, entry.run)
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Sequence < rows[j].Sequence })
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

func (f *fileAdmissions) ActiveClients(_ context.Context, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	root := filepath.Join(f.dir, "admission")
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	type item struct {
		clientID    string
		reconcileAt time.Time
	}
	active := make([]item, 0)
	for _, de := range entries {
		if !de.IsDir() || !ValidKey(de.Name()) {
			continue
		}
		var head fileHead
		if acc, ok := f.fileCache[de.Name()]; ok {
			head = acc.head
		} else {
			raw, rErr := os.ReadFile(filepath.Join(root, de.Name(), "head.json"))
			if errors.Is(rErr, os.ErrNotExist) {
				continue
			}
			if rErr != nil {
				return nil, rErr
			}
			if err := json.Unmarshal(raw, &head); err != nil {
				return nil, err
			}
		}
		if head.Active > 0 {
			active = append(active, item{clientID: de.Name(), reconcileAt: head.ReconcileAt})
		}
	}
	sort.Slice(active, func(i, j int) bool {
		if !active[i].reconcileAt.Equal(active[j].reconcileAt) {
			return active[i].reconcileAt.Before(active[j].reconcileAt)
		}
		return active[i].clientID < active[j].clientID
	})
	if len(active) > limit {
		active = active[:limit]
	}
	out := make([]string, len(active))
	for i, it := range active {
		out[i] = it.clientID
	}
	return out, nil
}

func (f *fileAdmissions) Claim(_ context.Context, clientID string, every time.Duration) (bool, error) {
	fileMu.Lock()
	defer fileMu.Unlock()
	acc, err := f.loadAccountLocked(clientID)
	if err != nil {
		return false, err
	}
	now := time.Now().UTC()
	if now.Sub(acc.head.ReconcileAt) < every {
		return false, nil
	}
	nextHead := acc.head
	nextHead.ReconcileAt = now
	if err := f.saveHeadLocked(clientID, nextHead); err != nil {
		return false, err
	}
	acc.head = nextHead
	return true, nil
}

func (f *fileAdmissions) readLegacyRateLocked(clientID string) (int64, int, error) {
	key := "ledger_rate-" + clientID
	if !ValidKey(key) {
		return 0, 0, nil
	}
	d, err := f.read(context.Background(), key)
	if errors.Is(err, ErrNotFound) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	l := NewLedger()
	if err := protection.Unmarshal("admission/"+key, []byte(d.Body), &l); err != nil {
		return 0, 0, err
	}
	if l.Minute < 0 {
		l.Minute = 0
	}
	if l.Requests < 0 {
		l.Requests = 0
	}
	return l.Minute, l.Requests, nil
}

func (f *fileAdmissions) Hit(_ context.Context, clientID string, minute int64, limit int) (bool, error) {
	if limit <= 0 {
		return false, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	ratePath := filepath.Join(f.accountDir(clientID), "rate.json")
	var rate fileRate
	seedMissing := false
	raw, err := os.ReadFile(ratePath)
	if errors.Is(err, os.ErrNotExist) {
		legacyMin, legacyReq, lErr := f.readLegacyRateLocked(clientID)
		if lErr != nil {
			return false, lErr
		}
		rate = fileRate{Minute: legacyMin, Requests: legacyReq}
		seedMissing = legacyMin > 0 || legacyReq > 0
	} else if err != nil {
		return false, err
	} else if uErr := json.Unmarshal(raw, &rate); uErr != nil {
		return false, uErr
	}
	nextMin, nextReq, allowed := nextRateBucket(rate.Minute, minute, rate.Requests, limit)
	if !allowed && !seedMissing {
		return false, nil
	}
	encoded, err := json.Marshal(fileRate{Minute: nextMin, Requests: nextReq})
	if err != nil {
		return false, err
	}
	if err := writeFileAtomic(ratePath, encoded); err != nil {
		return false, err
	}
	return allowed, nil
}

func (f *fileAdmissions) Prune(_ context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	fileMu.Lock()
	defer fileMu.Unlock()
	root := filepath.Join(f.dir, "admission")
	clients, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	type candidate struct {
		clientID string
		runID    string
		termAt   time.Time
	}
	// One stuck file or broken account must not stop retention for other runs or
	// accounts: note the first error, keep going, and return it after the pass.
	// Tombstones are written first, so a skipped cleanup is retried by the orphan
	// pass below on a later run.
	var firstErr error
	note := func(err error) {
		if firstErr == nil {
			firstErr = err
		}
	}
	loadFailed := false
	cutoff := before.UTC()
	var doomed []candidate
	allPruned := map[string]struct{}{}
	liveCount := map[string]int{}
	for _, de := range clients {
		if !de.IsDir() || !ValidKey(de.Name()) {
			continue
		}
		acc, err := f.loadAccountLocked(de.Name())
		if err != nil {
			note(err)
			// Keep the shared payload of every run the broken account lists, and prune the
			// others. Only when even its run IDs are unknown does this pass delete no shared
			// payload or run files.
			ids, idErr := f.accountRunIDsLocked(de.Name())
			if idErr != nil {
				note(idErr)
				loadFailed = true
				continue
			}
			for _, id := range ids {
				liveCount[id]++
			}
			continue
		}
		for id := range acc.pruned {
			allPruned[id] = struct{}{}
		}
		for id, entry := range acc.runs {
			liveCount[id]++
			if entry.terminalAt != nil && entry.terminalAt.Before(cutoff) {
				doomed = append(doomed, candidate{clientID: de.Name(), runID: id, termAt: *entry.terminalAt})
			}
		}
	}
	// Reconcile any orphaned payload_<id>.json or runs/<id>.json left behind by an
	// interrupted or failed prior prune whose tombstone already exists on disk.
	if len(allPruned) > 0 && !loadFailed {
		dirEntries, rErr := os.ReadDir(f.dir)
		if rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
			note(rErr)
		}
		cleanedOrphan := false
		for _, de := range dirEntries {
			if !strings.HasPrefix(de.Name(), "payload_") || !strings.HasSuffix(de.Name(), ".json") {
				continue
			}
			runID := strings.TrimSuffix(strings.TrimPrefix(de.Name(), "payload_"), ".json")
			if _, ok := allPruned[runID]; !ok || liveCount[runID] > 0 {
				continue
			}
			if err := os.Remove(filepath.Join(f.dir, de.Name())); err != nil {
				if !errors.Is(err, os.ErrNotExist) {
					note(err)
				}
				continue
			}
			cleanedOrphan = true
		}
		if cleanedOrphan {
			if err := syncDir(f.dir); err != nil && !errors.Is(err, os.ErrNotExist) {
				note(err)
			}
		}
		for _, de := range clients {
			if !de.IsDir() || !ValidKey(de.Name()) {
				continue
			}
			acc := f.fileCache[de.Name()]
			if acc == nil || len(acc.pruned) == 0 {
				continue
			}
			runsDir := filepath.Join(f.accountDir(de.Name()), "runs")
			runEntries, rErr := os.ReadDir(runsDir)
			if rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
				note(rErr)
				continue
			}
			cleanedRun := false
			for _, re := range runEntries {
				if !strings.HasSuffix(re.Name(), ".json") {
					continue
				}
				rid := strings.TrimSuffix(re.Name(), ".json")
				if _, ok := acc.pruned[rid]; !ok {
					continue
				}
				if err := os.Remove(filepath.Join(runsDir, re.Name())); err != nil {
					if !errors.Is(err, os.ErrNotExist) {
						note(err)
					}
					continue
				}
				cleanedRun = true
			}
			if cleanedRun {
				if err := syncDir(runsDir); err != nil && !errors.Is(err, os.ErrNotExist) {
					note(err)
				}
			}
		}
	}
	if len(doomed) == 0 {
		return 0, firstErr
	}
	if len(doomed) > limit {
		sort.Slice(doomed, func(i, j int) bool {
			if !doomed[i].termAt.Equal(doomed[j].termAt) {
				return doomed[i].termAt.Before(doomed[j].termAt)
			}
			return doomed[i].runID < doomed[j].runID
		})
		doomed = doomed[:limit]
	}
	syncedPrunedParent := map[string]bool{}
	affectedRunsDir := map[string]struct{}{}
	removedPayload := false
	syncRemovals := func() error {
		if removedPayload {
			if err := syncDir(f.dir); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		for runsDir := range affectedRunsDir {
			if err := syncDir(runsDir); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return nil
	}
	pruned := 0
	for _, c := range doomed {
		accDir := f.accountDir(c.clientID)
		prunedDir := filepath.Join(accDir, "pruned")
		if !syncedPrunedParent[c.clientID] {
			if err := os.MkdirAll(prunedDir, 0700); err != nil {
				note(err)
				continue
			}
			// Persist the pruned/ directory entry inside accDir before removing any payload or run file.
			if err := syncDir(accDir); err != nil {
				note(err)
				continue
			}
			syncedPrunedParent[c.clientID] = true
		}
		// Write tombstone marker durably first so crashes never allow duplicate starts.
		if err := writeFileAtomic(filepath.Join(prunedDir, c.runID), nil); err != nil {
			note(err)
			continue
		}
		// Update the live cache as soon as the tombstone is durable so reads and retries
		// observe the pruned state immediately even if file cleanup below fails.
		if acc, ok := f.fileCache[c.clientID]; ok {
			acc.pruned[c.runID] = struct{}{}
			delete(acc.runs, c.runID)
		}
		if loadFailed {
			continue
		}
		liveCount[c.runID]--
		// Remove start payload before dropping the run record so interrupted cleanups can always retry.
		if liveCount[c.runID] <= 0 {
			if err := os.Remove(filepath.Join(f.dir, "payload_"+c.runID+".json")); err != nil {
				if !errors.Is(err, os.ErrNotExist) {
					note(err)
					continue
				}
			} else {
				removedPayload = true
			}
		}
		runsDir := filepath.Join(accDir, "runs")
		if err := os.Remove(filepath.Join(runsDir, c.runID+".json")); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				note(err)
				continue
			}
		} else {
			affectedRunsDir[runsDir] = struct{}{}
		}
		pruned++
	}
	if err := syncRemovals(); err != nil {
		note(err)
	}
	return pruned, firstErr
}

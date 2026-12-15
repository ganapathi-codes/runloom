package consumer

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/itsneel/runloom/workflows/internal/protection"
)

type Reservation int

const (
	ReservationCreated Reservation = iota + 1
	ReservationExisting
	ReservationFull
	ReservationExpired
)

// Admissions persists per-run consumer admission records, per-account active
// counters, and rate buckets without scanning the full account aggregate.
type Admissions interface {
	Get(ctx context.Context, clientID, runID string) (Run, bool, error)
	IsPruned(ctx context.Context, clientID, runID string) (bool, error)
	Reserve(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error)
	Update(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error)
	Settle(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error)
	ReleaseUnattempted(ctx context.Context, clientID, runID string, createdAt time.Time) (bool, error)
	Stalest(ctx context.Context, clientID string, limit int) ([]Run, error)
	Touch(ctx context.Context, clientID string, ids []string) error
	List(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error)
	ActiveClients(ctx context.Context, limit int) ([]string, error)
	Claim(ctx context.Context, clientID string, every time.Duration) (bool, error)
	Hit(ctx context.Context, clientID string, minute int64, limit int) (bool, error)
	Prune(ctx context.Context, before time.Time, limit int) (int, error)
}

func ValidKey(id string) bool {
	return keyPattern.MatchString(id)
}

func validKey(id string) error {
	if !ValidKey(id) {
		return fmt.Errorf("invalid document key")
	}
	return nil
}

func checkKeys(ctx context.Context, keys ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, key := range keys {
		if err := validKey(key); err != nil {
			return err
		}
	}
	return nil
}

func sealRun(clientID, runID string, run Run) ([]byte, error) {
	return protection.Marshal("admission/run/"+clientID+"/"+runID, run)
}

func openRun(clientID, runID string, raw []byte) (Run, error) {
	var run Run
	err := protection.Unmarshal("admission/run/"+clientID+"/"+runID, raw, &run)
	return run, err
}

func equalRun(a, b Run) bool {
	return a.ID == b.ID &&
		a.KeyHash == b.KeyHash &&
		a.Fingerprint == b.Fingerprint &&
		a.DefinitionID == b.DefinitionID &&
		a.Version == b.Version &&
		a.Sequence == b.Sequence &&
		a.CreatedAt.Equal(b.CreatedAt) &&
		a.AttemptedAt.Equal(b.AttemptedAt) &&
		a.TemporalRunID == b.TemporalRunID &&
		a.Status == b.Status
}

// applyRunUpdate runs a state transition callback and reports whether the run
// changed and how the account's active count should move (-1, 0, or +1).
func applyRunUpdate(current Run, fn func(*Run) error) (Run, int, bool, error) {
	next := current
	if err := fn(&next); err != nil {
		return Run{}, 0, false, err
	}
	if equalRun(current, next) {
		return current, 0, false, nil
	}
	wasTerminal := Terminal(current.Status)
	nowTerminal := Terminal(next.Status)
	delta := 0
	if !wasTerminal && nowTerminal {
		delta = -1
	} else if wasTerminal && !nowTerminal {
		delta = 1
	}
	return next, delta, true, nil
}

func applySettle(current Run, status, temporalRunID string) (Run, bool) {
	if !Terminal(status) || Terminal(current.Status) {
		return current, false
	}
	next := current
	next.Status = status
	if temporalRunID != "" && next.TemporalRunID == "" {
		next.TemporalRunID = temporalRunID
	}
	return next, true
}

func canReleaseUnattempted(current Run, createdAt time.Time) bool {
	return !Terminal(current.Status) && current.TemporalRunID == "" && current.AttemptedAt.IsZero() && current.CreatedAt.Equal(createdAt)
}

func nextRateBucket(storedMinute, incomingMinute int64, storedRequests, limit int) (int64, int, bool) {
	if limit <= 0 {
		return storedMinute, storedRequests, false
	}
	minute := storedMinute
	requests := storedRequests
	if incomingMinute > minute {
		minute, requests = incomingMinute, 0
	}
	if requests >= limit {
		return minute, requests, false
	}
	return minute, requests + 1, true
}

func normalizeLegacyLedger(l Ledger) ([]Run, int, int64) {
	runs := make([]Run, 0, len(l.Runs))
	active := 0
	var maxRawSeq int64
	for id, run := range l.Runs {
		if run.ID == "" {
			run.ID = id
		}
		if run.Sequence > maxRawSeq {
			maxRawSeq = run.Sequence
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
	nextSeq := maxRawSeq + 1
	if nextSeq < 1 {
		nextSeq = 1
	}
	seenSeq := make(map[int64]bool, len(runs))
	for i := range runs {
		if runs[i].Sequence <= 0 || seenSeq[runs[i].Sequence] {
			runs[i].Sequence = nextSeq
			nextSeq++
		}
		seenSeq[runs[i].Sequence] = true
	}
	return runs, active, nextSeq
}

// legacyAccountState reads a pre-migration ledger_<clientID> aggregate once so
// existing runs, active counts, and sequence numbers carry over lazily.
func (r *repository) legacyAccountState(ctx context.Context, clientID string) ([]Run, int, int64, error) {
	l := NewLedger()
	_, err := r.Read(ctx, "ledger_"+clientID, &l)
	if errors.Is(err, ErrNotFound) {
		return nil, 0, 1, nil
	}
	if err != nil {
		return nil, 0, 0, err
	}
	runs, active, nextSeq := normalizeLegacyLedger(l)
	return runs, active, nextSeq, nil
}

// legacyRateState reads a pre-migration ledger_rate-<clientID> bucket once so an
// upgrade mid-minute preserves requests already consumed in that UTC minute.
func (r *repository) legacyRateState(ctx context.Context, clientID string) (int64, int, error) {
	key := "ledger_rate-" + clientID
	if !ValidKey(key) {
		return 0, 0, nil
	}
	l := NewLedger()
	_, err := r.Read(ctx, key, &l)
	if errors.Is(err, ErrNotFound) {
		return 0, 0, nil
	}
	if err != nil {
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

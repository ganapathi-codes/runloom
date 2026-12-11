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
)

// Admissions persists per-run consumer admission records, per-account active
// counters, rate buckets, and retention pruning without scanning the full account.
type Admissions interface {
	Get(ctx context.Context, clientID, runID string) (Run, bool, error)
	Reserve(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error)
	Update(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error)
	Settle(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error)
	Stalest(ctx context.Context, clientID string, limit int) ([]Run, error)
	Touch(ctx context.Context, clientID string, ids []string) error
	List(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error)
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

func normalizeLegacyLedger(l Ledger) ([]Run, int, int64) {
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
	// Assign unique positive sequences to any malformed or duplicate legacy entry.
	nextSeq := maxSeq + 1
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
// existing runs, active counts, and sequence numbers carry over seamlessly.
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

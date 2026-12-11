package consumer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const postgresAdmissionSchema = `CREATE TABLE IF NOT EXISTS runloom_consumer_admission_heads(
	client_id TEXT PRIMARY KEY,
	active INT NOT NULL DEFAULT 0,
	next_sequence BIGINT NOT NULL DEFAULT 1,
	reconcile_at TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01T00:00:00Z',
	legacy_migrated BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE TABLE IF NOT EXISTS runloom_consumer_admission_runs(
	client_id TEXT NOT NULL,
	run_id TEXT NOT NULL,
	sequence BIGINT NOT NULL,
	terminal_at TIMESTAMPTZ NULL,
	checked_at TIMESTAMPTZ NOT NULL,
	revision BIGINT NOT NULL DEFAULT 1,
	body JSONB NOT NULL,
	PRIMARY KEY(client_id, run_id),
	UNIQUE(client_id, sequence)
);
CREATE INDEX IF NOT EXISTS runloom_consumer_admission_active_idx
	ON runloom_consumer_admission_runs(client_id, checked_at, sequence) WHERE terminal_at IS NULL;
CREATE INDEX IF NOT EXISTS runloom_consumer_admission_terminal_idx
	ON runloom_consumer_admission_runs(terminal_at) WHERE terminal_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS runloom_consumer_rate(
	client_id TEXT PRIMARY KEY,
	minute BIGINT NOT NULL,
	requests INT NOT NULL
);`

func (r *repository) ensureMigratedPG(ctx context.Context, clientID string) error {
	if _, ok := r.migrated.Load(clientID); ok {
		return nil
	}
	var exists int
	err := r.db.QueryRowContext(ctx, `SELECT 1 FROM runloom_consumer_admission_heads WHERE client_id=$1`, clientID).Scan(&exists)
	if err == nil {
		r.migrated.Store(clientID, struct{}{})
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	runs, active, nextSeq, err := r.legacyAccountState(ctx, clientID)
	if err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		`INSERT INTO runloom_consumer_admission_heads(client_id, active, next_sequence, legacy_migrated) VALUES($1, $2, $3, TRUE) ON CONFLICT (client_id) DO NOTHING`,
		clientID, active, nextSeq,
	)
	if err != nil {
		return err
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 1 {
		for _, run := range runs {
			body, err := sealRun(clientID, run.ID, run)
			if err != nil {
				return err
			}
			checkedAt := run.CreatedAt
			if checkedAt.IsZero() {
				checkedAt = time.Now().UTC()
			}
			var terminalAt any
			if Terminal(run.Status) {
				terminalAt = checkedAt
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO runloom_consumer_admission_runs(client_id, run_id, sequence, terminal_at, checked_at, revision, body) VALUES($1, $2, $3, $4, $5, 1, $6) ON CONFLICT DO NOTHING`,
				clientID, run.ID, run.Sequence, terminalAt, checkedAt, body,
			); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	r.migrated.Store(clientID, struct{}{})
	return nil
}

func (r *repository) getPG(ctx context.Context, clientID, runID string) (Run, bool, error) {
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return Run{}, false, err
	}
	var raw []byte
	err := r.db.QueryRowContext(ctx, `SELECT body FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2`, clientID, runID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, err
	}
	run, err := openRun(clientID, runID, raw)
	return run, err == nil, err
}

func (r *repository) reservePG(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error) {
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return Run{}, 0, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, 0, err
	}
	defer tx.Rollback()

	var active int
	var nextSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT active, next_sequence FROM runloom_consumer_admission_heads WHERE client_id=$1 FOR UPDATE`, clientID).Scan(&active, &nextSeq); err != nil {
		return Run{}, 0, err
	}
	var existingRaw []byte
	err = tx.QueryRowContext(ctx, `SELECT body FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2`, clientID, run.ID).Scan(&existingRaw)
	if err == nil {
		existing, openErr := openRun(clientID, run.ID, existingRaw)
		if openErr != nil {
			return Run{}, 0, openErr
		}
		if err := tx.Commit(); err != nil {
			return Run{}, 0, err
		}
		return existing, ReservationExisting, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Run{}, 0, err
	}
	if !Terminal(run.Status) && active >= limit {
		return Run{}, ReservationFull, nil
	}
	now := time.Now().UTC()
	if run.CreatedAt.IsZero() {
		run.CreatedAt = now
	}
	run.Sequence = nextSeq
	body, err := sealRun(clientID, run.ID, run)
	if err != nil {
		return Run{}, 0, err
	}
	var terminalAt any
	activeDelta := 1
	if Terminal(run.Status) {
		terminalAt = now
		activeDelta = 0
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO runloom_consumer_admission_runs(client_id, run_id, sequence, terminal_at, checked_at, revision, body) VALUES($1, $2, $3, $4, $5, 1, $6)`,
		clientID, run.ID, run.Sequence, terminalAt, now, body,
	); err != nil {
		return Run{}, 0, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_heads SET active=active+$1, next_sequence=next_sequence+1 WHERE client_id=$2`,
		activeDelta, clientID,
	); err != nil {
		return Run{}, 0, err
	}
	if err := tx.Commit(); err != nil {
		return Run{}, 0, err
	}
	return run, ReservationCreated, nil
}

func (r *repository) updatePG(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error) {
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return Run{}, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, err
	}
	defer tx.Rollback()

	var raw []byte
	var existingTerminal sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT body, terminal_at FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2 FOR UPDATE`, clientID, runID).Scan(&raw, &existingTerminal)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrNotFound
	}
	if err != nil {
		return Run{}, err
	}
	cur, err := openRun(clientID, runID, raw)
	if err != nil {
		return Run{}, err
	}
	updated := cur
	if err := fn(&updated); err != nil {
		return Run{}, err
	}
	if equalRun(cur, updated) {
		return cur, tx.Commit()
	}
	body, err := sealRun(clientID, runID, updated)
	if err != nil {
		return Run{}, err
	}
	now := time.Now().UTC()
	var terminalAt any
	if existingTerminal.Valid {
		terminalAt = existingTerminal.Time
	} else if Terminal(updated.Status) {
		terminalAt = now
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_runs SET body=$1, revision=revision+1, checked_at=$2, terminal_at=$3 WHERE client_id=$4 AND run_id=$5`,
		body, now, terminalAt, clientID, runID,
	); err != nil {
		return Run{}, err
	}
	if !existingTerminal.Valid && !Terminal(cur.Status) && Terminal(updated.Status) {
		if _, err := tx.ExecContext(ctx,
			`UPDATE runloom_consumer_admission_heads SET active=GREATEST(active-1, 0) WHERE client_id=$1`,
			clientID,
		); err != nil {
			return Run{}, err
		}
	}
	return updated, tx.Commit()
}

func (r *repository) settlePG(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error) {
	if !Terminal(status) {
		return false, fmt.Errorf("settle requires a terminal status")
	}
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return false, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var raw []byte
	var existingTerminal sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT body, terminal_at FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2 FOR UPDATE`, clientID, runID).Scan(&raw, &existingTerminal)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	cur, err := openRun(clientID, runID, raw)
	if err != nil {
		return false, err
	}
	if existingTerminal.Valid || Terminal(cur.Status) {
		return false, tx.Commit()
	}
	cur.Status = status
	if temporalRunID != "" {
		cur.TemporalRunID = temporalRunID
	}
	body, err := sealRun(clientID, runID, cur)
	if err != nil {
		return false, err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_runs SET body=$1, revision=revision+1, terminal_at=$2, checked_at=$2 WHERE client_id=$3 AND run_id=$4`,
		body, now, clientID, runID,
	); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_heads SET active=GREATEST(active-1, 0) WHERE client_id=$1`,
		clientID,
	); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (r *repository) stalestPG(ctx context.Context, clientID string, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx,
		`SELECT run_id, body FROM runloom_consumer_admission_runs WHERE client_id=$1 AND terminal_at IS NULL ORDER BY checked_at ASC, sequence ASC LIMIT $2`,
		clientID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Run, 0)
	for rows.Next() {
		var runID string
		var raw []byte
		if err := rows.Scan(&runID, &raw); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, runID, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, rows.Err()
}

func (r *repository) touchPG(ctx context.Context, clientID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return err
	}
	now := time.Now().UTC()
	args := make([]any, 0, len(ids)+2)
	args = append(args, now, clientID)
	placeholders := make([]string, len(ids))
	for i, id := range ids {
		args = append(args, id)
		placeholders[i] = fmt.Sprintf("$%d", i+3)
	}
	query := fmt.Sprintf(
		`UPDATE runloom_consumer_admission_runs SET checked_at=$1 WHERE client_id=$2 AND terminal_at IS NULL AND run_id IN (%s)`,
		strings.Join(placeholders, ","),
	)
	_, err := r.db.ExecContext(ctx, query, args...)
	return err
}

func (r *repository) listPG(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx,
		`SELECT run_id, body FROM runloom_consumer_admission_runs WHERE client_id=$1 AND sequence>$2 ORDER BY sequence ASC LIMIT $3`,
		clientID, afterSeq, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Run, 0)
	for rows.Next() {
		var runID string
		var raw []byte
		if err := rows.Scan(&runID, &raw); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, runID, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, rows.Err()
}

func (r *repository) claimPG(ctx context.Context, clientID string, every time.Duration) (bool, error) {
	if err := r.ensureMigratedPG(ctx, clientID); err != nil {
		return false, err
	}
	if every <= 0 {
		return true, nil
	}
	now := time.Now().UTC()
	cutoff := now.Add(-every)
	res, err := r.db.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_heads SET reconcile_at=$1 WHERE client_id=$2 AND reconcile_at <= $3`,
		now, clientID, cutoff,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (r *repository) hitPG(ctx context.Context, clientID string, minute int64, limit int) (bool, error) {
	if limit <= 0 {
		return false, nil
	}
	var requests int
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO runloom_consumer_rate(client_id, minute, requests) VALUES($1, $2, 1)
		ON CONFLICT(client_id) DO UPDATE
		SET requests = CASE WHEN runloom_consumer_rate.minute = EXCLUDED.minute THEN runloom_consumer_rate.requests + 1 ELSE 1 END,
		    minute = EXCLUDED.minute
		WHERE runloom_consumer_rate.minute <> EXCLUDED.minute OR runloom_consumer_rate.requests < $3
		RETURNING requests`,
		clientID, minute, limit,
	).Scan(&requests)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (r *repository) prunePG(ctx context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT client_id, run_id FROM runloom_consumer_admission_runs WHERE terminal_at IS NOT NULL AND terminal_at < $1 ORDER BY terminal_at ASC LIMIT $2 FOR UPDATE SKIP LOCKED`,
		before.UTC(), limit,
	)
	if err != nil {
		return 0, err
	}
	type pair struct{ clientID, runID string }
	var doomed []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.clientID, &p.runID); err != nil {
			rows.Close()
			return 0, err
		}
		doomed = append(doomed, p)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	if len(doomed) == 0 {
		return 0, tx.Commit()
	}
	pairPlaceholders := make([]string, len(doomed))
	pairArgs := make([]any, 0, len(doomed)*2)
	scopePlaceholders := make([]string, len(doomed))
	scopeArgs := make([]any, 0, len(doomed))
	for i, p := range doomed {
		pairPlaceholders[i] = fmt.Sprintf("($%d,$%d)", i*2+1, i*2+2)
		pairArgs = append(pairArgs, p.clientID, p.runID)
		scopePlaceholders[i] = fmt.Sprintf("$%d", i+1)
		scopeArgs = append(scopeArgs, "admission/payload_"+p.runID)
	}
	if _, err := tx.ExecContext(ctx,
		fmt.Sprintf(`DELETE FROM runloom_consumer_admission_runs WHERE (client_id, run_id) IN (%s)`, strings.Join(pairPlaceholders, ",")),
		pairArgs...,
	); err != nil {
		return 0, err
	}
	scopeList := strings.Join(scopePlaceholders, ",")
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM runloom_entity_records WHERE scope IN (%s)`, scopeList), scopeArgs...); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM runloom_entity_heads WHERE scope IN (%s)`, scopeList), scopeArgs...); err != nil {
		return 0, err
	}
	return len(doomed), tx.Commit()
}

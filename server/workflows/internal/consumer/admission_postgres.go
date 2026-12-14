package consumer

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const admissionPGSchema = `
CREATE TABLE IF NOT EXISTS runloom_consumer_admission_heads(
	client_id TEXT PRIMARY KEY,
	active INT NOT NULL DEFAULT 0,
	next_sequence BIGINT NOT NULL DEFAULT 1,
	reconcile_at TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01T00:00:00Z'
);
CREATE TABLE IF NOT EXISTS runloom_consumer_admission_runs(
	client_id TEXT NOT NULL,
	run_id TEXT NOT NULL,
	sequence BIGINT NOT NULL,
	terminal BOOLEAN NOT NULL DEFAULT FALSE,
	checked_at TIMESTAMPTZ NOT NULL,
	terminal_at TIMESTAMPTZ,
	payload BYTEA NOT NULL,
	PRIMARY KEY (client_id, run_id)
);
CREATE INDEX IF NOT EXISTS runloom_consumer_admission_runs_seq_idx
	ON runloom_consumer_admission_runs(client_id, sequence);
CREATE INDEX IF NOT EXISTS runloom_consumer_admission_runs_stale_idx
	ON runloom_consumer_admission_runs(client_id, checked_at) WHERE NOT terminal;
CREATE INDEX IF NOT EXISTS runloom_consumer_admission_terminal_idx
	ON runloom_consumer_admission_runs(terminal_at) WHERE terminal_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS runloom_consumer_admission_heads_active_idx
	ON runloom_consumer_admission_heads(reconcile_at) WHERE active > 0;
CREATE TABLE IF NOT EXISTS runloom_consumer_admission_pruned(
	client_id TEXT NOT NULL,
	run_id TEXT NOT NULL,
	PRIMARY KEY (client_id, run_id)
);
CREATE TABLE IF NOT EXISTS runloom_consumer_rate(
	client_id TEXT PRIMARY KEY,
	minute BIGINT NOT NULL,
	requests INT NOT NULL
);`

type pgAdmissions struct {
	*repository
}

func batchInsertRunsPG(ctx context.Context, tx *sql.Tx, clientID string, runs []Run, migratedAt time.Time) error {
	const chunkSize = 1000
	for start := 0; start < len(runs); start += chunkSize {
		end := min(start+chunkSize, len(runs))
		chunk := runs[start:end]
		runIDs := make([]string, len(chunk))
		seqs := make([]int64, len(chunk))
		terms := make([]bool, len(chunk))
		checked := make([]time.Time, len(chunk))
		termAt := make([]sql.NullTime, len(chunk))
		payloads := make([][]byte, len(chunk))
		for i, run := range chunk {
			sealed, err := sealRun(clientID, run.ID, run)
			if err != nil {
				return err
			}
			checkedAt := run.CreatedAt
			if checkedAt.IsZero() {
				checkedAt = migratedAt
			}
			isTerm := Terminal(run.Status)
			runIDs[i] = run.ID
			seqs[i] = run.Sequence
			terms[i] = isTerm
			checked[i] = checkedAt
			if isTerm {
				termAt[i] = sql.NullTime{Time: migratedAt, Valid: true}
			}
			payloads[i] = sealed
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO runloom_consumer_admission_runs(client_id, run_id, sequence, terminal, checked_at, terminal_at, payload)
			SELECT $1, u.run_id, u.seq, u.term, u.checked, u.term_at, u.payload
			FROM unnest($2::text[], $3::bigint[], $4::boolean[], $5::timestamptz[], $6::timestamptz[], $7::bytea[])
				AS u(run_id, seq, term, checked, term_at, payload)
			ON CONFLICT (client_id, run_id) DO NOTHING`,
			clientID, runIDs, seqs, terms, checked, termAt, payloads,
		); err != nil {
			return err
		}
	}
	return nil
}

func (p *pgAdmissions) ensureMigrated(ctx context.Context, clientID string) error {
	if _, ok := p.migrated.Load(clientID); ok {
		return nil
	}
	var exists int
	err := p.db.QueryRowContext(ctx, `SELECT 1 FROM runloom_consumer_admission_heads WHERE client_id=$1`, clientID).Scan(&exists)
	if err == nil {
		p.migrated.Store(clientID, struct{}{})
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	runs, active, nextSeq, err := p.legacyAccountState(ctx, clientID)
	if err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`INSERT INTO runloom_consumer_admission_heads(client_id, active, next_sequence, reconcile_at) VALUES($1, $2, $3, $4) ON CONFLICT (client_id) DO NOTHING`,
		clientID, active, nextSeq, time.Unix(0, 0).UTC(),
	)
	if err != nil {
		return err
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 1 && len(runs) > 0 {
		if err := batchInsertRunsPG(ctx, tx, clientID, runs, time.Now().UTC()); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	p.migrated.Store(clientID, struct{}{})
	return nil
}

func (p *pgAdmissions) Get(ctx context.Context, clientID, runID string) (Run, bool, error) {
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return Run{}, false, err
	}
	var payload []byte
	err := p.db.QueryRowContext(ctx, `SELECT payload FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2`, clientID, runID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, err
	}
	run, err := openRun(clientID, runID, payload)
	return run, err == nil, err
}

func (p *pgAdmissions) IsPruned(ctx context.Context, clientID, runID string) (bool, error) {
	var marker int
	err := p.db.QueryRowContext(ctx, `SELECT 1 FROM runloom_consumer_admission_pruned WHERE client_id=$1 AND run_id=$2`, clientID, runID).Scan(&marker)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (p *pgAdmissions) Reserve(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error) {
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return Run{}, 0, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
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
	err = tx.QueryRowContext(ctx, `SELECT payload FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2`, clientID, run.ID).Scan(&existingRaw)
	if err == nil {
		existing, err := openRun(clientID, run.ID, existingRaw)
		if err != nil {
			return Run{}, 0, err
		}
		return existing, ReservationExisting, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Run{}, 0, err
	}
	var prunedMarker int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM runloom_consumer_admission_pruned WHERE client_id=$1 AND run_id=$2`, clientID, run.ID).Scan(&prunedMarker)
	if err == nil {
		return Run{}, ReservationExpired, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Run{}, 0, err
	}
	if active >= limit {
		return Run{}, ReservationFull, tx.Commit()
	}

	now := time.Now().UTC()
	if run.CreatedAt.IsZero() {
		run.CreatedAt = now
	}
	run.Sequence = nextSeq
	sealed, err := sealRun(clientID, run.ID, run)
	if err != nil {
		return Run{}, 0, err
	}
	isTerm := Terminal(run.Status)
	var termAt sql.NullTime
	if isTerm {
		termAt = sql.NullTime{Time: now, Valid: true}
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO runloom_consumer_admission_runs(client_id, run_id, sequence, terminal, checked_at, terminal_at, payload) VALUES($1, $2, $3, $4, $5, $6, $7)`,
		clientID, run.ID, run.Sequence, isTerm, now, termAt, sealed,
	); err != nil {
		return Run{}, 0, err
	}
	delta := 1
	if isTerm {
		delta = 0
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runloom_consumer_admission_heads SET active = active + $2, next_sequence = next_sequence + 1 WHERE client_id=$1`, clientID, delta); err != nil {
		return Run{}, 0, err
	}
	return run, ReservationCreated, tx.Commit()
}

func (p *pgAdmissions) Update(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error) {
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return Run{}, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, err
	}
	defer tx.Rollback()

	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT payload FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2 FOR UPDATE`, clientID, runID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrNotFound
	}
	if err != nil {
		return Run{}, err
	}
	current, err := openRun(clientID, runID, payload)
	if err != nil {
		return Run{}, err
	}
	next, activeDelta, changed, err := applyRunUpdate(current, fn)
	if err != nil {
		return Run{}, err
	}
	if !changed {
		return current, tx.Commit()
	}
	sealed, err := sealRun(clientID, runID, next)
	if err != nil {
		return Run{}, err
	}
	now := time.Now().UTC()
	var termAt sql.NullTime
	if activeDelta < 0 {
		termAt = sql.NullTime{Time: now, Valid: true}
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_runs
		 SET terminal=$3, checked_at=$4,
		     terminal_at = CASE WHEN $5::boolean THEN COALESCE(terminal_at, $6) WHEN NOT $3 THEN NULL ELSE terminal_at END,
		     payload=$7
		 WHERE client_id=$1 AND run_id=$2`,
		clientID, runID, Terminal(next.Status), now, activeDelta < 0, termAt, sealed,
	); err != nil {
		return Run{}, err
	}
	if activeDelta != 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE runloom_consumer_admission_heads SET active = GREATEST(0, active + $2) WHERE client_id=$1`, clientID, activeDelta); err != nil {
			return Run{}, err
		}
	}
	return next, tx.Commit()
}

func (p *pgAdmissions) Settle(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error) {
	if !Terminal(status) {
		return false, nil
	}
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return false, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT payload FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2 FOR UPDATE`, clientID, runID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	current, err := openRun(clientID, runID, payload)
	if err != nil {
		return false, err
	}
	next, changed := applySettle(current, status, temporalRunID)
	if !changed {
		return false, tx.Commit()
	}
	sealed, err := sealRun(clientID, runID, next)
	if err != nil {
		return false, err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_runs SET terminal=TRUE, checked_at=$3, terminal_at=COALESCE(terminal_at, $3), payload=$4 WHERE client_id=$1 AND run_id=$2`,
		clientID, runID, now, sealed,
	); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runloom_consumer_admission_heads SET active = GREATEST(0, active - 1) WHERE client_id=$1`, clientID); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (p *pgAdmissions) ReleaseUnattempted(ctx context.Context, clientID, runID string, createdAt time.Time) (bool, error) {
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return false, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT payload FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2 FOR UPDATE`, clientID, runID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	current, err := openRun(clientID, runID, payload)
	if err != nil {
		return false, err
	}
	if !canReleaseUnattempted(current, createdAt) {
		return false, tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM runloom_consumer_admission_runs WHERE client_id=$1 AND run_id=$2`, clientID, runID); err != nil {
		return false, err
	}
	payloadScope := "admission/payload_" + runID
	if _, err := tx.ExecContext(ctx, `DELETE FROM runloom_entity_records WHERE scope=$1`, payloadScope); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM runloom_entity_heads WHERE scope=$1`, payloadScope); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runloom_consumer_admission_heads SET active = GREATEST(0, active - 1) WHERE client_id=$1`, clientID); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (p *pgAdmissions) Stalest(ctx context.Context, clientID string, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx,
		`SELECT run_id, payload FROM runloom_consumer_admission_runs WHERE client_id=$1 AND NOT terminal ORDER BY checked_at ASC, sequence ASC LIMIT $2`,
		clientID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRunsPG(clientID, rows)
}

func (p *pgAdmissions) Touch(ctx context.Context, clientID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := p.db.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_runs SET checked_at=$3 WHERE client_id=$1 AND NOT terminal AND run_id = ANY($2)`,
		clientID, ids, time.Now().UTC(),
	)
	return err
}

func (p *pgAdmissions) List(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx,
		`SELECT run_id, payload FROM runloom_consumer_admission_runs WHERE client_id=$1 AND sequence > $2 ORDER BY sequence ASC LIMIT $3`,
		clientID, afterSeq, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRunsPG(clientID, rows)
}

func scanRunsPG(clientID string, rows *sql.Rows) ([]Run, error) {
	out := make([]Run, 0)
	for rows.Next() {
		var runID string
		var payload []byte
		if err := rows.Scan(&runID, &payload); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, runID, payload)
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, rows.Err()
}

func (p *pgAdmissions) ActiveClients(ctx context.Context, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := p.db.QueryContext(ctx,
		`SELECT client_id FROM runloom_consumer_admission_heads WHERE active > 0 ORDER BY reconcile_at ASC, client_id ASC LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0)
	for rows.Next() {
		var clientID string
		if err := rows.Scan(&clientID); err != nil {
			return nil, err
		}
		out = append(out, clientID)
	}
	return out, rows.Err()
}

func (p *pgAdmissions) Claim(ctx context.Context, clientID string, every time.Duration) (bool, error) {
	if err := p.ensureMigrated(ctx, clientID); err != nil {
		return false, err
	}
	now := time.Now().UTC()
	res, err := p.db.ExecContext(ctx,
		`UPDATE runloom_consumer_admission_heads SET reconcile_at=$2 WHERE client_id=$1 AND reconcile_at <= $3`,
		clientID, now, now.Add(-every),
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (p *pgAdmissions) ensureRateMigrated(ctx context.Context, clientID string) error {
	if _, ok := p.rateMigrated.Load(clientID); ok {
		return nil
	}
	var exists int
	err := p.db.QueryRowContext(ctx, `SELECT 1 FROM runloom_consumer_rate WHERE client_id=$1`, clientID).Scan(&exists)
	if err == nil {
		p.rateMigrated.Store(clientID, struct{}{})
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	legacyMin, legacyReq, err := p.legacyRateState(ctx, clientID)
	if err != nil {
		return err
	}
	if _, err := p.db.ExecContext(ctx,
		`INSERT INTO runloom_consumer_rate(client_id, minute, requests) VALUES($1, $2, $3) ON CONFLICT (client_id) DO NOTHING`,
		clientID, legacyMin, legacyReq,
	); err != nil {
		return err
	}
	p.rateMigrated.Store(clientID, struct{}{})
	return nil
}

func (p *pgAdmissions) Hit(ctx context.Context, clientID string, minute int64, limit int) (bool, error) {
	if limit <= 0 {
		return false, nil
	}
	if err := p.ensureRateMigrated(ctx, clientID); err != nil {
		return false, err
	}
	var requests int
	err := p.db.QueryRowContext(ctx, `
		INSERT INTO runloom_consumer_rate(client_id, minute, requests) VALUES($1, $2, 1)
		ON CONFLICT(client_id) DO UPDATE
		SET requests = CASE WHEN runloom_consumer_rate.minute < EXCLUDED.minute THEN 1 ELSE runloom_consumer_rate.requests + 1 END,
		    minute = GREATEST(runloom_consumer_rate.minute, EXCLUDED.minute)
		WHERE runloom_consumer_rate.minute < EXCLUDED.minute
		   OR (runloom_consumer_rate.minute >= EXCLUDED.minute
		       AND runloom_consumer_rate.requests < $3)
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

func (p *pgAdmissions) Prune(ctx context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tx, err := p.db.BeginTx(ctx, nil)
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
	var clientIDs, runIDs, payloadScopes []string
	for rows.Next() {
		var cid, rid string
		if err := rows.Scan(&cid, &rid); err != nil {
			rows.Close()
			return 0, err
		}
		clientIDs = append(clientIDs, cid)
		runIDs = append(runIDs, rid)
		payloadScopes = append(payloadScopes, "admission/payload_"+rid)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	if len(runIDs) == 0 {
		return 0, tx.Commit()
	}
	// Record prune tombstones atomically before deleting run rows so retried keys never duplicate.
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO runloom_consumer_admission_pruned(client_id, run_id)
		 SELECT u.client_id, u.run_id FROM unnest($1::text[], $2::text[]) AS u(client_id, run_id)
		 ON CONFLICT (client_id, run_id) DO NOTHING`,
		clientIDs, runIDs,
	); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM runloom_consumer_admission_runs r
		 USING unnest($1::text[], $2::text[]) AS u(client_id, run_id)
		 WHERE r.client_id = u.client_id AND r.run_id = u.run_id`,
		clientIDs, runIDs,
	); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM runloom_entity_records WHERE scope = ANY($1)`, payloadScopes); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM runloom_entity_heads WHERE scope = ANY($1)`, payloadScopes); err != nil {
		return 0, err
	}
	return len(runIDs), tx.Commit()
}

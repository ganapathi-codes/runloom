package consumer

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type mongoHeadDoc struct {
	ClientID     string    `bson:"_id"`
	Active       int       `bson:"active"`
	NextSequence int64     `bson:"next_sequence"`
	ReconcileAt  time.Time `bson:"reconcile_at"`
}

type mongoRunDoc struct {
	ID         string     `bson:"_id"`
	ClientID   string     `bson:"client_id"`
	RunID      string     `bson:"run_id"`
	Sequence   int64      `bson:"sequence"`
	Terminal   bool       `bson:"terminal"`
	CheckedAt  time.Time  `bson:"checked_at"`
	TerminalAt *time.Time `bson:"terminal_at,omitempty"`
	Payload    []byte     `bson:"payload"`
}

type mongoRateDoc struct {
	ClientID string `bson:"_id"`
	Minute   int64  `bson:"minute"`
	Requests int    `bson:"requests"`
}

type mongoAdmissions struct {
	*repository
}

func (r *repository) initMongoAdmissions(ctx context.Context, db *mongo.Database) error {
	r.runs = db.Collection("runloom_consumer_admission_runs")
	r.heads = db.Collection("runloom_consumer_admission_heads")
	r.rates = db.Collection("runloom_consumer_rate")
	r.pruned = db.Collection("runloom_consumer_admission_pruned")
	_, err := r.runs.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "client_id", Value: 1}, {Key: "sequence", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "client_id", Value: 1}, {Key: "terminal", Value: 1}, {Key: "checked_at", Value: 1}}},
		{Keys: bson.D{{Key: "terminal_at", Value: 1}}},
	})
	if err != nil {
		return err
	}
	_, err = r.heads.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "active", Value: 1}, {Key: "reconcile_at", Value: 1}},
	})
	return err
}

func batchInsertRunsMongo(ctx context.Context, runsCol *mongo.Collection, clientID string, runs []Run, migratedAt time.Time) error {
	const chunkSize = 1000
	for start := 0; start < len(runs); start += chunkSize {
		end := min(start+chunkSize, len(runs))
		chunk := runs[start:end]
		docs := make([]any, len(chunk))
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
			var termAt *time.Time
			if isTerm {
				t := migratedAt
				termAt = &t
			}
			docs[i] = mongoRunDoc{
				ID:         clientID + ":" + run.ID,
				ClientID:   clientID,
				RunID:      run.ID,
				Sequence:   run.Sequence,
				Terminal:   isTerm,
				CheckedAt:  checkedAt,
				TerminalAt: termAt,
				Payload:    sealed,
			}
		}
		if _, err := runsCol.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false)); err != nil {
			var bwe mongo.BulkWriteException
			if errors.As(err, &bwe) {
				allDup := true
				for _, we := range bwe.WriteErrors {
					if we.Code != 11000 {
						allDup = false
						break
					}
				}
				if allDup && bwe.WriteConcernError == nil {
					continue
				}
				return err
			}
			if !mongo.IsDuplicateKeyError(err) {
				return err
			}
		}
	}
	return nil
}

func (m *mongoAdmissions) withTx(ctx context.Context, fn func(context.Context) (any, error)) (any, error) {
	session, err := m.mongo.StartSession()
	if err != nil {
		return nil, err
	}
	defer session.EndSession(ctx)
	return session.WithTransaction(ctx, fn)
}

// ensureMigrated imports any legacy ledger_<clientID> in bounded non-transactional
// batches (avoiding MongoDB's 60s transaction limit on large ledgers) and writes
// the head document last so concurrent callers converge cleanly.
func (m *mongoAdmissions) ensureMigrated(ctx context.Context, clientID string) error {
	if _, ok := m.migrated.Load(clientID); ok {
		return nil
	}
	var existing mongoHeadDoc
	err := m.heads.FindOne(ctx, bson.M{"_id": clientID}).Decode(&existing)
	if err == nil {
		m.migrated.Store(clientID, struct{}{})
		return nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return err
	}
	runs, active, nextSeq, err := m.legacyAccountState(ctx, clientID)
	if err != nil {
		return err
	}
	if len(runs) > 0 {
		if err := batchInsertRunsMongo(ctx, m.runs, clientID, runs, time.Now().UTC()); err != nil {
			return err
		}
	}
	_, err = m.heads.InsertOne(ctx, mongoHeadDoc{
		ClientID:     clientID,
		Active:       active,
		NextSequence: nextSeq,
		ReconcileAt:  time.Unix(0, 0).UTC(),
	})
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return err
	}
	m.migrated.Store(clientID, struct{}{})
	return nil
}

func (m *mongoAdmissions) Get(ctx context.Context, clientID, runID string) (Run, bool, error) {
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return Run{}, false, err
	}
	var doc mongoRunDoc
	err := m.runs.FindOne(ctx, bson.M{"_id": clientID + ":" + runID}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, err
	}
	run, err := openRun(clientID, runID, doc.Payload)
	return run, err == nil, err
}

func (m *mongoAdmissions) Reserve(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error) {
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return Run{}, 0, err
	}
	type reserveOut struct {
		run Run
		res Reservation
	}
	raw, err := m.withTx(ctx, func(sc context.Context) (any, error) {
		var existing mongoRunDoc
		err := m.runs.FindOne(sc, bson.M{"_id": clientID + ":" + run.ID}).Decode(&existing)
		if err == nil {
			decoded, err := openRun(clientID, run.ID, existing.Payload)
			return reserveOut{run: decoded, res: ReservationExisting}, err
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, err
		}
		var prunedDoc struct {
			ID string `bson:"_id"`
		}
		err = m.pruned.FindOne(sc, bson.M{"_id": clientID + ":" + run.ID}).Decode(&prunedDoc)
		if err == nil {
			return reserveOut{res: ReservationExpired}, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, err
		}
		isTerm := Terminal(run.Status)
		activeInc := 1
		if isTerm {
			activeInc = 0
		}
		var prevHead mongoHeadDoc
		err = m.heads.FindOneAndUpdate(
			sc,
			bson.M{"_id": clientID, "active": bson.M{"$lt": limit}},
			bson.M{"$inc": bson.M{"active": activeInc, "next_sequence": int64(1)}},
			options.FindOneAndUpdate().SetReturnDocument(options.Before),
		).Decode(&prevHead)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return reserveOut{res: ReservationFull}, nil
		}
		if err != nil {
			return nil, err
		}
		candidate := run
		now := time.Now().UTC()
		if candidate.CreatedAt.IsZero() {
			candidate.CreatedAt = now
		}
		candidate.Sequence = prevHead.NextSequence
		sealed, err := sealRun(clientID, candidate.ID, candidate)
		if err != nil {
			return nil, err
		}
		var termAt *time.Time
		if isTerm {
			t := now
			termAt = &t
		}
		if _, err := m.runs.InsertOne(sc, mongoRunDoc{
			ID:         clientID + ":" + candidate.ID,
			ClientID:   clientID,
			RunID:      candidate.ID,
			Sequence:   candidate.Sequence,
			Terminal:   isTerm,
			CheckedAt:  now,
			TerminalAt: termAt,
			Payload:    sealed,
		}); err != nil {
			return nil, err
		}
		return reserveOut{run: candidate, res: ReservationCreated}, nil
	})
	if err != nil {
		return Run{}, 0, err
	}
	out := raw.(reserveOut)
	return out.run, out.res, nil
}

func (m *mongoAdmissions) Update(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error) {
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return Run{}, err
	}
	raw, err := m.withTx(ctx, func(sc context.Context) (any, error) {
		var doc mongoRunDoc
		err := m.runs.FindOne(sc, bson.M{"_id": clientID + ":" + runID}).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		current, err := openRun(clientID, runID, doc.Payload)
		if err != nil {
			return nil, err
		}
		next, activeDelta, changed, err := applyRunUpdate(current, fn)
		if err != nil || !changed {
			return current, err
		}
		sealed, err := sealRun(clientID, runID, next)
		if err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		set := bson.M{"terminal": Terminal(next.Status), "checked_at": now, "payload": sealed}
		update := bson.M{"$set": set}
		if activeDelta < 0 && doc.TerminalAt == nil {
			set["terminal_at"] = now
		} else if activeDelta > 0 {
			update["$unset"] = bson.M{"terminal_at": ""}
		}
		if _, err := m.runs.UpdateOne(sc, bson.M{"_id": clientID + ":" + runID}, update); err != nil {
			return nil, err
		}
		if activeDelta != 0 {
			if err := m.adjustActive(sc, clientID, activeDelta); err != nil {
				return nil, err
			}
		}
		return next, nil
	})
	if err != nil {
		return Run{}, err
	}
	return raw.(Run), nil
}

func (m *mongoAdmissions) adjustActive(sc context.Context, clientID string, delta int) error {
	if delta > 0 {
		_, err := m.heads.UpdateOne(sc, bson.M{"_id": clientID}, bson.M{"$inc": bson.M{"active": delta}})
		return err
	}
	_, err := m.heads.UpdateOne(sc, bson.M{"_id": clientID, "active": bson.M{"$gt": 0}}, bson.M{"$inc": bson.M{"active": delta}})
	return err
}

func (m *mongoAdmissions) Settle(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error) {
	if !Terminal(status) {
		return false, nil
	}
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return false, err
	}
	raw, err := m.withTx(ctx, func(sc context.Context) (any, error) {
		var doc mongoRunDoc
		err := m.runs.FindOne(sc, bson.M{"_id": clientID + ":" + runID}).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		current, err := openRun(clientID, runID, doc.Payload)
		if err != nil {
			return false, err
		}
		next, changed := applySettle(current, status, temporalRunID)
		if !changed {
			return false, nil
		}
		sealed, err := sealRun(clientID, runID, next)
		if err != nil {
			return false, err
		}
		now := time.Now().UTC()
		set := bson.M{"terminal": true, "checked_at": now, "payload": sealed}
		if doc.TerminalAt == nil {
			set["terminal_at"] = now
		}
		if _, err := m.runs.UpdateOne(sc, bson.M{"_id": clientID + ":" + runID}, bson.M{"$set": set}); err != nil {
			return false, err
		}
		if err := m.adjustActive(sc, clientID, -1); err != nil {
			return false, err
		}
		return true, nil
	})
	if err != nil {
		return false, err
	}
	return raw.(bool), nil
}

func (m *mongoAdmissions) ReleaseUnattempted(ctx context.Context, clientID, runID string, createdAt time.Time) (bool, error) {
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return false, err
	}
	raw, err := m.withTx(ctx, func(sc context.Context) (any, error) {
		var doc mongoRunDoc
		err := m.runs.FindOne(sc, bson.M{"_id": clientID + ":" + runID}).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		current, err := openRun(clientID, runID, doc.Payload)
		if err != nil {
			return false, err
		}
		if !canReleaseUnattempted(current, createdAt) {
			return false, nil
		}
		if _, err := m.runs.DeleteOne(sc, bson.M{"_id": clientID + ":" + runID}); err != nil {
			return false, err
		}
		if _, err := m.collection.DeleteMany(sc, bson.M{"$or": []bson.M{
			{"scope": "payload_" + runID},
			{"_id": "payload_" + runID + "/head"},
		}}); err != nil {
			return false, err
		}
		if err := m.adjustActive(sc, clientID, -1); err != nil {
			return false, err
		}
		return true, nil
	})
	if err != nil {
		return false, err
	}
	return raw.(bool), nil
}

func (m *mongoAdmissions) Stalest(ctx context.Context, clientID string, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return nil, err
	}
	cursor, err := m.runs.Find(ctx,
		bson.M{"client_id": clientID, "terminal": false},
		options.Find().SetSort(bson.D{{Key: "checked_at", Value: 1}, {Key: "sequence", Value: 1}}).SetLimit(int64(limit)),
	)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	return decodeRunsMongo(ctx, clientID, cursor)
}

func (m *mongoAdmissions) Touch(ctx context.Context, clientID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	docIDs := make([]string, len(ids))
	for i, id := range ids {
		docIDs[i] = clientID + ":" + id
	}
	_, err := m.runs.UpdateMany(ctx,
		bson.M{"_id": bson.M{"$in": docIDs}, "terminal": false},
		bson.M{"$set": bson.M{"checked_at": time.Now().UTC()}},
	)
	return err
}

func (m *mongoAdmissions) List(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return nil, err
	}
	cursor, err := m.runs.Find(ctx,
		bson.M{"client_id": clientID, "sequence": bson.M{"$gt": afterSeq}},
		options.Find().SetSort(bson.D{{Key: "sequence", Value: 1}}).SetLimit(int64(limit)),
	)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	return decodeRunsMongo(ctx, clientID, cursor)
}

func decodeRunsMongo(ctx context.Context, clientID string, cursor *mongo.Cursor) ([]Run, error) {
	out := make([]Run, 0)
	for cursor.Next(ctx) {
		var doc mongoRunDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, doc.RunID, doc.Payload)
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, cursor.Err()
}

func (m *mongoAdmissions) ActiveClients(ctx context.Context, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}
	cursor, err := m.heads.Find(ctx,
		bson.M{"active": bson.M{"$gt": 0}},
		options.Find().SetSort(bson.D{{Key: "reconcile_at", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(int64(limit)),
	)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	out := make([]string, 0)
	for cursor.Next(ctx) {
		var doc mongoHeadDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		out = append(out, doc.ClientID)
	}
	return out, cursor.Err()
}

func (m *mongoAdmissions) Claim(ctx context.Context, clientID string, every time.Duration) (bool, error) {
	if err := m.ensureMigrated(ctx, clientID); err != nil {
		return false, err
	}
	now := time.Now().UTC()
	res, err := m.heads.UpdateOne(ctx,
		bson.M{"_id": clientID, "reconcile_at": bson.M{"$lte": now.Add(-every)}},
		bson.M{"$set": bson.M{"reconcile_at": now}},
	)
	if err != nil {
		return false, err
	}
	return res.ModifiedCount == 1, nil
}

func (m *mongoAdmissions) Hit(ctx context.Context, clientID string, minute int64, limit int) (bool, error) {
	if limit <= 0 {
		return false, nil
	}
	if _, err := m.rates.UpdateOne(ctx,
		bson.M{"_id": clientID},
		bson.M{"$setOnInsert": bson.M{"minute": int64(0), "requests": 0}},
		options.UpdateOne().SetUpsert(true),
	); err != nil && !mongo.IsDuplicateKeyError(err) {
		return false, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		res, err := m.rates.UpdateOne(ctx,
			bson.M{"_id": clientID, "minute": bson.M{"$lt": minute}},
			bson.M{"$set": bson.M{"minute": minute, "requests": 1}},
		)
		if err != nil {
			return false, err
		}
		if res.ModifiedCount == 1 {
			return true, nil
		}
		res, err = m.rates.UpdateOne(ctx,
			bson.M{"_id": clientID, "minute": bson.M{"$gte": minute}, "requests": bson.M{"$lt": limit}},
			bson.M{"$inc": bson.M{"requests": 1}},
		)
		if err != nil {
			return false, err
		}
		if res.ModifiedCount == 1 {
			return true, nil
		}
		var doc mongoRateDoc
		if err := m.rates.FindOne(ctx, bson.M{"_id": clientID}).Decode(&doc); err != nil {
			return false, err
		}
		if doc.Minute >= minute && doc.Requests >= limit {
			return false, nil
		}
	}
	return false, nil
}

func (m *mongoAdmissions) Prune(ctx context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	cursor, err := m.runs.Find(ctx,
		bson.M{"terminal_at": bson.M{"$ne": nil, "$lt": before.UTC()}},
		options.Find().SetSort(bson.D{{Key: "terminal_at", Value: 1}}).SetLimit(int64(limit)),
	)
	if err != nil {
		return 0, err
	}
	defer cursor.Close(ctx)
	var docIDs, payloadScopes, headIDs []string
	var tombstones []mongo.WriteModel
	for cursor.Next(ctx) {
		var doc mongoRunDoc
		if err := cursor.Decode(&doc); err != nil {
			return 0, err
		}
		docIDs = append(docIDs, doc.ID)
		payloadScopes = append(payloadScopes, "payload_"+doc.RunID)
		headIDs = append(headIDs, "payload_"+doc.RunID+"/head")
		tombstones = append(tombstones, mongo.NewUpdateOneModel().
			SetFilter(bson.M{"_id": doc.ID}).
			SetUpdate(bson.M{"$setOnInsert": bson.M{"_id": doc.ID}}).
			SetUpsert(true))
	}
	if err := cursor.Err(); err != nil {
		return 0, err
	}
	if len(docIDs) == 0 {
		return 0, nil
	}
	raw, err := m.withTx(ctx, func(sc context.Context) (any, error) {
		if _, err := m.pruned.BulkWrite(sc, tombstones); err != nil {
			return 0, err
		}
		res, err := m.runs.DeleteMany(sc, bson.M{"_id": bson.M{"$in": docIDs}, "terminal_at": bson.M{"$ne": nil, "$lt": before.UTC()}})
		if err != nil {
			return 0, err
		}
		if _, err := m.collection.DeleteMany(sc, bson.M{"$or": []bson.M{
			{"scope": bson.M{"$in": payloadScopes}},
			{"_id": bson.M{"$in": headIDs}},
		}}); err != nil {
			return 0, err
		}
		return int(res.DeletedCount), nil
	})
	if err != nil {
		return 0, err
	}
	return raw.(int), nil
}

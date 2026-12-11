package consumer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

type mongoHeadDoc struct {
	ID             string    `bson:"_id"`
	Active         int       `bson:"active"`
	NextSequence   int64     `bson:"next_sequence"`
	ReconcileAt    time.Time `bson:"reconcile_at"`
	LegacyMigrated bool      `bson:"legacy_migrated"`
}

type mongoRunDoc struct {
	ID         string     `bson:"_id"`
	ClientID   string     `bson:"client_id"`
	RunID      string     `bson:"run_id"`
	Sequence   int64      `bson:"sequence"`
	TerminalAt *time.Time `bson:"terminal_at"`
	CheckedAt  time.Time  `bson:"checked_at"`
	Revision   int64      `bson:"revision"`
	Body       string     `bson:"body"`
}

type mongoRateDoc struct {
	ID       string `bson:"_id"`
	Minute   int64  `bson:"minute"`
	Requests int    `bson:"requests"`
}

func (r *repository) initMongoAdmissions(ctx context.Context, db *mongo.Database) error {
	r.heads = db.Collection("runloom_admission_heads")
	r.runs = db.Collection("runloom_admission_runs")
	r.rates = db.Collection("runloom_admission_rate")
	_, err := r.runs.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "client_id", Value: 1}, {Key: "run_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "client_id", Value: 1}, {Key: "sequence", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "client_id", Value: 1}, {Key: "terminal_at", Value: 1}, {Key: "checked_at", Value: 1}, {Key: "sequence", Value: 1}}},
		{Keys: bson.D{{Key: "terminal_at", Value: 1}}},
	})
	return err
}

func (r *repository) mongoTx(ctx context.Context, fn func(context.Context) (any, error)) (any, error) {
	session, err := r.mongo.StartSession()
	if err != nil {
		return nil, err
	}
	defer session.EndSession(ctx)
	return session.WithTransaction(ctx, fn, options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.Majority()))
}

func (r *repository) ensureMigratedMongo(ctx context.Context, clientID string) error {
	if _, ok := r.migrated.Load(clientID); ok {
		return nil
	}
	var head mongoHeadDoc
	err := r.heads.FindOne(ctx, bson.M{"_id": clientID}).Decode(&head)
	if err == nil {
		r.migrated.Store(clientID, struct{}{})
		return nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return err
	}
	runs, active, nextSeq, err := r.legacyAccountState(ctx, clientID)
	if err != nil {
		return err
	}
	_, err = r.mongoTx(ctx, func(txCtx context.Context) (any, error) {
		var existing mongoHeadDoc
		findErr := r.heads.FindOne(txCtx, bson.M{"_id": clientID}).Decode(&existing)
		if findErr == nil {
			return nil, nil
		}
		if !errors.Is(findErr, mongo.ErrNoDocuments) {
			return nil, findErr
		}
		doc := mongoHeadDoc{ID: clientID, Active: active, NextSequence: nextSeq, ReconcileAt: time.Unix(0, 0).UTC(), LegacyMigrated: true}
		if _, err := r.heads.InsertOne(txCtx, doc); err != nil {
			return nil, err
		}
		for _, run := range runs {
			body, err := sealRun(clientID, run.ID, run)
			if err != nil {
				return nil, err
			}
			checkedAt := run.CreatedAt
			if checkedAt.IsZero() {
				checkedAt = time.Now().UTC()
			}
			var terminalAt *time.Time
			if Terminal(run.Status) {
				t := checkedAt
				terminalAt = &t
			}
			if _, err := r.runs.InsertOne(txCtx, mongoRunDoc{
				ID: clientID + "/" + run.ID, ClientID: clientID, RunID: run.ID,
				Sequence: run.Sequence, TerminalAt: terminalAt, CheckedAt: checkedAt, Revision: 1, Body: string(body),
			}); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return err
	}
	r.migrated.Store(clientID, struct{}{})
	return nil
}

func (r *repository) getMongo(ctx context.Context, clientID, runID string) (Run, bool, error) {
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return Run{}, false, err
	}
	var doc mongoRunDoc
	err := r.runs.FindOne(ctx, bson.M{"_id": clientID + "/" + runID}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, err
	}
	run, err := openRun(clientID, runID, []byte(doc.Body))
	return run, err == nil, err
}

func (r *repository) reserveMongo(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error) {
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return Run{}, 0, err
	}
	var outRun Run
	var outRes Reservation
	for attempt := 0; attempt < 16; attempt++ {
		_, err := r.mongoTx(ctx, func(txCtx context.Context) (any, error) {
			var existing mongoRunDoc
			err := r.runs.FindOne(txCtx, bson.M{"_id": clientID + "/" + run.ID}).Decode(&existing)
			if err == nil {
				opened, openErr := openRun(clientID, run.ID, []byte(existing.Body))
				if openErr != nil {
					return nil, openErr
				}
				outRun, outRes = opened, ReservationExisting
				return nil, nil
			}
			if !errors.Is(err, mongo.ErrNoDocuments) {
				return nil, err
			}
			activeDelta := 1
			filter := bson.M{"_id": clientID, "active": bson.M{"$lt": limit}}
			if Terminal(run.Status) {
				activeDelta = 0
				filter = bson.M{"_id": clientID}
			}
			var beforeHead mongoHeadDoc
			err = r.heads.FindOneAndUpdate(
				txCtx,
				filter,
				bson.M{"$inc": bson.M{"active": activeDelta, "next_sequence": int64(1)}},
				options.FindOneAndUpdate().SetReturnDocument(options.Before),
			).Decode(&beforeHead)
			if errors.Is(err, mongo.ErrNoDocuments) {
				outRun, outRes = Run{}, ReservationFull
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			now := time.Now().UTC()
			created := run
			if created.CreatedAt.IsZero() {
				created.CreatedAt = now
			}
			created.Sequence = beforeHead.NextSequence
			body, err := sealRun(clientID, created.ID, created)
			if err != nil {
				return nil, err
			}
			var terminalAt *time.Time
			if Terminal(created.Status) {
				t := now
				terminalAt = &t
			}
			if _, err := r.runs.InsertOne(txCtx, mongoRunDoc{
				ID: clientID + "/" + created.ID, ClientID: clientID, RunID: created.ID,
				Sequence: created.Sequence, TerminalAt: terminalAt, CheckedAt: now, Revision: 1, Body: string(body),
			}); err != nil {
				return nil, err
			}
			outRun, outRes = created, ReservationCreated
			return nil, nil
		})
		if err == nil {
			return outRun, outRes, nil
		}
		if mongo.IsDuplicateKeyError(err) {
			continue
		}
		return Run{}, 0, err
	}
	return Run{}, 0, fmt.Errorf("consumer admission contention")
}

var errMongoRevisionConflict = errors.New("consumer run revision conflict")

func (r *repository) updateMongo(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error) {
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return Run{}, err
	}
	var out Run
	for attempt := 0; attempt < 16; attempt++ {
		_, err := r.mongoTx(ctx, func(txCtx context.Context) (any, error) {
			var doc mongoRunDoc
			err := r.runs.FindOne(txCtx, bson.M{"_id": clientID + "/" + runID}).Decode(&doc)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil, ErrNotFound
			}
			if err != nil {
				return nil, err
			}
			cur, err := openRun(clientID, runID, []byte(doc.Body))
			if err != nil {
				return nil, err
			}
			updated := cur
			if err := fn(&updated); err != nil {
				return nil, err
			}
			if equalRun(cur, updated) {
				out = cur
				return nil, nil
			}
			body, err := sealRun(clientID, runID, updated)
			if err != nil {
				return nil, err
			}
			now := time.Now().UTC()
			terminalAt := doc.TerminalAt
			transitioned := false
			if terminalAt == nil && !Terminal(cur.Status) && Terminal(updated.Status) {
				t := now
				terminalAt = &t
				transitioned = true
			}
			res, err := r.runs.UpdateOne(
				txCtx,
				bson.M{"_id": clientID + "/" + runID, "revision": doc.Revision},
				bson.M{"$set": bson.M{"body": string(body), "checked_at": now, "terminal_at": terminalAt}, "$inc": bson.M{"revision": int64(1)}},
			)
			if err != nil {
				return nil, err
			}
			if res.MatchedCount != 1 {
				return nil, errMongoRevisionConflict
			}
			if transitioned {
				if _, err := r.heads.UpdateOne(txCtx, bson.M{"_id": clientID, "active": bson.M{"$gt": 0}}, bson.M{"$inc": bson.M{"active": -1}}); err != nil {
					return nil, err
				}
			}
			out = updated
			return nil, nil
		})
		if err == nil {
			return out, nil
		}
		if errors.Is(err, errMongoRevisionConflict) {
			continue
		}
		return Run{}, err
	}
	return Run{}, errMongoRevisionConflict
}

func (r *repository) settleMongo(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error) {
	if !Terminal(status) {
		return false, fmt.Errorf("settle requires a terminal status")
	}
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return false, err
	}
	settled := false
	_, err := r.mongoTx(ctx, func(txCtx context.Context) (any, error) {
		var doc mongoRunDoc
		err := r.runs.FindOne(txCtx, bson.M{"_id": clientID + "/" + runID}).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		cur, err := openRun(clientID, runID, []byte(doc.Body))
		if err != nil {
			return nil, err
		}
		if doc.TerminalAt != nil || Terminal(cur.Status) {
			return nil, nil
		}
		cur.Status = status
		if temporalRunID != "" {
			cur.TemporalRunID = temporalRunID
		}
		body, err := sealRun(clientID, runID, cur)
		if err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		res, err := r.runs.UpdateOne(
			txCtx,
			bson.M{"_id": clientID + "/" + runID, "revision": doc.Revision, "terminal_at": nil},
			bson.M{"$set": bson.M{"body": string(body), "terminal_at": now, "checked_at": now}, "$inc": bson.M{"revision": int64(1)}},
		)
		if err != nil {
			return nil, err
		}
		if res.MatchedCount != 1 {
			return nil, nil
		}
		if _, err := r.heads.UpdateOne(txCtx, bson.M{"_id": clientID, "active": bson.M{"$gt": 0}}, bson.M{"$inc": bson.M{"active": -1}}); err != nil {
			return nil, err
		}
		settled = true
		return nil, nil
	})
	return settled, err
}

func (r *repository) stalestMongo(ctx context.Context, clientID string, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return nil, err
	}
	cursor, err := r.runs.Find(ctx,
		bson.M{"client_id": clientID, "terminal_at": nil},
		options.Find().SetSort(bson.D{{Key: "checked_at", Value: 1}, {Key: "sequence", Value: 1}}).SetLimit(int64(limit)),
	)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	out := make([]Run, 0)
	for cursor.Next(ctx) {
		var doc mongoRunDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, doc.RunID, []byte(doc.Body))
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, cursor.Err()
}

func (r *repository) touchMongo(ctx context.Context, clientID string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return err
	}
	_, err := r.runs.UpdateMany(ctx,
		bson.M{"client_id": clientID, "run_id": bson.M{"$in": ids}, "terminal_at": nil},
		bson.M{"$set": bson.M{"checked_at": time.Now().UTC()}},
	)
	return err
}

func (r *repository) listMongo(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error) {
	if limit <= 0 {
		return nil, nil
	}
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return nil, err
	}
	cursor, err := r.runs.Find(ctx,
		bson.M{"client_id": clientID, "sequence": bson.M{"$gt": afterSeq}},
		options.Find().SetSort(bson.D{{Key: "sequence", Value: 1}}).SetLimit(int64(limit)),
	)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	out := make([]Run, 0)
	for cursor.Next(ctx) {
		var doc mongoRunDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		run, err := openRun(clientID, doc.RunID, []byte(doc.Body))
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, cursor.Err()
}

func (r *repository) claimMongo(ctx context.Context, clientID string, every time.Duration) (bool, error) {
	if err := r.ensureMigratedMongo(ctx, clientID); err != nil {
		return false, err
	}
	if every <= 0 {
		return true, nil
	}
	now := time.Now().UTC()
	cutoff := now.Add(-every)
	res, err := r.heads.UpdateOne(ctx,
		bson.M{"_id": clientID, "reconcile_at": bson.M{"$lte": cutoff}},
		bson.M{"$set": bson.M{"reconcile_at": now}},
	)
	if err != nil {
		return false, err
	}
	return res.ModifiedCount == 1, nil
}

func (r *repository) hitMongo(ctx context.Context, clientID string, minute int64, limit int) (bool, error) {
	if limit <= 0 {
		return false, nil
	}
	if _, err := r.rates.UpdateOne(ctx,
		bson.M{"_id": clientID},
		bson.M{"$setOnInsert": mongoRateDoc{ID: clientID, Minute: 0, Requests: 0}},
		options.UpdateOne().SetUpsert(true),
	); err != nil && !mongo.IsDuplicateKeyError(err) {
		return false, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		res, err := r.rates.UpdateOne(ctx,
			bson.M{"_id": clientID, "minute": bson.M{"$ne": minute}},
			bson.M{"$set": bson.M{"minute": minute, "requests": 1}},
		)
		if err != nil {
			return false, err
		}
		if res.ModifiedCount == 1 {
			return true, nil
		}
		res, err = r.rates.UpdateOne(ctx,
			bson.M{"_id": clientID, "minute": minute, "requests": bson.M{"$lt": limit}},
			bson.M{"$inc": bson.M{"requests": 1}},
		)
		if err != nil {
			return false, err
		}
		if res.ModifiedCount == 1 {
			return true, nil
		}
		var doc mongoRateDoc
		if err := r.rates.FindOne(ctx, bson.M{"_id": clientID}).Decode(&doc); err != nil {
			return false, err
		}
		if doc.Minute == minute && doc.Requests >= limit {
			return false, nil
		}
	}
	return false, nil
}

func (r *repository) pruneMongo(ctx context.Context, before time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	cursor, err := r.runs.Find(ctx,
		bson.M{"terminal_at": bson.M{"$ne": nil, "$lt": before.UTC()}},
		options.Find().SetSort(bson.D{{Key: "terminal_at", Value: 1}}).SetLimit(int64(limit)),
	)
	if err != nil {
		return 0, err
	}
	var ids []string
	var scopes []string
	for cursor.Next(ctx) {
		var doc mongoRunDoc
		if err := cursor.Decode(&doc); err != nil {
			cursor.Close(ctx)
			return 0, err
		}
		ids = append(ids, doc.ID)
		scopes = append(scopes, "payload_"+doc.RunID)
	}
	err = cursor.Err()
	cursor.Close(ctx)
	if err != nil || len(ids) == 0 {
		return 0, err
	}
	var deleted int
	_, err = r.mongoTx(ctx, func(txCtx context.Context) (any, error) {
		res, err := r.runs.DeleteMany(txCtx, bson.M{"_id": bson.M{"$in": ids}, "terminal_at": bson.M{"$ne": nil, "$lt": before.UTC()}})
		if err != nil {
			return nil, err
		}
		if _, err := r.collection.DeleteMany(txCtx, bson.M{"scope": bson.M{"$in": scopes}}); err != nil {
			return nil, err
		}
		deleted = int(res.DeletedCount)
		return nil, nil
	})
	return deleted, err
}

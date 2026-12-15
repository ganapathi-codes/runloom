// Package consumer owns durable consumer admission records, not identity credentials.
package consumer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"github.com/itsneel/runloom/workflows/internal/protection"
	"github.com/itsneel/runloom/workflows/internal/recordset"
	_ "github.com/jackc/pgx/v5/stdlib"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var ErrNotFound = errors.New("consumer document not found")
var fileMu sync.Mutex // filesystem driver supports one API process only
var keyPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,200}$`)

type Repository interface {
	Read(context.Context, string, any) (int64, error)
	Swap(context.Context, string, int64, any) (bool, error)
	Close(context.Context) error
	Admissions
}

type document struct {
	ID       string `bson:"_id" json:"id"`
	Revision int64  `bson:"revision" json:"revision"`
	Body     string `bson:"body" json:"body"`
}

type repository struct {
	db           *sql.DB
	mongo        *mongo.Client
	collection   *mongo.Collection
	runs         *mongo.Collection
	heads        *mongo.Collection
	rates        *mongo.Collection
	migrations   *mongo.Collection
	pruned       *mongo.Collection
	dir          string
	migrated     sync.Map
	rateMigrated sync.Map
	fileCache    map[string]*fileAccount
	admissions   Admissions
}

func Open(ctx context.Context, driver, url, database, dir string) (Repository, error) {
	r := &repository{}
	switch driver {
	case "postgres", "postgresql":
		db, err := sql.Open("pgx", url)
		if err != nil {
			return nil, err
		}
		r.db = db
		db.SetMaxOpenConns(16)
		if _, err = db.ExecContext(ctx, recordset.Schema); err != nil {
			db.Close()
			return nil, err
		}
		if _, err = db.ExecContext(ctx, admissionPGSchema); err != nil {
			db.Close()
			return nil, err
		}
		r.admissions = &pgAdmissions{r}
	case "mongo", "mongodb":
		c, err := mongo.Connect(options.Client().ApplyURI(url).SetMaxPoolSize(16))
		if err != nil {
			return nil, err
		}
		r.mongo = c
		db := c.Database(database)
		r.collection = db.Collection("runloom_admission_entities")
		if err = c.Ping(ctx, nil); err != nil {
			c.Disconnect(ctx)
			return nil, err
		}
		if _, err = r.collection.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "scope", Value: 1}, {Key: "key", Value: 1}}}); err != nil {
			c.Disconnect(ctx)
			return nil, err
		}
		if err = r.initMongoAdmissions(ctx, db); err != nil {
			c.Disconnect(ctx)
			return nil, err
		}
		r.admissions = &mongoAdmissions{r}
	case "", "file":
		r.dir = filepath.Join(dir, "_consumers")
		if err := os.MkdirAll(r.dir, 0700); err != nil {
			return nil, err
		}
		r.fileCache = map[string]*fileAccount{}
		r.admissions = &fileAdmissions{r}
	default:
		return nil, fmt.Errorf("unsupported consumer storage")
	}
	return r, nil
}

func (r *repository) read(ctx context.Context, key string) (document, error) {
	var d document
	var err error
	if !keyPattern.MatchString(key) {
		return d, fmt.Errorf("invalid document key")
	}
	var raw []byte
	raw, err = os.ReadFile(filepath.Join(r.dir, key+".json"))
	if err == nil {
		err = json.Unmarshal(raw, &d)
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, mongo.ErrNoDocuments) || errors.Is(err, os.ErrNotExist) {
		err = ErrNotFound
	}
	return d, err
}

func (r *repository) Read(ctx context.Context, key string, v any) (int64, error) {
	if err := checkKeys(ctx, key); err != nil {
		return -1, err
	}
	if entities := r.entities(key); entities != nil {
		records, revision, err := entities.Read(ctx)
		if err != nil {
			return -1, err
		}
		if revision == 0 {
			return -1, ErrNotFound
		}
		for id, raw := range records {
			var value json.RawMessage
			if err := protection.Unmarshal("admission/"+key+"/"+id, raw, &value); err != nil {
				return -1, err
			}
			records[id] = value
		}
		return revision - 1, recordset.Decode(records, v)
	}
	if r.dir != "" {
		fileMu.Lock()
		defer fileMu.Unlock()
	}
	d, err := r.read(ctx, key)
	if err != nil {
		return -1, err
	}
	return d.Revision, protection.Unmarshal("admission/"+key, []byte(d.Body), v)
}

// A revision of -1 means create if absent. CAS serializes admissions across replicas.
func (r *repository) Swap(ctx context.Context, key string, revision int64, v any) (bool, error) {
	if err := checkKeys(ctx, key); err != nil {
		return false, err
	}
	if entities := r.entities(key); entities != nil {
		records, err := recordset.Encode(v)
		if err != nil {
			return false, err
		}
		for id, raw := range records {
			encoded, err := protection.Marshal("admission/"+key+"/"+id, raw)
			if err != nil {
				return false, err
			}
			records[id] = encoded
		}
		return entities.Swap(ctx, revision+1, records)
	}
	raw, err := protection.Marshal("admission/"+key, v)
	if err != nil {
		return false, err
	}
	if len(raw) > 8*1024*1024 {
		return false, fmt.Errorf("consumer storage capacity reached")
	}
	d := document{ID: key, Revision: revision + 1, Body: string(raw)}
	fileMu.Lock()
	defer fileMu.Unlock()
	old, err := r.read(ctx, key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return false, err
	}
	if (errors.Is(err, ErrNotFound) && revision != -1) || (err == nil && old.Revision != revision) {
		return false, nil
	}
	encoded, _ := json.Marshal(d)
	return true, writeFileAtomic(filepath.Join(r.dir, key+".json"), encoded)
}

func (r *repository) Get(ctx context.Context, clientID, runID string) (Run, bool, error) {
	if err := checkKeys(ctx, clientID, runID); err != nil {
		return Run{}, false, err
	}
	return r.admissions.Get(ctx, clientID, runID)
}

func (r *repository) IsPruned(ctx context.Context, clientID, runID string) (bool, error) {
	if err := checkKeys(ctx, clientID, runID); err != nil {
		return false, err
	}
	return r.admissions.IsPruned(ctx, clientID, runID)
}

func (r *repository) Reserve(ctx context.Context, clientID string, run Run, limit int) (Run, Reservation, error) {
	if err := checkKeys(ctx, clientID, run.ID); err != nil {
		return Run{}, 0, err
	}
	return r.admissions.Reserve(ctx, clientID, run, limit)
}

func (r *repository) Update(ctx context.Context, clientID, runID string, fn func(*Run) error) (Run, error) {
	if err := checkKeys(ctx, clientID, runID); err != nil {
		return Run{}, err
	}
	return r.admissions.Update(ctx, clientID, runID, fn)
}

func (r *repository) Settle(ctx context.Context, clientID, runID, status, temporalRunID string) (bool, error) {
	if err := checkKeys(ctx, clientID, runID); err != nil {
		return false, err
	}
	return r.admissions.Settle(ctx, clientID, runID, status, temporalRunID)
}

func (r *repository) ReleaseUnattempted(ctx context.Context, clientID, runID string, createdAt time.Time) (bool, error) {
	if err := checkKeys(ctx, clientID, runID); err != nil {
		return false, err
	}
	return r.admissions.ReleaseUnattempted(ctx, clientID, runID, createdAt)
}

func (r *repository) Stalest(ctx context.Context, clientID string, limit int) ([]Run, error) {
	if err := checkKeys(ctx, clientID); err != nil {
		return nil, err
	}
	return r.admissions.Stalest(ctx, clientID, limit)
}

func (r *repository) Touch(ctx context.Context, clientID string, ids []string) error {
	if err := checkKeys(ctx, clientID); err != nil {
		return err
	}
	if err := checkKeys(ctx, ids...); err != nil {
		return err
	}
	return r.admissions.Touch(ctx, clientID, ids)
}

func (r *repository) List(ctx context.Context, clientID string, afterSeq int64, limit int) ([]Run, error) {
	if err := checkKeys(ctx, clientID); err != nil {
		return nil, err
	}
	return r.admissions.List(ctx, clientID, afterSeq, limit)
}

func (r *repository) ActiveClients(ctx context.Context, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.admissions.ActiveClients(ctx, limit)
}

func (r *repository) Claim(ctx context.Context, clientID string, every time.Duration) (bool, error) {
	if err := checkKeys(ctx, clientID); err != nil {
		return false, err
	}
	return r.admissions.Claim(ctx, clientID, every)
}

func (r *repository) Hit(ctx context.Context, clientID string, minute int64, limit int) (bool, error) {
	if err := checkKeys(ctx, clientID); err != nil {
		return false, err
	}
	return r.admissions.Hit(ctx, clientID, minute, limit)
}

func (r *repository) Prune(ctx context.Context, before time.Time, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return r.admissions.Prune(ctx, before, limit)
}

func (r *repository) Close(ctx context.Context) error {
	if r.db != nil {
		return r.db.Close()
	}
	if r.mongo != nil {
		return r.mongo.Disconnect(ctx)
	}
	return nil
}

func (r *repository) entities(key string) recordset.Repository {
	if r.db != nil {
		return recordset.Postgres(r.db, "admission/"+key)
	}
	if r.mongo != nil {
		return recordset.Mongo(r.mongo, r.collection, key)
	}
	return nil
}

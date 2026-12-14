// Package testdb gives each database test its own PostgreSQL schema or MongoDB
// database and removes it when the test ends. Tests that share the public schema
// or a fixed database see each other's records, and on a new PostgreSQL database
// two packages that create the same tables at once fail with a pg_type unique
// violation.
package testdb

import (
	"context"
	"database/sql"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Isolate returns the address and database name to open for driver. For PostgreSQL
// the address selects a new schema through search_path; for MongoDB the name is a
// new database.
func Isolate(t testing.TB, driver, address string) (string, string) {
	t.Helper()
	ctx := context.Background()
	name := "runloom_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if driver == "postgres" {
		db, err := sql.Open("pgx", address)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, `CREATE SCHEMA "`+name+`"`); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.ExecContext(ctx, `DROP SCHEMA "`+name+`" CASCADE`); err != nil {
				t.Error(err)
			}
			_ = db.Close()
		})
		u, err := url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", name)
		u.RawQuery = q.Encode()
		return u.String(), name
	}
	client, err := mongo.Connect(options.Client().ApplyURI(address))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Database(name).Drop(ctx); err != nil {
			t.Error(err)
		}
		_ = client.Disconnect(ctx)
	})
	return address, name
}

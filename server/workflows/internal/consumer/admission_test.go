package consumer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/itsneel/runloom/workflows/internal/testdb"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func driverRepoOpener(t *testing.T, driver string) func(string) Repository {
	t.Helper()
	connection := ""
	database := "runloom_consumer_tests"
	if driver != "file" {
		connection = os.Getenv("RUNLOOM_TEST_" + map[string]string{"postgres": "POSTGRES", "mongodb": "MONGODB"}[driver] + "_URL")
		if connection == "" {
			t.Skip("database integration not configured")
		}
		connection, database = testdb.Isolate(t, driver, connection)
	}
	return func(dir string) Repository {
		t.Helper()
		repo, err := Open(context.Background(), driver, connection, database, dir)
		require.NoError(t, err)
		t.Cleanup(func() { _ = repo.Close(context.Background()) })
		return repo
	}
}

func openDriverRepo(t *testing.T, driver, dir string) Repository {
	t.Helper()
	return driverRepoOpener(t, driver)(dir)
}

func TestAdmissionConformance(t *testing.T) {
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			openRepo := driverRepoOpener(t, driver)
			r := openRepo(dir)
			clientID := "client-" + uuid.NewString()

			// 1. Reserve enforces quota concurrently across distinct keys and returns Existing for duplicate keys.
			var wg sync.WaitGroup
			var created, full atomic.Int32
			for i := 0; i < 16; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					run := Run{ID: fmt.Sprintf("run-c-%02d", i), Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}
					_, res, err := r.Reserve(ctx, clientID, run, 5)
					require.NoError(t, err)
					switch res {
					case ReservationCreated:
						created.Add(1)
					case ReservationFull:
						full.Add(1)
					default:
						t.Errorf("unexpected reservation %v", res)
					}
				}(i)
			}
			wg.Wait()
			require.Equal(t, int32(5), created.Load())
			require.Equal(t, int32(11), full.Load())

			// 2. Existing key returns ReservationExisting even when account is at full quota.
			listed, err := r.List(ctx, clientID, 0, 10)
			require.NoError(t, err)
			require.Len(t, listed, 5)
			for i := 0; i < len(listed); i++ {
				require.Equal(t, int64(i+1), listed[i].Sequence)
			}
			existing, res, err := r.Reserve(ctx, clientID, listed[0], 5)
			require.NoError(t, err)
			require.Equal(t, ReservationExisting, res)
			require.Equal(t, listed[0].ID, existing.ID)
			require.Equal(t, listed[0].Sequence, existing.Sequence)

			// 3. Update skips no-ops, updates fields atomically, and preserves revision.
			updated, err := r.Update(ctx, clientID, listed[0].ID, func(run *Run) error {
				run.TemporalRunID = "temp-run-0"
				run.Status = "running"
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, "temp-run-0", updated.TemporalRunID)
			require.Equal(t, "running", updated.Status)
			got, ok, err := r.Get(ctx, clientID, listed[0].ID)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, updated, got)

			// 4. Concurrent Settle decrements active exactly once.
			var settledCount atomic.Int32
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ok, err := r.Settle(ctx, clientID, listed[0].ID, "completed", "temp-run-0")
					require.NoError(t, err)
					if ok {
						settledCount.Add(1)
					}
				}()
			}
			wg.Wait()
			require.Equal(t, int32(1), settledCount.Load())

			// Exactly one slot is free now (active went from 5 -> 4).
			r6, res, err := r.Reserve(ctx, clientID, Run{ID: "run-slot-6-" + clientID, Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 5)
			require.NoError(t, err)
			require.Equal(t, ReservationCreated, res)
			require.Equal(t, int64(6), r6.Sequence)
			_, res, err = r.Reserve(ctx, clientID, Run{ID: "run-slot-7", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 5)
			require.NoError(t, err)
			require.Equal(t, ReservationFull, res)

			// 5. Stalest + Touch rotates checked_at order.
			stale1, err := r.Stalest(ctx, clientID, 2)
			require.NoError(t, err)
			require.Len(t, stale1, 2)
			time.Sleep(15 * time.Millisecond)
			require.NoError(t, r.Touch(ctx, clientID, []string{stale1[0].ID, stale1[1].ID}))
			stale2, err := r.Stalest(ctx, clientID, 2)
			require.NoError(t, err)
			require.Len(t, stale2, 2)
			require.NotEqual(t, stale1[0].ID, stale2[0].ID)

			// 6. Claim throttles reconcile across calls.
			claimed, err := r.Claim(ctx, clientID, time.Hour)
			require.NoError(t, err)
			require.True(t, claimed)
			claimed, err = r.Claim(ctx, clientID, time.Hour)
			require.NoError(t, err)
			require.False(t, claimed)
			claimed, err = r.Claim(ctx, clientID, 0)
			require.NoError(t, err)
			require.True(t, claimed)

			// 7. Hit enforces rate limit atomically, rejects older skewed minutes, and resets on a newer minute.
			const minute int64 = 123456
			var allowed atomic.Int32
			for i := 0; i < 12; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ok, err := r.Hit(ctx, clientID, minute, 5)
					require.NoError(t, err)
					if ok {
						allowed.Add(1)
					}
				}()
			}
			wg.Wait()
			require.Equal(t, int32(5), allowed.Load())
			ok, err = r.Hit(ctx, clientID, minute-1, 5)
			require.NoError(t, err)
			require.False(t, ok)
			ok, err = r.Hit(ctx, clientID, minute+1, 5)
			require.NoError(t, err)
			require.True(t, ok)

			// 8. Prune removes terminal runs and payload_<id>, records tombstones, preserves active runs and monotonic sequences.
			isPruned, err := r.IsPruned(ctx, clientID, listed[0].ID)
			require.NoError(t, err)
			require.False(t, isPruned)
			swapped, err := r.Swap(ctx, "payload_"+listed[0].ID, -1, map[string]string{"v": "old"})
			require.NoError(t, err)
			require.True(t, swapped)
			swapped, err = r.Swap(ctx, "payload_"+r6.ID, -1, map[string]string{"v": "active"})
			require.NoError(t, err)
			require.True(t, swapped)
			pruned, err := r.Prune(ctx, time.Now().UTC().Add(time.Minute), 100)
			require.NoError(t, err)
			require.GreaterOrEqual(t, pruned, 1)

			_, found, err := r.Get(ctx, clientID, listed[0].ID)
			require.NoError(t, err)
			require.False(t, found)
			isPruned, err = r.IsPruned(ctx, clientID, listed[0].ID)
			require.NoError(t, err)
			require.True(t, isPruned)
			isActivePruned, err := r.IsPruned(ctx, clientID, r6.ID)
			require.NoError(t, err)
			require.False(t, isActivePruned)
			var payload map[string]string
			_, err = r.Read(ctx, "payload_"+listed[0].ID, &payload)
			require.ErrorIs(t, err, ErrNotFound)

			// Re-reserving a pruned key returns ReservationExpired atomically without creating a duplicate.
			_, resExpired, err := r.Reserve(ctx, clientID, Run{ID: listed[0].ID, Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 10)
			require.NoError(t, err)
			require.Equal(t, ReservationExpired, resExpired)

			// Active run and its payload remain intact.
			_, found, err = r.Get(ctx, clientID, r6.ID)
			require.NoError(t, err)
			require.True(t, found)
			_, err = r.Read(ctx, "payload_"+r6.ID, &payload)
			require.NoError(t, err)
			require.Equal(t, "active", payload["v"])

			// Next sequence strictly exceeds prior max (7, never reuses 1).
			r7, res, err := r.Reserve(ctx, clientID, Run{ID: "run-after-prune-" + clientID, Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 10)
			require.NoError(t, err)
			require.Equal(t, ReservationCreated, res)
			require.Equal(t, int64(7), r7.Sequence)

			// 9. Reopen verifies durability of runs and prune tombstones on disk / database.
			reopened := openRepo(dir)
			afterReopen, found, err := reopened.Get(ctx, clientID, r7.ID)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, r7.Sequence, afterReopen.Sequence)
			_, resExpiredAfterReopen, err := reopened.Reserve(ctx, clientID, Run{ID: listed[0].ID, Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 10)
			require.NoError(t, err)
			require.Equal(t, ReservationExpired, resExpiredAfterReopen)
			isPrunedAfterReopen, err := reopened.IsPruned(ctx, clientID, listed[0].ID)
			require.NoError(t, err)
			require.True(t, isPrunedAfterReopen)
		})
	}
}

func TestAdmissionLegacyMigration(t *testing.T) {
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			r := openDriverRepo(t, driver, dir)
			clientID := "legacy-" + uuid.NewString()

			legacy := NewLedger()
			legacy.Runs["run-a"] = Run{ID: "run-a", Fingerprint: "fp-a", DefinitionID: "main", Version: 1, Sequence: 3, Status: "completed", CreatedAt: time.Now().UTC().Add(-40 * 24 * time.Hour)}
			legacy.Runs["run-b"] = Run{ID: "run-b", Fingerprint: "fp-b", DefinitionID: "main", Version: 1, Sequence: 9, Status: "running", TemporalRunID: "tr-b", CreatedAt: time.Now().UTC().Add(-time.Hour)}
			legacy.Runs["run-dup"] = Run{ID: "run-dup", Fingerprint: "fp-dup", DefinitionID: "main", Version: 1, Sequence: 9, Status: "completed", CreatedAt: time.Now().UTC().Add(-time.Hour)}
			ok, err := r.Swap(ctx, "ledger_"+clientID, -1, legacy)
			require.NoError(t, err)
			require.True(t, ok)

			// First admission call migrates lazily and renumbers duplicate legacy sequences.
			gotB, found, err := r.Get(ctx, clientID, "run-b")
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int64(9), gotB.Sequence)
			// Legacy terminal runs use migration time for terminal_at so old long-running runs are not pruned immediately.
			pruned, err := r.Prune(ctx, time.Now().UTC().Add(-24*time.Hour), 100)
			require.NoError(t, err)
			require.Equal(t, 0, pruned)
			_, foundA, err := r.Get(ctx, clientID, "run-a")
			require.NoError(t, err)
			require.True(t, foundA)
			gotDup, found, err := r.Get(ctx, clientID, "run-dup")
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int64(10), gotDup.Sequence)

			// Limit of 1 rejects a new active run because run-b is active.
			_, res, err := r.Reserve(ctx, clientID, Run{ID: "run-c", Fingerprint: "fp-c", DefinitionID: "main", Version: 1, Status: "pending"}, 1)
			require.NoError(t, err)
			require.Equal(t, ReservationFull, res)

			// Limit of 2 admits run-c with sequence 11 (strictly greater than migrated max 10).
			gotC, res, err := r.Reserve(ctx, clientID, Run{ID: "run-c", Fingerprint: "fp-c", DefinitionID: "main", Version: 1, Status: "pending"}, 2)
			require.NoError(t, err)
			require.Equal(t, ReservationCreated, res)
			require.Equal(t, int64(11), gotC.Sequence)

			// Listing preserves original order 3, 9, 10, 11.
			rows, err := r.List(ctx, clientID, 0, 10)
			require.NoError(t, err)
			require.Len(t, rows, 4)
			require.Equal(t, []int64{3, 9, 10, 11}, []int64{rows[0].Sequence, rows[1].Sequence, rows[2].Sequence, rows[3].Sequence})

			// ActiveClients reports this client, ReleaseUnattempted frees unattempted reservations,
			// and Hit tolerates replica clock skew without locking out normal replicas.
			activeClients, err := r.ActiveClients(ctx, 10)
			require.NoError(t, err)
			require.Contains(t, activeClients, clientID)

			released, err := r.ReleaseUnattempted(ctx, clientID, gotC.ID, gotC.CreatedAt)
			require.NoError(t, err)
			require.True(t, released)
			_, foundC, err := r.Get(ctx, clientID, gotC.ID)
			require.NoError(t, err)
			require.False(t, foundC)

			okHit, err := r.Hit(ctx, clientID, 500, 2)
			require.NoError(t, err)
			require.True(t, okHit)
			// Replica clock 1 minute behind (499 vs stored 500) is tolerated while under limit.
			okHit, err = r.Hit(ctx, clientID, 499, 2)
			require.NoError(t, err)
			require.True(t, okHit)
			// Quota of 2 is now exhausted.
			okHit, err = r.Hit(ctx, clientID, 499, 2)
			require.NoError(t, err)
			require.False(t, okHit)
			// Behind-clock replica (498 vs stored 500) counts against stored bucket instead of locking out normal replicas.
			okHit, err = r.Hit(ctx, clientID, 498, 3)
			require.NoError(t, err)
			require.True(t, okHit)
			// Bucket now has 3 requests, so limit 3 rejects.
			okHit, err = r.Hit(ctx, clientID, 498, 3)
			require.NoError(t, err)
			require.False(t, okHit)
		})
	}
}

func TestFileAdmissionHeadCrashRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	r := openDriverRepo(t, "file", dir)
	clientID := "crash-client"
	_, res, err := r.Reserve(ctx, clientID, Run{ID: "run-1", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 5)
	require.NoError(t, err)
	require.Equal(t, ReservationCreated, res)
	_, res, err = r.Reserve(ctx, clientID, Run{ID: "run-2", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 5)
	require.NoError(t, err)
	require.Equal(t, ReservationCreated, res)
	require.NoError(t, r.Close(ctx))

	// Corrupt head.json to simulate a crash before updating active/next_sequence.
	headPath := dir + "/_consumers/admission/" + clientID + "/head.json"
	require.NoError(t, os.WriteFile(headPath, []byte(`{"active":0,"next_sequence":1}`), 0600))

	reopened := openDriverRepo(t, "file", dir)
	// Active must be rebuilt to 2, so limit 2 returns Full.
	_, res, err = reopened.Reserve(ctx, clientID, Run{ID: "run-3", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 2)
	require.NoError(t, err)
	require.Equal(t, ReservationFull, res)
	// NextSequence must be rebuilt to 3 (not colliding with 1 or 2).
	r3, res, err := reopened.Reserve(ctx, clientID, Run{ID: "run-3", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 3)
	require.NoError(t, err)
	require.Equal(t, ReservationCreated, res)
	require.Equal(t, int64(3), r3.Sequence)
	require.NoError(t, reopened.Close(ctx))

	// Deleting head.json entirely must also rebuild from existing run files (never reset sequence to 1).
	require.NoError(t, os.Remove(headPath))
	rebuilt := openDriverRepo(t, "file", dir)
	r4, res, err := rebuilt.Reserve(ctx, clientID, Run{ID: "run-4", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 4)
	require.NoError(t, err)
	require.Equal(t, ReservationCreated, res)
	require.Equal(t, int64(4), r4.Sequence)

	// Corrupt rate.json must fail closed instead of resetting rate counts.
	ratePath := dir + "/_consumers/admission/" + clientID + "/rate.json"
	require.NoError(t, os.WriteFile(ratePath, []byte(`{corrupt`), 0600))
	allowed, err := rebuilt.Hit(ctx, clientID, 1000, 10)
	require.Error(t, err)
	require.False(t, allowed)
}

func TestFileAdmissionInterruptedMigrationResumes(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	r := openDriverRepo(t, "file", dir)
	id := "sample"
	l := NewLedger()
	l.Runs["old-a"] = Run{ID: "old-a", Status: "running", Sequence: 1}
	l.Runs["old-b"] = Run{ID: "old-b", Status: "running", Sequence: 2}
	_, err := r.Swap(ctx, "ledger_"+id, -1, l)
	require.NoError(t, err)
	_, found, err := r.Get(ctx, id, "old-b")
	require.NoError(t, err)
	require.True(t, found)
	require.NoError(t, r.Close(ctx))

	// Model durable files after one of the two migration writes, before head.json is committed.
	acc := filepath.Join(dir, "_consumers", "admission", id)
	require.NoError(t, os.Remove(filepath.Join(acc, "head.json")))
	require.NoError(t, os.Remove(filepath.Join(acc, "runs", "old-b.json")))

	fresh := openDriverRepo(t, "file", dir)
	gotB, found, err := fresh.Get(ctx, id, "old-b")
	require.NoError(t, err)
	require.True(t, found, "legacy run must survive an interrupted migration")
	require.Equal(t, int64(2), gotB.Sequence)
	// Active count must reflect both running legacy records (limit 2 returns Full).
	_, res, err := fresh.Reserve(ctx, id, Run{ID: "new-c", Status: "pending"}, 2)
	require.NoError(t, err)
	require.Equal(t, ReservationFull, res)
}

func TestFileAdmissionReserveRecoversAfterHeadWriteFailure(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	r := openDriverRepo(t, "file", dir)
	_, _, err := r.Get(ctx, "account", "first")
	require.NoError(t, err)
	// 1. Make head.json unwritable so the run file lands but the head update fails.
	head := filepath.Join(dir, "_consumers", "admission", "account", "head.json")
	require.NoError(t, os.Rename(head, head+".original"))
	require.NoError(t, os.Mkdir(head, 0700))
	_, _, err = r.Reserve(ctx, "account", Run{ID: "first", Status: "pending"}, 1)
	require.Error(t, err)
	require.FileExists(t, filepath.Join(filepath.Dir(head), "runs", "first.json"))
	require.NoError(t, os.Remove(head))
	require.NoError(t, os.Rename(head+".original", head))

	// 2. The run that reached disk still holds the only slot, live and after reopening.
	_, reservation, err := r.Reserve(ctx, "account", Run{ID: "second", Status: "pending"}, 1)
	require.NoError(t, err)
	require.Equal(t, ReservationFull, reservation)
	rows, err := openDriverRepo(t, "file", dir).List(ctx, "account", 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "first", rows[0].ID)

	// 3. Sequences stay unique once the slot frees up.
	_, err = r.Settle(ctx, "account", "first", "completed", "")
	require.NoError(t, err)
	_, reservation, err = r.Reserve(ctx, "account", Run{ID: "second", Status: "pending"}, 1)
	require.NoError(t, err)
	require.Equal(t, ReservationCreated, reservation)
	rows, err = r.List(ctx, "account", 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.NotEqual(t, rows[0].Sequence, rows[1].Sequence)
}

// dropMongoClient removes a test account and its legacy ledger, so its active runs and old terminal rows do not
// change what later tests in the shared database see from ActiveClients and Prune.
func dropMongoClient(m *mongoAdmissions, clientID string) {
	ctx := context.Background()
	_, _ = m.runs.DeleteMany(ctx, bson.M{"client_id": clientID})
	_, _ = m.heads.DeleteOne(ctx, bson.M{"_id": clientID})
	_, _ = m.migrations.DeleteOne(ctx, bson.M{"_id": clientID})
	_, _ = m.collection.DeleteMany(ctx, bson.M{"$or": []bson.M{{"scope": "ledger_" + clientID}, {"_id": "ledger_" + clientID + "/head"}}})
}

// A migrator that read the legacy ledger before another one published the head must not
// bring back a run released after that, or the active count no longer matches the rows.
func TestMongoAdmissionLateMigratorCannotRestoreReleasedRun(t *testing.T) {
	ctx := context.Background()
	r := openDriverRepo(t, "mongodb", t.TempDir())
	m := r.(*repository).admissions.(*mongoAdmissions)
	clientID := "late-" + uuid.NewString()
	t.Cleanup(func() { dropMongoClient(m, clientID) })
	createdAt := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	legacy := NewLedger()
	legacy.Runs["run-a"] = Run{ID: "run-a", Fingerprint: "fp-a", DefinitionID: "main", Version: 1, Sequence: 1, Status: "pending", CreatedAt: createdAt}
	ok, err := r.Swap(ctx, "ledger_"+clientID, -1, legacy)
	require.NoError(t, err)
	require.True(t, ok)

	// The slow migrator reads the ledger first.
	runs, active, nextSeq, err := m.legacyAccountState(ctx, clientID)
	require.NoError(t, err)
	// Another migrator finishes, then the unattempted reservation is released.
	_, found, err := r.Get(ctx, clientID, "run-a")
	require.NoError(t, err)
	require.True(t, found)
	released, err := r.ReleaseUnattempted(ctx, clientID, "run-a", createdAt)
	require.NoError(t, err)
	require.True(t, released)
	// The slow migrator now writes its old copy.
	require.NoError(t, m.importLegacy(ctx, clientID, runs, active, nextSeq))

	_, found, err = r.Get(ctx, clientID, "run-a")
	require.NoError(t, err)
	require.False(t, found, "a released run came back")
	_, res, err := r.Reserve(ctx, clientID, Run{ID: "run-b", Fingerprint: "fp-b", DefinitionID: "main", Version: 1, Status: "pending"}, 1)
	require.NoError(t, err)
	require.Equal(t, ReservationCreated, res)
}

// Replicas that migrate the same large legacy ledger at once converge on one complete copy.
func TestMongoAdmissionConcurrentMigratorsConverge(t *testing.T) {
	ctx := context.Background()
	openRepo := driverRepoOpener(t, "mongodb")
	repos := []Repository{openRepo(t.TempDir()), openRepo(t.TempDir())}
	clientID := "concurrent-" + uuid.NewString()
	t.Cleanup(func() { dropMongoClient(repos[0].(*repository).admissions.(*mongoAdmissions), clientID) })
	legacy := NewLedger()
	active := 0
	for i := 0; i < 2500; i++ {
		status := "completed"
		if i%5 == 0 {
			status, active = "running", active+1
		}
		id := fmt.Sprintf("run-%04d", i)
		legacy.Runs[id] = Run{ID: id, Fingerprint: "fp", DefinitionID: "main", Version: 1, Sequence: int64(i + 1), Status: status, TemporalRunID: "tr", CreatedAt: time.Now().UTC().Add(-time.Hour)}
	}
	ok, err := repos[0].Swap(ctx, "ledger_"+clientID, -1, legacy)
	require.NoError(t, err)
	require.True(t, ok)

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(r Repository) {
			defer wg.Done()
			_, _, err := r.Get(ctx, clientID, "run-0000")
			errs <- err
		}(repos[i%2])
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	m := repos[0].(*repository).admissions.(*mongoAdmissions)
	rows, err := m.runs.CountDocuments(ctx, bson.M{"client_id": clientID})
	require.NoError(t, err)
	require.Equal(t, int64(2500), rows)
	var head mongoHeadDoc
	require.NoError(t, m.heads.FindOne(ctx, bson.M{"_id": clientID}).Decode(&head))
	require.Equal(t, active, head.Active)
	require.Equal(t, int64(2501), head.NextSequence)
}

func TestAdmissionLegacyRateMigration(t *testing.T) {
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		t.Run(driver, func(t *testing.T) {
			r := openDriverRepo(t, driver, t.TempDir())
			ctx := t.Context()
			minute := time.Now().Unix() / 60

			// Case 1: Hit after Get with an exhausted legacy bucket rejects request 6 and resets next minute.
			idAfter := "rate-after-" + uuid.NewString()
			seed := NewLedger()
			seed.Minute = minute
			seed.Requests = 5
			ok, err := r.Swap(ctx, "ledger_rate-"+idAfter, -1, seed)
			require.NoError(t, err)
			require.True(t, ok)
			_, _, err = r.Get(ctx, idAfter, "test-run")
			require.NoError(t, err)
			allowed, err := r.Hit(ctx, idAfter, minute, 5)
			require.NoError(t, err)
			require.False(t, allowed, "request 6 in the same UTC minute must be denied")
			allowed, err = r.Hit(ctx, idAfter, minute+1, 5)
			require.NoError(t, err)
			require.True(t, allowed, "next UTC minute must reset the bucket")

			// Case 2: Hit before any Get/Reserve still imports the legacy bucket atomically.
			idBefore := "rate-before-" + uuid.NewString()
			ok, err = r.Swap(ctx, "ledger_rate-"+idBefore, -1, seed)
			require.NoError(t, err)
			require.True(t, ok)
			allowed, err = r.Hit(ctx, idBefore, minute, 5)
			require.NoError(t, err)
			require.False(t, allowed)

			// Case 3: Concurrent first hits against a partially used bucket (3/5) allow exactly 2.
			idConc := "rate-conc-" + uuid.NewString()
			partial := NewLedger()
			partial.Minute = minute
			partial.Requests = 3
			ok, err = r.Swap(ctx, "ledger_rate-"+idConc, -1, partial)
			require.NoError(t, err)
			require.True(t, ok)

			const workers = 16
			start := make(chan struct{})
			var wg sync.WaitGroup
			var allowedCount atomic.Int32
			errs := make(chan error, workers)
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					got, hErr := r.Hit(ctx, idConc, minute, 5)
					if hErr != nil {
						errs <- hErr
						return
					}
					if got {
						allowedCount.Add(1)
					}
				}()
			}
			close(start)
			wg.Wait()
			close(errs)
			for hErr := range errs {
				require.NoError(t, hErr)
			}
			require.Equal(t, int32(2), allowedCount.Load())
		})
	}
}

func TestFileAdmissionInterruptedPruneCleansPayload(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	r := openDriverRepo(t, "file", dir)
	_, _, err := r.Reserve(ctx, "sample", Run{ID: "a", Status: "completed"}, 10)
	require.NoError(t, err)
	_, err = r.Swap(ctx, "payload_a", -1, map[string]string{"input": "sample"})
	require.NoError(t, err)
	require.NoError(t, r.Close(ctx))

	// Simulate an interrupted prune where tombstone exists and run file was removed before payload unlink.
	acc := filepath.Join(dir, "_consumers", "admission", "sample")
	require.NoError(t, os.MkdirAll(filepath.Join(acc, "pruned"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(acc, "pruned", "a"), nil, 0600))
	require.NoError(t, os.Remove(filepath.Join(acc, "runs", "a.json")))

	fresh := openDriverRepo(t, "file", dir)
	_, err = fresh.Prune(ctx, time.Now().Add(time.Hour), 100)
	require.NoError(t, err)
	var payload map[string]string
	_, err = fresh.Read(ctx, "payload_a", &payload)
	require.ErrorIs(t, err, ErrNotFound, "retention recovery must remove orphaned payload")

	// Tombstone protection must remain intact after recovery.
	_, res, err := fresh.Reserve(ctx, "sample", Run{ID: "a", Status: "pending"}, 10)
	require.NoError(t, err)
	require.Equal(t, ReservationExpired, res)

	// Cut B: tombstone written before either payload_b.json or runs/b.json was removed.
	_, _, err = fresh.Reserve(ctx, "sample", Run{ID: "b", Status: "completed"}, 10)
	require.NoError(t, err)
	_, err = fresh.Swap(ctx, "payload_b", -1, map[string]string{"input": "b"})
	require.NoError(t, err)
	require.NoError(t, fresh.Close(ctx))
	require.NoError(t, os.WriteFile(filepath.Join(acc, "pruned", "b"), nil, 0600))

	fenced := openDriverRepo(t, "file", dir)
	_, found, err := fenced.Get(ctx, "sample", "b")
	require.NoError(t, err)
	require.False(t, found, "tombstone must fence surviving run file immediately on reopen")
	_, res, err = fenced.Reserve(ctx, "sample", Run{ID: "b", Status: "pending"}, 10)
	require.NoError(t, err)
	require.Equal(t, ReservationExpired, res)
	_, err = fenced.Prune(ctx, time.Now().Add(time.Hour), 100)
	require.NoError(t, err)
	_, err = fenced.Read(ctx, "payload_b", &payload)
	require.ErrorIs(t, err, ErrNotFound)
	_, statErr := os.Stat(filepath.Join(acc, "runs", "b.json"))
	require.True(t, os.IsNotExist(statErr), "interrupted prune must also unlink surviving run file")
}

func TestFileAdmissionLiveCacheAfterUnlinkFailure(t *testing.T) {
	t.Run("payload_unlink_failure_updates_live_cache_and_retries_cleanup", func(t *testing.T) {
		ctx := t.Context()
		dir := t.TempDir()
		repo := openDriverRepo(t, "file", dir)
		_, _, err := repo.Reserve(ctx, "sample", Run{ID: "a", Status: "completed"}, 10)
		require.NoError(t, err)
		payload := filepath.Join(dir, "_consumers", "payload_a.json")
		fixture := filepath.Join(payload, "fixture")
		require.NoError(t, os.MkdirAll(payload, 0700))
		require.NoError(t, os.WriteFile(fixture, nil, 0600))

		_, err = repo.Prune(ctx, time.Now().Add(time.Hour), 100)
		require.Error(t, err)
		marker := filepath.Join(dir, "_consumers", "admission", "sample", "pruned", "a")
		runFile := filepath.Join(dir, "_consumers", "admission", "sample", "runs", "a.json")
		require.FileExists(t, marker)

		// Live cache must immediately observe the durable prune marker without reopening.
		expired, err := repo.IsPruned(ctx, "sample", "a")
		require.NoError(t, err)
		_, found, err := repo.Get(ctx, "sample", "a")
		require.NoError(t, err)
		require.True(t, expired)
		require.False(t, found)
		_, res, err := repo.Reserve(ctx, "sample", Run{ID: "a", Status: "pending"}, 10)
		require.NoError(t, err)
		require.Equal(t, ReservationExpired, res)

		// Retrying while the obstruction remains must still surface the cleanup error.
		_, err = repo.Prune(ctx, time.Now().Add(time.Hour), 100)
		require.Error(t, err)

		// Clearing the obstruction lets a later prune remove both the payload and leftover run file.
		require.NoError(t, os.Remove(fixture))
		_, err = repo.Prune(ctx, time.Now().Add(time.Hour), 100)
		require.NoError(t, err)
		_, statErr := os.Stat(payload)
		require.True(t, os.IsNotExist(statErr), "retry prune must remove leftover payload entry")
		_, statErr = os.Stat(runFile)
		require.True(t, os.IsNotExist(statErr), "retry prune must remove leftover run file")
		require.FileExists(t, marker)
	})

	t.Run("run_unlink_failure_updates_live_cache_and_retries_cleanup", func(t *testing.T) {
		ctx := t.Context()
		dir := t.TempDir()
		repo := openDriverRepo(t, "file", dir)
		_, _, err := repo.Reserve(ctx, "sample", Run{ID: "b", Status: "completed"}, 10)
		require.NoError(t, err)
		_, err = repo.Swap(ctx, "payload_b", -1, map[string]string{"input": "b"})
		require.NoError(t, err)

		runPath := filepath.Join(dir, "_consumers", "admission", "sample", "runs", "b.json")
		require.NoError(t, os.Remove(runPath))
		require.NoError(t, os.MkdirAll(runPath, 0700))
		fixture := filepath.Join(runPath, "fixture")
		require.NoError(t, os.WriteFile(fixture, nil, 0600))

		_, err = repo.Prune(ctx, time.Now().Add(time.Hour), 100)
		require.Error(t, err)
		marker := filepath.Join(dir, "_consumers", "admission", "sample", "pruned", "b")
		require.FileExists(t, marker)

		expired, err := repo.IsPruned(ctx, "sample", "b")
		require.NoError(t, err)
		_, found, err := repo.Get(ctx, "sample", "b")
		require.NoError(t, err)
		require.True(t, expired)
		require.False(t, found)

		// Payload was already removed before the run-file unlink failed.
		var payload map[string]string
		_, err = repo.Read(ctx, "payload_b", &payload)
		require.ErrorIs(t, err, ErrNotFound)

		// Retrying while obstructed still errors; clearing obstruction removes the leftover run entry.
		_, err = repo.Prune(ctx, time.Now().Add(time.Hour), 100)
		require.Error(t, err)
		require.NoError(t, os.Remove(fixture))
		_, err = repo.Prune(ctx, time.Now().Add(time.Hour), 100)
		require.NoError(t, err)
		_, statErr := os.Stat(runPath)
		require.True(t, os.IsNotExist(statErr), "retry prune must remove leftover run entry")
		require.FileExists(t, marker)
	})
}

func TestFileAdmissionPruneContinuesPastStuckPayload(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	r := openDriverRepo(t, "file", dir)
	// 1. A payload that cannot be removed (a non-empty directory) fails the first prune after its tombstone.
	_, _, err := r.Reserve(ctx, "first-account", Run{ID: "first-run", Status: "completed"}, 1)
	require.NoError(t, err)
	stuck := filepath.Join(dir, "_consumers", "payload_first-run.json")
	require.NoError(t, os.Mkdir(stuck, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(stuck, "obstruction"), nil, 0600))
	cutoff := time.Now().Add(time.Hour)
	_, err = r.Prune(ctx, cutoff, 100)
	require.Error(t, err)
	marked, err := r.IsPruned(ctx, "first-account", "first-run")
	require.NoError(t, err)
	require.True(t, marked)

	// 2. Later passes still prune other accounts, live and after reopening, and keep reporting the stuck file.
	_, _, err = r.Reserve(ctx, "other-account", Run{ID: "other-run", Status: "completed"}, 1)
	require.NoError(t, err)
	_, _, err = r.Reserve(ctx, "third-account", Run{ID: "third-run", Status: "completed"}, 1)
	require.NoError(t, err)
	count, err := r.Prune(ctx, cutoff, 100)
	require.Error(t, err)
	require.Equal(t, 2, count)
	reopened := openDriverRepo(t, "file", dir)
	count, err = reopened.Prune(ctx, cutoff, 100)
	require.Error(t, err)
	require.Zero(t, count)
	for _, repo := range []Repository{r, reopened} {
		for account, run := range map[string]string{"other-account": "other-run", "third-account": "third-run"} {
			marked, err := repo.IsPruned(ctx, account, run)
			require.NoError(t, err)
			require.True(t, marked, account)
		}
	}

	// 3. Once the obstruction is gone, the next pass cleans the leftover payload and succeeds.
	require.NoError(t, os.RemoveAll(stuck))
	_, err = r.Prune(ctx, cutoff, 100)
	require.NoError(t, err)
	require.NoFileExists(t, stuck)
}

func TestFileAdmissionPruneSkipsBrokenAccount(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	r := openDriverRepo(t, "file", dir)
	consumers := filepath.Join(dir, "_consumers")
	for _, id := range []string{"good-run", "shared-run"} {
		_, _, err := r.Reserve(ctx, "good-account", Run{ID: id, Status: "completed"}, 2)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(consumers, "payload_"+id+".json"), []byte("{}"), 0600))
	}
	// A corrupt run file makes one account fail to load. It still lists shared-run.
	brokenRuns := filepath.Join(consumers, "admission", "broken-account", "runs")
	require.NoError(t, os.MkdirAll(brokenRuns, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(brokenRuns, "shared-run.json"), []byte("{"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(consumers, "admission", "broken-account", "head.json"), []byte("{}"), 0600))

	// The healthy account is pruned in full; only the payload the broken account lists stays.
	count, err := openDriverRepo(t, "file", dir).Prune(ctx, time.Now().Add(time.Hour), 100)
	require.Error(t, err)
	require.Equal(t, 2, count)
	for _, id := range []string{"good-run", "shared-run"} {
		require.NoFileExists(t, filepath.Join(consumers, "admission", "good-account", "runs", id+".json"))
	}
	require.NoFileExists(t, filepath.Join(consumers, "payload_good-run.json"))
	require.FileExists(t, filepath.Join(consumers, "payload_shared-run.json"))

	// Once the broken account loads again, the orphan pass removes the payload it no longer lists.
	require.NoError(t, os.Remove(filepath.Join(brokenRuns, "shared-run.json")))
	_, err = openDriverRepo(t, "file", dir).Prune(ctx, time.Now().Add(time.Hour), 100)
	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(consumers, "payload_shared-run.json"))
}

// When even a broken account's run IDs are unknown, a pass deletes no shared file.
func TestFileAdmissionPruneKeepsFilesWhenBrokenAccountIsUnlisted(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	r := openDriverRepo(t, "file", dir)
	consumers := filepath.Join(dir, "_consumers")
	_, _, err := r.Reserve(ctx, "good-account", Run{ID: "good-run", Status: "completed"}, 1)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(consumers, "payload_good-run.json"), []byte("{}"), 0600))
	// A runs path that is a file cannot be listed.
	brokenDir := filepath.Join(consumers, "admission", "broken-account")
	require.NoError(t, os.MkdirAll(brokenDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(brokenDir, "runs"), nil, 0600))

	_, err = openDriverRepo(t, "file", dir).Prune(ctx, time.Now().Add(time.Hour), 100)
	require.Error(t, err)
	marked, err := openDriverRepo(t, "file", dir).IsPruned(ctx, "good-account", "good-run")
	require.NoError(t, err)
	require.True(t, marked)
	require.FileExists(t, filepath.Join(consumers, "payload_good-run.json"))

	// After the broken account is repaired, the orphan pass cleans the payload and run file.
	require.NoError(t, os.Remove(filepath.Join(brokenDir, "runs")))
	_, err = openDriverRepo(t, "file", dir).Prune(ctx, time.Now().Add(time.Hour), 100)
	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(consumers, "payload_good-run.json"))
	require.NoFileExists(t, filepath.Join(consumers, "admission", "good-account", "runs", "good-run.json"))
}

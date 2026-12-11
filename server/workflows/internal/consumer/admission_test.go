package consumer

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func openDriverRepo(t *testing.T, driver, dir string) Repository {
	t.Helper()
	connection := ""
	if driver != "file" {
		connection = os.Getenv("RUNLOOM_TEST_" + map[string]string{"postgres": "POSTGRES", "mongodb": "MONGODB"}[driver] + "_URL")
		if connection == "" {
			t.Skip("database integration not configured")
		}
	}
	repo, err := Open(context.Background(), driver, connection, "runloom_consumer_tests", dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = repo.Close(context.Background()) })
	return repo
}

func TestAdmissionConformance(t *testing.T) {
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			r := openDriverRepo(t, driver, dir)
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
			r6, res, err := r.Reserve(ctx, clientID, Run{ID: "run-slot-6", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 5)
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

			// 8. Prune removes terminal runs and their payload_<id>, leaves active runs, and preserves monotonic sequences.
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
			var payload map[string]string
			_, err = r.Read(ctx, "payload_"+listed[0].ID, &payload)
			require.ErrorIs(t, err, ErrNotFound)

			// Active run and its payload remain intact.
			_, found, err = r.Get(ctx, clientID, r6.ID)
			require.NoError(t, err)
			require.True(t, found)
			_, err = r.Read(ctx, "payload_"+r6.ID, &payload)
			require.NoError(t, err)
			require.Equal(t, "active", payload["v"])

			// Next sequence strictly exceeds prior max (7, never reuses 1).
			r7, res, err := r.Reserve(ctx, clientID, Run{ID: "run-after-prune", Fingerprint: "fp", DefinitionID: "main", Version: 1, Status: "pending"}, 10)
			require.NoError(t, err)
			require.Equal(t, ReservationCreated, res)
			require.Equal(t, int64(7), r7.Sequence)

			// 9. Reopen verifies durability on disk / database.
			reopened := openDriverRepo(t, driver, dir)
			afterReopen, found, err := reopened.Get(ctx, clientID, r7.ID)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, r7.Sequence, afterReopen.Sequence)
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
}

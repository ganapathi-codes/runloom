package consumer

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

func BenchmarkAdmission(b *testing.B) {
	for _, driver := range []string{"file", "postgres", "mongodb"} {
		b.Run(driver, func(b *testing.B) {
			connection := ""
			if driver != "file" {
				connection = os.Getenv("RUNLOOM_TEST_" + map[string]string{"postgres": "POSTGRES", "mongodb": "MONGODB"}[driver] + "_URL")
				if connection == "" {
					b.Skip("database integration not configured")
				}
			}
			for _, size := range []struct {
				name  string
				count int
			}{{"1k", 1000}, {"10k", 10000}, {"30k", 30000}} {
				b.Run(size.name, func(b *testing.B) {
					ctx := context.Background()
					repo, err := Open(ctx, driver, connection, "runloom_consumer_bench", b.TempDir())
					if err != nil {
						b.Fatal(err)
					}
					defer repo.Close(ctx)
					clientID := "bench-" + uuid.NewString()
					for i := 0; i < size.count; i++ {
						_, res, err := repo.Reserve(ctx, clientID, Run{
							ID:           fmt.Sprintf("seed-%06d", i),
							KeyHash:      "kh",
							Fingerprint:  "fp",
							DefinitionID: "main",
							Version:      1,
							Status:       "running",
							CreatedAt:    time.Now().UTC(),
						}, MaxConcurrentRunsLimit+10000)
						if err != nil || res != ReservationCreated {
							b.Fatalf("seed %d failed: res=%v err=%v", i, res, err)
						}
					}
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						runID := fmt.Sprintf("op-%06d", i)
						_, res, err := repo.Reserve(ctx, clientID, Run{
							ID:           runID,
							KeyHash:      "kh",
							Fingerprint:  "fp",
							DefinitionID: "main",
							Version:      1,
							Status:       "pending",
							CreatedAt:    time.Now().UTC(),
						}, MaxConcurrentRunsLimit+size.count+b.N)
						if err != nil || res != ReservationCreated {
							b.Fatalf("reserve failed: res=%v err=%v", res, err)
						}
						if _, err := repo.Settle(ctx, clientID, runID, "completed", "tr-1"); err != nil {
							b.Fatalf("settle failed: %v", err)
						}
					}
				})
			}
		})
	}
}

package sqlite

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// measured skips a test that only prints numbers, unless they are asked for.
func measured(t *testing.T) {
	if os.Getenv("BOTCORE_TEST_MEASURE") == "" {
		t.Skip("set BOTCORE_TEST_MEASURE=1 to measure")
	}
}

// What one look for work costs while 100,000 threads are ready:
//
//	BOTCORE_TEST_MEASURE=1 go test ./internal/data/store/sqlite -run TestMeasureReady -v
func TestMeasureReady(t *testing.T) {
	measured(t)
	const threads = 100_000
	for _, tenants := range []int{1, 1000, threads} {
		ctx := t.Context()
		s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
		if _, err := s.write.ExecContext(ctx, fmt.Sprintf(`
			WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %[1]d)
			INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, next_turn, created_at, ready_at)
				SELECT i, i, 'tenant' || (i %% %[2]d), 'tenant' || (i %% %[2]d) || '/', 'r', '{}', 2, 0, i FROM n;
			INSERT INTO turns (id, thread_id, tenant, root_id, n, input, created_at) SELECT id, id, tenant, root_id, 1, '[]', 0 FROM threads`,
			threads, tenants)); err != nil {
			t.Fatal(err)
		}
		const looks = 20
		start := time.Now()
		for range looks {
			if w, err := s.Ready(ctx, []store.RuntimeVersion{{Name: "r"}}, nil, 64, 4); err != nil || len(w) == 0 {
				t.Fatal(len(w), err)
			}
		}
		t.Logf("%d tenants: one look takes %v on average", tenants, time.Since(start)/looks)
	}
}

// BenchmarkWrite is how many turns a store takes from 8 callers, while nobody
// else uses the file:
//
//	go test ./internal/data/store/sqlite -run '^$' -bench Write -benchtime 5s
func BenchmarkWrite(b *testing.B) {
	ctx := b.Context()
	s, err := open(ctx, filepath.Join(b.TempDir(), "botcore.db"), true, time.Second)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	if _, err := schema.MigrateSQLite(ctx, s.DB()); err != nil {
		b.Fatal(err)
	}
	threads := make(chan string, 8)
	for range cap(threads) {
		th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			b.Fatal(err)
		}
		threads <- th.ID
	}
	b.SetParallelism(2) // times 4 processors
	b.RunParallel(func(pb *testing.PB) {
		thread := <-threads
		for pb.Next() {
			if _, _, err := s.Submit(ctx, thread, store.Submission{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "writes/s")
}

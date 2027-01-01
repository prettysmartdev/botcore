package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// movedLog is a database with two threads that have an event each.
type movedLog struct {
	*testing.T
	db      *dbtest.DB
	threads []model.Lease
}

func newMovedLog(t *testing.T) *movedLog {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	m := &movedLog{T: t, db: db}
	for _, typ := range []string{"a", "b"} {
		th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := db.Store.Submit(ctx, th.ID, store.Submission{}); err != nil {
			t.Fatal(err)
		}
		l, err := db.Store.Claim(ctx, th.ID, "w", time.Minute)
		if err != nil || l == nil {
			t.Fatal(l, err)
		}
		m.threads = append(m.threads, *l)
		m.add(len(m.threads)-1, typ)
	}
	return m
}

func (m *movedLog) add(thread int, typ string) {
	m.Helper()
	if err := m.db.Store.Fenced(m.Context(), m.threads[thread], func(f store.Fenced) error {
		_, err := f.Append(m.Context(), "", "", model.NewEvent{Type: typ})
		return err
	}); err != nil {
		m.Fatal(err)
	}
}

// noted reads a page as the engine does: it has the store write down that the
// database has another history, and then reads again. restored says what changed, if
// that raised the generation.
func noted(ctx context.Context, st store.Feeds, read func() (store.Page, error)) (p store.Page, restored string, err error) {
	for {
		p, err := read()
		var c *store.HistoryChanged
		if !errors.As(err, &c) || c.Noted {
			return p, restored, err
		}
		raised, err := st.NoteHistory(ctx, c)
		if err != nil {
			return p, restored, err
		}
		if raised {
			restored = fmt.Sprintf("from (%s) to (%s)", c.Was, c.Is)
		}
	}
}

// reads are the ways to read a feed.
func reads(ctx context.Context, st store.Feeds) map[string]func() (store.Page, error) {
	return map[string]func() (store.Page, error){
		"Tail": func() (store.Page, error) { return st.Tail(ctx, model.Position{}, 10) },
		"Feed": func() (store.Page, error) {
			return st.Feed(ctx, model.Selector{Under: model.Scope{"acme"}}, model.Position{}, 10)
		},
	}
}

func (m *movedLog) refused(when string) {
	m.Helper()
	for name, read := range reads(m.Context(), m.db.Store) {
		var c *store.HistoryChanged
		if _, restored, err := noted(m.Context(), m.db.Store, read); !errors.As(err, &c) || !c.Moved || restored != "" {
			m.Fatalf("%s %s: %v, %q; want it to say that the log was moved", name, when, err, restored)
		}
	}
}

// raised raises the generation, adds two events and wants all in that order.
func (m *movedLog) raised(want ...string) {
	m.Helper()
	if _, err := m.db.Store.RaiseGeneration(m.Context()); err != nil {
		m.Fatal(err)
	}
	m.add(1, "y")
	m.add(0, "z")
	want = append(want, "y", "z")
	var got []string
	for deadline := time.Now().Add(time.Minute); len(got) < len(want) && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		p, err := m.db.Store.Tail(m.Context(), model.Position{}, 10)
		if err != nil {
			m.Fatal(err)
		}
		got = nil
		for _, e := range p.Events {
			got = append(got, e.Type)
		}
	}
	if !slices.Equal(got, want) {
		m.Fatalf("events %v; want %v", got, want)
	}
}

// A dump that is restored into another cluster has positions that this one's
// transaction ids are far behind. That is noticed also where the cluster's name
// can't be read, and stays so when the ids have come past those positions.
// Raising the generation puts it right: new events come after the old ones.
func TestFeedBehindItsLog(t *testing.T) {
	m := newMovedLog(t)
	var next int64
	m.db.Row(t, []any{&next}, `SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint`)
	m.db.Exec(t, `UPDATE events SET pos = $1 + CASE type WHEN 'a' THEN 0 ELSE 1 END`, next+200)
	m.db.Exec(t, `UPDATE threads SET log_pos = $1`, next+201)
	m.refused("while the ids are behind")
	for now := next; now <= next+201; {
		m.db.Row(t, []any{&now}, `SELECT pg_current_xact_id()::text::bigint`)
	}
	m.refused("when the ids have come past the log")
	m.raised("a", "b")
}

// The ids of another cluster can also be ahead of the log and behind cursors
// that are out there. Its name tells.
func TestFeedInAnotherCluster(t *testing.T) {
	m := newMovedLog(t)
	var name string
	m.db.Row(t, []any{&name}, `SELECT coalesce(cluster, '') FROM feed`)
	if name == "" {
		t.Skip("this role can't read the cluster's name")
	}
	m.db.Exec(t, `UPDATE feed SET cluster = '1'`)
	m.refused("after the move")
	m.add(0, "c") // work goes on
	m.refused("after another event")
	m.raised("a", "b", "c")
}

// Reading a feed changes nothing, whatever it finds: here it is not even allowed to.
func TestFeedReadsWriteNothing(t *testing.T) {
	ahead := `UPDATE events SET pos = pos + 1000000`
	for name, c := range map[string]struct {
		change string
		moved  bool
	}{
		"as before":                   {change: `UPDATE feed SET deletes = deletes`},
		"restored":                    {change: `UPDATE feed SET database = 0`},
		"in another cluster":          {change: `UPDATE feed SET cluster = '1'`, moved: true},
		"in a cluster without a name": {change: ahead, moved: true},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMovedLog(t)
			ctx := t.Context()
			m.db.Exec(t, c.change)
			cfg := m.db.Pool().Config()
			cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			reader := postgres.New(pool)
			defer reader.Close()
			row := func() (s string) {
				m.db.Row(t, []any{&s}, `SELECT feed::text || xmin::text FROM feed`)
				return s
			}

			before := row()
			for how, read := range reads(ctx, reader) {
				for range 2 {
					p, err := read()
					var is *store.HistoryChanged
					switch {
					case name == "as before":
						if err != nil || len(p.Events) != 2 {
							t.Errorf("%s: %d events, %v; want 2", how, len(p.Events), err)
						}
					case !errors.As(err, &is) || is.Moved != c.moved || is.Noted || len(p.Events) != 0 || p.Generation != 0:
						t.Errorf("%s: %+v, %v; want no page, and HistoryChanged with moved %v", how, p, err, c.moved)
					}
				}
			}
			if after := row(); after != before {
				t.Errorf("the row in feed was %s and is %s after reads", before, after)
			}
			if name == "as before" {
				return
			}

			// Once it is noted, a log that was moved stays so, and every other one can
			// be read again.
			for how, read := range reads(ctx, m.db.Store) {
				p, _, err := noted(ctx, m.db.Store, read)
				var is *store.HistoryChanged
				if c.moved {
					if !errors.As(err, &is) || !is.Moved || !is.Noted {
						t.Errorf("%s once it is noted: %v; want HistoryChanged that is noted", how, err)
					}
				} else if err != nil || len(p.Events) != 2 {
					t.Errorf("%s once it is noted: %d events, %v; want 2", how, len(p.Events), err)
				}
			}
		})
	}
}

// What was seen as a restore doesn't raise the generation of a log that turns out
// to be in another cluster: only an operator does that.
func TestNoRaiseInAnotherCluster(t *testing.T) {
	m := newMovedLog(t)
	c := &store.HistoryChanged{Generation: m.all(2).Generation}
	for _, change := range []string{`UPDATE feed SET database = 0, cluster = '1'`, `UPDATE feed SET cluster = (SELECT cluster FROM botcore_history('events')), moved = true`} {
		m.db.Exec(t, change)
		if raised, err := m.db.Store.NoteHistory(t.Context(), c); err != nil || raised {
			t.Errorf("%s: raised %v, %v; want it left to the operator", change, raised, err)
		}
		m.refused("after " + change)
	}
}

// After a promotion every instance finds the new history at about the same time. The
// generation is raised once, by one of them, so readers load their threads again once.
func TestOneOfManyRaisesTheGeneration(t *testing.T) {
	m := newMovedLog(t)
	var instances []*postgres.Store
	for range 6 {
		pool, err := pgxpool.NewWithConfig(t.Context(), m.db.Pool().Config())
		if err != nil {
			t.Fatal(err)
		}
		st := postgres.New(pool)
		t.Cleanup(st.Close)
		instances = append(instances, st)
	}
	for range 5 {
		before := m.all(2).Generation
		m.db.Exec(t, `UPDATE feed SET database = 0`)
		pages, raised, errs := make([]store.Page, len(instances)), make([]string, len(instances)), make([]error, len(instances))
		start := make(chan struct{})
		var wg, seen sync.WaitGroup
		seen.Add(len(instances))
		for i, st := range instances {
			wg.Go(func() {
				read := func() (store.Page, error) { return st.Tail(t.Context(), model.Position{}, 10) }
				// All have seen the change before one of them does something about it.
				first, err := read()
				seen.Done()
				<-start
				used := false
				pages[i], raised[i], errs[i] = noted(t.Context(), st, func() (store.Page, error) {
					if !used {
						used = true
						return first, err
					}
					return read()
				})
			})
		}
		seen.Wait()
		close(start)
		wg.Wait()
		times := 0
		for i := range instances {
			if errs[i] != nil || len(pages[i].Events) != 2 {
				t.Fatalf("instance %d: %d events, %v; want 2", i, len(pages[i].Events), errs[i])
			}
			if raised[i] != "" {
				times++
			}
			if g := pages[i].Generation; g <= before || g != pages[0].Generation {
				t.Errorf("instance %d has the generation %d and the first %d; it was %d", i, g, pages[0].Generation, before)
			}
		}
		if times != 1 {
			t.Errorf("%d instances raised the generation; want 1", times)
		}
	}
}

// Postgres compiles a query that it expects to be expensive (jit_above_cost), and that
// takes some hundred milliseconds. So a page of the feed must look as cheap as it is, also
// while Postgres knows nothing about the events yet, as after a restore.
func TestFeedPagesLookCheap(t *testing.T) {
	const threads, events = 300, 100
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, `ALTER TABLE events SET (autovacuum_enabled = false)`)
	db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, log_pos)
		SELECT id, id, 't', 't/u/', 'r', 1 FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, $1::int)) s`, threads)
	if err := pgx.BeginFunc(ctx, db.Pool(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, postgres.LockAppend); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO events (thread_id, seq, tenant, type, pos)
			SELECT id, n, 't', 'x', 1 FROM threads, generate_series(1, $1::int) n`, events)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var limit float64
	db.Row(t, []any{&limit}, `SELECT setting::float FROM pg_settings WHERE name = 'jit_above_cost'`)
	var few []string
	db.Row(t, []any{&few}, `SELECT array_agg(id::text) FROM (SELECT id FROM threads LIMIT 20) t`)
	start := []any{0, "00000000-0000-0000-0000-000000000000", 0, 1 << 40}
	for _, tc := range []struct {
		what, query string
		args        []any
	}{
		{"the horizon", postgres.HorizonQuery, nil},
		{"a page for all readers", postgres.TailPage, start},
		{"a page of a tenant", postgres.ScopePage, append(start[:4:4], "t", "t/", "t0")},
		{"a page of some threads", postgres.ThreadsPage, append(start[:4:4], few, []string{})},
	} {
		var plan []struct {
			Plan struct {
				Cost float64 `json:"Total Cost"`
			}
		}
		if err := db.Pool().QueryRow(ctx, `EXPLAIN (FORMAT JSON) `+strings.ReplaceAll(tc.query, ":limit", "500"), tc.args...).Scan(&plan); err != nil {
			t.Fatal(tc.what, err)
		}
		t.Logf("%s: %.0f", tc.what, plan[0].Plan.Cost)
		if cost := plan[0].Plan.Cost; cost >= limit {
			t.Errorf("Postgres expects %s to cost %.0f, and would compile it from %.0f on", tc.what, cost, limit)
		}
	}
}

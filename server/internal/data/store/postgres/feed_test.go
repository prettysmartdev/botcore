package postgres_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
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

func (m *movedLog) refused(when string) {
	m.Helper()
	var fix *model.FixError
	if _, err := m.db.Store.Tail(m.Context(), model.Position{}, 10); !errors.As(err, &fix) {
		m.Fatalf("Tail %s: %v; want an error with a fix", when, err)
	}
	if _, err := m.db.Store.Feed(m.Context(), model.Selector{Under: model.Scope{"acme"}}, model.Position{}, 10); !errors.As(err, &fix) {
		m.Fatalf("Feed %s: %v; want an error with a fix", when, err)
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

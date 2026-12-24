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

// A dump that is restored into another cluster has positions that this one's
// transaction ids are far behind. That is noticed, and raising the generation
// puts it right: new events come after the old ones.
func TestFeedAfterAMoveToAnotherCluster(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	s := db.Store
	var threads []model.Lease
	for range 2 {
		th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Submit(ctx, th.ID, store.Submission{}); err != nil {
			t.Fatal(err)
		}
		l, err := s.Claim(ctx, th.ID, "w", time.Minute)
		if err != nil || l == nil {
			t.Fatal(l, err)
		}
		threads = append(threads, *l)
	}
	add := func(l model.Lease, typ string) {
		t.Helper()
		if err := s.Fenced(ctx, l, func(f store.Fenced) error {
			_, err := f.Append(ctx, "", "", model.NewEvent{Type: typ})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	add(threads[0], "a")
	add(threads[1], "b")
	db.Exec(t, `UPDATE events SET pos = pos + 1000000000000`)
	db.Exec(t, `UPDATE threads SET log_pos = log_pos + 1000000000000`)

	var fix *model.FixError
	if _, err := s.Tail(ctx, model.Position{}, 10); !errors.As(err, &fix) {
		t.Fatalf("reading a log from another cluster: %v; want an error with a fix", err)
	}
	if _, err := s.RaiseGeneration(ctx); err != nil {
		t.Fatal(err)
	}
	add(threads[1], "c")
	add(threads[0], "d")
	var got []string
	for deadline := time.Now().Add(time.Minute); len(got) < 4 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		p, err := s.Tail(ctx, model.Position{}, 10)
		if err != nil {
			t.Fatal(err)
		}
		got = nil
		for _, e := range p.Events {
			got = append(got, e.Type)
		}
	}
	if !slices.Equal(got, []string{"a", "b", "c", "d"}) {
		t.Fatalf("events %v; want the old ones and then the new", got)
	}
}

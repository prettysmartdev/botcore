package names

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// table is a store that takes its time.
type table struct {
	mu    sync.Mutex
	ids   map[string]string
	asked [][]string
	slow  time.Duration
	err   error
}

func (s *table) NameIDs(ctx context.Context, _ model.NameKind, names []string, add bool) (map[string]string, error) {
	s.mu.Lock()
	s.asked = append(s.asked, names)
	slow, failed := s.slow, s.err
	s.mu.Unlock()
	select {
	case <-time.After(slow):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if failed != nil {
		return nil, failed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for _, n := range names {
		if _, ok := s.ids[n]; !ok && add {
			s.ids[n] = "new_" + n
		}
		if id, ok := s.ids[n]; ok {
			out[n] = id
		}
	}
	return out, nil
}

func (s *table) queries() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.asked) }

func start(s *table) *IDs { return New(s, slog.New(slog.DiscardHandler)) }

// However many ask at once for however many new names, it is two queries, one after the
// other: that of the first, and that of all who came meanwhile.
func TestNewNamesShareAQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &table{ids: map[string]string{}, slow: 10 * time.Millisecond}
		for i := range 100 {
			s.ids[fmt.Sprint("n", i)] = fmt.Sprint("t_", i)
		}
		ids := start(s)
		var wg sync.WaitGroup
		for i := range 1000 {
			wg.Go(func() {
				if got, want := ids.Tenant(fmt.Sprint("n", i%100)), fmt.Sprint("t_", i%100); got != want {
					t.Errorf("%s, want %s", got, want)
				}
			})
		}
		wg.Wait()
		if n := s.queries(); n > 2 {
			t.Errorf("%d queries", n)
		}
		if n := testing.AllocsPerRun(100, func() { ids.Tenant("n1") }); n != 0 || s.queries() > 2 {
			t.Errorf("a name that is known costs %v allocations, and there were %d queries", n, s.queries())
		}
	})
}

// A database that hangs or is away costs a second at most, and not each call one. What was
// known stays in use, and a name that nobody has is not stored by asking.
func TestWithoutTheDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &table{ids: map[string]string{"a": "t_a"}}
		ids := start(s)
		if a, no := ids.Tenant("a"), ids.Tenant("nobody"); a != "t_a" || no != "" {
			t.Errorf("%q and %q", a, no)
		}
		time.Sleep(fresh + time.Second) // so it asks again
		s.slow = time.Hour
		began := time.Now()
		for range 50 {
			if a, b := ids.Tenant("a"), ids.Tenant("b"); a != "t_a" || b != "" {
				t.Errorf("%q and %q", a, b)
			}
		}
		if took := time.Since(began); took > patience {
			t.Errorf("50 calls waited %v", took)
		}
		s.slow, s.err = 0, errors.New("away")
		time.Sleep(2 * pause)
		if _, err := ids.Load(t.Context(), model.NameTenant, []string{"b"}); err == nil {
			t.Error("Load says nothing")
		}
		// Another database, from a backup.
		s.err, s.ids = nil, map[string]string{"a": "t_z"}
		if a := ids.Tenant("a"); a != "t_z" {
			t.Errorf("after a restore it is still %q", a)
		}
	})
}

func TestLoad(t *testing.T) {
	s := &table{ids: map[string]string{"a": "t_a"}}
	ids := start(s)
	for range 2 {
		got, err := ids.Load(t.Context(), model.NameTenant, []string{"a", "b", "a", "b"})
		if want := map[string]string{"a": "t_a", "b": "new_b"}; err != nil || !maps.Equal(got, want) {
			t.Errorf("%v, %v", got, err)
		}
	}
	if s.queries() != 1 {
		t.Errorf("%d queries", s.queries())
	}
}

// What is remembered has an end, and a name beyond it is right all the same.
func TestMoreThanAreRemembered(t *testing.T) {
	s := &table{ids: map[string]string{}}
	ids := start(s)
	for i := range most + 50 {
		s.ids[fmt.Sprint(i)] = fmt.Sprint("t_", i)
		if got := ids.Tenant(fmt.Sprint(i)); got != fmt.Sprint("t_", i) {
			t.Fatal(got)
		}
	}
	if n := len(ids.tenants.known); n != most {
		t.Errorf("%d names are remembered", n)
	}
}

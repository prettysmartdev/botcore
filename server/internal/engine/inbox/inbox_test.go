package inbox

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// fake has rows by thread. Moving those of the thread "bad" fails.
type fake struct {
	mu   sync.Mutex
	rows map[string]int
}

var errBad = errors.New("bad")

func (f *fake) InboxThreads(_ context.Context, limit int) (out []string, _ error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for thread, n := range f.rows {
		if n > 0 && len(out) < limit {
			out = append(out, thread)
		}
	}
	return out, nil
}

func (f *fake) MoveInbox(_ context.Context, thread string, limit int) ([]store.Submitted, error) {
	if thread == "bad" {
		return nil, errBad
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n := min(limit, f.rows[thread])
	f.rows[thread] -= n
	return make([]store.Submitted, n), nil
}

func (f *fake) PurgeInbox(context.Context, time.Duration) error { return nil }

// A thread that can't be moved doesn't keep the others back.
func TestLook(t *testing.T) {
	f := &fake{rows: map[string]int{"bad": 1, "a": 1, "b": 2*rows + 1, "c": 3}}
	b := New(f, Options{Logger: slog.New(slog.DiscardHandler)})
	var more []bool
	for range 4 {
		m, err := b.Look(t.Context())
		if !errors.Is(err, errBad) {
			t.Fatalf("got the error %v; want %v", err, errBad)
		}
		more = append(more, m)
	}
	if want := []bool{true, true, false, false}; !slices.Equal(more, want) {
		t.Errorf("more is %v; want %v", more, want)
	}
	if f.rows["a"]+f.rows["b"]+f.rows["c"] != 0 || f.rows["bad"] != 1 {
		t.Errorf("left are %v; want only the bad one", f.rows)
	}
}

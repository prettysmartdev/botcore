package engine_test

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// caught is what the log says about a mistake.
const caught = "a mistake in botcore was caught"

// mistaken is a store that panics in the next call of one kind.
type mistaken struct {
	store.Store
	in     string
	left   atomic.Int32
	failed atomic.Int32
	err    error // if set, the call fails with it instead
}

func (s *mistaken) call(name string) {
	if name == s.in && s.left.Add(-1) >= 0 {
		s.failed.Add(1)
		panic("a mistake of the test in " + name)
	}
}

func (s *mistaken) Ready(ctx context.Context, rts []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	s.call("Ready")
	return s.Store.Ready(ctx, rts, runners, limit, perTenant)
}

func (s *mistaken) HeldBy(ctx context.Context, owners []string) (map[string]int, error) {
	if len(owners) == 0 {
		s.call("HeldBy without owners")
	} else {
		s.call("HeldBy")
	}
	return s.Store.HeldBy(ctx, owners)
}

func (s *mistaken) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	s.call("Peek")
	return s.Store.Peek(ctx, thread)
}

func (s *mistaken) Held(ctx context.Context, owner string) (int, error) {
	s.call("Held")
	return s.Store.Held(ctx, owner)
}

func (s *mistaken) Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error) {
	s.call("Claim")
	return s.Store.Claim(ctx, thread, owner, ttl)
}

// FencedTree panics while the transaction is open.
func (s *mistaken) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	if s.err != nil && s.left.Add(-1) >= 0 {
		s.failed.Add(1)
		return s.err
	}
	return s.Store.FencedTree(ctx, l, func(f store.Fenced) error {
		s.call("FencedTree")
		return fn(f)
	})
}

// written is a log that a test reads.
type written struct {
	mu sync.Mutex
	b  strings.Builder
}

func (w *written) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (w *written) lines(text string) (out []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for l := range strings.Lines(w.b.String()) {
		if strings.Contains(l, text) {
			out = append(out, l)
		}
	}
	return out
}

// One look that fails by a mistake in botcore is logged with its thread, and ends
// nothing else. The thread is looked at again, by the one worker that there is, and
// its runner isn't blamed.
func TestMistakeEndsOneLook(t *testing.T) {
	mode, onDriver := modes.Load(t)
	for _, in := range []string{"Peek", "Held", "Claim", "FencedTree", "Ready", "HeldBy", "HeldBy without owners"} {
		t.Run(in, func(t *testing.T) {
			if onDriver {
				modes.Store(t, mode)
			}
			s, log := &mistaken{in: in}, &written{}
			r := newRigOn(t, func(o *engine.Options) { o.Workers = 1; o.Logger = slog.New(slog.NewTextHandler(log, nil)) },
				func(st store.Store) store.Store { s.Store = st; return s })
			rn := r.connect("r1", "agent", "v1", 5)
			s.left.Store(1)
			thread, turn := r.submit("agent")
			a := rn.assignment()
			if a.Turn.ID != turn {
				t.Errorf("got turn %s; want %s", a.Turn.ID, turn)
			}
			rn.finish(a)
			await.Until(t, "the mistake to be in the log", func() bool { return len(log.lines(caught)) > 0 })
			lines := log.lines(caught)
			if len(lines) != 1 || !strings.Contains(lines[0], "a mistake of the test in "+in) {
				t.Errorf("the log says %q; want one line about the mistake", lines)
			}
			if ofThread := !strings.HasPrefix(in, "HeldBy") && in != "Ready"; ofThread && !strings.Contains(lines[0], "thread="+thread) {
				t.Errorf("the log says %q; want the thread %s in it", lines, thread)
			}
			if n := rn.dropped.Load(); n != 0 {
				t.Errorf("the runner was dropped %d times", n)
			}
			// The place, the connection and the locks are free.
			_, turn = r.submit("agent")
			if a := rn.assignment(); a.Turn.ID != turn {
				t.Errorf("got turn %s; want %s", a.Turn.ID, turn)
			}
		})
	}
}

// deafQueue is a driver that panics at each wake.
type deafQueue struct{ driver.Queue }

func (deafQueue) Wake(context.Context, driver.Wake) error { panic("a mistake of the test") }

// What is committed has succeeded, whatever goes wrong when it is announced. The
// sweep finds the thread.
func TestMistakeInAnAnnouncement(t *testing.T) {
	log := &written{}
	r := newRigOn(t, func(o *engine.Options) {
		o.Queue = deafQueue{queuetest.NewThrowaway(t, queuetest.Modes[0])}
		o.Logger = slog.New(slog.NewTextHandler(log, nil))
	}, func(st store.Store) store.Store { return st })
	rn := r.connect("r1", "agent", "v1", 5)
	thread, turn := r.submit("agent")
	if lines := log.lines(caught); len(lines) == 0 || !strings.Contains(lines[0], "thread="+thread) {
		t.Errorf("the log says %q; want the mistake, with the thread", lines)
	}
	if a := rn.assignment(); a.Turn.ID != turn {
		t.Errorf("got turn %s; want %s", a.Turn.ID, turn)
	}
}

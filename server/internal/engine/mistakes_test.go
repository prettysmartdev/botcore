package engine_test

import (
	"context"
	"errors"
	"log/slog"
	"math"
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
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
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

// A thread that can't be handed to a runner goes back at once, and another instance
// can have it. This one tries again after a pause that grows, however long the
// failure stays, and doesn't blame the runner.
func TestHandOverThatFailsAgainAndAgain(t *testing.T) {
	for name, err := range map[string]error{"a mistake": nil, "an error": errors.New("no luck")} {
		t.Run(name, func(t *testing.T) {
			s := &mistaken{in: "FencedTree", err: err}
			r := newRigOn(t, nil, func(st store.Store) store.Store { s.Store = st; return s })
			rn := r.connect("r1", "agent", "v1", 5)
			s.left.Store(math.MaxInt32)
			began := time.Now()
			thread, turn := r.submit("agent")
			await.Until(t, "four tries", func() bool { return s.failed.Load() >= 4 })
			// The pauses are 100, 200 and 400 ms.
			if took := time.Since(began); took < 700*time.Millisecond {
				t.Errorf("four tries took %v; want longer and longer pauses", took)
			}
			await.Until(t, "the thread to be free", func() bool {
				p, err := s.Store.Peek(r.ctx, thread)
				r.ok(err)
				return p.Owner == "" && p.Ready
			})
			if n := rn.dropped.Load(); n != 0 {
				t.Errorf("the runner was dropped %d times", n)
			}
			s.left.Store(0)
			if a := rn.assignment(); a.Turn.ID != turn || a.Attempt != 1 {
				t.Errorf("got %+v; want the first attempt of turn %s", a.Turn, turn)
			}
		})
	}
}

// clumsy is a runner's stream that panics at the first offer, or at every one.
type clumsy struct {
	*runner
	sent   atomic.Int32
	always bool // at every offer
}

func (c *clumsy) Send(ctx context.Context, w model.Work) error {
	if w.Offer != nil && (c.sent.Add(1) == 1 || c.always) {
		panic("a mistake of the test")
	}
	return c.runner.Send(ctx, w)
}

// An offer that couldn't be sent by a mistake goes back at once, and the runner keeps
// its stream.
func TestMistakeInSendingAnOffer(t *testing.T) {
	log := &written{}
	r := newRigOn(t, func(o *engine.Options) { o.Logger = slog.New(slog.NewTextHandler(log, nil)) }, func(st store.Store) store.Store { return st })
	rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100)}
	rn.rt = model.RuntimeInfo{Version: "v1", Caps: model.Capabilities{Replay: true, Park: true}}
	remove := r.e.Connect(r.ctx, &dispatch.Runner{ID: "r1", MaxTurns: 5, Conn: &clumsy{runner: rn},
		Runtimes: map[string]model.RuntimeInfo{"agent": rn.rt}, Drop: func() { rn.dropped.Add(1) }})
	defer remove()
	thread, turn := r.submit("agent")
	o := rn.offer()
	// Each claim raises the epoch. A lease that ran out would have taken another one.
	if o.Turn != turn || o.Lease.Epoch != 2 || rn.dropped.Load() != 0 {
		t.Errorf("got %+v, and the runner was dropped %d times; want turn %s with the second claim, and never", o, rn.dropped.Load(), turn)
	}
	if lines := log.lines(caught); len(lines) != 1 || !strings.Contains(lines[0], "thread="+thread) {
		t.Errorf("the log says %q; want one line about the mistake, with the thread", lines)
	}
	if lines := log.lines("did not accept"); len(lines) != 0 {
		t.Errorf("the log blames the runner: %q", lines)
	}
}

// A mistake at the stream of one runner keeps the turn from no other runner here.
func TestMistakeAtOneStreamIsOnlyThatRunners(t *testing.T) {
	r := newRig(t, nil)
	thread, turn := r.submit("agent")
	// The pause was the longest one, and is over. So the next one takes 10 seconds too.
	r.e.WentBack(thread, turn, 20, time.Now().Add(-time.Minute/2))
	rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100)}
	bad := &clumsy{runner: rn, always: true}
	defer r.e.Connect(r.ctx, &dispatch.Runner{ID: "r1", MaxTurns: 5, Conn: bad,
		Runtimes: map[string]model.RuntimeInfo{"agent": {Version: "v1"}}, Drop: func() { rn.dropped.Add(1) }})()
	await.Until(t, "the mistake", func() bool { return bad.sent.Load() == 1 })
	came := time.Now()
	other := r.connect("r2", "agent", "v1", 5)
	if a := other.assignment(); a.Turn.ID != turn || a.Attempt != 1 {
		t.Errorf("got %+v; want the first attempt of turn %s", a.Turn, turn)
	}
	if took := time.Since(came); took > 5*time.Second {
		t.Errorf("the other runner got the turn after %v; want it at once", took)
	}
	if n := rn.dropped.Load(); n != 0 {
		t.Errorf("the runner was dropped %d times", n)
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

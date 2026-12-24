package engine_test

import (
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// offerLapses makes offers run out soon, whoever has them.
func (r *rig) offerLapses(l model.Lease) {
	r.Helper()
	r.db.Exec(r, `UPDATE threads SET lease_until = $2 WHERE id = $1`, l.Thread, r.db.Time(time.Now().Add(-time.Hour)))
}

func (r *rig) starts(thread string) (n int) {
	r.Helper()
	evs, _, err := r.st.Events(r.ctx, thread, 0, 100)
	r.ok(err)
	for _, e := range evs {
		if e.Type == model.EventTurnStarted {
			n++
		}
	}
	return n
}

// log collects what an engine writes.
type log struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *log) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// A runner that has never answered costs a turn nothing, although its runtime
// can't replay. Another one gets the turn, even if the silent one dials in first.
func TestUnacceptedTurnIsNotCounted(t *testing.T) {
	var out log
	r := newRig(t, func(o *engine.Options) { o.Logger = slog.New(slog.NewTextHandler(&out, nil)) })
	silent := &runner{rig: r, id: "r1", work: make(chan dispatch.Work, 100), bare: true}
	r.attach(silent, "agent", "v1", 5)
	thread, id := r.submit("agent")
	o := silent.offer()
	if o.TTL > 10*time.Second || o.Lease.Owner != "r1" || o.Turn != id {
		t.Fatalf("got the offer %+v; want turn %s for at most 10 s", o, id)
	}
	r.offerLapses(o.Lease)
	r.eventually("the silent runner to lose its stream", func() bool { return silent.dropped.Load() == 1 })
	silent.remove()
	other := &runner{rig: r, id: "r2", work: make(chan dispatch.Work, 100), bare: true}
	r.attach(silent, "agent", "v1", 5)
	r.attach(other, "agent", "v1", 5)
	a := other.assignment()
	if a.Turn.ID != id || a.Attempt != 1 || r.starts(thread) != 1 {
		t.Fatalf("got %+v after %d starts; want the first attempt of turn %s", a, r.starts(thread), id)
	}
	silent.idle()
	if got := out.String(); !strings.Contains(got, "a runner did not accept the turn that it was offered") ||
		!strings.Contains(got, "runner=r1") || !strings.Contains(got, "turn="+id) {
		t.Errorf("the log says %q; want the runner and the turn", got)
	}
}

// With no other runner, the same one is offered the turn again, for as long as it
// takes, and nothing is counted.
func TestTurnIsOfferedAgain(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	var last time.Time
	for n := range 3 {
		o := rn.offer()
		if o.Turn != id || r.starts(thread) != 0 {
			t.Fatalf("got %+v after %d starts; want turn %s, and none", o, r.starts(thread), id)
		}
		if n > 0 && time.Since(last) < 100*time.Millisecond<<(n-1) {
			t.Errorf("offer %d came %s after the one before had run out; want a pause", n+1, time.Since(last))
		}
		last = time.Now()
		r.offerLapses(o.Lease)
		r.eventually("the runner to lose its stream", func() bool { return rn.dropped.Load() == int32(n+1) })
		rn.remove()
		r.attach(rn, "agent", "v1", 5) // it dials in again
	}
	if a := rn.assignment(); a.Attempt != 1 {
		t.Fatalf("got attempt %d; want 1", a.Attempt)
	}
}

// A runner that gives every offer back at once doesn't keep a turn from one that
// takes it.
func TestRefusedTurnGoesElsewhere(t *testing.T) {
	r := newRig(t, nil)
	refuses := r.connect("r1", "agent", "v1", 5)
	_, id := r.submit("agent")
	o := refuses.offer()
	other := r.connect("r2", "agent", "v1", 5)
	_, err := r.e.Turns.SaveRefs(r.ctx, o.Lease, nil, true, "")
	r.ok(err)
	r.e.Nudge(r.ctx)
	if a := other.assignment(); a.Turn.ID != id || a.Attempt != 1 {
		t.Fatalf("got %+v; want the first attempt of turn %s", a, id)
	}
	refuses.idle()
}

// A runner that gives the only offer back at once is soon asked again, but less and
// less often.
func TestRefusedTurnComesBack(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	began := time.Now()
	const refusals = 5
	for range refusals {
		_, err := r.e.Turns.SaveRefs(r.ctx, rn.offer().Lease, nil, true, id)
		r.ok(err)
		r.e.Nudge(r.ctx)
	}
	a := rn.assignment()
	if took := time.Since(began); a.Attempt != 1 || r.starts(thread) != 1 || took < 3*time.Second {
		t.Fatalf("got attempt %d and %d starts after %s; want one, and pauses of 3.1s", a.Attempt, r.starts(thread), took)
	}
}

// A stream that ends gives back what was offered on it, once and only that.
func TestWithdrawnOfferGoesElsewhere(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.SweepInterval = time.Hour })
	rn := r.connect("r1", "agent", "v1", 5)
	r.submit("agent")
	a := rn.assignment()
	_, id := r.submit("agent")
	o := rn.offer()
	rn.remove()
	other := r.connect("r2", "agent", "v1", 5)
	r.ok(r.e.Withdraw(r.ctx, a.Lease))
	r.ok(r.e.Withdraw(r.ctx, o.Lease))
	if got := other.assignment(); got.Turn.ID != id || got.Attempt != 1 {
		t.Fatalf("got %+v; want the first attempt of turn %s", got, id)
	}
	rn.end(a) // it is still this runner's
	other.idle()
}

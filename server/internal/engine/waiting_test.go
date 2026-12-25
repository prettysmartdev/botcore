package engine

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) lines(text string) (out []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for l := range strings.Lines(o.buf.String()) {
		if strings.Contains(l, text) {
			out = append(out, l)
		}
	}
	return out
}

// deaf takes everything and does nothing.
type deaf struct{}

func (deaf) Send(context.Context, dispatch.Work) error { return nil }

func TestWaitingForARuntimeIsLogged(t *testing.T) {
	t.Parallel()
	st, out := dbtest.Open(t).Store, &output{}
	e, err := New(st, Options{LeaseTTL: time.Minute, SweepInterval: 20 * time.Millisecond, Workers: 2, MaxAttempts: 3,
		NoRunnerAfter: 50 * time.Millisecond, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.NewTextHandler(out, nil))})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	defer func() { cancel(); <-done }()
	// One slot, which the first of its turns takes for good.
	defer e.Connect(ctx, &dispatch.Runner{ID: "r", MaxTurns: 1, Conn: deaf{},
		Runtimes: map[string]turn.Runtime{"served": {Version: "v1", Caps: model.Capabilities{Replay: true}}}})()
	submit := func(runtime, tenant string) string {
		t.Helper()
		th, err := st.CreateThread(ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: runtime})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.Submit(ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}}); err != nil {
			t.Fatal(err)
		}
		return th.ID
	}
	for range 3 {
		submit("served", "acme")
		submit("misspelled", "acme")
	}
	submit("misspelled", "other")
	left := func() int {
		e.waits.mu.Lock()
		defer e.waits.mu.Unlock()
		return len(e.waits.since)
	}
	const text = "no runner that is connected here serves its runtime"
	// Two threads stay in mind, one for each tenant. The rest is dealt with.
	for began := time.Now(); left() != 2 || len(out.lines(text)) != 2; time.Sleep(5 * time.Millisecond) {
		if time.Since(began) > 30*time.Second {
			t.Fatalf("%d threads are remembered, and the log has %q", left(), out.lines(text))
		}
	}
	for _, l := range out.lines(text) {
		if !strings.Contains(l, "runtime=misspelled") || !strings.Contains(l, "connected=[served]") || !strings.Contains(l, "fix=") || !strings.Contains(l, "tenant=acme") && !strings.Contains(l, "tenant=other") {
			t.Errorf("the line is %s", l)
		}
	}
	// A runner that comes ends it.
	defer e.Connect(ctx, &dispatch.Runner{ID: "s", MaxTurns: 10, Conn: deaf{},
		Runtimes: map[string]turn.Runtime{"misspelled": {Version: "v1", Caps: model.Capabilities{Replay: true}}}})()
	for began := time.Now(); left() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Since(began) > 30*time.Second {
			t.Fatalf("%d threads are still remembered", left())
		}
	}
}

func TestWaitingIsBounded(t *testing.T) {
	w := newWaiting()
	w.after = 0
	for i := range 3 * waitingOf {
		w.woken(fmt.Sprint(i))
	}
	if n := len(w.due()); n != waitingOf {
		t.Errorf("%d threads are remembered; want %d", n, waitingOf)
	}
	s := served{runtime: "r"}
	threads := w.due()
	a, b := threads[0], threads[1]
	if !w.tell(s, a) || w.tell(s, a) || w.tell(s, b) {
		t.Error("one runtime has more than one line at once")
	}
	if n := len(w.due()); n != waitingOf-1 {
		t.Errorf("%d threads are left; want only one for the runtime", n)
	}
	w.logged[s] = line{time.Now().Add(-w.again), a}
	if !w.tell(s, a) {
		t.Error("there is no new line after a while")
	}
	w.forget(a)
	w.logged[s] = line{time.Now().Add(-w.again), a}
	w.tell(served{runtime: "other"}, threads[2])
	if len(w.logged) != 1 {
		t.Errorf("%v is still remembered", w.logged)
	}
}

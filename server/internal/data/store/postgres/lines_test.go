package postgres

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// goes tries whether it is this one's turn, without waiting.
func goes(at *standing) bool {
	ctx, cancel := context.WithCancel(context.Background())
	at.lines.mu.Lock()
	mine := at.line.busy == nil && at.line.first() == at && at.rested
	at.lines.mu.Unlock()
	if !mine {
		cancel()
	}
	defer cancel()
	return at.next(ctx, 0)
}

// Runners go first, then whoever came first. One who has waited for long counts as
// a runner.
func TestLineOrder(t *testing.T) {
	var l lines
	answer := l.enter("t", callersWrite, time.Hour)
	if !goes(answer) {
		t.Fatal("alone in the line, and not first")
	}
	second, runner := l.enter("t", callersWrite, time.Hour), l.enter("t", runnersWrite, time.Hour)
	if goes(runner) || goes(second) {
		t.Fatal("two at the database")
	}
	answer.rest()
	if goes(answer) || goes(second) || !goes(runner) {
		t.Fatal("the runner doesn't go before those who came earlier")
	}
	runner.leave(true)
	if goes(second) || !goes(answer) {
		t.Fatal("the first that came isn't next")
	}
	answer.leave(true)
	old := l.enter("t", callersWrite, 0)
	late := l.enter("t", runnersWrite, time.Hour)
	if goes(late) || goes(second) || !goes(old) {
		t.Fatal("one that has waited for long doesn't go before a runner that came later")
	}
	for _, at := range []*standing{old, late, second} {
		at.leave(false)
	}
	if len(l.of) != 0 {
		t.Fatalf("%d lines are left", len(l.of))
	}
}

// One who lets go of the thread ends the pause of the next.
func TestLineEndsAPause(t *testing.T) {
	var l lines
	first, second := l.enter("t", runnersWrite, 0), l.enter("t", callersWrite, 0)
	if !goes(first) {
		t.Fatal("not first")
	}
	done := make(chan bool)
	go func() { done <- second.next(t.Context(), time.Hour) }()
	for {
		l.mu.Lock()
		pauses := !second.rested
		l.mu.Unlock()
		if pauses {
			break
		}
		time.Sleep(time.Millisecond)
	}
	first.leave(true)
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("it gave up")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("it still pauses")
	}
	second.leave(true)
}

// In a family nobody waits for one who pauses, and whoever came first goes on as
// soon as the threads are free.
func TestLineOfAFamily(t *testing.T) {
	var l lines
	first, second := l.enterFamily("p", runnersWrite), l.enterFamily("p", runnersWrite)
	if goes(second) || !goes(first) {
		t.Fatal("the first that came isn't first")
	}
	first.rest()
	done := make(chan bool)
	go func() { done <- first.next(t.Context(), time.Hour) }()
	for {
		l.mu.Lock()
		pauses := !first.rested
		l.mu.Unlock()
		if pauses {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !goes(second) {
		t.Fatal("it waits for one who pauses")
	}
	l.freed([]string{"p"}) // too early, somebody is at the database
	second.leave(false)
	select {
	case <-done:
		t.Fatal("the pause ended for no reason")
	case <-time.After(time.Second):
	}
	l.freed([]string{"other", "p"})
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("it gave up")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("it still pauses")
	}
	first.leave(true)
	if len(l.of) != 0 {
		t.Fatalf("%d lines are left", len(l.of))
	}
}

// Whatever happens in a line, one goes at a time and nobody is forgotten.
func TestLineForgetsNobody(t *testing.T) {
	var l lines
	var wg sync.WaitGroup
	var busy, went atomic.Int64
	for i := range 40 {
		wg.Go(func() {
			for range 100 {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				hasty := rand.IntN(5) == 0
				if hasty {
					cancel()
					ctx, cancel = context.WithTimeout(t.Context(), rand.N(time.Millisecond))
				}
				at := l.enter("t", rank(i%2), rand.N(2*time.Millisecond))
				freed := false
				for pause := time.Duration(0); at.next(ctx, pause); at.rest() {
					if busy.Add(1) != 1 {
						t.Error("two at once")
					}
					freed = rand.IntN(3) == 0
					busy.Add(-1)
					if freed {
						went.Add(1)
						break
					}
					pause = 1 + rand.N(100*time.Microsecond)
				}
				if !freed && !hasty {
					t.Error("one never got its turn")
				}
				at.leave(freed)
				cancel()
			}
		})
	}
	wg.Wait()
	if len(l.of) != 0 || went.Load() < 40*100*4/5/2 {
		t.Errorf("%d lines are left, and %d got through", len(l.of), went.Load())
	}
}

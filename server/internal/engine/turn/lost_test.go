package turn_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

func TestLostRunnersAreLogged(t *testing.T) {
	r := newRig(t)
	var out bytes.Buffer
	turns, err := turn.New(r.st, testOptions(turn.Options{MaxAttempts: 2, Logger: slog.New(slog.NewTextHandler(&out, nil))}))
	r.ok(err)
	// advance is one runner that takes the thread and is lost at once.
	advance := func(thread, owner string, rt *model.RuntimeInfo) *model.Assignment {
		t.Helper()
		var l *model.Lease
		await.Until(t, "the thread to be free", func() bool {
			l, err = r.st.Claim(r.ctx, thread, owner, time.Millisecond)
			r.ok(err)
			return l != nil
		})
		o, err := turns.Offer(r.ctx, *l, rt)
		r.ok(err)
		if o == nil {
			return nil
		}
		a, _, err := turns.Accept(r.ctx, *l, o.Turn, *rt)
		r.ok(err)
		r.db.Exec(r, `UPDATE threads SET lease_until = $2 WHERE id = $1`, thread, r.db.Time(time.Now().Add(-time.Hour)))
		return a
	}
	submit := func() string {
		th, err := r.st.CreateThread(r.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: runtimeName})
		r.ok(err)
		_, _, err = r.st.Submit(r.ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
		r.ok(err)
		return th.ID
	}
	th := submit()
	first := advance(th, "one", full)
	if first == nil || out.Len() > 0 {
		t.Fatalf("the first runner got %v, and the log is %s", first, &out)
	}
	expect := func(text string, more ...string) {
		t.Helper()
		log := out.String()
		out.Reset()
		if strings.Count(log, "\n") != 1 {
			t.Errorf("want one line, and the log is\n%s", log)
		}
		for _, want := range append(more, text, "tenant=acme", "runtime="+runtimeName) {
			if !strings.Contains(log, want) {
				t.Errorf("the line doesn't have %q: %s", want, log)
			}
		}
	}
	if a := advance(th, "two", full); a == nil || a.Turn.ID != first.Turn.ID {
		t.Fatalf("the second runner got %v", a)
	}
	expect("another one takes it over", "thread="+th, "turn="+first.Turn.ID, "runner=two", "attempts=1")
	if a := advance(th, "three", full); a != nil {
		t.Fatalf("the third runner got %v", a)
	}
	expect("has failed", "thread="+th, "turn="+first.Turn.ID, "attempts=2")
	// So does one whose runtime can't replay, at the first loss.
	th = submit()
	advance(th, "one", bare)
	advance(th, "two", bare)
	expect("has failed", "thread="+th)
	// A runner that stops and says so isn't lost.
	th = submit()
	a := advance(th, "one", full)
	r.db.Exec(r, `UPDATE threads SET lease_until = $2 WHERE id = $1`, th, r.db.Time(time.Now().Add(time.Hour)))
	_, err = turns.GiveUp(r.ctx, a.Lease, nil, a.Turn.ID)
	r.ok(err)
	advance(th, "two", full)
	if strings.Contains(out.String(), "lost") {
		t.Errorf("a turn that was handed back is called lost: %s", &out)
	}
	expect("had handed it back", "level=INFO", "thread="+th, "runner=two")
}

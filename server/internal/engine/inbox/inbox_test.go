package inbox

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// fake has rows by thread. Moving those of a bad one fails.
type fake struct {
	Store
	mu    sync.Mutex
	rows  map[string]int
	bad   map[string]error
	wrong map[string]bool // moving those of this one panics, once
	tries int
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
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tries++
	if f.wrong[thread] {
		delete(f.wrong, thread)
		panic("a mistake of the test")
	}
	if err := f.bad[thread]; err != nil {
		return nil, err
	}
	n := min(limit, f.rows[thread])
	f.rows[thread] -= n
	return make([]store.Submitted, n), nil
}

func (f *fake) PurgeInbox(context.Context, time.Duration, time.Duration) error { return nil }

// A thread that can't be moved doesn't keep the others back. It is left out for
// longer each time, and moved once that works.
const (
	rows          = 16
	threadsAtOnce = 64
	again         = 4
	submitWait    = 10 * time.Second
)

// testOptions sets what a test leaves out to what botcore uses.
func testOptions(o Options) Options {
	tuned := config.Tuned()
	o.Idle, o.Retry = cmp.Or(o.Idle, tuned.InboxIdle), cmp.Or(o.Retry, tuned.InboxRetry)
	o.Wait = cmp.Or(o.Wait, tuned.SubmitWait)
	o.Threads, o.Rows, o.Workers = cmp.Or(o.Threads, tuned.InboxThreads), cmp.Or(o.Rows, tuned.InboxRows), cmp.Or(o.Workers, tuned.InboxWorkers)
	o.Logger = cmp.Or(o.Logger, slog.New(slog.DiscardHandler))
	return o
}

func build(t *testing.T, st Store, o Options) *Inbox {
	t.Helper()
	b, err := New(st, testOptions(o))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The inbox has no value of its own.
func TestNewChecksOptions(t *testing.T) {
	for name, without := range map[string]func(*Options){
		"the time between looks": func(o *Options) { o.Idle = 0 },
		"a retry":                func(o *Options) { o.Retry = 0 },
		"the wait of a submit":   func(o *Options) { o.Wait = 0 },
		"threads":                func(o *Options) { o.Threads = 0 },
		"rows":                   func(o *Options) { o.Rows = 0 },
		"workers":                func(o *Options) { o.Workers = 0 },
		"a logger":               func(o *Options) { o.Logger = nil },
	} {
		o := testOptions(Options{})
		without(&o)
		if _, err := New(nil, o); err == nil {
			t.Errorf("New accepted options without %s", name)
		}
	}
}

func TestLook(t *testing.T) {
	f := &fake{rows: map[string]int{"bad": 1, "a": 1, "b": 2*rows + 1, "c": 3}, bad: map[string]error{"bad": errBad}}
	b := build(t, f, Options{Logger: slog.New(slog.DiscardHandler)})
	var more []bool
	look := func() {
		t.Helper()
		m, err := b.Look(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		more = append(more, m)
	}
	for range 4 {
		look()
		b.late["bad"].due = time.Now().Add(time.Hour) // however slow this is
	}
	if want := []bool{true, true, false, false}; !slices.Equal(more, want) {
		t.Errorf("more is %v; want %v", more, want)
	}
	if f.rows["a"]+f.rows["b"]+f.rows["c"] != 0 || f.rows["bad"] != 1 {
		t.Errorf("left are %v; want only the bad one", f.rows)
	}
	for wait := leftOut.First; ; wait = min(2*wait, leftOut.Most) {
		l := b.late["bad"]
		if l == nil || l.wait != wait {
			t.Fatalf("the bad thread is left out as %+v; want for %v", l, wait)
		}
		if wait == leftOut.Most {
			break
		}
		l.due = time.Now()
		look()
	}
	f.bad = nil
	b.late["bad"].due = time.Now()
	look()
	if f.rows["bad"] != 0 || len(b.late) != 0 {
		t.Errorf("%d rows of the thread are left, and %d threads are left out; want none", f.rows["bad"], len(b.late))
	}
}

// However many threads are locked, a look has room for others and tries only a
// few of them again. One that stays locked is logged now and then.
func TestLookWithManyLocked(t *testing.T) {
	const locked = 3 * threadsAtOnce
	f := &fake{rows: map[string]int{}, bad: map[string]error{}}
	for i := range locked {
		name := fmt.Sprint("locked", i)
		f.rows[name], f.bad[name] = 1, store.ErrLocked
	}
	var log bytes.Buffer
	b := build(t, f, Options{Logger: slog.New(slog.NewTextHandler(&log, nil))})
	look := func() {
		t.Helper()
		if _, err := b.Look(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for n := 0; len(b.late) < locked; n++ {
		if n == locked {
			t.Fatalf("%d of %d locked threads were tried", len(b.late), locked)
		}
		look()
	}
	if log.Len() != 0 {
		t.Errorf("logged at once: %s", &log)
	}
	for _, l := range b.late {
		l.due, l.since = time.Now(), time.Now().Add(-stuckAfter)
	}
	f.rows["free"], f.tries = 1, 0
	look()
	if f.rows["free"] != 0 || f.tries != again+1 {
		t.Errorf("%d rows of the free thread are left after %d tries; want none after %d", f.rows["free"], f.tries, again+1)
	}
	if n := strings.Count(log.String(), "locked"); n < again {
		t.Errorf("logged %q; want a line for each of %d threads", &log, again)
	}
}

// A mistake with one thread counts as a thread that can't be moved, also if there
// are fewer workers than threads.
func TestMistakeWithOneThread(t *testing.T) {
	var out bytes.Buffer
	f := &fake{rows: map[string]int{"a": 1, "b": 1, "c": 1}, wrong: map[string]bool{"b": true}}
	b := build(t, f, Options{Workers: 1, Logger: slog.New(slog.NewTextHandler(&out, nil))})
	if _, err := b.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.rows["a"] != 0 || f.rows["b"] != 1 || f.rows["c"] != 0 {
		t.Errorf("rows left: %v; want only that of b", f.rows)
	}
	if n := strings.Count(out.String(), "\n"); n != 1 || !strings.Contains(out.String(), "a mistake in botcore was caught") || !strings.Contains(out.String(), "thread=b") {
		t.Errorf("the log says %q; want one line, about the mistake and with the thread", out.String())
	}
	time.Sleep(leftOut.First)
	if _, err := b.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.rows["b"] != 0 {
		t.Error("the row of b was not moved with the next look")
	}
}

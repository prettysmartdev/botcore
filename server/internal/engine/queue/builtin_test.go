package queue_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

const sweep = time.Minute

// source lists the threads it is given and records each look. The tests
// run in a bubble with a fake clock, where synctest.Wait returns once
// every goroutine is blocked.
type source struct {
	mu       sync.Mutex
	ready    []string
	err      error
	looks    int
	runtimes []store.RuntimeVersion
	runners  []string
	limits   [2]int
}

func (s *source) Ready(_ context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.looks++
	s.runtimes, s.runners, s.limits = runtimes, runners, [2]int{limit, perTenant}
	var out []driver.Wake
	for _, id := range s.ready {
		out = append(out, driver.Wake{Thread: id})
	}
	return out, s.err
}

func (s *source) set(err error, ready ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err, s.ready = err, ready
}

func (s *source) looked(t *testing.T, want int) {
	t.Helper()
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.looks != want {
		t.Fatalf("the queue looked %d times; want %d", s.looks, want)
	}
}

// testOptions sets what a test leaves out to what botcore uses.
func testOptions(o queue.Options) queue.Options {
	tuned := config.Tuned()
	o.Sweep = cmp.Or(o.Sweep, sweep)
	o.Batch, o.PerTenant = cmp.Or(o.Batch, tuned.QueueBatch), cmp.Or(o.PerTenant, tuned.QueuePerTenant)
	if o.Runtimes == nil {
		o.Runtimes = func(context.Context) []store.RuntimeVersion { return nil }
	}
	if o.Runners == nil {
		o.Runners = func() []string { return nil }
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	return o
}

func build(t *testing.T, src queue.Source, o queue.Options) *queue.Builtin {
	t.Helper()
	q, err := queue.New(src, testOptions(o))
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// The queue has no value of its own.
func TestNewChecksOptions(t *testing.T) {
	for name, without := range map[string]func(*queue.Options){
		"a sweep interval": func(o *queue.Options) { o.Sweep = 0 },
		"a batch":          func(o *queue.Options) { o.Batch = 0 },
		"a tenant's share": func(o *queue.Options) { o.PerTenant = 0 },
		"runtimes":         func(o *queue.Options) { o.Runtimes = nil },
		"runners":          func(o *queue.Options) { o.Runners = nil },
		"a logger":         func(o *queue.Options) { o.Logger = nil },
	} {
		o := testOptions(queue.Options{})
		if without(&o); o.Driver != nil {
			t.Fatal("a driver is not needed")
		}
		if _, err := queue.New(&source{}, o); err == nil {
			t.Errorf("New accepted options without %s", name)
		}
	}
}

// start runs the queue until the test ends or stop is called, which also
// checks that Run returned nil.
func start(t *testing.T, src *source, o queue.Options, n int, next driver.Next) (q *queue.Builtin, stop func()) {
	t.Helper()
	q = build(t, src, o)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx, n, next) }()
	stop = sync.OnceFunc(func() {
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		default:
			t.Error("Run did not return when its context ended")
		}
	})
	t.Cleanup(stop)
	return q, stop
}

func nothing(context.Context, driver.Wake) error { return nil }

func wake(t *testing.T, q *queue.Builtin) {
	t.Helper()
	if err := q.Wake(t.Context(), driver.Wake{}); err != nil {
		t.Fatal(err)
	}
}

func TestRunLimitsGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		var ids []string
		for i := range 10 {
			ids = append(ids, fmt.Sprint(i))
		}
		src.set(nil, ids...)
		var mu sync.Mutex
		var got []string
		release := make(chan struct{})
		_, stop := start(t, src, queue.Options{}, 3, func(_ context.Context, w driver.Wake) error {
			mu.Lock()
			got = append(got, w.Thread)
			mu.Unlock()
			<-release
			return nil
		})
		for want := 3; want <= len(ids); want++ {
			synctest.Wait()
			mu.Lock()
			if len(got) != want {
				t.Fatalf("%d calls began; want %d", len(got), want)
			}
			mu.Unlock()
			release <- struct{}{}
		}
		close(release)
		stop()
		slices.Sort(got)
		if !slices.Equal(got, ids) {
			t.Fatalf("next saw %v; want each of %v once", got, ids)
		}
	})
}

func TestWakeLooksNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		q, _ := start(t, src, queue.Options{}, 1, nothing)
		began := time.Now()
		src.looked(t, 1)
		wake(t, q)
		src.looked(t, 2)
		wake(t, q)
		src.looked(t, 3)
		if d := time.Since(began); d != 0 {
			t.Fatalf("the looks took %s; want none of the sweep interval", d)
		}
	})
}

// A wake that comes while the queue is busy is kept, and many become one.
func TestWakeDuringALook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		src.set(nil, "a")
		release := make(chan struct{})
		q, _ := start(t, src, queue.Options{}, 1, func(context.Context, driver.Wake) error {
			<-release
			return nil
		})
		src.looked(t, 1)
		for range 5 {
			wake(t, q)
		}
		src.set(nil)
		close(release)
		src.looked(t, 2)
	})
}

// A thread that takes long, such as one whose parent is locked, holds up the others for
// one interval at most, and isn't looked at twice at once.
func TestThreadThatTakesLongHoldsUpNoOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		src.set(nil, "slow")
		free := make(chan struct{})
		var mu sync.Mutex
		looks := map[string]int{}
		q, _ := start(t, src, queue.Options{}, 2, func(_ context.Context, w driver.Wake) error {
			mu.Lock()
			looks[w.Thread]++
			mu.Unlock()
			if w.Thread == "slow" {
				<-free
			}
			return nil
		})
		looked := func(thread string) int {
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			return looks[thread]
		}
		if n := looked("slow"); n != 1 {
			t.Fatalf("the slow thread was looked at %d times; want 1", n)
		}
		src.set(nil, "slow", "other")
		wake(t, q)
		time.Sleep(sweep)
		if looked("other") == 0 {
			t.Error("the other thread waits for the slow one")
		}
		if n := looked("slow"); n != 1 {
			t.Errorf("the slow thread is looked at %d times at once", n)
		}

		// It was listed meanwhile, so it is looked at again right after that.
		close(free)
		if n := looked("slow"); n != 2 {
			t.Errorf("the slow thread was looked at %d times; want 2", n)
		}
	})
}

func TestSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		start(t, src, queue.Options{}, 1, nothing)
		for n := 1; n < 5; n++ {
			src.looked(t, n)
			time.Sleep(sweep)
		}
		src.looked(t, 5)
	})
}

func TestErrorsDoNotStopTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		src.set(nil, "bad", "good")
		calls := map[string]int{}
		start(t, src, queue.Options{}, 1, func(_ context.Context, w driver.Wake) error {
			calls[w.Thread]++
			if w.Thread == "bad" {
				return errors.New("no")
			}
			return nil
		})
		src.looked(t, 1)
		time.Sleep(sweep) // the failed thread is delivered again
		src.looked(t, 2)
		if calls["bad"] != 2 || calls["good"] != 2 {
			t.Fatalf("calls %v; want 2 of each", calls)
		}
		src.set(errors.New("the database is away"))
		time.Sleep(sweep)
		src.looked(t, 3)
		src.set(nil, "good")
		time.Sleep(sweep)
		src.looked(t, 4)
		if calls["good"] != 3 {
			t.Fatalf("calls %v; want good a third time", calls)
		}
	})
}

func TestRunEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		src.set(nil, "a")
		ended := false
		_, stop := start(t, src, queue.Options{}, 1, func(ctx context.Context, _ driver.Wake) error {
			<-ctx.Done()
			ended = true
			return ctx.Err()
		})
		src.looked(t, 1)
		stop()
		if !ended {
			t.Fatal("Run returned before the call to next did")
		}
	})
}

func TestOptionsReachTheSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		runtimes := []store.RuntimeVersion{{Name: "agent", Version: "v1"}}
		q, _ := start(t, src, queue.Options{Batch: 7, PerTenant: 2,
			Runtimes: func(context.Context) []store.RuntimeVersion { return runtimes },
			Runners:  func() []string { return []string{"r1"} }}, 0, nothing)
		src.looked(t, 1)
		if !slices.Equal(src.runtimes, runtimes) || !slices.Equal(src.runners, []string{"r1"}) || src.limits != [2]int{7, 2} {
			t.Fatalf("the source was asked for %v and runners %v with limits %v", src.runtimes, src.runners, src.limits)
		}
		runtimes = nil // it asks each time
		wake(t, q)
		src.looked(t, 2)
		if src.runtimes != nil {
			t.Fatalf("the source was asked for %v; want none", src.runtimes)
		}
	})
}

// The threads that are left alone for a moment take no place from others, and however
// many they are, a look takes at most twice as many.
func TestPausedThreadsAreListedBesides(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, paused := &source{}, 3
		q, _ := start(t, src, queue.Options{Batch: 7, PerTenant: 2, Paused: func() int { return paused }}, 1, nothing)
		src.looked(t, 1)
		if want := [2]int{10, 5}; src.limits != want {
			t.Errorf("with 3 of them, the limits are %v; want %v", src.limits, want)
		}
		paused = 1000
		wake(t, q)
		src.looked(t, 2)
		if want := [2]int{14, 9}; src.limits != want {
			t.Errorf("with 1000 of them, the limits are %v; want %v", src.limits, want)
		}
	})
}

// A look that had to end early asks for another one, which follows at once. It is no
// thread to look at, and none that the span of the look counts.
func TestLookThatEndedEarlyIsFollowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &source{}
		src.set(nil, "a", "")
		spans := tracetest.NewSpanRecorder()
		tracer := telemetry.NewTracer(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)), 1, nil)
		var got []string
		start(t, src, queue.Options{Tracer: tracer}, 1, func(_ context.Context, w driver.Wake) error {
			if got = append(got, w.Thread); len(got) == 3 {
				src.set(nil, "b")
			}
			return nil
		})
		src.looked(t, 4)
		if want := []string{"a", "a", "a", "b"}; !slices.Equal(got, want) {
			t.Errorf("it looked at the threads %q; want %q", got, want)
		}
		if n := len(spans.Ended()); n != 4 {
			t.Errorf("%d looks have a span; want 4", n)
		}
		for _, s := range spans.Ended() {
			if !slices.Contains(s.Attributes(), attribute.Int("botcore.count", 1)) {
				t.Errorf("a look at one thread has the span %s %v", s.Name(), s.Attributes())
			}
		}
	})
}

// stuck is a source whose looks hang until their context ends.
type stuck struct{ looks chan struct{} }

func (s stuck) Ready(ctx context.Context, _ []store.RuntimeVersion, _ []string, _, _ int) ([]driver.Wake, error) {
	s.looks <- struct{}{}
	<-ctx.Done()
	return nil, ctx.Err()
}

// A call to the store that hangs doesn't stop the queue for good.
func TestLookThatHangsEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := stuck{looks: make(chan struct{}, 10)}
		q := build(t, src, queue.Options{Sweep: sweep})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- q.Run(ctx, 1, nothing) }()
		time.Sleep(sweep + time.Second)
		synctest.Wait()
		if n := len(src.looks); n != 2 {
			t.Errorf("the queue looked %d times; want 2", n)
		}
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// hasty is a driver that returns while a thread is being looked at.
type hasty struct{}

func (hasty) Wake(context.Context, driver.Wake) error { return nil }
func (hasty) Info() driver.QueueInfo                  { return driver.QueueInfo{Name: "hasty"} }
func (hasty) Run(ctx context.Context, _ int, next driver.Next) error {
	go func() { _ = next(context.WithoutCancel(ctx), driver.Wake{Thread: "t"}) }()
	<-ctx.Done()
	return nil
}

func TestRunEndsAfterItsLooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var looking atomic.Bool
		q := build(t, &source{}, queue.Options{Driver: hasty{}})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- q.Run(ctx, 1, func(context.Context, driver.Wake) error {
				looking.Store(true)
				time.Sleep(time.Minute)
				looking.Store(false)
				return nil
			})
		}()
		synctest.Wait()
		if !looking.Load() {
			t.Fatal("no look goes on")
		}
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if looking.Load() {
			t.Error("Run returned while a thread was being looked at")
		}
	})
}

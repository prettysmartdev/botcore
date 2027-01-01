package bus

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// wire is a Notifier without a database.
type wire struct {
	mu        sync.Mutex
	sent      []string // what the buses sent
	listeners map[int]func(string)
	next      int
	broken    bool          // nothing can be opened or sent
	mute      int           // how many times sending still fails
	hang      bool          // sending takes until its context ends
	cut       chan struct{} // closed to end the connections
}

func newWire() *wire {
	return &wire{listeners: map[int]func(string){}, cut: make(chan struct{})}
}

var errCut = errors.New("the connection is gone")

func (w *wire) Listen(ctx context.Context, ready func(), fn func(string)) error {
	w.mu.Lock()
	if w.broken {
		w.mu.Unlock()
		return errCut
	}
	id, cut := w.next, w.cut
	w.next++
	w.listeners[id] = fn
	w.mu.Unlock()
	ready()
	defer func() { w.mu.Lock(); delete(w.listeners, id); w.mu.Unlock() }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-cut:
		return errCut
	}
}

func (w *wire) Sender(context.Context) (store.Sender, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.broken {
		return nil, errCut
	}
	return wireSender{w}, nil
}

type wireSender struct{ w *wire }

func (wireSender) Close() {}
func (s wireSender) Send(ctx context.Context, payload string) error {
	s.w.mu.Lock()
	if s.w.hang {
		s.w.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	defer s.w.mu.Unlock()
	if s.w.mute > 0 {
		s.w.mute--
		return errCut
	}
	if s.w.broken {
		return errCut
	}
	s.w.sent = append(s.w.sent, payload)
	s.w.deliver(payload)
	return nil
}

// deliver gives a payload to all who listen. w is locked.
func (w *wire) deliver(payload string) {
	for _, fn := range w.listeners {
		fn(payload)
	}
}

// forge sends what a stranger may send.
func (w *wire) forge(payloads ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range payloads {
		w.deliver(p)
	}
}

func (w *wire) set(broken bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.broken = broken
	if broken {
		close(w.cut)
		w.cut = make(chan struct{})
	}
}

// heard collects what a bus delivers.
type heard struct {
	mu   sync.Mutex
	all  []Kind
	here []bool
}

func (h *heard) handle(k Kind, _ []string, here bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.all, h.here = append(h.all, k), append(h.here, here)
}

func (h *heard) take() []Kind {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.all
	h.all, h.here = nil, nil
	return out
}

// kinds melts messages into one.
func kinds(of []Kind) (k Kind) {
	for _, one := range of {
		k |= one
	}
	return k
}

// onWire has two buses that run on a wire, inside of a synctest bubble, and what
// each has heard after it began to listen.
func onWire(t *testing.T, log *slog.Logger, fn func(w *wire, a, b *notify, ha, hb *heard)) {
	synctest.Test(t, func(t *testing.T) {
		w := newWire()
		var ha, hb heard
		a, b := newNotify(w, ha.handle, log), newNotify(w, hb.handle, log)
		ctx, cancel := context.WithCancel(t.Context())
		go a.Run(ctx)
		go b.Run(ctx)
		synctest.Wait()
		for _, h := range []*heard{&ha, &hb} {
			if got := h.take(); !slices.Equal(got, []Kind{all}) {
				t.Fatalf("at the start: %b; want to be told to look at everything, once", got)
			}
		}
		fn(w, a, b, &ha, &hb)
		cancel()
		synctest.Wait()
	})
}

var each = []Kind{Stored, Work, Deleted, Cancelled, Freed, Decided}

func TestNotifyBetweenInstances(t *testing.T) {
	onWire(t, slog.New(slog.DiscardHandler), func(w *wire, a, b *notify, ha, hb *heard) {
		// The sender hears it at once, and once.
		for _, k := range each {
			a.Publish(k)
		}
		ha.mu.Lock()
		if !slices.Equal(ha.all, each) || slices.Contains(ha.here, false) {
			t.Errorf("the sender heard %b", ha.all)
		}
		ha.mu.Unlock()
		time.Sleep(time.Second)
		if n := len(ha.take()); n != len(each) {
			t.Errorf("the sender heard %d messages; want its own %d once", n, len(each))
		}
		hb.mu.Lock()
		if slices.Contains(hb.here, true) {
			t.Error("a message of another instance counts as this one's")
		}
		hb.mu.Unlock()
		if got := hb.take(); kinds(got) != all || len(got) > 2 {
			t.Errorf("the other heard %b; want every kind, in few messages", got)
		}

		// One kind alone is that kind alone.
		for _, k := range each {
			a.Publish(k)
			time.Sleep(time.Second)
			if got := hb.take(); !slices.Equal(got, []Kind{k}) {
				t.Errorf("after %b, the other heard %b", k, got)
			}
		}

		// Whatever is published, a message holds who sent it and letters.
		w.mu.Lock()
		w.sent = nil
		w.mu.Unlock()
		for range 100 {
			for _, k := range each {
				b.Publish(k)
			}
		}
		time.Sleep(time.Second)
		w.mu.Lock()
		if n := len(w.sent); n == 0 || n > 3 {
			t.Errorf("%d payloads for messages that came at once", n)
		}
		for _, p := range w.sent {
			if !regexp.MustCompile(`^[A-Z2-7]{12}:[swdcfi]{1,6}$`).MatchString(p) {
				t.Errorf("the payload %q", p)
			}
		}
		w.mu.Unlock()
		ha.take()
		hb.take()

		// During an outage nothing blocks, and after it everybody looks again.
		w.set(true)
		synctest.Wait()
		a.Publish(Stored)
		time.Sleep(time.Minute)
		if got := hb.take(); len(got) != 0 {
			t.Fatalf("heard %b during an outage", got)
		}
		w.set(false)
		time.Sleep(retryMost)
		if got := hb.take(); len(got) == 0 || got[0] != all {
			t.Fatalf("after an outage: %b; want to be told to look at everything", got)
		}
	})
}

// Only the sender's connection fails. What it couldn't send, it sends later, of
// every kind.
func TestNothingIsLostWhenSendingFails(t *testing.T) {
	for _, k := range each {
		onWire(t, slog.New(slog.DiscardHandler), func(w *wire, a, _ *notify, _, hb *heard) {
			w.mu.Lock()
			w.mute = 3
			w.mu.Unlock()
			a.Publish(k)
			time.Sleep(time.Minute)
			if got := hb.take(); !slices.Equal(got, []Kind{k}) {
				t.Errorf("after %b, the other heard %b", k, got)
			}
		})
	}
}

// What is published while Run ends or after it goes out with Flush, and nothing
// else does.
func TestFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWire()
		var hb heard
		a, b := newNotify(w, func(Kind, []string, bool) {}, slog.New(slog.DiscardHandler)), newNotify(w, hb.handle, slog.New(slog.DiscardHandler))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go b.Run(ctx)
		run, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { a.Run(run); close(done) }()
		synctest.Wait()
		hb.take()

		w.mu.Lock()
		w.hang = true // so the stop comes in the middle of this one
		w.mu.Unlock()
		a.Publish(Cancelled)
		synctest.Wait()
		stop()
		<-done
		w.mu.Lock()
		w.hang = false
		w.mu.Unlock()
		a.Publish(Work)
		synctest.Wait()
		if got := hb.take(); len(got) != 0 {
			t.Fatalf("heard %b before the flush", got)
		}
		a.Flush(t.Context())
		if got := hb.take(); !slices.Equal(got, []Kind{Work | Cancelled}) {
			t.Errorf("heard %b", got)
		}
		w.mu.Lock()
		w.sent = nil
		w.mu.Unlock()
		a.Flush(t.Context())
		w.mu.Lock()
		if len(w.sent) != 0 {
			t.Errorf("sent %q although nothing waits", w.sent)
		}
		w.mu.Unlock()
		w.set(true)
		a.Publish(Work)
		a.Flush(t.Context()) // tries once, and returns
	})
}

// Anyone who is allowed into the database can send. What isn't botcore's has no
// effect, and doesn't get into the log, nor fill it.
func TestOddMessagesAreIgnored(t *testing.T) {
	var out bytes.Buffer
	onWire(t, slog.New(slog.NewTextHandler(&out, nil)), func(w *wire, _, _ *notify, ha, hb *heard) {
		odd := []string{"", ":", "s", ":s", "KW3V6Q2M7XA4", "KW3V6Q2M7XA4:", "KW3V6Q2M7XA:s", "KW3V6Q2M7XA4:S", "KW3V6Q2M7XA4:s ",
			"kw3v6q2m7xa4:s", "KW3V6Q2M7XA4:s:w", "KW3V6Q2M7XA4:" + strings.Repeat("s", 60), strings.Repeat("x", 7999), "\nlevel=ERROR",
			`{"f":"x","s":true,"w":true,"d":true,"c":[{"r":"r","h":"h","t":"t"}],"x":[{"h":"h","r":"r","s":["acme"],"t":"t","k":"k","a":1,"o":0,"x":"forged"}]}`}
		w.forge(odd...)
		w.forge(odd...)
		// A kind of a later version is no error, and what is beside it counts.
		w.forge("KW3V6Q2M7XA4:z", "KW3V6Q2M7XA4:zc")
		time.Sleep(time.Second)
		for _, h := range []*heard{ha, hb} {
			if got := h.take(); !slices.Equal(got, []Kind{Cancelled}) {
				t.Errorf("heard %b", got)
			}
		}
		time.Sleep(oddEvery)
		w.forge("again")
		synctest.Wait()
		if n := strings.Count(out.String(), "not botcore's"); n != 4 { // two instances
			t.Errorf("%d lines in the log:\n%s", n, out.String())
		}
		if want := fmt.Sprintf("messages=%d\n", 2*len(odd)); strings.Count(out.String(), want) != 2 {
			t.Errorf("no line counts what came since the last one:\n%s", out.String())
		}
		if strings.Contains(out.String(), "forged") || strings.Contains(out.String(), "level=ERROR") || strings.Contains(out.String(), "again\"") {
			t.Errorf("a message got into the log:\n%s", out.String())
		}
	})
}

// A flood costs a bounded number of looks, for each kind by itself, and what came
// last is not lost.
func TestFloodIsLimited(t *testing.T) {
	onWire(t, slog.New(slog.DiscardHandler), func(w *wire, _, _ *notify, _, hb *heard) {
		start := time.Now()
		for i := range 10_000 {
			w.forge("KW3V6Q2M7XA4:sc")
			if i%10 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
		took := time.Since(start) // a second
		// A timer at the flood's final clock tick may have delivered either
		// kind already. Settle it, then send a final message while the burst
		// allowance is spent, so both kinds must be delivered after the drain.
		synctest.Wait()
		w.forge("KW3V6Q2M7XA4:sc")
		most := burst + int(took/heardGap)
		var stored, cancelled int
		for _, k := range hb.take() {
			if k.Has(Stored) {
				stored++
			}
			if k.Has(Cancelled) {
				cancelled++
			}
			if k.Has(Work | Deleted | Freed) {
				t.Errorf("heard %b", k)
			}
		}
		if stored > most || cancelled > most || stored < burst || cancelled < burst {
			t.Errorf("%d and %d calls in %v; want at most %d", stored, cancelled, took, most)
		}
		// The last ones, and no other after them.
		time.Sleep(2 * heardGap)
		if got := hb.take(); kinds(got) != Stored|Cancelled || len(got) > 2 {
			t.Errorf("after the flood: %b", got)
		}
		time.Sleep(time.Minute)
		if got := hb.take(); len(got) != 0 {
			t.Errorf("a minute later: %b", got)
		}

		// Another kind isn't held up by a flood of the first.
		for range 1000 {
			w.forge("KW3V6Q2M7XA4:s")
		}
		hb.take()
		w.forge("KW3V6Q2M7XA4:w")
		if got := hb.take(); !slices.Equal(got, []Kind{Work}) {
			t.Errorf("another kind during a flood: %b", got)
		}
	})
}

func TestChoice(t *testing.T) {
	h := func(Kind, []string, bool) {}
	for _, tc := range []struct {
		name string
		n    store.Notifier
		want string
	}{{"memory", nil, "memory"}, {"nats", newWire(), ""}, {"", nil, ""}, {"memory", newWire(), "memory"}, {"poll", nil, "poll"},
		{"postgres", newWire(), "notify"}, {"postgres", nil, ""}, {"kafka", nil, ""}} {
		b, err := New(tc.name, tc.n, h, slog.Default())
		got := ""
		switch b.(type) {
		case *memory:
			got = "memory"
		case poll:
			got = "poll"
		case *notify:
			got = "notify"
		}
		if got != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("%q: %T, %v; want %s", tc.name, b, err, tc.want)
		}
	}
}

// Over a real database, the connections are killed and come back.
func TestPostgresComesBack(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	var ha, hb heard
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	a, b := newNotify(db.Store.Notifier(), ha.handle, slog.Default()), newNotify(db.Store.Notifier(), hb.handle, slog.Default())
	wg.Go(func() { a.Run(ctx) })
	wg.Go(func() { b.Run(ctx) })
	await.Until(t, "b to listen", func() bool { return len(hb.take()) > 0 })
	works := func() {
		t.Helper()
		hb.take()
		await.Until(t, "something to get through", func() bool {
			a.Publish(Cancelled)
			return slices.Contains(hb.take(), Cancelled)
		})
	}
	works()
	for range 3 {
		db.Exec(t, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE application_name LIKE 'botcore\_' || md5(current_schema()) || '/%'`)
		await.Until(t, "b to be told to look again", func() bool { return slices.Contains(hb.take(), all) })
		works()
	}
}

// The state says whether the others are heard, and when that isn't known yet.
func TestState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWire()
		b := newNotify(w, func(Kind, []string, bool) {}, slog.New(slog.DiscardHandler))
		is := func(when string, want State) {
			t.Helper()
			synctest.Wait()
			if got := b.State(); got != want {
				t.Errorf("%s: %d; want %d", when, got, want)
			}
		}
		is("before Run", Starting)
		w.set(true)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); b.Run(ctx) }()
		is("without a connection", Polling)
		w.set(false)
		time.Sleep(2 * retryMost)
		is("with one", Listening)
		w.set(true)
		is("without one again", Polling)
		cancel()
		<-done
	})
	if (&memory{}).State() != Listening || (poll{}).State() != Polling {
		t.Error("the other buses say something else than what they do")
	}
}

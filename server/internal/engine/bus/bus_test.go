package bus

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

func text(step string, offset int64, s string) *Text {
	return &Text{EarlyText: model.EarlyText{Thread: "t", Turn: "u", Step: step, Attempt: 1, Offset: offset, Text: s},
		Scope: model.Scope{"acme"}, Root: "r"}
}

// wire is a Notifier without a database.
type wire struct {
	max int
	mu  sync.Mutex
	// all is what was sent.
	all       []string
	listeners map[int]func(string)
	next      int
	broken    bool
	cut       chan struct{} // closed to end the connections
}

func newWire(max int) *wire {
	return &wire{max: max, listeners: map[int]func(string){}, cut: make(chan struct{})}
}

var errCut = errors.New("the connection is gone")

func (w *wire) MaxPayload() int { return w.max }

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
func (s wireSender) Send(_ context.Context, payloads []string) error {
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	if s.w.broken {
		return errCut
	}
	for _, p := range payloads {
		if len(p) > s.w.max {
			return errors.New("too long")
		}
		s.w.all = append(s.w.all, p)
		for _, fn := range s.w.listeners {
			fn(p)
		}
	}
	return nil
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
	all  []Message
	here []bool
}

func (h *heard) handle(m Message, here bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.all, h.here = append(h.all, m), append(h.here, here)
}

func (h *heard) take() []Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.all
	h.all, h.here = nil, nil
	return out
}

func (h *heard) text() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var b strings.Builder
	for _, m := range h.all {
		if m.Text != nil && m.Text.Offset == int64(b.Len()) {
			b.WriteString(m.Text.Text)
		}
	}
	return b.String()
}

func TestNotifyBetweenInstances(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWire(400)
		var ha, hb heard
		a, b := newNotify(w, ha.handle, slog.Default()), newNotify(w, hb.handle, slog.Default())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go a.Run(ctx)
		go b.Run(ctx)
		synctest.Wait()
		for _, h := range []*heard{&ha, &hb} {
			if got := h.take(); len(got) != 1 || !got[0].Stored || !got[0].Work || !got[0].Deleted {
				t.Fatalf("at the start: %+v; want to be told to look at everything", got)
			}
		}

		// The sender hears it at once, and once.
		long := strings.Repeat("héllo \x00\"<\n", 200)
		a.Publish(Message{Stored: true})
		a.Publish(Message{Work: true})
		a.Publish(Message{Cancel: &Cancel{"runner", "t", "u"}})
		a.Publish(Message{Text: text("k", 0, long)})
		ha.mu.Lock()
		if len(ha.all) != 4 || !ha.here[0] {
			t.Errorf("the sender heard %+v", ha.all)
		}
		ha.mu.Unlock()
		time.Sleep(time.Second)
		if n := len(ha.take()); n != 4 {
			t.Errorf("the sender heard %d messages; want its own 4 once", n)
		}
		if got := hb.text(); got != long {
			t.Errorf("text of %d bytes; want %d", len(got), len(long))
		}
		var stored, work, cancelled int
		for _, m := range hb.take() {
			if m.Stored {
				stored++
			}
			if m.Work {
				work++
			}
			if m.Cancel != nil && *m.Cancel == (Cancel{"runner", "t", "u"}) {
				cancelled++
			}
			if m.Text != nil && (m.Text.Root != "r" || m.Text.Scope.Path() != "acme/" || !utf8.ValidString(m.Text.Text)) {
				t.Errorf("text %+v", m.Text)
			}
		}
		if stored != 1 || work != 1 || cancelled != 1 {
			t.Errorf("stored %d, work %d, cancel %d times; want once each", stored, work, cancelled)
		}

		// Many small messages melt into few payloads.
		w.mu.Lock()
		w.all = nil
		w.mu.Unlock()
		for i := range int64(100) {
			a.Publish(Message{Stored: true})
			a.Publish(Message{Text: text("k", i, "x")})
			a.Publish(Message{Text: text("other", i, "y")})
		}
		time.Sleep(time.Second)
		w.mu.Lock()
		if n := len(w.all); n > 6 {
			t.Errorf("%d payloads for messages that came at once", n)
		}
		w.mu.Unlock()

		// A name that doesn't fit is left out, and nothing hangs.
		a.Publish(Message{Text: text(strings.Repeat("k", 500), 0, "x")})
		a.Publish(Message{Stored: true})
		time.Sleep(time.Second)
		hb.take()

		// During an outage nothing blocks, and after it everybody looks again.
		w.set(true)
		synctest.Wait()
		a.Publish(Message{Stored: true})
		a.Publish(Message{Text: text("k", 0, "lost")})
		time.Sleep(time.Minute)
		if got := hb.take(); len(got) != 0 {
			t.Fatalf("heard %+v during an outage", got)
		}
		w.set(false)
		time.Sleep(retryMost)
		if got := hb.take(); len(got) == 0 || !got[0].Stored || !got[0].Work {
			t.Fatalf("after an outage: %+v; want to be told to look", got)
		}
		cancel()
		synctest.Wait()
	})
}

func TestChoice(t *testing.T) {
	h := func(Message, bool) {}
	for _, tc := range []struct {
		name string
		n    store.Notifier
		want string
	}{{"", nil, "memory"}, {"", newWire(1), "notify"}, {"memory", newWire(1), "memory"}, {"poll", nil, "poll"},
		{"postgres", newWire(1), "notify"}, {"postgres", nil, ""}, {"kafka", nil, ""}} {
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
	until := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
		}
	}
	until("b doesn't listen", func() bool { return len(hb.take()) > 0 })
	works := func() {
		t.Helper()
		var at int64
		hb.take()
		until("no text gets through", func() bool {
			a.Publish(Message{Text: text("k", at, "x")})
			at++
			for _, m := range hb.take() {
				if m.Text != nil {
					return true
				}
			}
			return false
		})
	}
	works()
	for range 3 {
		db.Exec(t, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE application_name LIKE 'botcore\_' || md5(current_schema()) || '/%'`)
		until("b isn't told to look again", func() bool {
			for _, m := range hb.take() {
				if m.Stored && m.Work {
					return true
				}
			}
			return false
		})
		works()
	}
}

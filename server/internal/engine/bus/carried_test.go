package bus

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// listener is a carrier that only notes what it is asked to listen to.
type listener struct {
	mu      sync.Mutex
	labels  map[Label]int
	stopped chan struct{} // closed when Run has returned
	r       Receiver
	flushed chan []byte // the wake-ups that it was given
}

func newListener() *listener {
	return &listener{labels: map[Label]int{}, stopped: make(chan struct{}), flushed: make(chan []byte, 16)}
}

func (l *listener) Run(ctx context.Context, r Receiver) {
	defer close(l.stopped)
	l.mu.Lock()
	l.r = r
	l.mu.Unlock()
	<-ctx.Done()
}
func (l *listener) Wake(msg []byte)           { l.flushed <- msg }
func (l *listener) Text(_, _ Label, _ []byte) {}
func (l *listener) Listen(_ Of, label Label) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.labels[label]++
}
func (l *listener) Unlisten(_ Of, label Label) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.labels[label]--; l.labels[label] == 0 {
		delete(l.labels, label)
	}
}
func (l *listener) Settle(context.Context) {}
func (l *listener) Flush(context.Context)  {}
func (l *listener) Status() Status         { return Status{State: Listening} }
func (l *listener) listens() map[Label]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[Label]int{}
	for k, v := range l.labels {
		out[k] = v
	}
	return out
}

func carriedOver(t *testing.T, c Carrier, key func(context.Context) (instkey.Bus, error)) *carried {
	t.Helper()
	b, err := NewCarried(Carried{Carrier: c, Key: key, Wake: func(Kind, []string, bool) {}, Text: func(Text) {},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return b.(*carried)
}

// Readers come and go while the bus reads the key of the installation. Whoever
// is there when it has the key is listened for, whichever of the two was first.
func TestWantWhileStarting(t *testing.T) {
	need := Need{Roots: []Root{{ID: "root", Tenant: "acme"}}}
	for range 300 {
		l := newListener()
		has := make(chan struct{})
		b := carriedOver(t, l, func(ctx context.Context) (instkey.Bus, error) {
			select {
			case <-has:
			case <-ctx.Done():
				return instkey.Bus{}, ctx.Err()
			}
			return testBus, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		ran := make(chan struct{})
		go func() { defer close(ran); b.Run(ctx) }()
		if b.State() != Starting {
			t.Fatal("the bus is not starting")
		}
		// The last one of each goroutine stays.
		var wg sync.WaitGroup
		last := make([]struct {
			release func()
			ready   <-chan struct{}
		}, 4)
		for i := range last {
			wg.Go(func() {
				for n := 0; ; n++ {
					release, ready := b.Want(need)
					if n >= 20 && b.State() != Starting {
						last[i].release, last[i].ready = release, ready
						return
					}
					release()
				}
			})
		}
		close(has)
		wg.Wait()
		for _, r := range last {
			select {
			case <-r.ready:
			case <-time.After(settleWithin / 2):
				t.Fatalf("a reader that came while the bus started never hears that it is listened for; the carrier listens to %v", l.listens())
			}
		}
		if got := l.listens(); len(got) != 1 {
			t.Fatalf("with readers, the carrier listens to %v, and should listen to one label once", got)
		}
		for _, n := range l.listens() {
			if n != 1 {
				t.Fatalf("the carrier was asked %d times for a label", n)
			}
		}
		for _, r := range last {
			r.release()
		}
		if got := l.listens(); len(got) != 0 {
			t.Fatalf("without readers, the carrier still listens to %v", got)
		}
		cancel()
		<-ran
		b.Close()
		<-l.stopped
	}
}

// The carrier goes on after Run, so that Flush can send what the last calls did,
// and ends with Close. What arrives in between is dropped.
func TestCarrierOutlivesRun(t *testing.T) {
	l := newListener()
	var heard atomic.Int32
	b, err := NewCarried(Carried{Carrier: l, Key: func(context.Context) (instkey.Bus, error) { return testBus, nil },
		Wake: func(_ Kind, _ []string, here bool) {
			if !here {
				heard.Add(1)
			}
		}, Text: func(Text) {}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	// Another instance with the same key makes the message.
	other := carriedOver(t, newListener(), func(context.Context) (instkey.Bus, error) { return instkey.Bus{}, nil })
	keys, err := NewKeys(testBus)
	if err != nil {
		t.Fatal(err)
	}
	wake := keys.sealed(sealedWake, encodeWake(other.me, Deleted, nil))

	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan struct{})
	go func() { defer close(ran); b.Run(ctx) }()
	receiver := func() Receiver {
		for {
			l.mu.Lock()
			r := l.r
			l.mu.Unlock()
			if r != nil {
				return r
			}
			time.Sleep(time.Millisecond)
		}
	}()
	receiver.Wake(wake)
	for deadline := time.Now().Add(5 * time.Second); heard.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a wake-up that arrived while the bus ran was not passed on")
		}
	}
	cancel()
	<-ran
	select {
	case <-l.stopped:
		t.Fatal("the carrier ended with Run, before Flush")
	default:
	}
	receiver.Wake(wake)
	b.Publish(Deleted)
	b.Flush(t.Context())
	select {
	case <-l.flushed:
	default:
		t.Error("Flush gave the carrier nothing to send after Run")
	}
	b.Close()
	select {
	case <-l.stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not end the carrier")
	}
	b.Close() // twice is fine
	time.Sleep(20 * time.Millisecond)
	if n := heard.Load(); n != 1 {
		t.Errorf("%d wake-ups were passed on; the one after Run should be dropped", n)
	}
}

// While the key of the installation can't be read, nothing can be listened to,
// and readers don't wait for it: they get the text from the log.
func TestWantWithoutTheKey(t *testing.T) {
	failed := make(chan struct{}, 1)
	b := carriedOver(t, newListener(), func(context.Context) (instkey.Bus, error) {
		select {
		case failed <- struct{}{}:
		default:
		}
		return instkey.Bus{}, context.DeadlineExceeded
	})
	need := Need{Tenants: []string{"acme"}, Roots: []Root{{ID: "root", Tenant: "other"}}}
	_, early := b.Want(need) // before anybody knows
	go b.Run(t.Context())
	<-failed
	for _, ready := range []<-chan struct{}{early, func() <-chan struct{} {
		for b.State() != Polling {
			time.Sleep(time.Millisecond)
		}
		_, late := b.Want(need)
		return late
	}()} {
		select {
		case <-ready:
		case <-time.After(settleWithin / 2):
			t.Fatal("a reader waits for a bus that can't read its key")
		}
	}
}

// private is a listener that is Private.
type private struct{ *listener }

func (private) Private() {}

// Messages are sealed on any carrier that doesn't say that it is private, whatever the
// setting. On a private one the setting decides what an instance sends, and it takes both
// forms, so that two instances with different settings hear each other.
func TestWhatIsSealed(t *testing.T) {
	keys, err := NewKeys(testBus)
	if err != nil {
		t.Fatal(err)
	}
	other := strings.Repeat("o", senderLen)
	wakes := map[string][]byte{"sealed": keys.sealed(sealedWake, encodeWake(other, Deleted, nil)), "not sealed": plain(sealedWake, encodeWake(other, Deleted, nil))}
	for name, tc := range map[string]struct {
		private, encrypt bool
		sends            string
		takes            []string
	}{
		"any carrier":                     {false, false, "sealed", []string{"sealed"}},
		"any carrier, with the setting":   {false, true, "sealed", []string{"sealed"}},
		"private carrier":                 {true, false, "not sealed", []string{"sealed", "not sealed"}},
		"private carrier and the setting": {true, true, "sealed", []string{"sealed", "not sealed"}},
	} {
		t.Run(name, func(t *testing.T) {
			l := newListener()
			var c Carrier = l
			if tc.private {
				c = private{l}
			}
			var heard int
			var log strings.Builder
			made, err := NewCarried(Carried{Carrier: c, Encrypt: tc.encrypt, Key: func(context.Context) (instkey.Bus, error) { return testBus, nil },
				Wake: func(_ Kind, _ []string, here bool) {
					if !here {
						heard++
					}
				}, Text: func(Text) {}, Logger: slog.New(slog.NewTextHandler(&log, nil))})
			if err != nil {
				t.Fatal(err)
			}
			b := made.(*carried)
			b.keys.Store(keys)
			b.Publish(Deleted)
			b.Flush(t.Context())
			if msg := <-l.flushed; (msg[0] == notSealed) != (tc.sends == "not sealed") {
				t.Errorf("it sends %x; want it %s", msg[0], tc.sends)
			}
			for form, msg := range wakes {
				for range 2 {
					_, ok := b.opened(sealedWake, msg)
					if want := slices.Contains(tc.takes, form); ok != want {
						t.Errorf("one that is %s is taken: %v; want %v", form, ok, want)
					}
				}
				if _, ok := b.opened(sealedText, msg); ok {
					t.Errorf("a wake-up that is %s is taken as text", form)
				}
			}
			for _, short := range [][]byte{nil, {notSealed}, {sealVersion}} {
				if _, ok := b.opened(sealedWake, short); ok {
					t.Errorf("%x is taken", short)
				}
			}
			if n := strings.Count(log.String(), "another value of BOTCORE_BUS_ENCRYPT"); n != len(tc.takes)-1 {
				t.Errorf("the log says %d times that another instance differs; want %d:\n%s", n, len(tc.takes)-1, log.String())
			}
		})
	}
}

// testBus are the keys of the bus of an installation of the tests.
var testBus = instkey.New().Bus()

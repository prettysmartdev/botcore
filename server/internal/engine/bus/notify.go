package bus

import (
	"context"
	"crypto/rand"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

const (
	// sendGap is the least time between two messages. Each is a commit, and
	// Postgres lets the commits that notify through one at a time.
	sendGap = 10 * time.Millisecond
	// sendWithin is how long one may take before the connection counts as
	// broken.
	sendWithin = 5 * time.Second
	retryMost  = 5 * time.Second
	// oddEvery is the least time between two lines in the log about messages
	// that are not botcore's.
	oddEvery = time.Minute
)

// retry is the wait before another attempt. A part of it is by chance, so that
// instances don't come back in step.
var retry = pace.Backoff{First: 50 * time.Millisecond, Most: retryMost, Jitter: true}

// notify is a bus through the store's Notifier. What this instance publishes
// it hears at once, and not again when it comes back.
type notify struct {
	noText
	n     store.Notifier
	h     Handler
	heard *limited // for what others send
	log   *slog.Logger
	me    string
	state atomic.Int32 // a State
	// metrics is off if it is nil.
	metrics *telemetry.Metrics

	mu      sync.Mutex
	waiting Kind // to be sent
	signal  pace.Nudge

	// Of messages that are not botcore's. Only the listener uses them.
	odd     int
	oddTold time.Time
}

func newNotify(n store.Notifier, h Handler, log *slog.Logger) *notify {
	return &notify{n: n, h: h, heard: newLimited(h), log: log, me: rand.Text()[:senderLen], signal: pace.NewNudge()}
}

func (b *notify) State() State { return State(b.state.Load()) }

func (b *notify) Status() Status { return Status{State: b.State()} }

func (b *notify) Publish(k Kind) {
	b.h(k, nil, true)
	b.wait(k)
}

// Stored says for whom to this instance only. Anyone who may use the database can
// read a notification, so it names no tenant.
func (b *notify) Stored(tenants []string) {
	b.h(Stored, tenants, true)
	b.wait(Stored)
}

// wait adds what is to be sent.
func (b *notify) wait(k Kind) {
	b.mu.Lock()
	b.waiting |= k
	b.mu.Unlock()
	b.signal.Poke()
}

func (b *notify) Run(ctx context.Context) {
	defer b.heard.stop()
	var wg sync.WaitGroup
	wg.Go(func() { b.listen(ctx) })
	wg.Go(func() { b.send(ctx) })
	wg.Wait()
}

func (b *notify) listen(ctx context.Context) {
	for attempt := 0; ctx.Err() == nil; attempt++ {
		var since time.Time
		listen := func() error {
			return b.n.Listen(ctx, func() {
				since = time.Now()
				if State(b.state.Swap(int32(Listening))) == Polling {
					b.metrics.BusReconnected(ctx)
				}
				if attempt > 0 {
					b.log.Info("bus: listening again")
				}
				// Anything may have happened meanwhile.
				b.h(all, nil, false)
			}, b.receive)
		}
		err := pace.Caught(b.log, "listening to other instances", listen)
		if ctx.Err() != nil {
			return
		}
		if State(b.state.Swap(int32(Polling))) != Polling {
			b.metrics.BusFellBack(ctx)
		}
		if attempt == 0 || !since.IsZero() {
			b.log.Warn("bus: this instance can't hear others; until it can, it looks at the database instead", "err", err)
		}
		if !since.IsZero() && time.Since(since) > retryMost {
			attempt = 0
		}
		pace.Sleep(ctx, retry.After(attempt+1))
	}
}

// receive takes a message that anyone may have sent.
func (b *notify) receive(s string) {
	from, k, ok := decode(s)
	if !ok {
		// Its text is a stranger's, so it stays out of the log.
		if b.odd++; time.Since(b.oddTold) >= oddEvery {
			b.log.Warn("bus: messages that are not botcore's were ignored; another program uses its channel", "messages", b.odd)
			b.odd, b.oddTold = 0, time.Now()
		}
		return
	}
	if from != b.me {
		b.metrics.BusReceived(context.Background(), len(s))
		b.heard.take(k, nil)
	}
}

func (b *notify) take() Kind {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := b.waiting
	b.waiting = 0
	return k
}

func (b *notify) send(ctx context.Context) {
	var s store.Sender
	defer func() {
		if s != nil {
			s.Close()
		}
	}()
	for attempt := 0; ctx.Err() == nil; {
		select {
		case <-ctx.Done():
			return
		case <-b.signal.C():
		}
		k := b.take()
		if k == 0 {
			continue
		}
		err := pace.Caught(b.log, "telling other instances", func() (err error) {
			if s == nil {
				if s, err = b.n.Sender(ctx); err != nil {
					s = nil
					return err
				}
			}
			sending, cancel := context.WithTimeout(ctx, sendWithin)
			defer cancel()
			return s.Send(sending, encode(b.me, k))
		})
		if err == nil {
			attempt = 0
			b.metrics.BusSent(ctx, len(encode(b.me, k)))
			pace.Sleep(ctx, sendGap)
			continue
		}
		if ctx.Err() != nil {
			b.wait(k) // for Flush
			return
		}
		if s != nil {
			s.Close()
			s = nil
		}
		if attempt == 0 {
			b.log.Warn("bus: can't tell other instances; they look at the database instead", "err", err)
		}
		attempt++
		pace.Sleep(ctx, retry.After(attempt))
		b.wait(k)
	}
}

// Close implements Bus. Nothing goes on after Run.
func (b *notify) Close() {}

func (b *notify) Flush(ctx context.Context) {
	k := b.take()
	if k == 0 {
		return
	}
	s, err := b.n.Sender(ctx)
	if err == nil {
		err = s.Send(ctx, encode(b.me, k))
		s.Close()
	}
	if err != nil {
		b.log.Warn("bus: can't tell other instances of the last changes; they look at the database instead", "err", err)
	} else {
		b.metrics.BusSent(ctx, len(encode(b.me, k)))
	}
}

// On the wire, a message is the sender, a colon and a letter for each kind, such
// as "KW3V6Q2M7XA4:sc". The sender only serves to know one's own messages.
// Nothing else may ever go into one.
const (
	// letters has the kinds in the order of their bits.
	letters = "swdcfi"
	// mostLetters leaves room for the kinds of later versions.
	mostLetters = 26
)

func encode(from string, k Kind) string {
	out := from + ":"
	for i := range len(letters) {
		if k.Has(1 << i) {
			out += letters[i : i+1]
		}
	}
	return out
}

// decode reads a message, and reports whether it has the form of one. It leaves
// out kinds that it doesn't know, so versions can run beside each other.
func decode(s string) (from string, k Kind, ok bool) {
	from, kinds, ok := strings.Cut(s, ":")
	if !ok || len(from) != senderLen || kinds == "" || len(kinds) > mostLetters {
		return "", 0, false
	}
	for _, c := range []byte(from) {
		if (c < 'A' || c > 'Z') && (c < '2' || c > '7') {
			return "", 0, false
		}
	}
	for _, c := range []byte(kinds) {
		if c < 'a' || c > 'z' {
			return "", 0, false
		}
		if i := strings.IndexByte(letters, c); i >= 0 {
			k |= 1 << i
		}
	}
	return from, k, true
}

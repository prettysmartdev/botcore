package bus

import (
	"context"
	"crypto/rand"
	"log/slog"
	mrand "math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const (
	// sendGap is the least time between two messages. Each is a commit, and
	// Postgres lets the commits that notify through one at a time.
	sendGap = 10 * time.Millisecond
	// sendWithin is how long one may take before the connection counts as
	// broken.
	sendWithin = 5 * time.Second
	retryFirst = 50 * time.Millisecond
	retryMost  = 5 * time.Second
	// oddEvery is the least time between two lines in the log about messages
	// that are not botcore's.
	oddEvery = time.Minute
)

// notify is a bus through the store's Notifier. What this instance publishes
// it hears at once, and not again when it comes back.
type notify struct {
	n     store.Notifier
	h     Handler
	heard *limited // for what others send
	log   *slog.Logger
	me    string

	mu      sync.Mutex
	waiting Kind // to be sent
	signal  chan struct{}

	// Of messages that are not botcore's. Only the listener uses them.
	odd     int
	oddTold time.Time
}

func newNotify(n store.Notifier, h Handler, log *slog.Logger) *notify {
	return &notify{n: n, h: h, heard: newLimited(h), log: log, me: rand.Text()[:senderLen], signal: make(chan struct{}, 1)}
}

func (b *notify) Publish(k Kind) {
	b.h(k, true)
	b.wait(k)
}

// wait adds what is to be sent.
func (b *notify) wait(k Kind) {
	b.mu.Lock()
	b.waiting |= k
	b.mu.Unlock()
	select {
	case b.signal <- struct{}{}:
	default:
	}
}

func (b *notify) Run(ctx context.Context) {
	defer b.heard.stop()
	var wg sync.WaitGroup
	wg.Go(func() { b.listen(ctx) })
	wg.Go(func() { b.send(ctx) })
	wg.Wait()
}

// retry waits before another attempt: longer after each one, and by chance, so
// that instances don't come back in step.
func retry(ctx context.Context, attempt int) {
	d := min(retryFirst<<min(attempt, 10), retryMost)
	pause(ctx, d/2+mrand.N(d/2))
}

func (b *notify) listen(ctx context.Context) {
	for attempt := 0; ctx.Err() == nil; attempt++ {
		var since time.Time
		err := b.n.Listen(ctx, func() {
			since = time.Now()
			if attempt > 0 {
				b.log.Info("bus: listening again")
			}
			// Anything may have happened meanwhile.
			b.h(all, false)
		}, b.receive)
		if ctx.Err() != nil {
			return
		}
		if attempt == 0 || !since.IsZero() {
			b.log.Warn("bus: this instance can't hear others; until it can, it looks at the database instead", "err", err)
		}
		if !since.IsZero() && time.Since(since) > retryMost {
			attempt = 0
		}
		retry(ctx, attempt)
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
		b.heard.take(k)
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
		case <-b.signal:
		}
		k := b.take()
		if k == 0 {
			continue
		}
		err := func() (err error) {
			if s == nil {
				if s, err = b.n.Sender(ctx); err != nil {
					s = nil
					return err
				}
			}
			sending, cancel := context.WithTimeout(ctx, sendWithin)
			defer cancel()
			return s.Send(sending, encode(b.me, k))
		}()
		if err == nil {
			attempt = 0
			pause(ctx, sendGap)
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
		retry(ctx, attempt)
		attempt++
		b.wait(k)
	}
}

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
	}
}

func pause(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// On the wire, a message is the sender, a colon and a letter for each kind, such
// as "KW3V6Q2M7XA4:sc". The sender only serves to know one's own messages.
// Nothing else may ever go into one.
const (
	senderLen = 12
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

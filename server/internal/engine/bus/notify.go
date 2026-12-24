package bus

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	mrand "math/rand/v2"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const (
	// sendGap is the least time between two batches. Every batch is a commit,
	// and Postgres lets the commits that notify through one at a time.
	sendGap = 10 * time.Millisecond
	// sendWithin is how long a batch may take before the connection counts as
	// broken.
	sendWithin = 5 * time.Second
	// maxWaiting is how many bytes of early text may wait to be sent. More is
	// dropped, as the same text is stored soon.
	maxWaiting = 1 << 20
	// payloadsPerSend is how many payloads one batch has at most.
	payloadsPerSend = 64
	retryFirst      = 50 * time.Millisecond
	retryMost       = 5 * time.Second
)

// notify is a bus through the store's Notifier. What this instance publishes
// it hears at once, and not again when it comes back.
type notify struct {
	n   store.Notifier
	h   Handler
	log *slog.Logger
	me  string

	mu      sync.Mutex
	waiting outgoing
	bytes   int
	signal  chan struct{}
}

// outgoing is what waits to be sent. The flags melt into one, and pieces of
// text that follow each other do too.
type outgoing struct {
	stored, work, deleted bool
	cancels               []Cancel
	texts                 []Text
}

// payload is the form on the wire. An instance ignores fields that it doesn't
// know, so versions can run beside each other.
type payload struct {
	From    string     `json:"f"`
	Stored  bool       `json:"s,omitempty"`
	Work    bool       `json:"w,omitempty"`
	Deleted bool       `json:"d,omitempty"`
	Cancels []Cancel   `json:"c,omitempty"`
	Texts   []wireText `json:"x,omitempty"`
}

type wireText struct {
	Thread  string      `json:"h"`
	Root    string      `json:"r"`
	Scope   model.Scope `json:"s"`
	Turn    string      `json:"t"`
	Step    string      `json:"k"`
	Attempt int         `json:"a"`
	Offset  int64       `json:"o"`
	Text    string      `json:"x"`
}

func newNotify(n store.Notifier, h Handler, log *slog.Logger) *notify {
	return &notify{n: n, h: h, log: log, me: rand.Text()[:12], signal: make(chan struct{}, 1)}
}

func (b *notify) Publish(m Message) {
	b.h(m, true)
	b.mu.Lock()
	w := &b.waiting
	w.stored, w.work, w.deleted = w.stored || m.Stored, w.work || m.Work, w.deleted || m.Deleted
	if m.Cancel != nil && len(w.cancels) < 1000 {
		w.cancels = append(w.cancels, *m.Cancel)
	}
	if t := m.Text; t != nil && b.bytes+len(t.Text) <= maxWaiting {
		b.bytes += len(t.Text)
		joined := false
		// Pieces of one step are near each other, if not next to.
		for i := len(w.texts) - 1; i >= 0 && i >= len(w.texts)-64; i-- {
			p := &w.texts[i]
			if p.Thread == t.Thread && p.Step == t.Step && p.Turn == t.Turn {
				if joined = p.Attempt == t.Attempt && p.Offset+int64(len(p.Text)) == t.Offset; joined {
					p.Text += t.Text
				}
				break
			}
		}
		if !joined {
			w.texts = append(w.texts, *t)
		}
	}
	b.mu.Unlock()
	select {
	case b.signal <- struct{}{}:
	default:
	}
}

func (b *notify) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { b.listen(ctx) })
	wg.Go(func() { b.send(ctx) })
	wg.Wait()
}

// retry waits before another attempt: longer after each one, and by chance, so
// that instances don't come back in step.
func retry(ctx context.Context, attempt int) {
	d := min(retryFirst<<min(attempt, 10), retryMost)
	t := time.NewTimer(d/2 + mrand.N(d/2))
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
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
			b.h(Message{Stored: true, Work: true, Deleted: true}, false)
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

func (b *notify) receive(s string) {
	var p payload
	if err := json.Unmarshal([]byte(s), &p); err != nil {
		b.log.Warn("bus: a message that is not botcore's", "err", err)
		return
	}
	if p.From == b.me {
		return
	}
	if p.Stored || p.Work || p.Deleted {
		b.h(Message{Stored: p.Stored, Work: p.Work, Deleted: p.Deleted}, false)
	}
	for _, c := range p.Cancels {
		b.h(Message{Cancel: &c}, false)
	}
	for _, t := range p.Texts {
		b.h(Message{Text: &Text{Scope: t.Scope, Root: t.Root, EarlyText: model.EarlyText{
			Thread: t.Thread, Turn: t.Turn, Step: t.Step, Attempt: t.Attempt, Offset: t.Offset, Text: t.Text}}}, false)
	}
}

func (b *notify) take() outgoing {
	b.mu.Lock()
	defer b.mu.Unlock()
	w := b.waiting
	b.waiting, b.bytes = outgoing{}, 0
	return w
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
		w := b.take()
		err := func() (err error) {
			if s == nil {
				if s, err = b.n.Sender(ctx); err != nil {
					s = nil
					return err
				}
			}
			all := b.encode(w)
			for len(all) > 0 {
				n := min(len(all), payloadsPerSend)
				sending, cancel := context.WithTimeout(ctx, sendWithin)
				err := s.Send(sending, all[:n])
				cancel()
				if err != nil {
					return err
				}
				all = all[n:]
			}
			return nil
		}()
		if err == nil {
			attempt = 0
			pause(ctx, sendGap)
			continue
		}
		if ctx.Err() != nil {
			return
		}
		if s != nil {
			s.Close()
			s = nil
		}
		if attempt == 0 {
			b.log.Warn("bus: can't tell other instances; they look at the database instead", "err", err)
		}
		// Text would be stale by then. The rest still counts.
		b.mu.Lock()
		b.waiting.stored = b.waiting.stored || w.stored
		b.waiting.work = b.waiting.work || w.work
		b.waiting.deleted = b.waiting.deleted || w.deleted
		b.mu.Unlock()
		retry(ctx, attempt)
		attempt++
		select {
		case b.signal <- struct{}{}:
		default:
		}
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

// encode packs what waits into payloads that fit. A piece of text that is too
// long is cut. A text that can't fit at all, because the names around it are
// that long, is left out.
func (b *notify) encode(w outgoing) []string {
	limit := b.n.MaxPayload()
	head := payload{From: b.me, Stored: w.stored, Work: w.work, Deleted: w.deleted}
	var out []string
	cur, size := head, len(marshal(head))
	empty := !w.stored && !w.work && !w.deleted
	flush := func() {
		if !empty {
			out = append(out, string(marshal(cur)))
		}
		cur, empty = payload{From: b.me}, true
		size = len(marshal(cur))
	}
	// room makes room for an item of n bytes, with its comma and its list.
	room := func(n int) bool {
		n += 8
		if size+n > limit {
			flush()
		}
		if size+n > limit {
			return false
		}
		size += n
		empty = false
		return true
	}
	for _, c := range w.cancels {
		if room(len(marshal(c))) {
			cur.Cancels = append(cur.Cancels, c)
		}
	}
	for _, t := range w.texts {
		wt := wireText{Thread: t.Thread, Root: t.Root, Scope: t.Scope, Turn: t.Turn, Step: t.Step, Attempt: t.Attempt, Offset: t.Offset}
		around := len(marshal(wt)) + 64 // the offset grows
		for rest := t.Text; rest != ""; {
			n := cut(rest, limit-around-len(marshal(payload{From: b.me})))
			if n == 0 {
				break
			}
			wt.Text = rest[:n]
			if !room(len(marshal(wt))) {
				break
			}
			cur.Texts = append(cur.Texts, wt)
			wt.Offset += int64(n)
			rest = rest[n:]
		}
	}
	flush()
	return out
}

// cut is how many bytes of s, up to the end of a character, take at most limit
// bytes as JSON.
func cut(s string, limit int) int {
	n := min(len(s), max(limit, 0))
	for n > 0 {
		for n < len(s) && n > 0 && !utf8.RuneStart(s[n]) {
			n--
		}
		size := len(marshal(s[:n]))
		if size <= limit {
			return n
		}
		n = min(n-1, n*limit/size)
	}
	return 0
}

func marshal(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // strings and numbers can't fail
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

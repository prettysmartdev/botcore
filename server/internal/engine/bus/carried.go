package bus

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

const (
	// wakeGap is the least time between two wake-ups that this instance sends.
	// Those that come within it go out as one.
	wakeGap = 2 * time.Millisecond
	// settleWithin is how long listening may take to be in place before readers
	// stop waiting for it.
	settleWithin = 2 * time.Second
	// watchEvery is how often the state of the carrier is looked at.
	watchEvery = 250 * time.Millisecond
)

// keyRetry is the wait before the key of the installation is read again.
var keyRetry = pace.Backoff{First: 100 * time.Millisecond, Most: 5 * time.Second, Jitter: true}

// carried is a bus over a Carrier. It carries wake-ups and early text, sealed unless the
// carrier is Private. What this instance publishes it hears at once, and not again when it comes back.
type carried struct {
	c       Carrier
	key     func(context.Context) (instkey.Bus, error)
	h       Handler
	text    func(Text)
	heard   *limited // for the wake-ups of others
	log     *slog.Logger
	me      string
	metrics *telemetry.Metrics
	keys    atomic.Pointer[Keys]
	private bool        // the carrier is, so a message that isn't sealed is taken
	seals   bool        // what this instance sends
	mixed   atomic.Bool // whether it was said that another instance does otherwise
	failed  atomic.Bool // the key couldn't be read

	mu      sync.Mutex
	waiting Kind                // to be sent
	stored  map[string]struct{} // the tenants of Stored in waiting
	any     bool                // and whether it is for more than these
	signal  pace.Nudge
	// Who needs the text of what here. A tenant covers its roots.
	tenants map[string]*want
	roots   map[string]*want
	below   map[string]map[string]struct{} // the roots in roots, by tenant

	// The carrier goes on after Run, for Flush, until Close: stop ends it, and
	// stopped is closed when it has ended. Both are nil while it doesn't run. What
	// arrives after Run is dropped, because nobody acts on it any more.
	stop    context.CancelFunc
	stopped chan struct{}
	over    atomic.Bool

	// Of messages that are not botcore's.
	odd     int
	oddTold time.Time
}

// want is one label and how many readers need it.
type want struct {
	n      int
	tenant string        // of a root
	ready  chan struct{} // closed when the carrier listens, or can't for now
	once   sync.Once
}

func (w *want) done() { w.once.Do(func() { close(w.ready) }) }

// Carried is the configuration of a bus over a Carrier.
type Carried struct {
	Carrier Carrier
	// Key reads the key of the installation.
	Key func(context.Context) (instkey.Bus, error)
	// Encrypt has the messages sealed on a Private carrier too. On any other they always
	// are.
	Encrypt bool
	// Wake gets the wake-ups, and Text the early text of other instances.
	Wake   Handler
	Text   func(Text)
	Logger *slog.Logger
}

// NewCarried builds a bus over a carrier.
func NewCarried(o Carried) (Bus, error) {
	if o.Carrier == nil || o.Key == nil || o.Wake == nil || o.Text == nil || o.Logger == nil {
		return nil, errors.New("a bus over a carrier needs the carrier, the key of the installation, both handlers and a logger")
	}
	_, private := o.Carrier.(Private)
	return &carried{c: o.Carrier, private: private, seals: o.Encrypt || !private, key: o.Key, h: o.Wake, text: o.Text, heard: newLimited(o.Wake), log: o.Logger,
		me: rand.Text()[:senderLen], signal: pace.NewNudge(), stored: map[string]struct{}{},
		tenants: map[string]*want{}, roots: map[string]*want{}, below: map[string]map[string]struct{}{}}, nil
}

func (b *carried) State() State { return b.Status().State }

func (b *carried) Status() Status {
	if b.keys.Load() == nil {
		if b.failed.Load() {
			return Status{State: Polling}
		}
		return Status{State: Starting}
	}
	return b.c.Status()
}

func (b *carried) Publish(k Kind) {
	b.h(k, nil, true)
	b.wait(k, nil, k.Has(Stored))
}

func (b *carried) Stored(tenants []string) {
	b.h(Stored, tenants, true)
	b.wait(Stored, tenants, len(tenants) == 0)
}

// wait adds what is to be sent.
func (b *carried) wait(k Kind, tenants []string, any bool) {
	b.mu.Lock()
	b.waiting |= k
	b.any = b.any || any
	for _, t := range tenants {
		if len(b.stored) >= mostTenants {
			b.any = true
			break
		}
		b.stored[t] = struct{}{}
	}
	b.mu.Unlock()
	b.signal.Poke()
}

// message is what the carrier gets for content of this kind.
func (b *carried) message(keys *Keys, kind byte, content []byte) []byte {
	if !b.seals {
		return plain(kind, content)
	}
	return keys.sealed(kind, content)
}

// take returns the message with the wake-up that waits, or nil.
func (b *carried) take(keys *Keys) []byte {
	b.mu.Lock()
	k := b.waiting
	var tenants []string
	if !b.any {
		tenants = slices.Collect(maps.Keys(b.stored))
	}
	b.waiting, b.any = 0, false
	clear(b.stored)
	b.mu.Unlock()
	if k == 0 {
		return nil
	}
	return b.message(keys, sealedWake, encodeWake(b.me, k, tenants))
}

// Text sends a piece to the instances that have readers for it. The caller has
// given it to its own readers.
func (b *carried) Text(t Text) {
	keys := b.keys.Load()
	if keys == nil || len(t.Scope) == 0 || len(t.Text) > MostText {
		return
	}
	msg := b.message(keys, sealedText, encodeText(b.me, t))
	b.c.Text(keys.Label(OfTenant, t.Scope.Tenant()), keys.Label(OfRoot, t.Root), msg)
	b.metrics.BusSent(context.Background(), len(msg))
}

func (b *carried) Run(ctx context.Context) {
	defer b.heard.stop()
	keys := b.readKey(ctx)
	if keys == nil {
		return
	}
	// Those who asked before the key was there.
	b.mu.Lock()
	b.keys.Store(keys)
	var late []*want
	for name, w := range b.tenants {
		b.c.Listen(OfTenant, keys.Label(OfTenant, name))
		late = append(late, w)
	}
	for id, w := range b.roots {
		if b.tenants[w.tenant] == nil {
			b.c.Listen(OfRoot, keys.Label(OfRoot, id))
		}
		late = append(late, w)
	}
	// The carrier doesn't end with ctx: what is committed while the instance stops
	// is still to be sent, by Flush.
	carrying, stop := context.WithCancel(context.WithoutCancel(ctx))
	stopped := make(chan struct{})
	b.stop, b.stopped = stop, stopped
	b.mu.Unlock()
	go func() {
		defer close(stopped)
		_ = pace.Caught(b.log, "carrying messages between instances", func() error { b.c.Run(carrying, receiver{b}); return nil })
	}()
	var wg sync.WaitGroup
	wg.Go(func() { b.settle(ctx, late) })
	wg.Go(func() { b.send(ctx, keys) })
	wg.Go(func() { b.watch(ctx) })
	wg.Wait()
	b.over.Store(true)
}

// Close implements Bus.
func (b *carried) Close() {
	b.mu.Lock()
	stop, stopped := b.stop, b.stopped
	b.stop, b.stopped = nil, nil
	b.mu.Unlock()
	if stop != nil {
		stop()
		<-stopped
	}
}

// readKey reads the key of the installation, for as long as it takes.
func (b *carried) readKey(ctx context.Context) *Keys {
	for attempt := 1; ctx.Err() == nil; attempt++ {
		var keys *Keys
		err := pace.Caught(b.log, "reading the key of the installation for the bus", func() error {
			key, err := b.key(ctx)
			if err == nil {
				keys, err = NewKeys(key)
			}
			return err
		})
		if err == nil {
			b.failed.Store(false)
			return keys
		}
		if ctx.Err() != nil {
			break
		}
		if !b.failed.Swap(true) {
			// The readers who wait to be listened for go on without.
			b.mu.Lock()
			for _, w := range b.tenants {
				w.done()
			}
			for _, w := range b.roots {
				w.done()
			}
			b.mu.Unlock()
			b.metrics.BusFellBack(ctx)
			b.log.Warn("bus: this instance can't make the keys of the bus, so it can't hear others; until it can, it looks at the database instead", "err", err)
		}
		pace.Sleep(ctx, keyRetry.After(attempt))
	}
	return nil
}

// watch counts the changes of the state, and has everybody look when the
// instance hears the others again: anything may have happened meanwhile.
func (b *carried) watch(ctx context.Context) {
	was := Starting
	if b.failed.Load() {
		was = Polling
	}
	var joined uint64
	t := time.NewTicker(watchEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		st := b.c.Status()
		is := st.State
		switch {
		case is == Starting:
			continue
		case is == was:
			if is == Listening && st.Joined != joined {
				joined = st.Joined
				b.h(all, nil, false)
			}
			continue
		case is == Listening:
			if was == Polling {
				b.metrics.BusReconnected(ctx)
			}
			joined = st.Joined
			b.h(all, nil, false)
		case is == Polling:
			b.metrics.BusFellBack(ctx)
		}
		was = is
	}
}

func (b *carried) send(ctx context.Context, keys *Keys) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.signal.C():
		}
		if msg := b.take(keys); msg != nil {
			b.c.Wake(msg)
			b.metrics.BusSent(ctx, len(msg))
		}
		pace.Sleep(ctx, wakeGap)
	}
}

func (b *carried) Flush(ctx context.Context) {
	keys := b.keys.Load()
	if keys == nil {
		return
	}
	if msg := b.take(keys); msg != nil {
		b.c.Wake(msg)
		b.metrics.BusSent(ctx, len(msg))
	}
	b.c.Flush(ctx)
}

// receiver is what the carrier delivers to.
type receiver struct{ b *carried }

func (r receiver) Wake(msg []byte) {
	if !r.b.over.Load() {
		r.b.gotWake(msg)
	}
}

func (r receiver) Text(msg []byte) {
	if !r.b.over.Load() {
		r.b.gotText(msg)
	}
}

func (b *carried) gotWake(msg []byte) {
	plain, ok := b.opened(sealedWake, msg)
	if !ok {
		return
	}
	from, k, tenants, ok := decodeWake(plain)
	if !ok {
		b.dropped(errUnreadable)
		return
	}
	if from == b.me || k == 0 {
		return
	}
	b.metrics.BusReceived(context.Background(), len(msg))
	b.heard.take(k, tenants)
}

func (b *carried) gotText(msg []byte) {
	plain, ok := b.opened(sealedText, msg)
	if !ok {
		return
	}
	from, t, ok := decodeText(plain)
	if !ok {
		b.dropped(errUnreadable)
		return
	}
	if from == b.me {
		return
	}
	b.metrics.BusReceived(context.Background(), len(msg))
	b.text(t)
}

func (b *carried) opened(kind byte, msg []byte) ([]byte, bool) {
	keys := b.keys.Load()
	if keys == nil {
		return nil, false
	}
	// On a private carrier both forms are good, whatever this instance sends: the setting
	// can differ between instances, as while it is being changed.
	open, seals := keys.open, true
	if b.private && len(msg) > 0 && msg[0] == notSealed {
		open, seals = openPlain, false
	}
	content, err := open(kind, msg)
	if err != nil {
		b.dropped(err)
		return nil, false
	}
	if seals != b.seals && !b.mixed.Swap(true) {
		b.log.Warn("bus: another instance has another value of BOTCORE_BUS_ENCRYPT; they hear each other, and each sends as its own value says", "encrypt", b.seals)
	}
	return content, true
}

// dropped counts a message that can't be used. What is in it is a stranger's, so it
// stays out of the log.
func (b *carried) dropped(err error) {
	reason := telemetry.BusStranger
	if errors.Is(err, errUnreadable) {
		reason = telemetry.BusUnreadable
	}
	b.metrics.BusDropped(context.Background(), reason)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.odd++; time.Since(b.oddTold) >= oddEvery {
		b.log.Warn("bus: messages that no instance of this installation made, or that this version can't read, were ignored", "messages", b.odd)
		b.odd, b.oddTold = 0, time.Now()
	}
}

// Want implements Bus. The instance listens to each label once, however many
// readers need it, and to a tenant in place of its roots.
func (b *carried) Want(n Need) (release func(), ready <-chan struct{}) {
	b.mu.Lock()
	// Under the lock: Run puts the key there and listens for those who asked
	// before, in one step.
	keys := b.keys.Load()
	// Without the key nothing can be listened to. While it can't be read, the
	// readers don't wait for it.
	cant := keys == nil && b.failed.Load()
	var wait []*want
	var settle []*want
	for _, name := range n.Tenants {
		w := b.tenants[name]
		if w == nil {
			w = &want{ready: make(chan struct{})}
			b.tenants[name] = w
			if cant {
				w.done()
			}
			if keys != nil {
				// First the tenant and then not its roots any more, so that nothing is
				// missed in between. What comes twice is skipped.
				b.c.Listen(OfTenant, keys.Label(OfTenant, name))
				for id := range b.below[name] {
					b.c.Unlisten(OfRoot, keys.Label(OfRoot, id))
				}
				settle = append(settle, w)
			}
		}
		w.n++
		wait = append(wait, w)
	}
	for _, r := range n.Roots {
		w := b.roots[r.ID]
		if w == nil {
			w = &want{tenant: r.Tenant, ready: make(chan struct{})}
			b.roots[r.ID] = w
			if b.below[r.Tenant] == nil {
				b.below[r.Tenant] = map[string]struct{}{}
			}
			b.below[r.Tenant][r.ID] = struct{}{}
			switch covers := b.tenants[r.Tenant]; {
			case covers != nil:
				// It is in place when the tenant is.
				go func() { <-covers.ready; w.done() }()
			case keys != nil:
				b.c.Listen(OfRoot, keys.Label(OfRoot, r.ID))
				settle = append(settle, w)
			case cant:
				w.done()
			}
		}
		w.n++
		wait = append(wait, w)
	}
	b.mu.Unlock()
	if len(settle) > 0 {
		go b.settle(context.Background(), settle)
	}
	var once sync.Once
	return func() { once.Do(func() { b.release(n) }) }, allReady(wait)
}

// settle marks labels as listened to, once the carrier has them in place or has
// tried for long enough.
func (b *carried) settle(ctx context.Context, wants []*want) {
	ctx, cancel := context.WithTimeout(ctx, settleWithin)
	defer cancel()
	_ = pace.Caught(b.log, "waiting for the bus to listen", func() error { b.c.Settle(ctx); return nil })
	for _, w := range wants {
		w.done()
	}
}

var listening = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

// allReady is closed when all of these are listened to.
func allReady(wants []*want) <-chan struct{} {
	wants = slices.DeleteFunc(wants, func(w *want) bool {
		select {
		case <-w.ready:
			return true
		default:
			return false
		}
	})
	if len(wants) == 0 {
		return listening
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, w := range wants {
			<-w.ready
		}
	}()
	return done
}

func (b *carried) release(n Need) {
	b.mu.Lock()
	defer b.mu.Unlock()
	keys := b.keys.Load() // under the lock, as in Want
	for _, r := range n.Roots {
		w := b.roots[r.ID]
		if w.n--; w.n > 0 {
			continue
		}
		delete(b.roots, r.ID)
		if delete(b.below[r.Tenant], r.ID); len(b.below[r.Tenant]) == 0 {
			delete(b.below, r.Tenant)
		}
		if keys != nil && b.tenants[r.Tenant] == nil {
			b.c.Unlisten(OfRoot, keys.Label(OfRoot, r.ID))
		}
	}
	for _, name := range n.Tenants {
		w := b.tenants[name]
		if w.n--; w.n > 0 {
			continue
		}
		delete(b.tenants, name)
		if keys == nil {
			continue
		}
		// The roots first, as above.
		for id := range b.below[name] {
			b.c.Listen(OfRoot, keys.Label(OfRoot, id))
		}
		b.c.Unlisten(OfTenant, keys.Label(OfTenant, name))
	}
}

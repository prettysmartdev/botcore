package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus/natsbus"
)

// shared says that other instances can use the database of this one.
func (e *Engine) shared() bool { return e.st.Notifier() != nil }

// instance names this instance among the others on the database.
func (e *Engine) instance() string { return strings.TrimPrefix(e.owner, ownerPrefix) }

// newBus builds the bus that the options name. The feed doesn't exist yet, and is
// only used once something arrives.
func (e *Engine) newBus() (err error) {
	name := bus.Name(e.o.Bus, e.shared())
	if name != bus.NameNATS {
		e.bus, err = bus.New(name, e.st.Notifier(), e.heard, e.log)
	} else {
		carrier := e.o.Carrier
		if carrier == nil {
			if !e.shared() {
				return errors.New("the bus \"nats\" connects the instances on a PostgreSQL database; with SQLite there is one instance, and the bus is \"memory\"")
			}
			if e.o.Key.IsZero() {
				return errors.New("the bus \"nats\" needs the key of the installation")
			}
			// A new key pair and certificate at each start, in memory only.
			certified, err := e.o.Key.BusTLS(nil)
			if err != nil {
				return fmt.Errorf("make the certificate of this instance for the bus: %w", err)
			}
			beat := e.verifying()
			carrier, err = natsbus.New(natsbus.Options{ID: e.instance(), Listen: cmpOr(e.o.BusListen, "127.0.0.1:0"), Advertise: e.o.BusAdvertise, TLS: certified,
				Beat:   func(ctx context.Context, address string) ([]store.Instance, error) { return beat(ctx, address) },
				Leave:  func(ctx context.Context) error { return e.st.Leave(ctx, e.instance()) },
				Logger: e.log})
			if err != nil {
				return err
			}
		}
		if e.o.Key.IsZero() {
			return errors.New("the bus \"nats\" needs the key of the installation")
		}
		keys := e.o.Key.Bus()
		e.bus, err = bus.NewCarried(bus.Carried{Carrier: carrier, Encrypt: e.o.BusEncrypt, Key: func(context.Context) (instkey.Bus, error) { return keys, nil }, Wake: e.heard,
			Text: func(t bus.Text) { e.Feed.Text(t) }, Logger: e.log})
	}
	if err == nil {
		bus.Measure(e.bus, e.o.Metrics)
	}
	return err
}

// errWrongKey is what a sign of life returns once the instance has found that its key
// is not the installation's. It gives none any more.
var errWrongKey = errors.New("this instance has another installation key than the database, and has stopped")

// verifying returns what writes down that this instance is alive. After the first time
// that worked, it has the key compared with the database once more: a key that was
// replaced while this instance started is found then, because whoever replaces it looks
// for instances that are alive, and either saw this one or had stored the new check
// value before this one reads it. Until that is done, it tells nobody who else is there.
//
// It is compared again after a time in which nobody could see that this instance is alive,
// as when it was cut off from the database: the key can have been replaced meanwhile.
func (e *Engine) verifying() func(ctx context.Context, address string) ([]store.Instance, error) {
	var wrong atomic.Bool
	var seen atomic.Pointer[time.Time] // before the last sign of life of a time with the right key
	return func(ctx context.Context, address string) ([]store.Instance, error) {
		if wrong.Load() {
			return nil, errWrongKey
		}
		began := time.Now()
		found, err := e.st.Beat(ctx, e.instance(), address, natsbus.Alive)
		if err != nil || e.o.Verify == nil {
			return found, err
		}
		if last := seen.Load(); last != nil && !apart(*last, time.Now(), natsbus.Alive) {
			seen.Store(&began)
			return found, nil
		}
		ok, err := e.o.Verify(ctx)
		if err != nil {
			wrong.Store(true)
			leaving, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = e.st.Leave(leaving, e.instance())
			return nil, errWrongKey
		}
		if !ok {
			return nil, errors.New("the installation key could not be compared with the database yet")
		}
		seen.Store(&began)
		return found, nil
	}
}

// apart reports whether so much time lies between two moments, by either of the two clocks:
// the one that can't be set stands still while the machine sleeps.
func apart(from, to time.Time, d time.Duration) bool {
	return to.Sub(from) >= d || to.Round(0).Sub(from.Round(0)) >= d
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// others writes down that this instance is alive where its bus doesn't, so that
// instances on the bus "nats" know that one is there which they can't hear, and
// warns once when this one is not alone: its bus carries no live text to the
// others, and "memory" nothing at all.
func (e *Engine) others(ctx context.Context) {
	name := bus.Name(e.o.Bus, e.shared())
	if name == bus.NameNATS {
		return
	}
	// With SQLite there is one instance. It writes the same down, so that nobody
	// replaces the installation's key while it runs.
	say := e.verifying()
	defer func() {
		leaving, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = e.st.Leave(leaving, e.instance())
	}()
	warned := false
	for ctx.Err() == nil {
		beat, cancel := context.WithTimeout(ctx, natsbus.BeatEvery)
		found, err := say(beat, "")
		cancel()
		if errors.Is(err, errWrongKey) {
			return
		}
		n := 0
		for _, i := range found {
			if i.ID != e.instance() {
				n++
			}
		}
		if err == nil && n > 0 && !warned && e.shared() {
			warned = true
			what := "carries no live text between instances: a reader on one sees the text of a turn on another only once it is stored"
			if name == bus.NameMemory {
				what = "connects no instances: one learns what another did only when it looks at the database by itself"
			}
			e.log.Warn(fmt.Sprintf("bus: %d other instances use this database, and the bus %q %s; BOTCORE_BUS=nats carries both", n, name, what))
		}
		pace.Sleep(ctx, natsbus.BeatEvery)
	}
}

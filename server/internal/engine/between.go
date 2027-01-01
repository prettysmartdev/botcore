package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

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
			carrier, err = natsbus.New(natsbus.Options{ID: e.instance(), Listen: cmpOr(e.o.BusListen, "127.0.0.1:0"), Advertise: e.o.BusAdvertise,
				Beat: func(ctx context.Context, address string) ([]store.Instance, error) {
					return e.st.Beat(ctx, e.instance(), address, natsbus.Alive)
				},
				Leave:  func(ctx context.Context) error { return e.st.Leave(ctx, e.instance()) },
				Logger: e.log})
			if err != nil {
				return err
			}
		}
		e.bus, err = bus.NewCarried(bus.Carried{Carrier: carrier, Key: e.st.PageKey, Wake: e.heard,
			Text: func(t bus.Text) { e.Feed.Text(t) }, Logger: e.log})
	}
	if err == nil {
		bus.Measure(e.bus, e.o.Metrics)
	}
	return err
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
	if name == bus.NameNATS || !e.shared() {
		return
	}
	defer func() {
		leaving, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = e.st.Leave(leaving, e.instance())
	}()
	warned := false
	for ctx.Err() == nil {
		beat, cancel := context.WithTimeout(ctx, natsbus.BeatEvery)
		found, err := e.st.Beat(beat, e.instance(), "", natsbus.Alive)
		cancel()
		n := 0
		for _, i := range found {
			if i.ID != e.instance() {
				n++
			}
		}
		if err == nil && n > 0 && !warned {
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

// Package names gives the metrics and the spans of an instance the identifiers of tenants
// and runtimes. The database has them, and an instance remembers those that it has used.
package names

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Store is where the identifiers are. See store.Store.
type Store interface {
	NameIDs(ctx context.Context, kind model.NameKind, names []string, add bool) (map[string]string, error)
}

const (
	// most is how many names of a kind are remembered. For any other one the database is
	// asked each time.
	most = 20_000
	// fresh is for how long an identifier is used without asking again. The database can be
	// another one by then, from a backup that had not seen the name.
	fresh = 10 * time.Minute
	// patience is how long somebody waits for the database, and pause how long nobody asks
	// it after it has failed.
	patience = time.Second
	pause    = time.Second
)

// IDs knows identifiers. Several goroutines may use it at once.
type IDs struct{ tenants, runtimes kind }

// New takes the store, and a log for when it can't be asked.
func New(st Store, log *slog.Logger) *IDs {
	return &IDs{tenants: kind{of: model.NameTenant, st: st, log: log}, runtimes: kind{of: model.NameRuntime, st: st, log: log}}
}

// Tenant is the identifier of a tenant that has a thread. The first time it waits for the
// database, for a second at most, so nobody may ask who has a transaction open or a lock. It
// is empty if the tenant has none or the database doesn't answer.
func (i *IDs) Tenant(name string) string { return i.tenants.id(name) }

// Runtime is the same for a runtime.
func (i *IDs) Runtime(name string) string { return i.runtimes.id(name) }

// Runner is the identifier of the runner that owns threads under this name.
func (i *IDs) Runner(name string) string { return model.RunnerID(name) }

// Load returns the identifiers of many names, and stores a name that has none yet. It is
// for names that aren't a caller's invention.
func (i *IDs) Load(ctx context.Context, of model.NameKind, names []string) (map[string]string, error) {
	k := &i.runtimes
	if of == model.NameTenant {
		k = &i.tenants
	}
	return k.load(ctx, names)
}

type kind struct {
	of  model.NameKind
	st  Store
	log *slog.Logger

	mu      sync.RWMutex
	known   map[string]entry
	waiting *batch // whoever asks now goes in here. Nil if nobody waits.
	asking  bool
	again   time.Time // when the database may be asked after a failure
}

type entry struct {
	id    string
	until time.Time
}

// batch is what one query asks for.
type batch struct {
	names map[string]bool
	ids   map[string]string
	done  chan struct{}
}

func (k *kind) id(name string) string {
	now := time.Now()
	k.mu.RLock()
	e, ok := k.known[name]
	k.mu.RUnlock()
	if ok && now.Before(e.until) {
		return e.id
	}
	k.mu.Lock()
	if now.Before(k.again) {
		k.mu.Unlock()
		return e.id
	}
	b := k.waiting
	if b == nil {
		b = &batch{names: map[string]bool{}, done: make(chan struct{})}
		k.waiting = b
	}
	b.names[strings.Clone(name)] = true // name can be a piece of a whole request
	lead := !k.asking
	k.asking = true
	k.mu.Unlock()
	if lead {
		go k.ask()
	}
	<-b.done
	if id, ok := b.ids[name]; ok {
		return id
	}
	return e.id // an old one is better than none
}

// ask asks for one batch after the other until nobody waits. So however many names are new
// at once, one connection is enough.
func (k *kind) ask() {
	for {
		k.mu.Lock()
		b := k.waiting
		k.waiting = nil
		if b == nil {
			k.asking = false
			k.mu.Unlock()
			return
		}
		k.mu.Unlock()
		names := make([]string, 0, len(b.names))
		for name := range b.names {
			names = append(names, name)
		}
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		ids, err := k.st.NameIDs(ctx, k.of, names, false)
		cancel()
		if err != nil {
			k.log.Warn("the identifiers of names can't be read, so metrics and spans go without them", "kind", k.of, "names", len(names), "err", err)
			k.mu.Lock()
			k.again = time.Now().Add(pause)
			k.mu.Unlock()
		}
		b.ids = ids
		k.keep(ids)
		close(b.done)
	}
}

func (k *kind) keep(ids map[string]string) {
	until := time.Now().Add(fresh)
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.known == nil {
		k.known = map[string]entry{}
	}
	for name, id := range ids {
		if _, ok := k.known[name]; !ok && len(k.known) >= most {
			for old := range k.known { // any one
				delete(k.known, old)
				break
			}
		}
		k.known[name] = entry{id, until}
	}
}

func (k *kind) load(ctx context.Context, names []string) (map[string]string, error) {
	out := make(map[string]string, len(names))
	var missing []string
	now := time.Now()
	k.mu.RLock()
	for _, name := range names {
		if e, ok := k.known[name]; ok && now.Before(e.until) {
			out[name] = e.id
		} else if _, twice := out[name]; !twice {
			out[name], missing = "", append(missing, name)
		}
	}
	k.mu.RUnlock()
	if len(missing) == 0 {
		return out, nil
	}
	found, err := k.st.NameIDs(ctx, k.of, missing, true)
	if err != nil {
		return nil, err
	}
	k.keep(found)
	for name, id := range found {
		out[name] = id
	}
	return out, nil
}

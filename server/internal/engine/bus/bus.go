// Package bus wakes the botcore instances on one database: something of a kind
// happened, so look. A message says nothing else. On Postgres, any role that is
// allowed into the database can send and hear notifications, so none names a
// thread, a turn, a runner or a tenant, and whoever hears one believes only what
// it then finds in the database.
//
// Any message can get lost. Whoever acts on one also looks at the database by
// itself every now and then, so a bus that is down costs time and no data.
// Publish can't fail and never waits.
package bus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Kind is what may have happened. It is a set: several fit into one message.
type Kind uint8

// The kinds.
const (
	// Stored says that the log has new events.
	Stored Kind = 1 << iota
	// Work says that a thread may be ready.
	Work
	// Deleted says that a thread was deleted.
	Deleted
	// Cancelled says that a running turn was cancelled.
	Cancelled
	// Freed says that a runner has a free slot again.
	Freed
	// Decided says that submits which waited in the inbox were decided. The callers
	// that wait for them can be at another instance.
	Decided

	all = Stored | Work | Deleted | Cancelled | Freed | Decided
)

// Has reports whether one of the kinds is in the set.
func (k Kind) Has(any Kind) bool { return k&any != 0 }

// Handler gets the messages of all instances. here says that the message is
// this instance's own. It must not block.
type Handler func(k Kind, here bool)

// Bus carries messages.
type Bus interface {
	// Publish passes a message on, now or never.
	Publish(k Kind)
	// Run keeps the bus connected until ctx ends.
	Run(ctx context.Context)
	// Flush tries once to send what still waits. It is for the time after Run.
	Flush(ctx context.Context)
	// State says whether this instance hears the others.
	State() State
}

// State is how it stands with a bus.
type State int32

const (
	// Starting: Run has not found out yet.
	Starting State = iota
	// Listening: whatever is published gets here, as far as the bus reaches.
	Listening
	// Polling: nothing does, and everybody has to look.
	Polling
)

// The buses that the setting names.
const (
	NameMemory   = "memory"
	NamePoll     = "poll"
	NamePostgres = "postgres"
)

// New builds the bus with this name. An empty name is the best one that the
// store has. n is the store's, and nil if it can't carry messages.
func New(name string, n store.Notifier, h Handler, log *slog.Logger) (Bus, error) {
	if name == "" {
		name = NameMemory
		if n != nil {
			name = NamePostgres
		}
	}
	switch name {
	case NameMemory:
		return &memory{h}, nil
	case NamePoll:
		return poll{}, nil
	case NamePostgres:
		if n == nil {
			return nil, fmt.Errorf("the postgres bus needs a Postgres database; use %q or %q", NameMemory, NamePoll)
		}
		return newNotify(n, h, log), nil
	}
	return nil, fmt.Errorf("unknown bus %q; it is one of %q, %q and %q", name, NameMemory, NamePoll, NamePostgres)
}

// memory reaches this instance only.
type memory struct{ h Handler }

func (b *memory) Publish(k Kind)          { b.h(k, true) }
func (b *memory) Run(ctx context.Context) { <-ctx.Done() }
func (b *memory) Flush(context.Context)   {}
func (b *memory) State() State            { return Listening }

// poll carries nothing, so everybody finds out by looking.
type poll struct{}

func (poll) Publish(Kind)            {}
func (poll) Run(ctx context.Context) { <-ctx.Done() }
func (poll) Flush(context.Context)   {}
func (poll) State() State            { return Polling }

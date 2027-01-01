// Package bus tells the botcore instances on one database of each other's news.
// It carries two kinds of message, and no event ever:
//
//   - A wake-up: something of a kind happened, so look. Whoever hears one believes
//     only what it then finds in the database.
//   - A piece of the text of a running step, which isn't stored yet. Its lease was
//     checked where it came from, and each feed decides by what that check saw
//     whether the piece is still good.
//
// The buses in the database carry wake-ups only. On Postgres, any role that is
// allowed into the database can send and hear notifications, so such a message
// names no thread, turn, runner or tenant. A bus over a Carrier seals what it
// sends with a key of the installation, so it can say more: see carried.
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

// Handler gets the wake-ups of all instances. here says that the message is
// this instance's own. tenants are those that events were stored for, if the
// message has Stored and says so. Without any, it can be any tenant. It must not
// block.
type Handler func(k Kind, tenants []string, here bool)

// Bus carries messages.
type Bus interface {
	// Publish passes a wake-up on, now or never.
	Publish(k Kind)
	// Stored is Publish(Stored) with the tenants that the events were stored for.
	// A bus that can't say that much leaves them out.
	Stored(tenants []string)
	// Text passes a piece of early text on to the other instances that have
	// readers for it, now or never. The caller gives it to its own readers. A bus
	// that carries no text does nothing, and readers elsewhere get the text from
	// the log.
	Text(t Text)
	// Want says what readers at this instance need the text of, until release is
	// called. ready is closed when the bus listens for it, or can't for now, and at
	// once on a bus that carries no text.
	Want(n Need) (release func(), ready <-chan struct{})
	// Run keeps the bus connected until ctx ends.
	Run(ctx context.Context)
	// Flush tries once to send what still waits. It is for the time after Run.
	Flush(ctx context.Context)
	// Close ends what a bus keeps going after Run so that Flush can send. It
	// comes last, and does nothing on a bus that keeps nothing.
	Close()
	// State says whether this instance hears the others.
	State() State
	// Status says the same, and how many of the others it hears if the bus can
	// tell.
	Status() Status
}

// Need is what a reader's selector makes its instance listen to: a tenant for a
// scope, and the root of the tree for a thread or a tree. Which reader gets a piece
// is decided afterwards, in memory. The bus decides nothing about rights.
type Need struct {
	// Tenants are those whose text is needed whole.
	Tenants []string
	// Roots are the trees whose text is needed.
	Roots []Root
}

// Root is the root of a tree of threads, and the tenant it is in.
type Root struct{ ID, Tenant string }

// noText is a bus that carries wake-ups only.
type noText struct{}

func (noText) Text(Text)                           {}
func (noText) Want(Need) (func(), <-chan struct{}) { return func() {}, listening }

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
	// NameNATS is a NATS server in each instance. It is the only one of these that
	// carries early text to other instances. NewCarried builds it, over the
	// carrier of the package natsbus.
	NameNATS = "nats"
)

// Name is the bus that a setting means. An empty one is the best that the
// database has: with other instances on it, the one that carries text.
func Name(name string, shared bool) string {
	switch {
	case name != "":
		return name
	case shared:
		return NameNATS
	}
	return NameMemory
}

// New builds a bus that needs nothing but the database: memory, poll or postgres.
// n is the store's, and nil if it can't carry messages.
func New(name string, n store.Notifier, h Handler, log *slog.Logger) (Bus, error) {
	switch name {
	case NameMemory:
		return &memory{h: h}, nil
	case NamePoll:
		return poll{}, nil
	case NamePostgres:
		if n == nil {
			return nil, fmt.Errorf("the postgres bus needs a Postgres database; use %q or %q", NameMemory, NamePoll)
		}
		return newNotify(n, h, log), nil
	}
	return nil, fmt.Errorf("unknown bus %q; it is one of %q, %q, %q and %q", name, NameNATS, NamePostgres, NameMemory, NamePoll)
}

// memory reaches this instance only.
type memory struct {
	noText
	h Handler
}

func (b *memory) Publish(k Kind)          { b.h(k, nil, true) }
func (b *memory) Stored(tenants []string) { b.h(Stored, tenants, true) }
func (b *memory) Run(ctx context.Context) { <-ctx.Done() }
func (b *memory) Flush(context.Context)   {}
func (b *memory) Close()                  {}
func (b *memory) State() State            { return Listening }
func (b *memory) Status() Status          { return Status{State: Listening} }

// poll carries nothing, so everybody finds out by looking.
type poll struct{ noText }

func (poll) Publish(Kind)            {}
func (poll) Stored([]string)         {}
func (poll) Run(ctx context.Context) { <-ctx.Done() }
func (poll) Flush(context.Context)   {}
func (poll) Close()                  {}
func (poll) State() State            { return Polling }
func (poll) Status() Status          { return Status{State: Polling} }

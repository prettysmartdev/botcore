// Package bus carries short messages between the botcore instances on one
// database: that something was stored, that a thread is ready, and text that
// isn't stored yet. Any of them can get lost. Whoever acts on one also looks at
// the database by itself every now and then, so a bus that is down costs time
// and no data. Publish can't fail and never waits.
package bus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Message is what one instance tells the others, and itself.
type Message struct {
	// Stored says that there are new events in the log.
	Stored bool
	// Work says that a thread may be ready.
	Work bool
	// Deleted says that a thread was deleted.
	Deleted bool
	// Cancel is for the instance that a runner is connected to.
	Cancel *Cancel
	// Text is early text.
	Text *Text
}

// Cancel says that a turn that a runner is running was cancelled.
type Cancel struct {
	Runner string `json:"r"`
	Thread string `json:"h"`
	Turn   string `json:"t"`
}

// Text is a piece of early text and what a selector asks about its thread.
type Text struct {
	model.EarlyText
	Scope model.Scope
	Root  string
}

// Handler gets the messages of all instances. here says that the message is
// this instance's own. It must not block.
type Handler func(m Message, here bool)

// Bus carries messages.
type Bus interface {
	// Publish passes a message on, now or never.
	Publish(m Message)
	// Run keeps the bus connected until ctx ends.
	Run(ctx context.Context)
}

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

func (b *memory) Publish(m Message)       { b.h(m, true) }
func (b *memory) Run(ctx context.Context) { <-ctx.Done() }

// poll carries nothing, so everybody finds out by looking.
type poll struct{}

func (poll) Publish(Message)         {}
func (poll) Run(ctx context.Context) { <-ctx.Done() }

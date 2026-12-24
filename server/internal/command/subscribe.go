package command

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// EventSink takes what a subscriber gets. The frontend that holds the
// subscriber's stream implements it.
type EventSink = feed.Sink

// SubscribeFrom says where a subscription begins: after Cursor, or without one
// with what is stored from now on, or with Beginning at the first event.
type SubscribeFrom struct {
	Cursor    string
	Beginning bool
}

// Subscribe follows the threads that a selector covers until ctx ends, and
// sends to sink. Events hold no refs: those reach only the runtime of their
// thread.
func (c *Commands) Subscribe(ctx context.Context, id Identity, sel model.Selector, from SubscribeFrom, sink EventSink) *Error {
	if e := c.check(id); e != nil {
		return e
	}
	if err := sel.Check(); err != nil {
		return c.fail(ctx, "subscribe", err)
	}
	start := feed.Start{Beginning: from.Beginning}
	if from.Cursor != "" {
		if from.Beginning {
			return invalid("a subscription starts after a cursor or at the beginning, and not both")
		}
		cur, err := model.ParseCursor(from.Cursor)
		if err != nil {
			return c.fail(ctx, "subscribe", err)
		}
		start.Cursor = &cur
	}
	if e := c.checkSelector(ctx, id, sel); e != nil {
		return e
	}
	return c.fail(ctx, "subscribe", c.eng.Feed.Follow(ctx, sel, start, sink))
}

// checkSelector says whether the caller may read everything that a selector
// covers, now and later. It is the only check of a subscription.
//
// grants: a service token may read everything, so this allows every selector.
// With grants, each of sel.Parts() must be covered by a grant with the verb to
// read: for Under, that scope, and for Thread and Tree, the scope of the thread
// it names (c.st.Threads). One that isn't allowed refuses the whole selector
// with CodeDenied, or the subscriber would believe that a part is just quiet.
func (c *Commands) checkSelector(context.Context, Identity, model.Selector) *Error {
	return nil
}

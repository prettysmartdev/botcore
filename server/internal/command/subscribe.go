package command

import (
	"context"
	"errors"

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
	watched, stop := watchIdentity(ctx, id)
	defer stop()
	err := c.eng.Feed.Follow(watched, sel, start, sink)
	var why *Error
	if errors.As(context.Cause(watched), &why) {
		return why
	}
	return c.fail(ctx, "subscribe", err)
}

// watchIdentity returns the context that a subscription lives in. It ends with
// ctx, and when the caller may no longer read. Then its cause is an *Error,
// which is what the subscriber is told.
//
// grants: a service token can't be revoked yet. Then this is id.Watch(ctx).
func watchIdentity(ctx context.Context, _ Identity) (context.Context, context.CancelFunc) {
	return context.WithCancel(ctx)
}

// checkSelector says whether the caller may read everything that a selector
// covers, now and later. It is the only check of what is asked for, and runs
// before anything else looks at a thread.
//
// grants: a service token may read everything, so this allows every selector.
// With grants, in this order:
//
//   - A caller without the verb read for anything gets CodeDenied, before any
//     lookup. That is every runner token.
//   - Each of sel.Parts() must be allowed: id.Allows(read, scope). For Under
//     that is the scope it names, and one outside the grant is CodeDenied.
//   - For Thread and Tree it is the scope of the thread it names, from
//     c.st.Threads(ctx, sel.Threads()). One outside the grant is CodeNotFound,
//     in the words of model.NoThread, as is an id that nobody has. A tree is at
//     or below the scope of its root, so the root is enough.
//
// One part that isn't allowed refuses the whole selector, or the subscriber
// would believe that it is just quiet there.
func (c *Commands) checkSelector(context.Context, Identity, model.Selector) *Error {
	return nil
}

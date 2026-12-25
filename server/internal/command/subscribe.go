package command

import (
	"context"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// EventSink takes what a subscriber gets. The frontend that holds the subscriber's
// stream implements it. A call may block for as long as the subscriber is slow. An
// error ends the subscription.
type EventSink interface {
	// Event is a stored event. cursor is the subscriber's place after it.
	Event(e model.Event, cursor model.Cursor) error
	// Text is text that isn't stored yet, and may be missing.
	Text(t model.EarlyText) error
	// Checkpoint only moves the cursor. live says that the subscriber has
	// everything that was stored so far. It is false while that isn't known,
	// because the store can't be read or a transaction holds events back.
	Checkpoint(cursor model.Cursor, live bool) error
	// Reload says that the subscriber's cursor means nothing any more. What
	// follows is after the new one.
	Reload(cursor model.Cursor) error
}

// SubscribeFrom says where a subscription begins: after Cursor, or without one
// with what is stored from now on, or with Beginning at the first event.
type SubscribeFrom struct {
	Cursor    string
	Beginning bool
}

// Subscribe follows the threads that a selector covers until ctx ends or the
// caller's token is revoked, and sends to sink. Events hold no refs: those reach
// only the runtime of their thread.
func (c *Commands) Subscribe(ctx context.Context, id Identity, sel model.Selector, from SubscribeFrom, sink EventSink) *Error {
	if e := id.can(model.VerbRead); e != nil {
		return e
	}
	if err := sel.Check(); err != nil {
		return c.fail(ctx, "subscribe", err)
	}
	// An admin token without a grant reads for the tenant that it asks for.
	start := feed.Start{Beginning: from.Beginning, Tenant: id.grant.Scope.Tenant()}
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
	leave, e := id.stream()
	if e != nil {
		return e
	}
	defer leave()
	if e := c.checkSelector(ctx, id, sel); e != nil {
		return e
	}
	watched, stop := id.Watch(ctx)
	defer stop()
	err := c.eng.Feed.Follow(watched, sel, start, sink)
	var why *Error
	if errors.As(context.Cause(watched), &why) {
		return why
	}
	return c.fail(ctx, "subscribe", err)
}

// checkSelector says whether the caller, who has the verb read, may read
// everything that a selector covers, now and later. A thread's scope never
// changes, so this holds for as long as the subscription does.
//
// One part that isn't allowed refuses the whole selector, or the subscriber
// would believe that it is just quiet there. For the same reason, a scope that
// is wider than the grant is refused and not cut down to it.
func (c *Commands) checkSelector(ctx context.Context, id Identity, sel model.Selector) *Error {
	if id.kind == model.TokenAdmin {
		return nil // the feed says if a thread isn't there
	}
	for _, p := range sel.Parts() {
		if len(p.Under) > 0 && !id.Allows(model.VerbRead, p.Under) {
			return &Error{Code: CodeDenied, Message: fmt.Sprintf("the scope %q is outside of the grant, which is for %q", p.Under, id.grant.Scope),
				Fix: "follow the grant's scope or one below it"}
		}
	}
	names := sel.Threads()
	if len(names) == 0 {
		return nil
	}
	threads, err := c.st.Threads(ctx, names)
	if err != nil {
		return c.fail(ctx, "subscribe", err)
	}
	// Everything in a tree is at or below the scope of its root, so the root is
	// enough. One outside of the grant is as if it weren't there.
	mine := map[string]bool{}
	for _, th := range threads {
		mine[th.ID] = id.Allows(model.VerbRead, th.Scope)
	}
	for _, name := range names {
		if !mine[name] {
			return c.fail(ctx, "subscribe", model.NoThread(name))
		}
	}
	return nil
}

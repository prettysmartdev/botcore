package command

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// noSink takes a subscription's messages. It says when the first one comes, and
// with once, that ends the subscription.
type noSink struct {
	started chan struct{}
	once    bool
}

var errOnce = errors.New("that was enough")

func (noSink) Event(model.Event, model.Cursor) error { return nil }
func (noSink) Text(model.EarlyText) error            { return nil }
func (noSink) Reload(model.Cursor) error             { return nil }
func (s noSink) Checkpoint(model.Cursor, bool) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	if s.once {
		return errOnce
	}
	return nil
}

// begins subscribes, and returns nil if the stream began.
func begins(ctx context.Context, c *Commands, id Identity, sel model.Selector) *Error {
	sink := noSink{make(chan struct{}, 1), true}
	e := c.Subscribe(ctx, id, sel, SubscribeFrom{}, sink)
	select {
	case <-sink.started:
		return nil
	default:
		return e
	}
}

// blind is a store that can't look for threads.
type blind struct {
	store.Store
	t *testing.T
}

func (b blind) Threads(context.Context, []string) ([]model.Thread, error) {
	b.t.Error("the store was asked for threads")
	return nil, model.ErrUnavailable
}

func TestSubscribeWithinTheGrant(t *testing.T) {
	r := newAccessRig(t)
	eng, deep, wide := r.thread("agent", "acme", "eng"), r.thread("agent", "acme", "eng", "u17"), r.thread("agent", "acme")
	similar := r.thread("agent", "acme", "engineering")
	const unknown = "00000000-0000-4000-8000-000000000000"
	thread := func(id string) model.Selector { return model.Selector{Thread: id} }
	tree := func(id string) model.Selector { return model.Selector{Tree: id} }
	under := func(tiers ...string) model.Selector { return model.Selector{Under: tiers} }
	anyOf := func(s ...model.Selector) model.Selector { return model.Selector{AnyOf: s} }

	id := r.identify(testToken, "read;acme/eng")
	for _, tc := range []struct {
		sel  model.Selector
		want Code // 0 if it is allowed
	}{
		{under("acme", "eng"), 0},
		{under("acme", "eng", "u17"), 0},
		{under("acme", "eng", "nobody yet"), 0},
		{thread(eng), 0},
		{tree(deep), 0},
		{anyOf(under("acme", "eng"), anyOf(thread(deep), tree(eng))), 0},
		// Wider than the grant is refused and not cut down to it.
		{under("acme"), CodeDenied},
		{under("acme", "engineering"), CodeDenied},
		{under("acme", "en"), CodeDenied},
		{under("acme", "%"), CodeDenied},
		{under("other"), CodeDenied},
		{thread(wide), CodeNotFound},
		{tree(wide), CodeNotFound},
		{tree(similar), CodeNotFound},
		{thread(unknown), CodeNotFound},
		{thread("no id"), CodeNotFound},
		// One bad part refuses the whole.
		{anyOf(under("acme", "eng"), under("acme")), CodeDenied},
		{anyOf(under("acme", "eng"), anyOf(thread(eng), under("other"))), CodeDenied},
		{anyOf(under("acme", "eng"), anyOf(thread(eng), tree(similar))), CodeNotFound},
		{anyOf(thread(wide), under("other")), CodeDenied},
		{under(), CodeInvalid},
	} {
		e := begins(t.Context(), r.app.Commands, id, tc.sel)
		if tc.want == 0 {
			if e != nil {
				t.Errorf("%+v: %v", tc.sel, e)
			}
			continue
		}
		code(t, fmt.Sprintf("%+v", tc.sel), e, tc.want)
	}
	// Nothing says that a thread outside of the grant is there.
	there, not := begins(t.Context(), r.app.Commands, id, thread(wide)), begins(t.Context(), r.app.Commands, id, thread(unknown))
	if there == nil || not == nil || strings.ReplaceAll(there.Error(), wide, unknown) != not.Error() || there.Fix != not.Fix {
		t.Errorf("a thread outside of the grant: %v; one that isn't there: %v", there, not)
	}
	// Without a grant that ends at a scope, everything is allowed, but the
	// thread must be there.
	for _, sel := range []model.Selector{under("acme"), thread(wide), anyOf(under("other"), tree(similar))} {
		if e := begins(t.Context(), r.app.Commands, Local(), sel); e != nil {
			t.Errorf("an admin with %+v: %v", sel, e)
		}
	}
	code(t, "an admin with an unknown thread", begins(t.Context(), r.app.Commands, Local(), thread(unknown)), CodeNotFound)

	// Whoever may not read at all learns that before any lookup.
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	for name, id := range map[string]Identity{"nobody": {}, "a runner": r.identify(runner), "a grant without read": r.identify(testToken, "write,decide;acme")} {
		c := *r.app.Commands
		c.st = blind{r.st, t}
		for _, sel := range []model.Selector{under("acme"), thread(eng), tree(unknown), anyOf(thread(eng), under("acme"))} {
			code(t, fmt.Sprintf("%s with %+v", name, sel), begins(t.Context(), &c, id, sel), CodeDenied)
		}
	}
}

// A revoked token ends the streams that it opened, and they are told so.
func TestSubscribeEndsWithItsToken(t *testing.T) {
	r := newAccessRig(t)
	follow := func(id Identity, sel model.Selector) chan *Error {
		sink := noSink{started: make(chan struct{}, 1)}
		done := make(chan *Error, 1)
		go func() { done <- r.app.Commands.Subscribe(t.Context(), id, sel, SubscribeFrom{}, sink) }()
		select {
		case <-sink.started:
		case e := <-done:
			t.Fatal(e)
		}
		return done
	}
	acme := model.Selector{Under: model.Scope{"acme"}}
	id, token := r.create(NewToken{Kind: "service", Scope: []string{"acme"}, Verbs: []string{"read"}})
	_, stays := r.create(NewToken{Kind: "service", Scope: []string{"acme"}, Verbs: []string{"read"}})
	ended := []chan *Error{follow(r.identify(token), acme),
		follow(r.identify(token, "read;acme/eng"), model.Selector{Under: model.Scope{"acme", "eng"}})}
	going := follow(r.identify(stays), acme)
	if _, e := r.tok.Revoke(t.Context(), Local(), id); e != nil {
		t.Fatal(e)
	}
	for _, done := range ended {
		select {
		case e := <-done:
			if e == nil || e.Code != CodeUnauthenticated || e.Message != "the token was revoked" {
				t.Errorf("got %v; want why it ended", e)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("a subscription went on with a revoked token")
		}
	}
	select {
	case e := <-going:
		t.Errorf("a subscription with a good token ended: %v", e)
	default:
	}
}

// textSink passes on early text, and says when the reader is live.
type textSink struct {
	noSink
	live  chan struct{}
	texts chan model.EarlyText
}

func (s textSink) Checkpoint(_ model.Cursor, live bool) error {
	if live {
		select {
		case s.live <- struct{}{}:
		default:
		}
	}
	return nil
}

func (s textSink) Text(t model.EarlyText) error { s.texts <- t; return nil }

// A runner can't put text into the turn of another token's runner, also when it
// knows the lease and the owner's own text has just been let through.
func TestEarlyTextNeedsTheOwnersToken(t *testing.T) {
	r := newAccessRig(t)
	_, acmeToken := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	_, otherToken := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"other"}})
	acme, other := r.identify(acmeToken), r.identify(otherToken)
	c, ctx := r.app.Commands, t.Context()
	r.run()
	in, _ := r.work(other, "same", 1, "agent")
	r.submit(r.thread("agent", "other"))
	a := r.got(in).Assignment
	if a == nil {
		t.Fatal("no assignment")
	}
	if _, e := c.BeginStep(ctx, other, a.Lease, a.Turn.ID, "k", turn.Spec{Effect: model.EffectPure}); e != nil {
		t.Fatal(e)
	}
	sink := textSink{noSink{}, make(chan struct{}, 1), make(chan model.EarlyText, 100)}
	go func() {
		_ = c.Subscribe(ctx, Local(), model.Selector{Under: model.Scope{"other"}}, SubscribeFrom{}, sink)
	}()
	select {
	case <-sink.live:
	case <-time.After(30 * time.Second):
		t.Fatal("the subscriber didn't get live")
	}
	early := func(id Identity, l model.Lease, offset int64, text string) *Error {
		_, e := c.StreamText(ctx, id, l, a.Turn.ID, "k", offset, text, true)
		return e
	}
	read := func(want string) {
		t.Helper()
		for got := ""; got != want; {
			select {
			case p := <-sink.texts:
				if got += p.Text; !strings.HasPrefix(want, got) {
					t.Fatalf("a subscriber got %q; want %q", got, want)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("a subscriber got %q; want %q", got, want)
			}
		}
	}
	// Now the lease is in the cache.
	if e := early(other, a.Lease, 0, "mine"); e != nil {
		t.Fatal(e)
	}
	read("mine")
	full := a.Lease
	full.Owner = other.owner(a.Lease.Owner)
	for name, l := range map[string]model.Lease{"the lease": a.Lease, "the owner's full name": full} {
		code(t, "a runner with "+name, early(acme, l, 4, "forged"), CodeLeaseLost)
	}
	code(t, "a service", early(r.identify(testToken, "read,write,decide;other"), a.Lease, 4, "forged"), CodeDenied)
	code(t, "nobody", early(Identity{}, a.Lease, 4, "forged"), CodeDenied)
	// The owner's next piece has the same place, so a forged one would show.
	if e := early(other, a.Lease, 4, " again"); e != nil {
		t.Fatal(e)
	}
	read(" again")
}

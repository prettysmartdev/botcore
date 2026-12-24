package command

import (
	"context"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// checkSelector is where grants decide what a subscriber may read. This is
// what it has to keep to.
func TestCheckSelector(t *testing.T) {
	t.Run("a service token may read everything", func(t *testing.T) {
		c := &Commands{}
		for _, sel := range []model.Selector{{Thread: "t"}, {Tree: "t"}, {Under: model.Scope{"acme"}},
			{AnyOf: []model.Selector{{Under: model.Scope{"acme"}}, {Thread: "t"}}}} {
			if err := c.checkSelector(t.Context(), Identity{ok: true}, sel); err != nil {
				t.Errorf("%+v: %v", sel, err)
			}
		}
	})
	t.Run("grants", func(t *testing.T) {
		t.Skip("pending: checkSelector has to be connected to the grants of an Identity")
		// With an identity that may read under acme/eng only:
		//   - allowed: Under(acme, eng), Under(acme, eng, u17), and Thread and Tree
		//     of a thread at or below acme/eng.
		//   - CodeDenied: Under(acme), Under(acme, engineering), Under(other).
		//   - CodeNotFound: Thread and Tree of a thread elsewhere, with the same
		//     message as for an id that nobody has.
		//   - An AnyOf with one part that isn't allowed is refused as a whole, at
		//     any depth, as that part is.
		// With an identity without the verb read, and with a runner token,
		// everything is CodeDenied, also the thread that isn't there, and without
		// a look at the store.
		// When the token is revoked, a running Subscribe ends with CodeDenied:
		// see watchIdentity.
	})
}

type noSink struct{ started chan struct{} }

func (noSink) Event(model.Event, model.Cursor) error { return nil }
func (noSink) Text(model.EarlyText) error            { return nil }
func (noSink) Reload(model.Cursor) error             { return nil }
func (s noSink) Checkpoint(model.Cursor, bool) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	return nil
}

// A subscriber whose token stops counting is told so.
func TestSubscribeEndsWithItsIdentity(t *testing.T) {
	app, err := NewApp(dbtest.Open(t).Store, Config{Token: "t", LeaseTTL: time.Second, Workers: 1, MaxAttempts: 1, MaxQueued: 1,
		Tree: model.DefaultTreeLimits}, AppOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, revoke := context.WithCancelCause(t.Context())
	sink := noSink{make(chan struct{}, 1)}
	done := make(chan *Error, 1)
	go func() {
		done <- app.Commands.Subscribe(ctx, Identity{ok: true}, model.Selector{Under: model.Scope{"acme"}}, SubscribeFrom{}, sink)
	}()
	<-sink.started
	revoke(Denied("the token was revoked"))
	if e := <-done; e == nil || e.Code != CodeDenied || e.Message != "the token was revoked" {
		t.Fatalf("got %v; want why it ended", e)
	}
}

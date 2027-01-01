package bus

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// closed is a Notifier that opens nothing, and notes when it was asked to.
type closed struct {
	began             time.Time
	listened, senders []time.Duration
}

func (c *closed) Listen(context.Context, func(), func(string)) error {
	c.listened = append(c.listened, time.Since(c.began))
	return errCut
}

func (c *closed) Sender(context.Context) (store.Sender, error) {
	c.senders = append(c.senders, time.Since(c.began))
	return nil, errCut
}

// Without a connection, the listener and the sender each try again after a wait that
// doubles from 50 ms to 5 s. Half of it is random.
func TestHowOftenItConnects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &closed{began: time.Now()}
		b := newNotify(c, func(Kind, []string, bool) {}, slog.New(slog.DiscardHandler))
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		b.Publish(Stored)
		b.Run(ctx)
		for what, at := range map[string][]time.Duration{"listener": c.listened, "sender": c.senders} {
			if len(at) < 100 || at[0] != 0 {
				t.Fatalf("the %s tried at %v; want it at once and then again and again", what, at)
			}
			random := false
			for i := range len(at) - 1 {
				want := 5 * time.Second
				if i < 7 {
					want = 50 * time.Millisecond << i
				}
				got := at[i+1] - at[i]
				if got < want/2 || got > want {
					t.Errorf("the %s waited %v after failure %d; want %v to %v", what, got, i+1, want/2, want)
				}
				random = random || got != want/2 && got != want
			}
			if !random {
				t.Errorf("the waits of the %s are not random", what)
			}
		}
	})
}

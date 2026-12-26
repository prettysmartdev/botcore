package engine

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// list is a store that only has the list of runners.
type list struct {
	store.Store
	began time.Time
	fails atomic.Bool
	puts  []put
}

type put struct {
	at    time.Duration
	names string
}

func (l *list) PutRunners(_ context.Context, runners []store.RunnerSeen) error {
	p := put{at: time.Since(l.began)}
	for _, rn := range runners {
		p.names += rn.Owner
	}
	l.puts = append(l.puts, p)
	if l.fails.Load() {
		return errors.New("no luck")
	}
	return nil
}

func (*list) RemoveRunners(context.Context, []store.RunnerConn) error { return nil }
func (*list) PurgeRunners(context.Context) error                      { return nil }

// Every runner is written down at each refresh, also right after others have come,
// and in between only one that is new, unless the last write failed.
func TestWhichRunnersAreWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &list{began: time.Now()}
		e := &Engine{Runners: dispatch.NewRegistry(time.Second), st: st, log: slog.New(slog.DiscardHandler), joined: pace.NewNudge()}
		e.Runners.Add(&dispatch.Runner{ID: "a"})
		come := func(id string, at time.Duration, fails bool) {
			time.Sleep(time.Until(st.began.Add(at)))
			st.fails.Store(fails)
			e.Runners.Add(&dispatch.Runner{ID: id})
			e.joined.Poke()
			synctest.Wait()
		}
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); e.writePresence(ctx) }()
		come("b", 9*time.Second, false)
		come("c", 11*time.Second, true)
		come("d", 12*time.Second, false)
		come("e", 13*time.Second, false)
		time.Sleep(time.Until(st.began.Add(35 * time.Second)))
		stop()
		<-done
		want := []put{{0, "a"}, {9 * time.Second, "b"}, {10 * time.Second, "ab"}, {11 * time.Second, "c"}, {12 * time.Second, "abcd"},
			{13 * time.Second, "e"}, {20 * time.Second, "abcde"}, {30 * time.Second, "abcde"}}
		if !slices.Equal(st.puts, want) {
			t.Errorf("written %v; want %v", st.puts, want)
		}
	})
}

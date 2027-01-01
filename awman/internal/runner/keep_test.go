package runner

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/lease"
)

// stalling is an awman whose answers to claims stop for a while, like one that
// waits for a slow disk. It keeps a lease as awman does: a renewal counts from when it
// is written, and comes too late once the lease has run out.
type stalling struct {
	daemon.API
	from, to time.Time // it answers nothing in between
	expires  time.Time
}

func (a *stalling) Claim(ctx context.Context, _ string, l daemon.Lease) (daemon.Held, error) {
	read := time.Now()
	if now := time.Now(); !now.Before(a.from) && now.Before(a.to) {
		select {
		case <-ctx.Done():
			return daemon.Held{}, ctx.Err()
		case <-time.After(a.to.Sub(now)):
		}
	}
	if time.Now().After(a.expires) {
		return daemon.Held{}, &daemon.Error{HTTP: 409, Code: daemon.LeaseLost}
	}
	a.expires = read.Add(l.TTL)
	return daemon.Held{Expires: a.expires}, nil
}

func (a *stalling) Release(context.Context, string, uint64) error { return nil }

// keeping runs keep for a while, with an awman that answers nothing from the first
// renewal on for as long as stall, and returns why the lease ended, or nil.
func keeping(t *testing.T, times lease.Times, stall time.Duration) (ended error) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		api := &stalling{from: start.Add(times.Renew / 2), expires: start.Add(times.Awman)}
		api.to = api.from.Add(stall)
		ten := &tenure{session: "s", epoch: 1, done: make(chan struct{})}
		ten.held, ten.lose = context.WithCancelCause(context.Background())
		ten.renewing, ten.quit = context.WithCancel(context.Background())
		l := daemon.Lease{Owner: "o", Epoch: 1, TTL: times.Awman}
		go ten.keep(api, l, times, start, nil, slog.New(slog.DiscardHandler))
		time.Sleep(5 * times.Awman)
		ended = context.Cause(ten.held)
		ten.quit()
		<-ten.done
	})
	return ended
}

// One renewal that awman doesn't answer in time costs no turn, whatever the length of
// botcore's lease is. A healthy turn would fail for it.
func TestOneSlowRenewalIsNoEnd(t *testing.T) {
	for _, ttl := range []time.Duration{lease.Shortest, 20 * time.Second, 24 * time.Second, 30 * time.Second, time.Minute} {
		times, err := lease.For(ttl)
		if err != nil {
			t.Fatal(err)
		}
		// The stall outlasts the first renewal's own time.
		stall := times.Renew * 3 / 2
		if err := keeping(t, times, stall+times.Renew/4); err != nil {
			t.Errorf("botcore's lease of %s, awman's of %s renewed every %s: one slow answer ended it: %v", ttl, times.Awman, times.Renew, err)
		}
	}
	// One that lasts for longer than the lease does end it.
	times, err := lease.For(20 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var over *leaseEnded
	if err := keeping(t, times, 2*times.Awman); !errors.As(err, &over) {
		t.Errorf("awman was away for longer than the lease: %v", err)
	}
}

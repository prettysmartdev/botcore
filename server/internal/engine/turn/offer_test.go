package turn_test

import (
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// nothing fails unless accepting the turn gives neither it nor another one.
func (r *rig) nothing(l model.Lease, rt *turn.Runtime, turnID string) {
	r.Helper()
	a, next, err := r.turns.Accept(r.ctx, l, turnID, *rt)
	r.ok(err)
	if a != nil || next != nil {
		r.Fatalf("got %+v and the offer %+v; want neither", a, next)
	}
}

// ttl is how long a thread's lease still lasts, to the second.
func (r *rig) ttl(thread string) time.Duration {
	r.Helper()
	for limit := time.Second; ; limit += time.Second {
		// The database compares, so that the test needs to read no time.
		if r.count(`SELECT count(*) FROM threads WHERE id = $1 AND lease_until > $2`, thread, r.db.Time(time.Now().Add(limit))) == 0 {
			return limit
		}
	}
}

// An offer starts nothing and counts nothing, however many runners get one and
// are lost, and although their runtime can't replay. Only what a runner has
// accepted is lost with it.
func TestOfferCountsNothing(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	id := r.submit(th)
	var l model.Lease
	for range maxAttempts + 2 {
		l = r.claim(th, "r")
		if n := l.Epoch; n%2 == 0 { // the instance died before it made the offer
			r.expire(th)
			continue
		}
		r.equal(r.offer(l, bare), &turn.Offer{Lease: l, Turn: id, Runtime: runtimeName, TTL: turn.OfferFor})
		r.equal(r.turnState(id), turnState{Status: model.TurnQueued})
		r.log(th)
		r.expire(th)
	}
	l = r.claim(th, "r1")
	r.offer(l, bare)
	r.equal(r.accept(l, bare, id).Attempt, 1)
	r.log(th, model.EventTurnStarted)
	r.settle(r.lose(th, "r2"), bare)
	r.equal(r.turnState(id).Status, model.TurnFailed)
}

// The same for a turn that lost a runner after it began: the second one's offer
// is no attempt.
func TestOfferOfALostTurnCountsNothing(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	for range maxAttempts + 2 {
		l = r.lose(l.Thread, "r")
		r.equal(r.offer(l, full).Turn, id)
	}
	r.equal(r.turnState(id), turnState{Status: model.TurnRunning, Attempts: 1})
	r.log(l.Thread, model.EventTurnStarted)
	r.equal(r.accept(l, full, id).Attempt, 2)
}

func TestAccept(t *testing.T) {
	t.Run("a repeat gets the same", func(t *testing.T) {
		r := newRig(t)
		th := r.thread()
		id := r.submit(th)
		r.submit(th)
		l := r.claim(th, "r1")
		r.offer(l, bare)
		for range 2 {
			a := r.accept(l, bare, id)
			r.equal([]any{a.Attempt, a.Thread.LastSeq, a.Turn.Input}, []any{1, int64(1), []model.Message{{Role: "user", Text: "hi"}}})
		}
		r.log(th, model.EventTurnStarted)
		r.begin(l, id, "k", effect(model.EffectPure))
		_, err := r.turns.Text(r.ctx, l, id, "k", 0, "x")
		r.ok(err)
		again := r.accept(l, bare, id)
		r.equal([]any{again.Attempt, again.Thread.LastSeq}, []any{1, int64(2)})
	})
	t.Run("it extends the lease", func(t *testing.T) {
		r := newRig(t)
		th := r.thread()
		id := r.submit(th)
		l, err := r.st.Claim(r.ctx, th, "r1", r.turns.OfferTTL())
		r.ok(err)
		r.offer(*l, full)
		if ttl := r.ttl(th); ttl > turn.OfferFor {
			t.Fatalf("an offer lasts %s; want at most %s", ttl, turn.OfferFor)
		}
		for range 2 { // a repeat too
			r.accept(*l, full, id)
			if ttl := r.ttl(th); ttl < 50*time.Second {
				t.Fatalf("an accepted turn's lease lasts %s; want a minute", ttl)
			}
			r.db.Exec(r, `UPDATE threads SET lease_until = $2 WHERE id = $1`, th, r.db.Time(time.Now().Add(5*time.Second)))
		}
	})
	t.Run("a late repeat for a turn before", func(t *testing.T) {
		r := newRig(t)
		l, first := r.running(full)
		second := r.submit(l.Thread)
		_, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
		r.ok(err)
		r.accept(l, full, second)
		r.nothing(l, full, first)
		r.equal(r.state(l.Thread), threadState{Owned: true, Ready: true}) // not idle
		r.equal(r.turnState(second), turnState{Status: model.TurnRunning, Attempts: 1})
	})
	t.Run("cancelled, with nothing behind it", func(t *testing.T) {
		r := newRig(t)
		th := r.thread()
		id := r.submit(th)
		l := r.claim(th, "r1")
		r.offer(l, full)
		r.cancel(id)
		for range 2 {
			r.nothing(l, full, id)
			r.held(l)
		}
		r.equal(r.turnState(id), cancelled)
		r.log(th, model.EventTurnEnded)
	})
	t.Run("cancelled, with another behind it", func(t *testing.T) {
		r := newRig(t)
		th := r.thread()
		id, behind := r.submit(th), r.submit(th)
		l := r.claim(th, "r1")
		r.offer(l, full)
		r.cancel(id)
		for range 2 {
			a, next, err := r.turns.Accept(r.ctx, l, id, *full)
			r.ok(err)
			if a != nil {
				t.Fatalf("got the cancelled turn %+v", a)
			}
			r.equal(next, &turn.Offer{Lease: l, Turn: behind, Runtime: runtimeName, TTL: time.Minute})
			r.equal(r.state(th), threadState{Owned: true, Idle: true, Ready: true})
			r.equal(r.turnState(behind), turnState{Status: model.TurnQueued})
		}
		r.accept(l, full, behind)
	})
	t.Run("cancelled after it was accepted", func(t *testing.T) {
		r := newRig(t)
		l, id := r.running(full)
		r.cancel(id)
		r.accept(l, full, id) // its runner ends it
		r.equal(r.turnState(id).Status, model.TurnRunning)
	})
	t.Run("it began on another version", func(t *testing.T) {
		r := newRig(t)
		l, id := r.running(full)
		l = r.lose(l.Thread, "r2")
		r.offer(l, full)
		_, _, err := r.turns.Accept(r.ctx, l, id, turn.Runtime{Version: "v2", Caps: full.Caps})
		r.is(err, model.ErrLeaseLost)
		r.free(l.Thread, true)
		r.equal(r.turnState(id), turnState{Status: model.TurnRunning, Attempts: 1})
	})
	t.Run("it lost a runner, and this one can't replay", func(t *testing.T) {
		r := newRig(t)
		l, id := r.running(bare)
		l = r.lose(l.Thread, "r2")
		r.nothing(l, bare, id)
		r.equal(r.turnState(id).Status, model.TurnFailed)
	})
	t.Run("a parked turn", func(t *testing.T) {
		r := newRig(t)
		l, id := r.running(full)
		r.begin(l, id, "q", ask(`"?"`))
		r.answer(l.Thread, id, "q", `1`)
		l = r.claim(l.Thread, "r2")
		r.equal(r.offer(l, full).Turn, id)
		r.equal(r.turnState(id).Status, model.TurnParked)
		r.equal(r.accept(l, full, id).Attempt, 1)
	})
	t.Run("no turn is named", func(t *testing.T) {
		r := newRig(t)
		l := r.claim(func() string { th := r.thread(); r.submit(th); return th }(), "r1")
		_, _, err := r.turns.Accept(r.ctx, l, "", *full)
		r.is(err, model.ErrInvalid)
	})
}

// What was offered between turns and never accepted is not lost with its runner
// either.
func TestEndStartsNothing(t *testing.T) {
	r := newRig(t)
	l, first := r.running(bare)
	second := r.submit(l.Thread)
	o, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.equal(o.Turn, second)
	l = r.lose(l.Thread, "r2")
	r.equal(r.run(l, bare, second).Attempt, 1)
	r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded, model.EventTurnStarted)
}

func TestWithdraw(t *testing.T) {
	for _, tc := range []struct {
		name string
		// prepare returns the lease to withdraw.
		prepare func(r *rig) model.Lease
		want    threadState
	}{
		{"offered", func(r *rig) model.Lease {
			th := r.thread()
			r.submit(th)
			l := r.claim(th, "r1")
			r.offer(l, bare)
			return l
		}, threadState{Ready: true}},
		{"offered after another runner was lost", func(r *rig) model.Lease {
			l, _ := r.running(full)
			l = r.lose(l.Thread, "r2")
			r.offer(l, full)
			return l
		}, threadState{Ready: true}},
		{"accepted", func(r *rig) model.Lease { l, _ := r.running(bare); return l }, threadState{Owned: true, Ready: true}},
		{"ended", func(r *rig) model.Lease { l, _ := r.idle(bare); return l }, threadState{Owned: true, Idle: true}},
		{"idle, and the next one is offered", func(r *rig) model.Lease {
			l, _ := r.idle(bare)
			r.submit(l.Thread)
			_, err := r.turns.Next(r.ctx, l, *bare)
			r.ok(err)
			return l
		}, threadState{Owned: true, Idle: true, Ready: true}},
		{"parked", func(r *rig) model.Lease {
			l, id := r.running(full)
			r.begin(l, id, "q", ask(`"?"`))
			return l
		}, threadState{}},
		{"claimed again", func(r *rig) model.Lease {
			th := r.thread()
			r.submit(th)
			l := r.claim(th, "r1")
			r.offer(l, bare)
			r.offer(r.lose(th, "r1"), bare) // for the same runner
			return l
		}, threadState{Owned: true, Ready: true}},
		{"cancelled and settled", func(r *rig) model.Lease {
			th := r.thread()
			id := r.submit(th)
			l := r.claim(th, "r1")
			r.offer(l, bare)
			r.cancel(id)
			r.ok(r.turns.Settle(r.ctx, l))
			return l
		}, threadState{}},
		{"deleted", func(r *rig) model.Lease {
			l := model.Lease{Thread: r.thread(), Owner: "r1", Epoch: 1}
			r.ok(r.st.Delete(r.ctx, l.Thread, false))
			return l
		}, threadState{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			l := tc.prepare(r)
			before := r.count(`SELECT count(*) FROM events`)
			attempts := r.count(`SELECT coalesce(sum(attempts), 0) FROM turns`)
			for range 2 {
				r.ok(r.turns.Withdraw(r.ctx, l))
				if tc.name != "deleted" {
					r.equal(r.state(l.Thread), tc.want)
				}
			}
			r.equal(r.count(`SELECT count(*) FROM events`), before)
			r.equal(r.count(`SELECT coalesce(sum(attempts), 0) FROM turns`), attempts)
			if tc.name == "offered" { // the runner had got it after all
				_, _, err := r.turns.Accept(r.ctx, l, "any", *bare)
				r.is(err, model.ErrLeaseLost)
			}
		})
	}
}

// A runner that keeps its leases going and accepts nothing doesn't keep the turn.
func TestHeartbeatsDoNotKeepAnOffer(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	r.submit(th)
	l := r.claim(th, "r1")
	r.offer(l, full)
	states, err := r.turns.Renew(r.ctx, []model.Lease{l})
	r.ok(err)
	r.equal(states, []store.LeaseState{{Thread: th, NotRenewed: true}})
}

package engine

import (
	"cmp"
	"context"
	"crypto/rand"
	"slices"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

const (
	// presenceRefresh is how often the runners here are written down. Two times
	// may fail before one is no longer listed.
	presenceRefresh = store.RunnerGone / 3
	// presenceBatch is how many runners one write has.
	presenceBatch = 500
	// presencePurge is how often the rows of instances that died are deleted.
	presencePurge = time.Minute
	// presenceLeave is how long an instance that stops tries to delete its rows.
	presenceLeave = time.Second
)

// Settles reports whether an owner of a thread is an instance of botcore, which
// has it for a moment to settle it, and no runner.
func Settles(owner string) bool { return strings.HasPrefix(owner, ownerPrefix) }

// presence writes down which runners are connected here, for the list of runners.
// Nothing else reads that. It is written beside all other work: nothing waits for
// it, and what fails is written with the next refresh.
type presence struct {
	e       *Engine
	refresh time.Duration
	// conns are the connections that may have a row, by the name that it has there.
	conns map[*dispatch.Runner]string
	// gone are the rows that are still to be deleted.
	gone    map[store.RunnerConn]time.Time
	purged  time.Time
	failing bool
}

func (e *Engine) writePresence(ctx context.Context) {
	p := &presence{e: e, refresh: presenceRefresh, conns: map[*dispatch.Runner]string{}, gone: map[store.RunnerConn]time.Time{}}
	p.run(ctx)
}

func (p *presence) run(ctx context.Context) {
	began, last := time.Now(), -1
	pace.Poller{Every: p.refresh, Nudge: p.e.joined, Log: p.e.log, Doing: "writing down the connected runners"}.Run(ctx, func(ctx context.Context) (bool, error) {
		// All with the first look of each period, which a tick begins. In between only
		// what has changed, unless the last write failed.
		period := int(time.Since(began) / p.refresh)
		all := period != last || p.failing
		last = period
		err := pace.Caught(p.e.log, "writing down the connected runners", func() error { return p.write(ctx, all) })
		p.report(ctx, err)
		return false, err
	})
	// What can't be deleted now ages out.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), presenceLeave)
	defer cancel()
	for rn := range p.conns {
		p.leave(rn)
	}
	_ = pace.Caught(p.e.log, "deleting the connected runners", func() error { return p.remove(ctx) })
}

// report says once that it doesn't work, and once that it does again.
func (p *presence) report(ctx context.Context, err error) {
	switch {
	case ctx.Err() != nil || (err != nil) == p.failing:
		return
	case err != nil:
		p.e.log.Warn("engine: the connected runners can't be written down, so the list of runners is not up to date", "err", err)
	default:
		p.e.log.Info("engine: the connected runners are written down again")
	}
	p.failing = err != nil
}

func (p *presence) leave(rn *dispatch.Runner) {
	p.gone[store.RunnerConn{Owner: rn.ID, Conn: p.conns[rn]}] = time.Now()
	delete(p.conns, rn)
}

// write deletes the rows of runners that have left, and writes those that are new,
// or all.
func (p *presence) write(ctx context.Context, all bool) error {
	here := map[*dispatch.Runner]bool{}
	var put []*dispatch.Runner
	for _, rn := range p.e.Runners.All() {
		here[rn] = true
		if p.conns[rn] == "" {
			// A write that failed can have been committed, so it counts from now on.
			p.conns[rn] = rand.Text()
			put = append(put, rn)
		} else if all {
			put = append(put, rn)
		}
	}
	for rn := range p.conns {
		if !here[rn] {
			p.leave(rn)
		}
	}
	err := p.remove(ctx)
	if e := p.put(ctx, put); err == nil {
		err = e
	}
	if time.Since(p.purged) >= presencePurge {
		asking, cancel := store.Within(ctx)
		defer cancel()
		if e := p.e.st.PurgeRunners(asking); err == nil {
			err = e
		}
		p.purged = time.Now()
	}
	return err
}

func (p *presence) remove(ctx context.Context) error {
	conns := make([]store.RunnerConn, 0, len(p.gone))
	for c, at := range p.gone {
		if time.Since(at) > store.RunnerGone {
			delete(p.gone, c) // it isn't listed any more
			continue
		}
		conns = append(conns, c)
	}
	for some := range slices.Chunk(conns, presenceBatch) {
		asking, cancel := store.Within(ctx)
		err := p.e.st.RemoveRunners(asking, some)
		cancel()
		if err != nil {
			return err
		}
		for _, c := range some {
			delete(p.gone, c)
		}
	}
	return nil
}

func (p *presence) put(ctx context.Context, runners []*dispatch.Runner) error {
	slices.SortFunc(runners, func(a, b *dispatch.Runner) int { return strings.Compare(a.ID, b.ID) })
	for some := range slices.Chunk(runners, presenceBatch) {
		seen := make([]store.RunnerSeen, len(some))
		for i, rn := range some {
			seen[i] = p.seen(rn)
		}
		asking, cancel := store.Within(ctx)
		err := p.e.st.PutRunners(asking, seen)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *presence) seen(rn *dispatch.Runner) store.RunnerSeen {
	runtimes := make([]model.OfferedRuntime, 0, len(rn.Runtimes))
	for name, rt := range rn.Runtimes {
		runtimes = append(runtimes, model.OfferedRuntime{Name: name, Version: rt.Version,
			Replay: rt.Caps.Replay, Steer: rt.Caps.Steer, Park: rt.Caps.Park})
	}
	slices.SortFunc(runtimes, func(a, b model.OfferedRuntime) int { return strings.Compare(a.Name, b.Name) })
	return store.RunnerSeen{For: time.Since(rn.Connected()), ConnectedRunner: model.ConnectedRunner{
		Owner: rn.ID, Conn: p.conns[rn], Instance: strings.TrimPrefix(p.e.owner, ownerPrefix), Token: rn.Token, Name: cmp.Or(rn.Name, rn.ID),
		Runtimes: runtimes, Tenants: rn.Tenants, MaxTurns: rn.MaxTurns, Protocol: rn.Protocol}}
}

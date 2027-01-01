package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/lease"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// awman kills what runs in a session whose lease ran out, and lets nobody but
// a higher epoch in. The runner takes such a lease for each stretch of work
// in a thread's session: while it opens the thread, and for each turn. It
// renews the lease only while it relies on botcore's lease of the thread, and
// awman's is shorter than what is left of botcore's then. So the sandbox of a
// runner that died, hangs or is cut off is gone before botcore gives the thread
// to another runner, on whatever machine. Package lease has the times.
//
// Between turns the runner holds no lease of awman. Nothing runs then, and
// nothing tells the runner in time that botcore's lease is gone: the SDK stops
// what relies on the lease only while the runtime's code runs.

// tenure is one lease of awman on a session, and the goroutine that renews it.
type tenure struct {
	session string
	epoch   uint64
	// held is over when the lease is not the runner's any more: awman said so,
	// it could not be renewed in time, botcore's lease is lost, or it was given
	// up. The cause says which.
	held context.Context
	lose context.CancelCauseFunc
	// renewing is over when the renewing has to end, which quit does, and done is
	// closed when it has ended.
	renewing context.Context
	quit     context.CancelFunc
	done     chan struct{}

	// until is how long the lease lasts at least, as far as the runner knows.
	mu    sync.Mutex
	until time.Time
}

// lasts notes that the lease lasts until at least then.
func (t *tenure) lasts(then time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if then.After(t.until) {
		t.until = then
	}
}

func (t *tenure) lastsUntil() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.until
}

// errGivenUp is why a lease ended that the runner gave up itself.
var errGivenUp = errors.New("the runner gave the lease up")

// leaseEnded is why a lease of awman is not held any more, with awman's code if
// it said so.
type leaseEnded struct{ code string }

func (e *leaseEnded) Error() string {
	return fmt.Sprintf("the runner's lease on the thread's awman session has ended (%s)", code(e.code))
}

// gone has awman's codes for a request that named a lease which is not held any
// more, or none where one is needed. awman did nothing for such a request.
var gone = map[string]bool{
	daemon.LeaseLost: true, daemon.LeaseRequired: true, daemon.LeaseExpired: true, daemon.LeaseReleased: true,
}

// errNoLeases is how a turn fails beside an awman that has no leases. It takes no
// notice of one in a request, so nothing would stop the sandbox of a runner that
// has lost the thread.
var errNoLeases = errors.New("the awman on this machine has no leases for sessions (session_leases), so it can't stop the sandbox of a runner that lost the thread: it has to be awman 0.16 or newer")

// withoutLeases reports whether awman refused a lease because it has none to give,
// and not because it doesn't know the session.
func withoutLeases(err error) bool {
	return daemon.NotFound(err) && daemon.Code(err) != daemon.SessionNotFound
}

// owner makes the name under which a runtime holds its leases. Each process
// has its own, so that awman refuses a second one with the same epoch.
func owner() string {
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		panic(err) // the system has no random numbers
	}
	return "botcore-awman/" + hex.EncodeToString(random[:])
}

// unleased is the error of a lease that awman did not give for a reason of its own,
// with awman's code if it said so.
type unleased struct {
	code string
	error
}

func (u *unleased) Unwrap() error { return u.error }

// counts remembers how many leases a thread has had under its epoch of botcore.
type counts struct {
	mu sync.Mutex
	of map[core.ThreadID]count
}

type count struct {
	botcore int64
	n       uint64
}

// maxCounts is how many threads are remembered. A thread that is forgotten
// starts from what its session's record says, or from 1.
const maxCounts = 1 << 16

// next returns the epoch for the thread's next lease of awman. seen is the
// epoch of the last lease that a session of the thread is known to have had, or
// 0. It fails if seen is of a later owner in botcore: this runner no longer
// has the thread.
func (c *counts) next(th runtime.Thread, seen uint64) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := uint64(0)
	if at, ok := c.of[th.ID]; ok && at.botcore == th.Epoch {
		n = at.n
	}
	if seen != daemon.NoLease && seen <= daemon.MaxEpoch {
		switch owner, last := lease.Split(seen); {
		case owner > th.Epoch:
			return 0, errTaken
		case owner == th.Epoch:
			n = max(n, last)
		}
	} else if seen != daemon.NoLease {
		return 0, errTaken
	}
	epoch, err := lease.Epoch(th.Epoch, n+1)
	if err != nil {
		return 0, err
	}
	if c.of == nil {
		c.of = map[core.ThreadID]count{}
	}
	if _, ok := c.of[th.ID]; !ok && len(c.of) >= maxCounts {
		for id := range c.of {
			delete(c.of, id)
			break
		}
	}
	c.of[th.ID] = count{botcore: th.Epoch, n: n + 1}
	return epoch, nil
}

// forget drops what is remembered of a thread that the runner gave up. Its
// next owner has a higher epoch of botcore.
func (c *counts) forget(th runtime.Thread) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if at, ok := c.of[th.ID]; ok && at.botcore == th.Epoch {
		delete(c.of, th.ID)
	}
}

// errTaken is how a turn fails whose session a later owner has in awman. botcore
// has given the thread to another runner then, and stores nothing of this one.
var errTaken = errors.New("another owner has the thread's awman session by now")

// errUnowned is the same for a runner that can't rely on botcore's lease any
// more.
var errUnowned = errors.New("the runner no longer relies on botcore's lease of the thread, so it takes no lease of awman")

// relied reports whether the runner relies on botcore's lease of the thread
// now. The SDK ends owned when it has not been renewed for two thirds of its
// length, while the runtime's code runs.
func (s *session) relied() bool { return s.owned == nil || s.owned.Err() == nil }

// epoch is the epoch of the session's last lease of awman, for what names one.
func (s *session) epoch() uint64 {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	return s.leased
}

// held reports whether the runner holds a lease on awman's session id now.
func (s *session) held(id string) bool {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	return s.holds(id)
}

// holds is held with tmu held.
func (s *session) holds(id string) bool {
	return s.ten != nil && s.ten.session == id && s.ten.held.Err() == nil
}

// disown takes note that awman refused a request because the lease with this epoch
// is not held any more. The goroutine that renews it can be a moment behind.
func (s *session) disown(epoch uint64, code string) {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.ten != nil && s.ten.epoch == epoch {
		s.ten.lose(&leaseEnded{code})
	}
}

// lost is why the runner doesn't hold the lease that it took last, or nil.
func (s *session) lost() error {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.ten == nil {
		return errGivenUp
	}
	return context.Cause(s.ten.held)
}

// claim sees to it that the runner holds a lease of awman on the session. One
// that it holds stays. Otherwise it takes a new one with a higher epoch, which
// has awman stop what an earlier owner left running. ctx bounds the request.
// The goroutine of the thread's turns calls it, and the journal's keeper while
// a command of the turn is still being followed.
func (s *session) claim(ctx context.Context) error {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.holds(s.id) && s.fresh(ctx) {
		return nil
	}
	seen, err := s.lastEpoch(ctx, s.id)
	if err != nil {
		return err
	}
	return s.claimAfter(ctx, seen)
}

// claimFrom is claim for a caller that has just asked awman for the session's
// record, whose last epoch is seen.
func (s *session) claimFrom(ctx context.Context, seen uint64) error {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.holds(s.id) && s.fresh(ctx) {
		return nil
	}
	return s.claimAfter(ctx, seen)
}

// fresh sees to it that a lease that the runner holds has time left for what is about
// to start under it. After awman was away, most of it can be over, and the next renewal
// may come too late. It is false if awman has ended the lease, and tmu is held.
func (s *session) fresh(ctx context.Context) bool {
	t := s.ten
	left := time.Until(t.lastsUntil().Round(0))
	if left > s.times.Awman-s.times.Renew*3/2 || !s.relied() {
		return true
	}
	ctx, done := context.WithTimeout(ctx, s.times.Answer)
	defer done()
	l := daemon.Lease{Owner: s.rt.owner, Epoch: t.epoch, TTL: s.times.Awman}
	at := time.Now()
	_, err := s.rt.api.Claim(ctx, t.session, l)
	switch c := daemon.Code(err); {
	case err == nil:
		t.lasts(at.Add(l.TTL))
	case gone[c]:
		t.lose(&leaseEnded{c})
		return false
	}
	return true // the goroutine that renews it deals with any other error
}

func (s *session) claimAfter(ctx context.Context, seen uint64) error {
	s.drop()
	_, err := s.obtain(ctx, s.id, seen, nil)
	return err
}

// found creates a session with a lease, through create, and keeps the lease.
func (s *session) found(ctx context.Context, create func(daemon.Lease) (string, error)) error {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	s.drop()
	_, err := s.obtain(ctx, "", daemon.NoLease, create)
	return err
}

// lastEpoch is the epoch of the last lease that awman's session has had.
func (s *session) lastEpoch(ctx context.Context, id string) (uint64, error) {
	sess, err := s.rt.api.Session(ctx, id)
	if err != nil {
		if ctx.Err() != nil {
			return 0, context.Cause(ctx)
		}
		return 0, fmt.Errorf("asking awman about the thread's session: %w", clean(err))
	}
	return sess.Epoch, nil
}

// obtain gets a new lease on a session and keeps it. With create, that is what
// asks awman: it creates the session with the lease in the same request, and
// returns the session's id. Otherwise the lease is claimed on id. tmu is held.
func (s *session) obtain(ctx context.Context, id string, seen uint64, create func(daemon.Lease) (string, error)) (string, error) {
	if !s.relied() {
		return "", errUnowned
	}
	epoch, err := s.rt.epochs.next(s.thread, seen)
	if err != nil {
		return "", err
	}
	l := daemon.Lease{Owner: s.rt.owner, Epoch: epoch, TTL: s.times.Awman}
	sent := time.Now()
	var got daemon.Held
	if create != nil {
		id, err = create(l)
	} else {
		got, err = s.rt.api.Claim(ctx, id, l)
	}
	switch {
	case err != nil && ctx.Err() != nil:
		return "", context.Cause(ctx)
	case gone[daemon.Code(err)]:
		s.log.Error("awman refused the runner's lease on the thread's session", "session", id, "epoch", epoch, "error", err)
		return "", errTaken
	case err != nil && create != nil:
		return "", err // the caller knows what the refusals of a new session mean
	case withoutLeases(err):
		return "", errNoLeases
	case err != nil:
		return "", &unleased{daemon.Code(err), fmt.Errorf("taking the lease on the thread's awman session: %w", clean(err))}
	}
	if len(got.Stopping) > 0 {
		s.log.Warn("awman stops what an earlier owner of the thread left behind", "session", id, "commands", got.Stopping)
	}
	s.leased = epoch
	t := &tenure{session: id, epoch: epoch, done: make(chan struct{})}
	t.held, t.lose = context.WithCancelCause(context.Background())
	t.renewing, t.quit = context.WithCancel(context.Background())
	// Noted here too, for a claim that comes before the goroutine below has run.
	t.lasts(sent.Add(l.TTL))
	s.ten = t
	go t.keep(s.rt.api, l, s.times, sent, s.owned, s.log)
	return id, nil
}

// unprotected has fn run if the runner loses its lease because awman has none to
// give any more. It returns what ends that.
func (s *session) unprotected(fn func()) (stop func()) {
	s.tmu.Lock()
	t := s.ten
	s.tmu.Unlock()
	if t == nil {
		return func() {}
	}
	forget := context.AfterFunc(t.held, func() {
		if errors.Is(context.Cause(t.held), errNoLeases) {
			fn()
		}
	})
	return func() { forget() }
}

// letGo gives the session's lease up, if the runner has one. awman kills what
// still runs under it, which is nothing after a turn that ended in the usual
// way. It returns when awman has answered, or after a moment: a lease that
// could not be released runs out by itself.
func (s *session) letGo() {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	s.drop()
}

// drop is letGo with tmu held.
func (s *session) drop() {
	t := s.ten
	if t == nil {
		return
	}
	s.ten = nil
	t.end(s.rt.api, s.log)
}

// end stops the renewing and releases the lease.
func (t *tenure) end(api daemon.API, log interface{ Warn(string, ...any) }) {
	t.quit()
	<-t.done
	if t.held.Err() != nil {
		return // awman has ended it, or it is released already
	}
	t.lose(errGivenUp)
	t.release(api, log)
}

// releaseWait is how long a release may take. The lease runs out by itself
// soon after.
const releaseWait = 2 * time.Second

func (t *tenure) release(api daemon.API, log interface{ Warn(string, ...any) }) {
	ctx, done := context.WithTimeout(context.Background(), releaseWait)
	defer done()
	if err := api.Release(ctx, t.session, t.epoch); err != nil && !gone[daemon.Code(err)] && !daemon.NotFound(err) {
		log.Warn("could not give up the lease on the thread's awman session; it runs out by itself", "session", t.session, "error", err)
	}
}

// keep renews the lease until it is given up or lost. sent is when the request
// went out that got the lease.
//
// A renewal is only sent while the runner relies on botcore's lease, and the
// lease of awman lasts no longer than what is left of botcore's then, less a
// margin. If this goroutine comes late, the process stood still, and the timer
// that ends owned can be late in the same way. So a late round renews nothing,
// and the next one does if it is on time: by then that timer has run.
func (t *tenure) keep(api daemon.API, l daemon.Lease, times lease.Times, sent time.Time, owned context.Context, log interface {
	Warn(string, ...any)
	Error(string, ...any)
}) {
	defer close(t.done)
	var over <-chan struct{}
	if owned != nil {
		over = owned.Done()
	}
	// until is how long the lease lasts at least. awman counts from when it
	// reads a request, which is later than when it was sent.
	t.lasts(sent.Add(l.TTL))
	slack := min(time.Second, times.Renew/2)
	tick := time.NewTicker(times.Renew)
	defer tick.Stop()
	last := time.Now()
	for {
		select {
		case <-t.renewing.Done():
			return
		case <-over:
			// The sandbox must go now, and not only when the lease has run out.
			t.lose(errUnowned)
			t.release(api, log)
			return
		case <-tick.C:
		}
		now := time.Now()
		// By both clocks: the one of the timers can stand still while the machine
		// is suspended.
		late := max(now.Sub(last), now.Round(0).Sub(last.Round(0))) - times.Renew
		last = now
		until := t.lastsUntil()
		if now.Round(0).Sub(until.Round(0)) > 0 || now.After(until) {
			log.Error("the lease on the thread's awman session ran out before the runner renewed it", "session", t.session)
			t.lose(&leaseEnded{daemon.LeaseExpired})
			return
		}
		if late > slack {
			log.Warn("the runner stood still, so it does not renew its lease of awman in this round", "session", t.session, "late", late)
			continue
		}
		if owned != nil && owned.Err() != nil {
			continue // the next round releases
		}
		// Whoever gives the lease up doesn't wait for awman's answer to this. Should
		// awman read it after the release, it refuses it.
		ctx, done := context.WithTimeout(t.renewing, times.Answer)
		drop := func() bool { return true }
		if owned != nil {
			drop = context.AfterFunc(owned, done)
		}
		at := time.Now()
		_, err := api.Claim(ctx, t.session, l)
		drop()
		done()
		if now := time.Now(); max(now.Sub(at), now.Round(0).Sub(at.Round(0))) <= times.Answer+slack {
			// The time that awman took is none in which the runner stood still.
			last = now
		}
		switch c := daemon.Code(err); {
		case err == nil:
			t.lasts(at.Add(l.TTL))
		case withoutLeases(err):
			log.Error("another awman answers now, and it has no leases", "session", t.session, "error", err)
			t.lose(errNoLeases)
			return
		case c != "" || daemon.NotFound(err):
			// Also a session that is closed or gone: nothing is held then.
			log.Error("awman has ended the runner's lease on the thread's session", "session", t.session, "error", err)
			t.lose(&leaseEnded{c})
			return
		default:
			// awman is away, or slow. Its lease runs on, and ends when it does.
			if t.renewing.Err() == nil {
				log.Warn("awman did not answer when the runner renewed its lease", "session", t.session, "after", time.Since(at), "error", err)
			}
		}
	}
}

// shut closes a session of the thread that is of no use to it: an older one, or
// one that awman could not set up. The runner takes it over first, unless it
// holds it, so that awman kills what an earlier owner runs in it. seen is the
// epoch of the last lease that the session is known to have had.
func (s *session) shut(ctx context.Context, id string, seen uint64) error {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if !s.holds(id) {
		s.drop()
		_, err := s.obtain(ctx, id, seen, nil)
		var refused *unleased
		switch {
		case errors.As(err, &refused) && (refused.code == daemon.SessionNotFound || refused.code == daemon.SessionClosing):
			return nil // it is closed already, or about to be
		case err != nil:
			return err
		}
	}
	epoch := s.ten.epoch
	err := s.rt.api.CloseSession(ctx, id, epoch)
	// Not released: the session is closed, and its lease goes with it.
	t := s.ten
	s.ten = nil
	t.quit()
	<-t.done
	t.lose(errGivenUp)
	if err != nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return clean(err)
}

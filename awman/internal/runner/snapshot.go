package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// awman owns the snapshots of a thread's files: it takes, stores, restores and
// removes them. The runner asks for one and keeps the id in a ref. Nothing
// here knows what is behind an id.

// snapshotUnusable has awman's codes for a snapshot that a clone can't start
// from.
var snapshotUnusable = map[string]bool{
	"snapshot_not_found":          true,
	"snapshot_method_unavailable": true,
	"snapshot_invalid":            true,
}

// unusable is the error of a thread whose snapshot awman can't use.
func unusable(code string) error {
	return fmt.Errorf("awman can't start from the snapshot of the thread's files (%s), and the runner starts from no other files by itself", code)
}

// noSnapshots is awman's code for a session that was made without snapshots.
const noSnapshots = "snapshots_not_enabled"

// everyEpoch is the epoch that the runner names when a thread is deleted: no
// owner comes after that, so whatever any owner left may go. It is the largest
// whole number that every reader of JSON takes.
const everyEpoch = daemon.MaxEpoch

// target is what RefSnapshot should say: the snapshot that has the session's
// files as far as they are not on the branch, or empty.
func (s *session) target() string {
	if s.want != nil {
		return *s.want
	}
	return s.snapshot
}

// take has awman store a snapshot of the session's files and returns its id.
// ok is false if the session has no snapshots. The command has to have ended:
// a sandbox that still runs changes the files. It has a time of its own, since
// the turn's may be over, and does nothing for a runner that lost the thread.
func (s *session) take(turn context.Context) (id string, ok bool, err error) {
	if !s.snapshots || errors.Is(context.Cause(turn), core.ErrLeaseLost) {
		return "", false, nil
	}
	ctx, done := context.WithTimeout(context.WithoutCancel(turn), s.rt.o.SnapshotWait)
	defer done()
	// awman takes a snapshot only from the session's owner. The turn's lease can
	// have ended with the command: awman was started again, or the runner stood
	// still.
	claim := func() error { return s.rt.patient(ctx, func() error { return s.claim(ctx) }) }
	if err := claim(); err != nil {
		return "", true, err
	}
	for {
		id, ok, err = s.takeOnce(ctx)
		// awman also drops a snapshot that it was still storing when the lease
		// ended.
		var ended *leaseEnded
		if !errors.As(err, &ended) {
			return id, ok, err
		}
		if err := claim(); err != nil {
			return "", true, err
		}
		if sleep(ctx, s.rt.o.Poll) != nil {
			return "", true, errLate
		}
	}
}

// takeOnce is take under the lease that the runner has. The error is a leaseEnded
// if that is over.
func (s *session) takeOnce(ctx context.Context) (id string, ok bool, err error) {
	// A clean-up that names no snapshot would remove the one that is taken
	// here, so it is over first.
	if s.tidying != nil {
		// One that only waits to ask again gives way; one whose request is
		// with awman is waited for.
		s.tidying.yield()
		select {
		case <-s.tidying.done:
		case <-ctx.Done():
			return "", true, errors.New("awman was still removing the thread's older snapshots, so no new one was taken")
		}
	}
	// Named as kept is only what botcore has stored.
	epoch := s.epoch()
	snap, err := s.rt.api.TakeSnapshot(ctx, s.id, daemon.TakeSnapshot{Epoch: epoch, Wait: true, Stored: s.snapshot})
	if daemon.Code(err) == noSnapshots {
		s.snapshots = false
		return "", false, nil
	}
	for err == nil && snap.State == daemon.SnapshotPending {
		// awman answers when the time is over, whatever the state.
		snap, err = s.rt.api.SnapshotState(ctx, s.id, snap.ID, 10*time.Second)
		if err == nil && snap.State == daemon.SnapshotPending {
			err = sleep(ctx, s.rt.o.Poll)
		}
	}
	c := snap.FailureCode
	if err != nil {
		c = daemon.Code(err)
	}
	if ctx.Err() == nil && gone[c] {
		s.disown(epoch, c)
		return "", true, &leaseEnded{c}
	}
	switch {
	case err != nil && ctx.Err() != nil:
		return "", true, errLate
	case err != nil:
		return "", true, fmt.Errorf("asking awman for a snapshot of the thread's files: %w", clean(err))
	case snap.State != daemon.SnapshotStored:
		s.log.Error("awman could not store a snapshot", "code", snap.FailureCode, "error", snap.FailureMessage)
		return "", true, fmt.Errorf("awman could not store a snapshot of the thread's files (%s)", code(snap.FailureCode))
	}
	return snap.ID, true, nil
}

// errLost is how a turn fails after files of the thread were lost: the first
// turn that gets as far as its agent in another clone than the one that had
// them. It is said once, or twice if the runner dies right after.
var errLost = errors.New("files of an earlier turn were never saved outside the machine that it ran on, and that clone is gone; the thread's next turn goes on from older files")

// snap takes a snapshot and wants the thread's ref to name it. If there is
// none to be had, the ref stays where it is: what was safe before still is.
// It returns false if awman could not store one: the files are then on this
// machine only, and the thread's refs say in which session.
func (s *session) snap(turn context.Context, log *slog.Logger) (saved bool) {
	id, ok, err := s.take(turn)
	switch {
	case err != nil:
		log.Error("the turn's files are only on this machine", "error", err)
		s.only = s.id
		return false
	case ok:
		s.want, s.only = &id, ""
	}
	return true
}

// keep takes a snapshot for a turn that is over without an end of its own:
// it was cancelled, or it failed in the runner. A cancelled turn can store no
// step, so what the refs should say is then stored when the thread is paused
// or with its next turn. It changes nothing about how the turn ends.
func (s *session) keep(ctx context.Context, t runtime.Turn) {
	s.snap(ctx, s.log.With("turn", t.ID()))
	if ctx.Err() != nil || !s.dirty() {
		return
	}
	var confirm func()
	_, err := s.step(ctx, t, "awman/snapshot", 1, func(st *runtime.Step, _ int) (any, error) {
		confirm = s.point(st)
		return nil, nil
	})
	if err != nil {
		s.log.Error("could not store where the turn's files are; it is stored when the thread rests", "turn", t.ID(), "error", err)
		return
	}
	confirm()
}

// dirty reports whether the thread's refs don't say where its files are.
func (s *session) dirty() bool {
	return s.target() != s.snapshot || s.id != s.last || s.only != s.unsaved
}

// sync stores where the thread's files are, if the refs don't say so.
func (s *session) sync(ctx context.Context, t runtime.Turn) error {
	if !s.dirty() {
		return nil
	}
	var confirm func()
	_, err := s.step(ctx, t, "awman/files", 1, func(st *runtime.Step, _ int) (any, error) {
		confirm = s.point(st)
		return nil, nil
	})
	if err != nil {
		return err
	}
	if confirm != nil {
		confirm()
	}
	return nil
}

// point puts the snapshot and the session into the thread's refs, within a
// step, and returns what to call once the step is stored.
func (s *session) point(st *runtime.Step) (stored func()) {
	target, id, only := s.target(), s.id, s.only
	if target != s.snapshot {
		st.SetRef(RefSnapshot, target)
	}
	if id != s.last {
		st.SetRef(RefSession, id)
	}
	if only != s.unsaved {
		st.SetRef(RefUnsaved, only)
	}
	return func() {
		s.snapshot, s.last, s.unsaved = target, id, only
		if s.want != nil && *s.want == target {
			s.want = nil
		}
	}
}

// busy is awman's code for too many requests of one kind at a time.
const busy = "worker_busy"

// cleanup is one request to awman to remove a thread's older snapshots, in the
// background.
type cleanup struct {
	done  chan struct{} // closed when it is over
	leave chan struct{} // closed to have it give way while it waits to ask again
	once  sync.Once
}

func (c *cleanup) yield() { c.once.Do(func() { close(c.leave) }) }

// tidy tells awman which of the thread's snapshots is still needed: keep, or
// none if it is empty. It does so in the background, since a slow remote must
// not hold up a turn that is over, and one clean-up at a time, in their order.
// A clean-up that waits because awman is busy gives way to a newer one and to
// a snapshot: what it didn't remove goes with the next request.
func (s *session) tidy(keep string) {
	before, c := s.tidying, &cleanup{done: make(chan struct{}), leave: make(chan struct{})}
	s.tidying = c
	if before != nil {
		before.yield()
	}
	go func() {
		defer close(c.done)
		if before != nil {
			<-before.done
		}
		ctx, stop := context.WithTimeout(context.Background(), s.rt.o.ReleaseWait)
		defer stop()
		s.release(ctx, keep, c.leave)
	}()
}

// tidied waits until no clean-up is under way. One that names no snapshot would
// remove those that a journaled turn takes, and a call that has ended can't wait
// that long. So it is over before the agent starts.
func (s *session) tidied(ctx context.Context) error {
	if s.tidying == nil {
		return nil
	}
	s.tidying.yield()
	// It ends by itself after as long.
	limit := time.NewTimer(s.rt.o.ReleaseWait)
	defer limit.Stop()
	select {
	case <-s.tidying.done:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-limit.C:
		return errors.New("awman is still removing the thread's older snapshots, so the agent was not started: no snapshot can be taken meanwhile")
	}
}

// release asks awman to remove the thread's snapshots but keep. awman removes
// never one of a later owner. It can't fail anything: what wasn't removed goes
// the next time. It asks again while awman is busy, until leave is closed.
func (s *session) release(ctx context.Context, keep string, leave <-chan struct{}) {
	if on, err := s.rt.capable(ctx); err != nil || !on {
		return
	}
	wait := s.rt.o.Poll
	for {
		removed, failed, err := s.rt.api.ReleaseSnapshots(ctx, s.thread.Refs[RefRepo].Value, string(s.thread.ID), s.epoch(), keep)
		switch {
		case daemon.Code(err) == busy:
			pause := time.NewTimer(wait)
			select {
			case <-pause.C:
				wait = min(2*wait, 10*time.Second)
				continue
			case <-leave:
			case <-ctx.Done():
			}
			pause.Stop()
			s.log.Warn("awman was too busy to remove the thread's older snapshots; the next call does")
		case err != nil:
			s.log.Warn("awman did not remove the thread's older snapshots; the next call does", "error", clean(err))
		case failed > 0:
			s.log.Warn("awman could not remove some of the thread's older snapshots; the next call does", "removed", removed, "left", failed)
		}
		return
	}
}

package runner

import (
	"context"
	"errors"
	"fmt"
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
const everyEpoch = 1<<53 - 1

// epoch is the thread's epoch as awman takes it.
func (s *session) epoch() uint64 { return uint64(max(s.thread.Epoch, 0)) }

// take has awman store a snapshot of the session's files and returns its id.
// The id is empty if the session has no snapshots. The command has to have
// ended: a sandbox that still runs changes the files.
func (s *session) take(ctx context.Context) (string, error) {
	if !s.snapshots {
		return "", nil
	}
	// Named as kept is only what botcore has stored.
	snap, err := s.rt.api.TakeSnapshot(ctx, s.id, daemon.TakeSnapshot{Epoch: s.epoch(), Wait: true, Stored: s.snapshot})
	if daemon.Code(err) == noSnapshots {
		s.snapshots = false
		return "", nil
	}
	for err == nil && snap.State == daemon.SnapshotPending {
		// awman answers when the time is over, whatever the state.
		snap, err = s.rt.api.SnapshotState(ctx, s.id, snap.ID, 10*time.Second)
		if err == nil && snap.State == daemon.SnapshotPending {
			err = sleep(ctx, s.rt.o.Poll)
		}
	}
	switch {
	case err != nil && ctx.Err() != nil:
		return "", fmt.Errorf("awman did not store a snapshot of the thread's files in time")
	case err != nil:
		return "", fmt.Errorf("asking awman for a snapshot of the thread's files: %w", clean(err))
	case snap.State != daemon.SnapshotStored:
		s.log.Error("awman could not store a snapshot", "code", snap.FailureCode, "error", snap.FailureMessage)
		return "", fmt.Errorf("awman could not store a snapshot of the thread's files (%s)", code(snap.FailureCode))
	}
	return snap.ID, nil
}

// keep takes a snapshot for a turn that is over without an end of its own:
// it was cancelled, or it failed in the runner. The id goes into the thread's
// ref in the same write as a step that says so, or, for a cancelled turn that
// can store no step, when the thread is paused or its next turn starts. It
// changes nothing about how the turn ends, and does nothing once the thread
// is lost, since nothing can be stored then.
func (s *session) keep(ctx context.Context, t runtime.Turn, late *after) {
	if !s.snapshots || errors.Is(context.Cause(ctx), core.ErrLeaseLost) {
		return
	}
	id, err := s.take(late.context())
	if err != nil || id == "" {
		if err != nil {
			s.log.Error("the turn's files are only on this machine", "turn", t.ID(), "error", err)
		}
		return
	}
	s.taken = id
	if ctx.Err() != nil {
		// A cancelled turn stores no step. The id is stored when the thread is
		// paused, or with the start of its next turn.
		return
	}
	_, err = t.Step(ctx, "awman/snapshot", runtime.Once, func(_ context.Context, st *runtime.Step) (any, error) {
		s.point(st, id)
		return nil, nil
	})
	if err != nil {
		s.log.Error("could not store the id of the snapshot of the turn's files; it is stored when the thread rests", "turn", t.ID(), "error", err)
		return
	}
	s.pointed(id)
	s.taken = ""
}

// point puts the snapshot and the session into the thread's refs, within a
// step. An empty id says that the thread's branch has all there is.
func (s *session) point(st *runtime.Step, id string) {
	if id != s.snapshot {
		st.SetRef(RefSnapshot, id)
	}
	if s.id != s.last {
		st.SetRef(RefSession, s.id)
	}
}

// pointed takes note that the step with point is stored.
func (s *session) pointed(id string) { s.snapshot, s.last = id, s.id }

// release tells awman which of the thread's snapshots is still needed: keep,
// or none if it is empty. awman removes the others, and never one of a later
// owner. It can't fail anything: what wasn't removed goes the next time.
func (s *session) release(ctx context.Context, keep string) {
	if on, err := s.rt.capable(ctx); err != nil || !on {
		return
	}
	removed, failed, err := s.rt.api.ReleaseSnapshots(ctx, s.thread.Refs[RefRepo].Value, string(s.thread.ID), s.epoch(), keep)
	switch {
	case err != nil:
		s.log.Warn("awman did not remove the thread's older snapshots; the next call does", "error", clean(err))
	case failed > 0:
		s.log.Warn("awman could not remove some of the thread's older snapshots; the next call does", "removed", removed, "left", failed)
	}
}

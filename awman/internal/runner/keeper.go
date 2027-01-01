package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// keeper stores the outputs of tool calls together with snapshots of the files
// that the calls left. awman saves the files on this machine, then aw is told
// that its output is taken, and the step is stored once awman has the files in a
// safe place. A crash in between leaves the step open, and the call counts as
// cut off.
type keeper struct {
	r *record
	// taking is held while a snapshot is taken and its output put in line. So
	// the outputs are stored in the order in which aw was told that they are
	// taken, and none with older files than the one before it.
	taking sync.Mutex

	// The rest needs the record's lock.

	// line has the outputs that aw was told are taken and that aren't stored.
	line []*kept
	// taken counts the outputs that were ever put in line, and done those that are
	// stored.
	taken, done int
	working     bool
	// id is the snapshot in the thread's ref, as botcore has confirmed it. Only
	// that one is named to awman as stored. session and unsaved are the other
	// refs.
	id, session, unsaved string
	// sending is a snapshot whose step is on its way to botcore.
	sending string
}

// kept is an output in line.
type kept struct {
	call  *openCall
	value stored
	fill  func(*runtime.Step)
	id    string // of the snapshot
	until time.Time
}

func newKeeper(r *record, s *session) *keeper {
	return &keeper{r: r, id: s.snapshot, session: s.last, unsaved: s.unsaved}
}

// take saves the files on this machine and puts the output in line. After that aw
// may be told that it is taken. If it fails, the attempt is over.
func (k *keeper) take(c *openCall, value stored, fill func(*runtime.Step)) error {
	r := k.r
	// The time counts from now, also if other calls come first: aw waits for all
	// of them.
	e := &kept{call: c, value: value, fill: fill, until: time.Now().Add(r.a.session.rt.o.SnapshotWait)}
	k.taking.Lock()
	defer k.taking.Unlock()
	if r.isBroken() {
		return errOver
	}
	id, err := k.save(e.until)
	if err != nil {
		return k.lost(err)
	}
	e.id = id
	r.change(func() {
		k.line = append(k.line, e)
		k.taken++
		if !k.working {
			k.working = true
			go k.work()
		}
	})
	return nil
}

// lost fails the attempt because the files are not safe.
func (k *keeper) lost(err error) error {
	if k.r.a.turn.Err() == nil && !errors.Is(err, errOver) {
		k.r.fail(err)
	}
	return errOver
}

// errLate is how a turn fails that waited too long for a snapshot.
var errLate = errors.New("awman did not store a snapshot of the thread's files in time")

// again has awman's codes for a snapshot that it didn't get, and that can be taken
// once more. Files changed while awman read them, it was started again, or it has
// too much to do.
var again = map[string]bool{"snapshot_workspace_changed": true, "daemon_restarted": true, busy: true}

// missed says what the thread can do about a snapshot that would leave out files.
// Every tool call of the thread fails until then, so its readers have to know.
var missed = map[string]string{
	"nested_repository": "%q is a Git repository inside the thread's clone",
	"submodule_changes": "the submodule %q has changes",
	"sparse_checkout":   "%q is left out by a sparse checkout",
}

// notTaken is the error for a snapshot that awman refused to take.
func notTaken(err error) error {
	var e *daemon.Error
	if text := ""; errors.As(err, &e) && e.Code == daemon.SnapshotIncomplete && e.Path != "" {
		if text = missed[e.Reason]; text != "" {
			return fmt.Errorf("%w: "+text+", and awman can't store that. Every tool call of the thread fails until one has put it right", refusedSnapshot(e.Code), e.Path)
		}
	}
	return refusedSnapshot(daemon.Code(err))
}

// refusedSnapshot is the error for a code of awman's.
func refusedSnapshot(c string) error {
	return fmt.Errorf("awman could not store a snapshot of the thread's files (%s)", code(c))
}

// save has awman save the files on this machine, and returns the snapshot's id.
// k.taking is held.
func (k *keeper) save(until time.Time) (string, error) {
	s := k.r.a.session
	ctx, done := context.WithDeadline(k.r.a.turn, until)
	defer done()
	for ended := 0; ; {
		k.r.mu.Lock()
		stored := k.id
		k.r.mu.Unlock()
		epoch := s.epoch()
		snap, err := s.rt.api.TakeSnapshot(ctx, s.id, daemon.TakeSnapshot{Epoch: epoch, Stored: stored})
		switch c := daemon.Code(err); {
		case ctx.Err() != nil:
			return "", errLate
		case gone[c]:
			// The turn's lease has ended, and awman has killed the command or is
			// about to: awman was started again, or the runner stood still. The
			// call is done and its files are there, so they are saved under a new
			// lease. A runner that has lost the thread gets none.
			s.disown(epoch, c)
			err := s.claim(ctx)
			if errors.Is(err, errTaken) || errors.Is(err, errUnowned) || errors.Is(err, errNoLeases) {
				return "", errOver
			}
			// Otherwise awman may be away for a moment, and is asked again.
			if ended++; err == nil && ended == 1 {
				continue
			}
		case err == nil && snap.State == daemon.SnapshotFailed && !again[snap.FailureCode]:
			k.r.log.Error("awman could not store a snapshot", "code", snap.FailureCode, "error", snap.FailureMessage)
			return "", refusedSnapshot(snap.FailureCode)
		case err == nil && snap.State != daemon.SnapshotFailed:
			return snap.ID, nil
		case err != nil && c != "" && !again[c]:
			k.r.log.Error("awman did not take a snapshot", "error", err)
			return "", notTaken(err)
		}
		if sleep(ctx, s.rt.o.Poll) != nil {
			return "", errLate
		}
	}
}

// work stores what is in line, one after the other.
func (k *keeper) work() {
	r := k.r
	for {
		r.mu.Lock()
		over := len(k.line) == 0 || r.broken != nil
		if over {
			k.working = false
			close(r.changed)
			r.changed = make(chan struct{})
		}
		var e *kept
		if !over {
			e = k.line[0]
		}
		r.mu.Unlock()
		if over {
			return
		}
		if err := k.store(e); err != nil {
			_ = k.lost(err)
			r.change(func() { k.working = false })
			return
		}
	}
}

func (k *keeper) store(e *kept) error {
	r := k.r
	id, err := k.await(e)
	if err != nil {
		return err
	}
	var session, unsaved string
	r.change(func() { session, unsaved, k.sending = k.session, k.unsaved, id })
	err = e.call.store(outcome{value: e.value, fill: func(st *runtime.Step) {
		e.fill(st)
		st.SetRef(RefSnapshot, id)
		if session != r.a.Session {
			st.SetRef(RefSession, r.a.Session)
		}
		if unsaved != "" {
			// These files were only on this machine, and the snapshot has them.
			st.SetRef(RefUnsaved, "")
		}
	}})
	if err != nil {
		return err
	}
	r.change(func() {
		k.id, k.session, k.unsaved, k.sending = id, r.a.Session, "", ""
		k.line = k.line[1:]
		k.done++
		r.ended++
	})
	return nil
}

// await waits until awman has stored the snapshot of an output, and returns its
// id. That is another one than before if awman lost it.
func (k *keeper) await(e *kept) (string, error) {
	s, r := k.r.a.session, k.r
	ctx, done := context.WithDeadline(r.a.turn, e.until)
	defer done()
	for {
		r.mu.Lock()
		id, confirmed := e.id, k.id
		r.mu.Unlock()
		if id == confirmed {
			return id, nil // nothing has changed since the last one
		}
		snap, err := s.rt.api.SnapshotState(ctx, s.id, id, min(10*time.Second, time.Until(e.until)))
		switch {
		case err == nil && snap.State == daemon.SnapshotStored:
			return id, nil
		case ctx.Err() != nil:
			return "", errLate
		case err == nil && snap.State == daemon.SnapshotFailed && gone[snap.FailureCode]:
			// awman drops a snapshot that was pending when its lease ended.
			if err := k.retake(e.until); err != nil {
				return "", err
			}
			continue
		case err == nil && snap.State == daemon.SnapshotFailed && !again[snap.FailureCode]:
			r.log.Error("awman could not store a snapshot", "code", snap.FailureCode, "error", snap.FailureMessage)
			return "", refusedSnapshot(snap.FailureCode)
		case daemon.NotFound(err), err == nil && snap.State == daemon.SnapshotFailed:
			if err := k.retake(e.until); err != nil {
				return "", err
			}
			continue
		case daemon.Code(err) != "" && !again[daemon.Code(err)]:
			return "", refusedSnapshot(daemon.Code(err))
		}
		// Pending still, or awman is away.
		if sleep(ctx, s.rt.o.Poll) != nil {
			return "", errLate
		}
	}
}

// retake takes a new snapshot for all that is in line. It has at least the files
// that each of them left. None may be stored with an older one after this: awman
// removes the older ones once the new one is named as stored.
func (k *keeper) retake(until time.Time) error {
	k.taking.Lock()
	defer k.taking.Unlock()
	id, err := k.save(until)
	if err != nil {
		return err
	}
	k.r.change(func() {
		for _, e := range k.line {
			e.id = id
		}
	})
	return nil
}

// rest waits until nothing is being stored, or the turn is over.
func (k *keeper) rest() {
	for {
		k.r.mu.Lock()
		working, changed := k.working, k.r.changed
		k.r.mu.Unlock()
		if !working {
			return
		}
		select {
		case <-changed:
		case <-k.r.a.turn.Done():
			return
		}
	}
}

// finish hands over to the session what is in the thread's refs. After that the
// session's own goroutine has them.
func (k *keeper) finish(s *session) {
	k.r.mu.Lock()
	defer k.r.mu.Unlock()
	if k.id != s.snapshot {
		s.snapshot, s.last, s.unsaved, s.only = k.id, k.session, "", ""
	}
	if k.sending != "" {
		// Nobody waits any more to hear whether botcore has this one. awman has it
		// stored, so it is right in either case.
		id := k.sending
		s.want, s.only = &id, ""
	}
}

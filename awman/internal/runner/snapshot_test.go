package runner

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

const thread = "thread-1"

// stored returns the thread's snapshots that awman has safely stored.
func (f *fixture) stored() []daemontest.StoredSnapshot {
	var out []daemontest.StoredSnapshot
	for _, s := range f.d.Snapshots(testRepo, thread) {
		if s.State == daemon.SnapshotStored {
			out = append(out, s)
		}
	}
	return out
}

// writes has the agent of a prompt write the files and then end as told.
func (f *fixture) writes(prompt, files string, end error) {
	f.agent(prompt, func(_ context.Context, run *daemontest.Run) error {
		if err := run.Write(files); err != nil {
			return err
		}
		if end == nil {
			run.Commit("c0ffee42") // awman pushes it
		}
		return end
	})
}

// wantSnapshot fails unless the thread's ref points to the one stored
// snapshot, which holds the files, and returns its id.
func (f *fixture) wantSnapshot(files string) string {
	f.t.Helper()
	id := f.Refs()[RefSnapshot].Value
	got := f.stored()
	// awman drops the one before it with the next request, so up to two are
	// there, and the ref is the newest.
	if id == "" || len(got) == 0 || len(got) > 2 || got[len(got)-1].ID != id || got[len(got)-1].Files != files {
		f.t.Fatalf("the ref is %q and awman has %+v, want it to be the newest snapshot, with the files %q", id, got, files)
	}
	if last := f.Refs()[RefSession].Value; last != got[len(got)-1].Session {
		f.t.Errorf("the ref of the session is %q, want %q", last, got[len(got)-1].Session)
	}
	return id
}

func (f *fixture) wantNoSnapshot() {
	f.t.Helper()
	if id := f.Refs()[RefSnapshot].Value; id != "" {
		f.t.Errorf("the ref is %q, want no snapshot", id)
	}
	// awman removes it after the turn, in the background.
	f.until("awman to have no snapshot of the thread", func() bool { return len(f.stored()) == 0 })
}

// A turn that fails has its files on this machine only, so awman stores a
// snapshot and the thread points to it. A turn that ends well has its work on
// the branch, and the snapshot goes.
func TestFailedTurnKeepsItsFiles(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	turn := f.fails("one", "failed in awman")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Failed))
	first := f.wantSnapshot("v1")

	// A second failure moves the pointer, and awman drops the older one.
	f.writes("two", "v2", errors.New("the agent gave up"))
	f.fails("two", "failed in awman")
	if second := f.wantSnapshot("v2"); second == first {
		t.Error("the snapshot is still the first one")
	}
	// With each request the runner names the one that botcore has, so awman
	// keeps no more than that one and the new one.
	f.writes("two again", "v2b", errors.New("the agent gave up"))
	f.fails("two again", "failed in awman")
	f.wantSnapshot("v2b")

	f.writes("three", "v3", nil)
	f.must("three")
	f.wantNoSnapshot()
	f.wantSessions(1)
}

// A cancelled turn has no end of its own, and its files are kept all the same.
func TestCancelledTurnKeepsItsFiles(t *testing.T) {
	f := start(t, setup{})
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		if err := run.Write("half"); err != nil {
			return err
		}
		if err := f.act(run, "one"); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	turn := f.Submit("one")
	f.untilDone("one")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	// A cancelled turn stores no step, so the id is stored when the thread
	// rests.
	f.Stop()
	f.wantSnapshot("half")
}

// The id of a cancelled turn's snapshot is also stored with the start of the
// thread's next turn, so a crash in that turn finds it.
func TestCancelledTurnsSnapshotIsStoredAtTheNextStart(t *testing.T) {
	f := start(t, setup{})
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		if err := run.Write("half"); err != nil {
			return err
		}
		if err := f.act(run, "one"); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	turn := f.Submit("one")
	f.untilDone("one")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	f.holds("two", nil)
	turn = f.Submit("two")
	f.untilDone("two/first")
	// The start is stored a moment after awman has the command.
	f.until("the snapshot's ref", func() bool { return f.Refs()[RefSnapshot].Value != "" })
	f.wantSnapshot("half")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
}

// When the thread's session is gone, as on another machine, the new clone
// starts from the snapshot.
func TestNewCloneStartsFromTheSnapshot(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	id := f.wantSnapshot("v1")
	old := f.wantSessions(1)[0]
	if err := f.d.Client().CloseSession(t.Context(), old.ID, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	f.agent("two", func(_ context.Context, run *daemontest.Run) error {
		if got := f.d.Files(run.Session); got != "v1" {
			t.Errorf("the new clone has the files %q, want those of the snapshot", got)
		}
		run.Commit("c0ffee42")
		return nil
	})
	f.must("two")
	all := f.d.Sessions()
	if now := all[len(all)-1]; now.ID == old.ID || now.SnapshotFrom != id || now.SnapshotKey != thread || now.Base != "" {
		t.Errorf("the new session is %+v, want one from the snapshot %s", now, id)
	}
	f.wantNoSnapshot()
}

// A snapshot that awman can't use fails the turn. Nothing starts from other
// files.
func TestSnapshotIsGone(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	id := f.wantSnapshot("v1")
	if err := f.d.Client().CloseSession(t.Context(), f.wantSessions(1)[0].ID, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	f.d.LoseSnapshot(id)
	turn := f.fails("two", "(snapshot_not_found)")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Failed))
	f.wantStarts("two", 0)
	if got := f.Refs()[RefSnapshot].Value; got != id {
		t.Errorf("the ref is %q, want it left at %q", got, id)
	}
}

// A session of the thread that is not the one it last worked in has older
// files: another machine had the thread in between. It is closed.
func TestOlderSessionIsClosed(t *testing.T) {
	refs := map[string]string{}
	var older string
	f := start(t, setup{refs: refs, api: func(_ *fixture, p *process) {
		s, err := p.CreateSession(t.Context(), "key", daemon.NewSession{
			Repo: testRepo, Branch: "botcore/" + thread, Push: true, Labels: map[string]string{LabelThread: thread},
		})
		if err != nil {
			t.Fatal(err)
		}
		older = s.ID
		refs[RefSession] = "ses_of_another_machine"
	}})
	f.agent("one", func(_ context.Context, run *daemontest.Run) error {
		if run.Session == older {
			t.Error("the turn ran in the older session")
		}
		return nil
	})
	f.must("one")
	for _, s := range f.d.Sessions() {
		if s.ID == older && s.Status == "active" {
			t.Errorf("the older session is still %s", s.Status)
		}
	}
	if got := f.Refs()[RefSession].Value; got == "" || got == older || got == "ses_of_another_machine" {
		t.Errorf("the ref of the session is %q, want the new one", got)
	}
}

// If awman can't store a snapshot, the pointer stays where it was: what was
// safe before still is, and an id that is of no use is never stored.
func TestSnapshotFails(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	id := f.wantSnapshot("v1")
	f.d.FailSnapshots("push_failed")
	f.writes("two", "v2", errors.New("the agent gave up"))
	f.fails("two", "failed in awman")
	if got := f.Refs()[RefSnapshot].Value; got != id {
		t.Errorf("the ref is %q, want it left at %q", got, id)
	}
	if !strings.Contains(f.log.String(), "the turn's files are only on this machine") {
		t.Error("the runner didn't log that the files are not safe")
	}
}

// An awman without snapshots works as before.
func TestAwmanWithoutSnapshots(t *testing.T) {
	f := start(t, setup{api: func(f *fixture, _ *process) { f.d.SnapshotsOff(true) }})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	f.must("two")
	if id, ok := f.Refs()[RefSnapshot]; ok {
		t.Errorf("there is a snapshot ref: %q", id.Value)
	}
	if s := f.wantSessions(1)[0]; s.SnapshotKey != "" {
		t.Errorf("the session has the snapshot key %q", s.SnapshotKey)
	}
}

// A deleted thread needs none of its snapshots.
func TestDeletedThreadHasNoSnapshots(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	f.wantSnapshot("v1")
	f.Delete()
	f.until("the snapshots to go", func() bool { return len(f.stored()) == 0 })
}

// own makes a session for the thread before the runner does, as an earlier
// runner would have, and returns its id.
func own(t *testing.T, p *process, key string) string {
	t.Helper()
	s, err := p.CreateSession(t.Context(), "key", daemon.NewSession{
		Repo: testRepo, Branch: "botcore/" + thread, Push: true, Labels: map[string]string{LabelThread: thread}, SnapshotKey: key,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s.ID
}

// A session is named in the thread's refs before the agent can change its
// files. Otherwise a crash in its first turn would leave a session that
// counts as older, and the next runner would close it with the newest files.
func TestNewSessionIsNamedBeforeItsFirstCommand(t *testing.T) {
	var p *process
	f := start(t, setup{
		refs: map[string]string{RefSession: "ses_of_another_machine"},
		o:    Options{CancelWait: 30 * time.Millisecond, Lease: longLease},
		api:  func(_ *fixture, q *process) { p = q },
	})
	f.o.CancelWait = 5 * time.Second
	var first string
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		first = run.Session
		if err := run.Write("precious"); err != nil {
			return err
		}
		if err := f.act(run, "one"); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	turn := f.Submit("one")
	f.untilDone("one")
	f.crash(p)
	if n, err := Clean(t.Context(), f.d.Client(), f.o); err != nil || n != 1 {
		t.Fatalf("Clean = %d, %v", n, err)
	}
	f.fresh()
	f.failed(turn, "lost its runner")
	f.agent("two", func(_ context.Context, run *daemontest.Run) error {
		if got := f.d.Files(run.Session); run.Session != first || got != "precious" {
			t.Errorf("the next turn ran in %s with the files %q, want the first turn's session and files", run.Session, got)
		}
		return nil
	})
	f.must("two")
}

// A cancelled turn's snapshot is not in the refs yet when the thread's
// session has to be made anew. The new clone starts from it all the same.
func TestRepairStartsFromTheNewestSnapshot(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v0", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	f.wantSnapshot("v0")
	f.agent("two", func(ctx context.Context, run *daemontest.Run) error {
		if err := run.Write("v1"); err != nil {
			return err
		}
		if err := f.act(run, "two"); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	turn := f.Submit("two")
	f.untilDone("two")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	f.until("the runner to be done with the turn", func() bool {
		all := f.stored()
		return len(all) > 0 && all[len(all)-1].Files == "v1"
	})
	if err := f.d.Client().CloseSession(t.Context(), f.wantSessions(1)[0].ID, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	f.agent("three", func(_ context.Context, run *daemontest.Run) error {
		if got := f.d.Files(run.Session); got != "v1" {
			t.Errorf("the new clone has the files %q, want v1", got)
		}
		return errors.New("the agent gave up")
	})
	f.fails("three", "failed in awman")
	// Nothing changed, so awman may answer with the one it started from.
	id := f.Refs()[RefSnapshot].Value
	for _, snap := range f.stored() {
		if snap.ID == id && snap.Files == "v1" {
			return
		}
	}
	t.Errorf("the ref is %q and awman has %+v, want a snapshot with the files v1", id, f.stored())
}

// A session from before awman had snapshots has none. A failed turn in it
// leaves the thread's snapshot ref alone: it does not say that the branch has
// everything.
func TestSessionWithoutSnapshotsKeepsTheRef(t *testing.T) {
	const kept = "git-refs.1.kept"
	refs := map[string]string{RefSnapshot: kept}
	f := start(t, setup{refs: refs, api: func(_ *fixture, p *process) { refs[RefSession] = own(t, p, "") }})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	if got := f.Refs()[RefSnapshot].Value; got != kept {
		t.Errorf("the ref is %q, want it left at %q", got, kept)
	}
}

// A thread whose files are in a snapshot does not start from the branch on a
// machine whose awman has no snapshots.
func TestSnapshotOnAMachineWithoutThem(t *testing.T) {
	f := start(t, setup{
		refs: map[string]string{RefSnapshot: "git-refs.1.kept"},
		api:  func(f *fixture, _ *process) { f.d.SnapshotsOff(true) },
	})
	turn := f.fails("one", "has no snapshots")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Failed))
	f.wantStarts("one", 0)
	f.wantSessions(0)
}

// An id that awman can't read fails the turn as well.
func TestSnapshotIdIsRefused(t *testing.T) {
	f := start(t, setup{refs: map[string]string{RefSnapshot: "nonsense"}})
	turn := f.fails("one", "(snapshot_invalid)")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Failed))
	f.wantStarts("one", 0)
}

// A snapshot that awman doesn't get stored in time is not stored in botcore,
// and the turn ends all the same.
func TestSnapshotStaysPending(t *testing.T) {
	f := start(t, setup{o: Options{SnapshotWait: 200 * time.Millisecond}})
	f.d.HoldSnapshots(true)
	f.writes("one", "v1", errors.New("the agent gave up"))
	began := time.Now()
	f.fails("one", "failed in awman")
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the turn took %v to end", took)
	}
	if id, ok := f.Refs()[RefSnapshot]; ok && id.Value != "" {
		t.Errorf("a snapshot that is not stored is in the ref: %q", id.Value)
	}
	if !strings.Contains(f.log.String(), "did not store a snapshot of the thread's files in time") {
		t.Error("the runner didn't log that the snapshot was not stored")
	}
}

// A turn that pushes nothing in a clone whose files are in a snapshot keeps a
// snapshot: nothing says that the work is on the branch.
func TestTurnWithoutAPushKeepsTheSnapshot(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	f.wantSnapshot("v1")
	f.must("two") // it changes nothing and pushes nothing
	f.wantSnapshot("v1")
}

// Opening a thread tells awman which snapshot its refs hold, so what an
// earlier owner left behind goes.
func TestOpenReleasesOlderSnapshots(t *testing.T) {
	refs := map[string]string{}
	f := start(t, setup{refs: refs, api: func(f *fixture, p *process) {
		// What an earlier owner left behind, and no ref names.
		session := own(t, p, thread)
		refs[RefSession] = session
		f.d.SetFiles(session, "left")
		left, err := p.API.TakeSnapshot(t.Context(), session, daemon.TakeSnapshot{Epoch: 0, Wait: true})
		if err != nil || left.State != daemon.SnapshotStored {
			t.Fatalf("the leftover: %+v, %v", left, err)
		}
	}})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	// The thread's refs held no snapshot when it was opened, so the leftover
	// went then, and only this turn's is there.
	kept := f.Refs()[RefSnapshot].Value
	if got := f.stored(); len(got) != 1 || got[0].ID != kept || got[0].Files != "v1" {
		t.Errorf("awman has %+v and the ref is %q, want only this turn's snapshot", got, kept)
	}
}

// A slow remote does not hold up a turn that is over: awman removes the
// snapshot in the background. The next snapshot waits until that is done, so
// that the clean-up can't remove it.
func TestSlowReleaseHoldsUpNoTurn(t *testing.T) {
	slow, reached := make(chan struct{}), make(chan struct{}, 8)
	f := start(t, setup{api: func(_ *fixture, p *process) {
		p.release = func(ctx context.Context, keep string) {
			if keep != "" {
				return
			}
			reached <- struct{}{}
			select {
			case <-slow:
			case <-ctx.Done():
			}
		}
	}})
	f.writes("one", "v1", errors.New("the agent gave up"))
	first := f.Submit("one")
	<-reached // of the thread's opening
	slow <- struct{}{}
	f.end(first, runtimetest.Failed)
	f.wantSnapshot("v1")
	f.writes("two", "v2", nil)
	f.must("two") // it ends while awman is still asked to remove the snapshot
	<-reached
	if got := f.stored(); len(got) == 0 {
		t.Error("the snapshot is gone before awman was asked to remove it")
	}
	// The next turn fails, and its snapshot is not taken before the clean-up
	// is over: that one names no snapshot, and would remove it.
	ended := make(chan struct{})
	f.agent("three", func(_ context.Context, run *daemontest.Run) error {
		defer close(ended)
		if err := run.Write("v3"); err != nil {
			return err
		}
		return errors.New("the agent gave up")
	})
	turn := f.Submit("three")
	f.untilClosed("the agent to end", ended)
	time.Sleep(100 * time.Millisecond)
	for _, s := range f.stored() {
		if s.Files == "v3" {
			t.Error("a snapshot was taken while a clean-up without one was under way")
		}
	}
	close(slow)
	f.end(turn, runtimetest.Failed)
	f.wantSnapshot("v3")
}

// awman takes only so many releases at a time. The runner asks again.
func TestReleaseWhileAwmanIsBusy(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	f.wantSnapshot("v1")
	f.d.BusyReleases(3)
	f.writes("two", "v2", nil)
	f.must("two")
	f.wantNoSnapshot()
}

// An awman that says it has snapshots and makes a clone without them would
// start a thread from other files later. The turn fails instead.
func TestCloneWithoutSnapshots(t *testing.T) {
	f := start(t, setup{api: func(_ *fixture, p *process) {
		p.create = func(s daemon.Session) daemon.Session { s.SnapshotKey = ""; return s }
	}})
	turn := f.fails("one", "a clone without snapshots")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Failed))
	f.wantStarts("one", 0)
	for _, made := range f.d.Sessions() {
		if made.Status != "closed" {
			t.Errorf("the clone without snapshots is left %s", made.Status)
		}
	}
	// The runner asks awman again what it can do, and works without snapshots
	// from then on.
	f.d.SnapshotsOff(true)
	f.must("two")
	if made := f.d.Sessions(); made[len(made)-1].SnapshotKey != "" || made[len(made)-1].Status == "closed" {
		t.Errorf("the next clone is %+v, want an open one without snapshots", made[len(made)-1])
	}
}

// awman takes no snapshot that would miss files. The turn ends as it would
// have, the ref stays, and the path is in the runner's log only.
func TestSnapshotWouldMissFiles(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	kept := f.wantSnapshot("v1")
	f.d.MissFiles("vendor/private", "sparse_checkout")
	f.writes("two", "v2", errors.New("the agent gave up"))
	turn := f.fails("two", "failed in awman")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Failed))
	if got := f.Refs()[RefSnapshot].Value; got != kept {
		t.Errorf("the ref is %q, want it left at %q", got, kept)
	}
	if !strings.Contains(f.log.String(), "snapshot_incomplete") {
		t.Error("the runner's log doesn't say why there is no snapshot")
	}
}

// awman can't store a failed turn's snapshot, and then the clone is gone. The
// thread's next turn fails once and says that files were lost, before any
// agent starts; the turn after it goes on.
func TestFilesNeverSaved(t *testing.T) {
	f := start(t, setup{})
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	kept := f.wantSnapshot("v1")

	f.d.MissFiles("vendor/private", "sparse_checkout")
	f.writes("two", "v2", errors.New("the agent gave up"))
	two := f.fails("two", "failed in awman")
	session := f.wantSessions(1)[0].ID
	if s := find[Stop](f, two, EventStop); !s.Unsaved {
		t.Errorf("the stop event is %+v, want it to say that the files are unsaved", s)
	}
	if refs := f.Refs(); refs[RefUnsaved].Value != session || refs[RefSnapshot].Value != kept {
		t.Errorf("the refs are %+v, want the session with the unsaved files and the older snapshot", refs)
	}
	f.d.MissFiles("", "")
	if err := f.d.Client().CloseSession(t.Context(), session, daemon.NoLease); err != nil {
		t.Fatal(err)
	}

	three := f.fails("three", "never saved outside the machine")
	f.wantNoLeak(three, f.end(three, runtimetest.Failed))
	f.wantStarts("three", 0)
	f.agent("four", func(_ context.Context, run *daemontest.Run) error {
		if got := f.d.Files(run.Session); got != "v1" {
			t.Errorf("the turn goes on from the files %q, want the older ones", got)
		}
		run.Commit("c0ffee42")
		return nil
	})
	f.must("four")
	// Cleared only now, after a turn has said it.
	if got := f.Refs()[RefUnsaved].Value; got != "" {
		t.Errorf("the ref of the unsaved files is still %q", got)
	}
}

// The first turn in the new clone ends before the runner gets as far as
// saying that files were lost, and the runner restarts. The next turn still
// says it: the thread's refs remember it, not the runner.
func TestLostFilesAreSaidAfterARestart(t *testing.T) {
	f := start(t, setup{})
	f.d.MissFiles("vendor/private", "sparse_checkout")
	f.writes("one", "v1", errors.New("the agent gave up"))
	f.fails("one", "failed in awman")
	f.d.MissFiles("", "")
	if err := f.d.Client().CloseSession(t.Context(), f.wantSessions(1)[0].ID, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	f.Stop()
	f.fresh()
	f.fails(strings.Repeat("x", daemon.MaxPrompt+1), "awman takes")
	f.Stop()
	f.fresh()
	three := f.fails("three", "never saved outside the machine")
	f.wantNoLeak(three, f.end(three, runtimetest.Failed))
	f.wantStarts("three", 0)
	f.must("four")
	if got := f.Refs()[RefUnsaved].Value; got != "" {
		t.Errorf("the ref of the unsaved files is still %q", got)
	}
}

// The files that awman could not store are still in the clone when the next
// turn ends, so nothing was lost and nobody hears of it.
func TestFilesSavedLater(t *testing.T) {
	for name, end := range map[string]error{"by a push": nil, "by a snapshot": errors.New("the agent gave up")} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{})
			f.d.MissFiles("vendor/private", "sparse_checkout")
			f.writes("one", "v1", errors.New("the agent gave up"))
			one := f.fails("one", "failed in awman")
			if got := f.Refs()[RefUnsaved].Value; got == "" || !find[Stop](f, one, EventStop).Unsaved {
				t.Fatalf("the ref of the unsaved files is %q", got)
			}
			f.d.MissFiles("", "")
			f.writes("two", "v2", end)
			two := f.Submit("two")
			if end == nil {
				f.end(two, runtimetest.Done)
			} else {
				f.end(two, runtimetest.Failed)
				f.wantSnapshot("v2")
			}
			if got := f.Refs()[RefUnsaved].Value; got != "" || find[Stop](f, two, EventStop).Unsaved {
				t.Errorf("the ref of the unsaved files is still %q", got)
			}
		})
	}
}

// awman stays too busy to remove anything. The clean-ups that wait give way,
// and a failed turn still gets its snapshot.
func TestBusyCleanUpGivesWayToASnapshot(t *testing.T) {
	f := start(t, setup{o: Options{SnapshotWait: 3 * time.Second}})
	f.d.BusyReleases(1 << 30)
	for _, prompt := range []string{"one", "two", "three"} {
		f.writes(prompt, prompt, nil)
		f.must(prompt)
	}
	f.writes("four", "v4", errors.New("the agent gave up"))
	four := f.fails("four", "failed in awman")
	f.wantSnapshot("v4")
	if find[Stop](f, four, EventStop).Unsaved {
		t.Error("the turn's files count as unsaved")
	}
}

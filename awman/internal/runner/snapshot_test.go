package runner

import (
	"context"
	"errors"
	"strings"
	"testing"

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
	if id, got := f.Refs()[RefSnapshot].Value, f.stored(); id != "" || len(got) != 0 {
		f.t.Errorf("the ref is %q and awman has %+v, want no snapshot", id, got)
	}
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
	if err := f.d.Client().CloseSession(t.Context(), old.ID); err != nil {
		t.Fatal(err)
	}
	f.agent("two", func(_ context.Context, run *daemontest.Run) error {
		if got := f.d.Files(run.Session); got != "v1" {
			t.Errorf("the new clone has the files %q, want those of the snapshot", got)
		}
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
	if err := f.d.Client().CloseSession(t.Context(), f.wantSessions(1)[0].ID); err != nil {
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

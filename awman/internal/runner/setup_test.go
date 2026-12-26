package runner

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// slowly makes every clone wait for the channel.
func (f *fixture) slowly(ready <-chan struct{}) {
	f.d.Setup(func(ctx context.Context, _ daemontest.Session) error {
		select {
		case <-ready:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

func (f *fixture) untilCloning() {
	f.t.Helper()
	f.until("a clone to begin", func() bool { return len(f.d.Sessions()) == 1 })
}

func TestOpenWaitsForTheClone(t *testing.T) {
	f := start(t, setup{})
	ready := make(chan struct{})
	f.slowly(ready)
	turn := f.Submit("one")
	f.untilCloning()
	if n := len(f.d.Commands()); n != 0 {
		t.Errorf("%d commands before the clone was ready", n)
	}
	f.wantTypes(turn)
	close(ready)
	f.end(turn, runtimetest.Done)
	f.wantSessions(1)
	f.wantStarts("one", 1)
}

func TestCloneFails(t *testing.T) {
	const secret = "fatal: could not read from /srv/clones/9"
	f := start(t, setup{})
	f.secrets = []string{secret, "/srv/clones"}
	f.d.Setup(func(context.Context, daemontest.Session) error { return errors.New(secret) })
	f.fails("one", "could not clone the repository")
	for _, s := range f.wantSessions(2) {
		if s.Status != "closed" {
			t.Errorf("a failed session is %s", s.Status)
		}
	}
	f.d.Setup(nil)
	f.must("two")
	if s := f.wantSessions(3)[2]; s.Status != "active" || s.ID != f.commandOf("two").Session {
		t.Errorf("the later turn didn't get the new session %+v", s)
	}
	f.wantStarts("one", 0)
}

// One bad clone is tried again before the turn fails: nothing has run yet.
func TestCloneFailsOnce(t *testing.T) {
	f := start(t, setup{})
	first := make(chan struct{}, 1)
	first <- struct{}{}
	f.d.Setup(func(context.Context, daemontest.Session) error {
		select {
		case <-first:
			return errors.New("the network blinked")
		default:
			return nil
		}
	})
	f.must("one")
	if s := f.wantSessions(2); s[0].Status != "closed" || s[1].Status != "active" {
		t.Errorf("the sessions are %+v", s)
	}
}

// A turn that is cancelled while awman clones ends at once, and the clone is
// there for the next one.
func TestCancelDuringTheClone(t *testing.T) {
	f := start(t, setup{})
	ready := make(chan struct{})
	f.slowly(ready)
	turn := f.Submit("one")
	f.untilCloning()
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled) // while the clone still isn't ready
	next := f.Submit("two")
	close(ready)
	f.end(next, runtimetest.Done)
	f.wantSessions(1)
	f.wantStarts("one", 0)
	f.wantStarts("two", 1)
}

// A turn that waits for its clone hasn't begun, so another runner takes it.
func TestStopDuringTheClone(t *testing.T) {
	f := start(t, setup{})
	ready := make(chan struct{})
	f.slowly(ready)
	turn := f.Submit("one")
	f.untilCloning()
	f.Stop()
	f.fresh()
	close(ready)
	f.end(turn, runtimetest.Done)
	f.wantSessions(1)
	f.wantStarts("one", 1)
}

func TestTwoSessionsForOneThread(t *testing.T) {
	f := start(t, setup{})
	c := f.d.Client()
	for _, key := range []string{"a", "b"} {
		if _, err := c.CreateSession(t.Context(), key, daemon.NewSession{
			Repo: testRepo, Branch: "b", Push: true, Labels: map[string]string{LabelThread: string(f.ID())},
		}); err != nil {
			t.Fatal(err)
		}
	}
	f.fails("one", "awman has 2 sessions for this thread")
	for _, s := range f.wantSessions(2) {
		if s.Status != "active" {
			t.Errorf("a session is %s now", s.Status)
		}
	}
	if n := len(f.d.Commands()); n != 0 {
		t.Errorf("%d commands were submitted", n)
	}
}

func TestDeleteWithoutASession(t *testing.T) {
	f := start(t, setup{})
	f.Delete()
	f.wantSessions(0)
}

func TestDeleteWhileATurnRuns(t *testing.T) {
	f := start(t, setup{})
	f.holds("one", nil)
	f.Submit("one")
	f.untilDone("one/first")
	f.Delete()
	f.wantNothingAlive()
	if s := f.wantSessions(1)[0]; s.Status != "closed" {
		t.Errorf("the session is %s", s.Status)
	}
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the command is %s", c.Status)
	}
	f.want(t, "one/first")
}

// What a crashed runner left is cancelled before the session is closed. awman
// alone would let it finish.
func TestDeleteAfterACrash(t *testing.T) {
	f, p := startCrashable(t)
	f.holds("one", nil)
	f.Submit("one")
	f.untilDone("one/first")
	f.crash(p)
	if len(f.d.Alive()) != 1 {
		t.Fatal("the crash left nothing running, so this test shows nothing")
	}
	f.fresh()
	f.Delete()
	f.wantNothingAlive()
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the command is %s", c.Status)
	}
	if s := f.wantSessions(1)[0]; s.Status != "closed" {
		t.Errorf("the session is %s", s.Status)
	}

	// botcore can ask twice.
	r := New(f.cfg, f.d.Client(), f.o)
	for range 2 {
		if err := r.Deleted(t.Context(), runtime.Thread{ID: f.ID()}); err != nil {
			t.Error(err)
		}
	}
	f.want(t, "one/first")
}

// A turn was pushed, and its end was not stored before the clone was lost.
// The thread's refs then still say to start from the base, and awman refuses
// that because the branch is on the remote. The clone goes on from the branch.
func TestBranchIsOnTheRemoteAlready(t *testing.T) {
	var bases []string
	var mu sync.Mutex
	f := start(t, setup{refs: map[string]string{RefBase: "main"}})
	f.d.Setup(func(_ context.Context, s daemontest.Session) error {
		mu.Lock()
		defer mu.Unlock()
		bases = append(bases, s.Base)
		if s.Base != "" {
			return errors.New("branch 'botcore/thread-1' already exists on origin; omit base_ref to continue it")
		}
		return nil
	})
	turn := f.must("one")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Done))
	mu.Lock()
	defer mu.Unlock()
	if len(bases) != 2 || bases[0] != "main" || bases[1] != "" {
		t.Errorf("the clones were asked for with the bases %q, want main and then none", bases)
	}
}

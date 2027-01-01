//go:build unix

package killtest

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// In these tests nobody dies. Something else comes in between a turn and the
// store of where its files are.

// moved has the thread go on on a new machine, with nothing left of the old
// one, and checks what an agent finds there.
func (s *snaps) moved(h *host, last *turn, files string) {
	s.t.Helper()
	h.rest()
	h.gone()
	s.addHost()
	next := s.submit(last.thread, work("next", good))
	s.end(next)
	if b, ok := s.ran(next); !ok || b.files != files {
		s.t.Errorf("the next agent found the files %s (there was one: %v), want %s", b.files, ok, files)
	}
}

// A turn fails, and a client cancels it while awman stores its snapshot. The
// runner still waits for that.
func TestCancelWhileSnapshotIsTaken(t *testing.T) {
	t.Parallel()
	s := newSnaps(t, lease)
	h := s.addHost()
	one, _ := s.failed(s.newThread(), "one")
	h.d.HoldSnapshots(true)
	two := s.submit(one.thread, work("two", fails, "one"))
	s.until("a pending snapshot", func() bool {
		l := h.d.Snapshots(repo, string(one.thread))
		return l[len(l)-1].State == daemon.SnapshotPending
	})
	if err := s.cancel(two); err != nil {
		t.Fatal(err)
	}
	// Nothing says when the runner has heard of the cancel. If that takes
	// longer, this test shows less, and doesn't fail.
	time.Sleep(lease / 4)
	h.d.HoldSnapshots(false)
	s.wantEnd(two, "cancelled", "")
	s.moved(h, two, s.left(two))
}

// A turn ends well in awman, which pushes its work, and a client cancels it
// before the runner has begun to store that. The next clone starts from the
// branch, and not from the snapshot of an earlier turn.
func TestCancelBeforeGoodEndIsStored(t *testing.T) {
	t.Parallel()
	s := newSnaps(t, lease)
	h := s.addHost()
	one, _ := s.failed(s.newThread(), "one")
	h.botcore.on(arrives, begin+stepEnd, func(r *http.Request) bool {
		if err := s.cancel(s.waitTurn("two")); err != nil {
			t.Error(err)
		}
		<-r.Context().Done() // the runner has heard of it
		return false
	})
	two := s.submit(one.thread, work("two", good, "one"))
	s.wantEnd(two, "cancelled", "")
	files := s.left(two)
	if !strings.Contains(files, file("two")) || h.d.Branch(repo, "botcore/"+string(two.thread)) != files {
		t.Fatalf("awman didn't push the files %s", files)
	}
	s.moved(h, two, files)
}

// The session is closed between a cancelled turn and the next, while the runner
// holds the thread. The runner knows the cancelled turn's snapshot and has not
// stored its id. The new clone starts from it all the same.
func TestSessionClosedAfterCancel(t *testing.T) {
	t.Parallel()
	s := newSnaps(t, lease)
	h := s.addHost()
	two := s.cancelled(s.newThread(), "two")
	files := s.left(two)
	b, _ := s.ran(two)
	if err := h.d.Client().CloseSession(s.ctx, b.session, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	next := s.submit(two.thread, work("next", good))
	s.end(next)
	if b, _ := s.ran(next); b.files != files {
		t.Errorf("the next agent found the files %q, want %q", b.files, files)
	}
	if left := s.left(next); !strings.Contains(left, file("two")) {
		t.Errorf("after the next turn there are the files %s and the snapshots %+v, so the cancelled turn's are nowhere", left, s.stored(two.thread))
	}
}

// On a new machine, the first turn is cancelled, and awman can't store its
// snapshot. The session has the only copy of the turn's files, so the next
// runner may not take it for an older one.
func TestCancelledFirstTurnAfterMove(t *testing.T) {
	t.Parallel()
	s := newSnaps(t, lease)
	h := s.addHost()
	one, _ := s.failed(s.newThread(), "one")
	h.rest()
	h.gone()
	h = s.addHost()
	h.d.FailSnapshots("push_failed")
	two := s.cancelled(one.thread, "two", "one")
	files := s.left(two)
	h.d.FailSnapshots("")
	h.rest()
	s.start(h.runner)
	next := s.submit(one.thread, work("next", good))
	s.end(next)
	if b, _ := s.ran(next); b.files != files {
		t.Errorf("the next agent found the files %s, want %s", b.files, files)
	}
}

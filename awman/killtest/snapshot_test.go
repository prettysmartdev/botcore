//go:build unix

package killtest

import (
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

// killing is a thread whose first turn has failed, so that it has a snapshot,
// and whose runner is killed at a chosen request during what comes next.
type killing struct {
	*snaps
	h     *host
	th    *turn // the first turn
	first string
}

// at has the runner killed at a request. Then it does something and returns
// when the runner is dead.
func (k *killing) at(g *gate, w when, name string, do func()) {
	k.t.Helper()
	kill, dead := k.h.kills()
	g.on(w, name, kill)
	do()
	k.recv("the kill", dead)
}

// The runner is killed on either side of each write that has to do with a
// snapshot. Afterwards the thread goes on beside the same awman, or on another
// machine, where it has nothing but its refs.
func TestKillAroundSnapshot(t *testing.T) {
	// What the ref has to be when the runner is dead.
	const (
		none   = "none"
		first  = "the first turn's"
		second = "the second turn's"
	)
	// ending kills the runner while it ends a second turn.
	ending := func(end string, g func(*host) *gate, w when, name string) func(*killing) *turn {
		return func(k *killing) (tn *turn) {
			k.at(g(k.h), w, name, func() {
				if end != stuck {
					tn = k.submit(k.th.thread, work("two", end, "one"))
					return
				}
				tn = k.begin(k.th.thread, "two", "one")
				if err := k.cancel(tn); err != nil {
					k.t.Error(err)
				}
			})
			return tn
		}
	}
	// cleaning kills it while awman removes the snapshot after a good turn. That
	// goes on in the background, so the turn is over first, however slow the
	// remote is.
	cleaning := func(w when) func(*killing) *turn {
		return func(k *killing) *turn {
			kill, dead := k.h.kills()
			over := make(chan struct{})
			k.h.awman.on(w, release, func(r *http.Request) bool {
				<-over
				return kill(r)
			})
			tn := k.submit(k.th.thread, work("two", good, "one"))
			if end := k.end(tn); end.Status != "done" {
				k.t.Errorf("the turn is %s (%s) while awman still removes its snapshot, want done", end.Status, end.Error)
			}
			close(over)
			k.recv("the kill", dead)
			return tn
		}
	}
	// pausing kills it while it gives the thread up after a cancelled turn, whose
	// snapshot nothing names until then.
	pausing := func(w when) func(*killing) *turn {
		return func(k *killing) *turn {
			tn := k.cancelled(k.th.thread, "two", "one")
			k.at(k.h.botcore, w, saveRefs, k.h.runner.quit)
			return tn
		}
	}
	// starting kills it at the start of the turn after a cancelled one, when it
	// stores what that one could not.
	starting := func(w when) func(*killing) *turn {
		return func(k *killing) (tn *turn) {
			k.cancelled(k.th.thread, "two", "one")
			k.at(k.h.botcore, w, commit+stepFiles, func() { tn = k.submit(k.th.thread, work("late", stuck, "one", "two")) })
			return tn
		}
	}
	// opening kills it when it opens the thread again and releases what is older
	// than the ref.
	opening := func(w when) func(*killing) *turn {
		return func(k *killing) (tn *turn) {
			k.h.rest()
			k.at(k.h.awman, w, release, func() {
				k.start(k.h.runner)
				tn = k.submit(k.th.thread, work("two", good, "one"))
			})
			return tn
		}
	}
	// pending kills it while awman stores the snapshot, which then ends as told.
	pending := func(code string) func(*killing) *turn {
		return func(k *killing) *turn {
			k.h.d.HoldSnapshots(true)
			tn := k.submit(k.th.thread, work("two", fails, "one"))
			k.until("a pending snapshot", func() bool {
				for _, n := range k.h.d.Snapshots(repo, string(tn.thread)) {
					if n.State == daemon.SnapshotPending {
						return true
					}
				}
				return false
			})
			k.h.runner.kill()
			k.h.d.FailSnapshots(code)
			k.h.d.HoldSnapshots(false)
			k.h.d.FailSnapshots("")
			return tn
		}
	}
	toAwman := func(h *host) *gate { return h.awman }
	toBotcore := func(h *host) *gate { return h.botcore }

	for _, tc := range []struct {
		name string
		run  func(*killing) *turn
		ref  string
	}{
		{"failed/before the request", ending(fails, toAwman, arrives, take), first},
		{"failed/while it is pending", pending(""), first},
		{"failed/while it is pending, and it fails", pending("push_failed"), first},
		{"failed/after awman stored it", ending(fails, toAwman, answered, take), first},
		{"failed/before the end is stored", ending(fails, toBotcore, arrives, commit+stepEnd), first},
		{"failed/after the end is stored", ending(fails, toBotcore, answered, commit+stepEnd), second},
		{"good/before the end is stored", ending(good, toBotcore, arrives, commit+stepEnd), first},
		{"good/after the end is stored", ending(good, toBotcore, answered, commit+stepEnd), none},
		{"good/before the release", cleaning(arrives), none},
		{"good/after the release", cleaning(answered), none},
		{"cancelled/before the request", ending(stuck, toAwman, arrives, take), first},
		{"cancelled/after awman stored it", ending(stuck, toAwman, answered, take), first},
		{"cancelled/before the refs are stored", pausing(arrives), first},
		{"cancelled/after the refs are stored", pausing(answered), second},
		{"cancelled/before the next turn stores the refs", starting(arrives), first},
		{"cancelled/after the next turn stored the refs", starting(answered), second},
		{"open/before the release", opening(arrives), first},
		{"open/after the release", opening(answered), first},
	} {
		for _, where := range []string{"same machine", "another machine"} {
			t.Run(tc.name+"/"+where, func(t *testing.T) {
				t.Parallel()
				s := newSnaps(t, lease)
				k := &killing{snaps: s, h: s.addHost()}
				k.th, k.first = s.failed(s.newThread(), "one")
				tn := tc.run(k)
				id, files := s.ref(tn.thread)
				switch tc.ref {
				case first:
					s.wantRef(tn.thread, k.first)
				case none:
					s.wantRef(tn.thread, "")
				case second:
					if id == k.first || !strings.Contains(files, file("two")) {
						t.Errorf("the ref %q leads to the files %s, want those of the second turn", id, files)
					}
				}

				if where == "same machine" {
					s.start(k.h.runner)
				} else {
					k.h.gone()
					s.addHost()
				}
				end := s.end(tn)
				t.Logf("the turn is %s (%s)", end.Status, end.Error)
				// The clean-up after a good turn is in the background: the turn
				// is over before it, and a kill during it changes nothing.
				if after := strings.HasSuffix(tc.name, "the release") && strings.HasPrefix(tc.name, "good/"); (end.Status == "done") != after {
					t.Errorf("the turn is %s; want it done only if its runner died after it said so", end.Status)
				}
				// The first turn's files are in the ref's snapshot, or on the branch
				// that the second one pushed.
				next := s.submit(tn.thread, work("next", good, "one"))
				s.wantDone(next)
				if b, _ := s.ran(next); where != "same machine" && !holds(b.files, files) && tc.ref != none {
					t.Errorf("on the other machine, the turn found the files %s, want %s", b.files, files)
				}
				s.check()
			})
		}
	}
}

// The first turn on a machine has awman make a session from the snapshot. A
// runner that dies around that request leaves the snapshot where it is.
func TestKillAroundCloneFromSnapshot(t *testing.T) {
	for _, w := range []when{arrives, answered} {
		t.Run(string(w), func(t *testing.T) {
			t.Parallel()
			s := newSnaps(t, lease)
			h := s.addHost()
			one, id := s.failed(s.newThread(), "one")
			h.gone()
			h = s.addHost()
			kill, dead := h.kills()
			h.awman.on(w, create, kill)
			two := s.submit(one.thread, work("two", good, "one"))
			s.recv("the kill", dead)
			s.wantRef(one.thread, id)
			s.start(h.runner)
			s.wantEnd(two, "failed", lost)
			s.wantDone(s.submit(one.thread, work("next", good, "one")))
			s.check()
		})
	}
}

var pushFailed = &daemontest.Failure{Code: "push_failed", Message: "remote " + repo + " said no"}

// A thread moves to another machine and finds there what its last turn left,
// however that ended.
func TestMoveWithSnapshot(t *testing.T) {
	ends := func(end string, prepare func(h *host)) func(*snaps, *host, *turn) *turn {
		return func(s *snaps, h *host, one *turn) *turn {
			if prepare != nil {
				prepare(h)
			}
			tn := s.submit(one.thread, work("two", end, "one"))
			s.end(tn)
			return tn
		}
	}
	for _, tc := range []struct {
		name, status string
		two          func(*snaps, *host, *turn) *turn
	}{
		{"good", "done", ends(good, nil)},
		// Nothing says that the branch has what the snapshot had.
		{"good without a commit", "done", ends(quiet, nil)},
		{"failed", "failed", ends(fails, nil)},
		{"not pushed", "failed", ends(good, func(h *host) { h.d.FailPush(pushFailed) })},
		{"cancelled", "cancelled", func(s *snaps, _ *host, one *turn) *turn { return s.cancelled(one.thread, "two", "one") }},
		{"sandbox killed", "failed", func(s *snaps, _ *host, one *turn) *turn {
			tn := s.begin(one.thread, "two", "one")
			s.kill(sandbox, tn.prompt)
			s.end(tn)
			return tn
		}},
		{"awman restarted", "failed", func(s *snaps, h *host, one *turn) *turn {
			tn := s.begin(one.thread, "two", "one")
			h.d.Restart() // it stops the sandbox
			s.end(tn)
			return tn
		}},
	} {
		for _, session := range []string{"machine gone", "session closed"} {
			t.Run(tc.name+"/"+session, func(t *testing.T) {
				t.Parallel()
				s := newSnaps(t, lease)
				h := s.addHost()
				one, _ := s.failed(s.newThread(), "one")
				two := tc.two(s, h, one)
				if end := s.end(two); end.Status != tc.status {
					t.Errorf("the turn is %s (%s), want %s", end.Status, end.Error, tc.status)
				}
				files := s.left(two)
				if !strings.Contains(files, file("one")) || !strings.Contains(files, file("two")) {
					t.Fatalf("the turns left the files %s", files)
				}
				h.rest()
				if tc.name == "good" {
					s.wantRef(two.thread, "")
				} else {
					s.wantKept(two, files)
				}
				if session == "machine gone" {
					h.gone()
				} else {
					b, _ := s.ran(two)
					if err := h.d.Client().CloseSession(s.ctx, b.session, daemon.NoLease); err != nil {
						t.Fatal(err)
					}
				}
				s.addHost()
				three := s.submit(two.thread, work("three", good, "one", "two"))
				s.wantDone(three)
				if b, _ := s.ran(three); b.files != files || b.h == h {
					t.Errorf("the turn found the files %s, want %s", b.files, files)
				}
				s.check()
			})
		}
	}
}

// A thread comes back to a machine where it has a session of long ago. That one
// lacks what was done elsewhere, so the thread gets a new one, also if the
// runner dies as it closes the old one.
func TestMoveBack(t *testing.T) {
	for _, w := range []when{"", arrives, answered} {
		name := "no kill"
		if w != "" {
			name = "killed before the close"
			if w == answered {
				name = "killed after the close"
			}
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newSnaps(t, lease)
			old := s.addHost()
			one, _ := s.failed(s.newThread(), "one")
			old.rest()
			h := s.addHost()
			two, id := s.failed(one.thread, "two", "one")
			files := s.left(two)
			h.rest()
			h.gone()

			if w != "" {
				kill, dead := old.kills()
				old.awman.on(w, closes, kill)
				s.start(old.runner)
				killed := s.submit(one.thread, work("killed", good))
				s.recv("the kill", dead)
				s.wantRef(one.thread, id)
				s.start(old.runner)
				s.wantEnd(killed, "failed", lost)
			} else {
				s.start(old.runner)
			}
			three := s.submit(one.thread, work("three", good, "one", "two"))
			s.wantDone(three)
			if b, _ := s.ran(three); b.files != files || b.h != old {
				t.Errorf("the turn found the files %s, want %s", b.files, files)
			}
			s.check()
		})
	}
}

// A snapshot that is gone fails every turn on another machine, and no agent
// starts from other files. The ref stays, so that somebody can see what it was.
func TestLostSnapshot(t *testing.T) {
	t.Parallel()
	s := newSnaps(t, lease)
	h := s.addHost()
	one, id := s.failed(s.newThread(), "one")
	h.gone()
	s.mu.Lock()
	s.lost[id] = true
	s.mu.Unlock()
	h.d.LoseSnapshot(id)
	h = s.addHost()
	for _, name := range []string{"two", "three"} {
		tn := s.submit(one.thread, work(name, good))
		s.wantEnd(tn, "failed", "(snapshot_not_found)")
		if b, ok := s.ran(tn); ok {
			t.Errorf("an agent started with the files %s", b.files)
		}
		s.wantRef(one.thread, id)
		h.rest() // the next one is on a runner that knows nothing of this
		s.start(h.runner)
	}
	s.check()
}

// awman doesn't store the snapshot of a turn. The ref stays at the one before,
// the session has the files, and the next snapshot has everything.
func TestSnapshotNotStored(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(h *host)
	}{
		{"it fails", func(h *host) { h.d.FailSnapshots("push_failed") }},
		{"it would be stored too late", func(h *host) {
			h.d.HoldSnapshots(true)
			time.AfterFunc(snapshotWait*3/2, func() { h.d.HoldSnapshots(false) })
		}},
		{"awman restarts while it is pending", func(h *host) {
			h.d.HoldSnapshots(true)
			// The connection breaks, and what the client asks again is refused.
			h.awman.on(arrives, take, func(*http.Request) bool {
				go func() {
					for range time.Tick(time.Millisecond) {
						if l := h.d.Snapshots(repo, string(h.s.turns[0].thread)); l[len(l)-1].State == daemon.SnapshotPending {
							h.d.FailSnapshots("push_failed")
							h.d.Kill()
							h.d.HoldSnapshots(false)
							h.d.Restart()
							return
						}
					}
				}()
				return true
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newSnaps(t, lease)
			h := s.addHost()
			one, id := s.failed(s.newThread(), "one")
			tc.set(h)
			two := s.submit(one.thread, work("two", fails, "one"))
			s.wantEnd(two, "failed", "(agent_turn_failed)")
			s.wantRef(one.thread, id)
			if files := s.left(two); !strings.Contains(files, file("two")) {
				t.Errorf("the session has the files %s", files)
			}
			h.d.FailSnapshots("")
			if strings.Contains(tc.name, "late") {
				// The turn gave its lease up, and awman drops what was pending then. It
				// never turns up later, where no ref would name it.
				time.Sleep(snapshotWait)
				if l := h.d.Snapshots(repo, string(one.thread)); len(l) != 2 || l[1].State != daemon.SnapshotFailed {
					t.Errorf("awman has the snapshots %+v, want the first turn's and one that failed", l)
				}
				s.wantRef(one.thread, id)
			}
			three := s.submit(one.thread, work("three", fails, "one", "two"))
			s.wantEnd(three, "failed", "(agent_turn_failed)")
			s.wantKept(three, s.left(three))
			s.wantDone(s.submit(one.thread, work("next", good, "one", "two", "three")))
			s.check()
		})
	}
}

// The answer to a request about snapshots gets lost, and nobody dies.
func TestLostSnapshotAnswer(t *testing.T) {
	t.Parallel()
	s := newSnaps(t, lease)
	h := s.addHost()
	drop := func(*http.Request) bool { return false }
	h.awman.on(answered, take, drop)
	one, _ := s.failed(s.newThread(), "one")
	h.awman.on(answered, release, drop)
	s.wantDone(s.submit(one.thread, work("two", good, "one")))
	h.awman.mu.Lock()
	if left := len(h.awman.hooks); left > 0 {
		t.Errorf("%d answers were not lost", left)
	}
	h.awman.mu.Unlock()
	s.check()
}

// awman can't store a failed turn's snapshot, and the machine is lost. On the
// next machine the thread says once that files were lost, starts no agent for
// that turn, and then goes on from what the older snapshot has. The runner on
// the first machine is killed after it stored the turn's end, or it stays.
func TestUnsavedFilesAfterAMove(t *testing.T) {
	for _, killed := range []string{"nobody", "the first runner, after the end is stored", "the next runner, after the refs are stored"} {
		t.Run(killed, func(t *testing.T) {
			t.Parallel()
			first := strings.HasPrefix(killed, "the first")
			s := newSnaps(t, lease)
			h := s.addHost()
			one, id := s.failed(s.newThread(), "one")
			h.d.FailSnapshots("push_failed")
			kill, dead := h.kills()
			if first {
				h.botcore.on(answered, commit+stepEnd, kill)
			}
			two := s.submit(one.thread, work("two", fails, "one"))
			if first {
				s.recv("the kill", dead)
			} else {
				s.end(two)
			}
			s.wantRef(one.thread, id)
			h.gone()
			next := s.addHost()
			s.end(two) // by itself, or as lost by the next runner
			if strings.HasPrefix(killed, "the next") {
				// The runner dies between the refs of the new clone and the
				// turn's end. The thread's refs still know what is to be said.
				kill, dead := next.kills()
				next.botcore.on(answered, commit+stepFiles, kill)
				early := s.submit(one.thread, work("early", good, "one"))
				s.recv("the kill", dead)
				s.start(next.runner)
				s.wantEnd(early, "failed", lost)
			}
			three := s.submit(one.thread, work("three", good, "one"))
			s.wantEnd(three, "failed", "never saved outside the machine")
			if _, ran := s.ran(three); ran {
				t.Error("an agent started for the turn that says that files were lost")
			}
			s.wantDone(s.submit(one.thread, work("next", good, "one")))
			s.check()
		})
	}
}

// A runner has a request for awman on its way when it loses the thread. The
// thread goes on on another machine, and the request arrives after that. It
// must do nothing to the snapshot that the thread has by then.
func TestLateRequestOfOldOwner(t *testing.T) {
	for name, tc := range map[string]struct{ end, request string }{
		"release": {good, release},
		"take":    {fails, take},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const lease = 4 * time.Second
			s := newSnaps(t, lease)
			h := s.addHost()
			one, _ := s.failed(s.newThread(), "one")
			held, let, through := make(chan struct{}), make(chan struct{}), make(chan struct{})
			// The clean-up after a good turn is in the background, so that turn
			// is over, and done, before its runner loses the thread.
			ended, need := make(chan struct{}), []string{"one"}
			h.awman.on(arrives, tc.request, func(*http.Request) bool {
				if tc.request == release {
					select {
					case <-ended:
					case <-s.ledger.over:
					}
				}
				h.net.set(refused)
				close(held)
				select {
				case <-let:
				case <-s.ledger.over:
				}
				return true
			})
			h.awman.on(answered, tc.request, func(*http.Request) bool { close(through); return true })
			two := s.submit(one.thread, work("two", tc.end, "one"))
			if tc.request == release {
				s.wantEnd(two, "done", "")
				close(ended)
				need = append(need, "two") // its files are on the branch
			}
			s.recv("the request", held)

			s.addHost()
			three := s.submit(one.thread, work("three", fails, need...))
			if tc.request != release {
				s.wantEnd(two, "failed", lost)
			}
			s.wantEnd(three, "failed", "(agent_turn_failed)")
			id := s.wantKept(three, s.left(three))
			close(let)
			s.recv("the late request", through)
			s.wantRef(one.thread, id)
			s.wantDone(s.submit(one.thread, work("next", good, append(need, "three")...)))
			s.check()
		})
	}
}

// A deleted thread leaves no snapshot behind, also if the runner that removes
// them dies on it.
func TestKillWhileDeleting(t *testing.T) {
	for _, w := range []when{arrives, answered} {
		t.Run(string(w), func(t *testing.T) {
			t.Parallel()
			s := newSnaps(t, lease)
			h := s.addHost()
			one, _ := s.failed(s.newThread(), "one")
			s.mu.Lock()
			delete(s.refs, one.thread) // it has none any more
			s.mu.Unlock()
			kill, dead := h.kills()
			h.awman.on(w, release, kill)
			if err := s.c.Delete(s.ctx, one.thread); err != nil {
				t.Fatal(err)
			}
			s.recv("the kill", dead)
			s.start(h.runner)
			s.until("the snapshots to go", func() bool { return len(s.stored(one.thread)) == 0 })
			for _, made := range h.d.Sessions() {
				if made.Status == "active" {
					t.Errorf("the session is still there: %+v", made)
				}
			}
		})
	}
}

// Cancellation has no step in which to store a snapshot's ref. Losing the
// machine before the next turn commits it leaves only the branch available.
func TestCancelledSnapshotNeedsItsRefBeforeMachineLoss(t *testing.T) {
	s := newSnaps(t, lease)
	h := s.addHost()
	one := s.cancelled(s.newThread(), "one")
	s.until("the cancelled turn's snapshot", func() bool { return len(s.stored(one.thread)) == 1 })
	s.wantRef(one.thread, "")
	kill, dead := h.kills()
	h.botcore.on(arrives, commit+stepFiles, kill)
	two := s.submit(one.thread, work("two", stuck, "one"))
	s.recv("the kill before the snapshot ref is stored", dead)
	s.wantRef(one.thread, "")
	h.gone()
	s.addHost()
	s.wantEnd(two, "failed", lost)
	next := s.submit(one.thread, work("next", good))
	s.wantDone(next)
	if b, ran := s.ran(next); !ran || b.files != "" {
		t.Fatalf("the new machine found %q, want the branch without an uncommitted snapshot ref", b.files)
	}
	s.check()
}

// TestSnapshotsRandomly takes one thread through several turns that end in
// different ways, kills the runner in some, and moves the thread. What must
// always be so is checked at every write, and the rest after each turn.
func TestSnapshotsRandomly(t *testing.T) {
	rounds(t, 8, func(t *testing.T, r *rand.Rand) {
		s := newSnaps(t, lease)
		h := s.addHost()
		th := s.newThread()
		// expect is what the next agent has to find. Nobody knows after a turn
		// whose runner was killed: that can have ended before or after the kill.
		expect, known, cancelled := "", true, false
		for i := range 5 {
			previous := h
			name := string(rune('a' + i))
			end, notPushed := pick(r, good, good, fails, stuck), false
			if end == good && r.IntN(4) == 0 {
				notPushed = true
				h.d.FailPush(pushFailed)
			}
			// Most kills are at a write. Which of them come depends on the turn, so
			// some of these kill nobody.
			var dead <-chan struct{}
			kill := pick(r, "", "", "at a write", "at any time")
			what := kill
			switch kill {
			case "at a write":
				g, at, request := h.awman, pick(r, arrives, answered), pick(r, create, submits, take, take, release, release,
					begin+stepFiles, commit+stepFiles, begin+stepStart, commit+stepStart, begin+stepEnd, commit+stepEnd, commit+stepEnd, begin+stepSnapshot)
				if strings.HasPrefix(request, begin) || strings.HasPrefix(request, commit) {
					g = h.botcore
				}
				var fn func(*http.Request) bool
				fn, dead = h.kills()
				g.on(at, request, fn)
				what = string(at) + " " + request
			case "at any time":
				wait, died := upTo(r, span/2), make(chan struct{})
				what = "after " + wait.String()
				time.AfterFunc(wait, func() {
					h.runner.kill()
					close(died)
				})
				dead = died
			}
			ready := make(chan struct{})
			s.ledger.on("mark", name+"/ready", func() { close(ready) })
			before, _ := s.ref(th)
			tn := s.submit(th, work(name, end))
			if end == stuck {
				// Without its runner, a sandbox still gets that far, unless there is
				// none.
				select {
				case <-ready:
				case <-dead:
				}
				if err := s.cancel(tn); err != nil {
					t.Fatal(err)
				}
			}
			killed := false
			s.until("the turn "+name+" to end, or the kill", func() bool {
				if dead != nil {
					select {
					case <-dead:
						killed = true
						return true
					default:
					}
				}
				return kill != "at any time" && len(s.endings(tn)) > 0
			})
			move := r.IntN(3) == 0
			if killed && move {
				h.gone()
				h = s.other(r, h)
			} else if killed {
				time.Sleep(upTo(r, outage))
				s.start(h.runner)
			}
			over := s.end(tn)
			h.awman.clear()
			h.botcore.clear()
			if h.d.FailPush(nil); !killed && !h.runner.running() {
				killed = true // just now, when the turn had ended
				s.start(h.runner)
			}
			ref, _ := s.ref(th)
			t.Logf("turn %s, which is %s (push fails: %v), kill %q (it came: %v), move: %v: it is %s (%s), and the ref went from %q to %q",
				name, end, notPushed, what, killed, move, over.Status, over.Error, before, ref)
			b, ran := s.ran(tn)
			if ran && known && cancelled && killed && b.h != previous {
				// A timer can kill the previous cancellation's recovery before
				// this turn starts. On another machine, only the committed ref
				// or branch supplies its files, not the dead runner's pending ref.
				// cloned records that source before setup, and started checks it
				// against the ref at every new session's first agent.
				s.mu.Lock()
				source, recorded := s.clones[b.session]
				s.mu.Unlock()
				if !recorded {
					t.Fatalf("no source recorded for the new session %s", b.session)
				}
				expect = source.files
			}
			if ran && known && b.files != expect {
				t.Errorf("the turn %s found the files %s, want %s", name, b.files, expect)
			}
			if known = !killed; known {
				expect = s.left(tn)
			}
			cancelled = over.Status == "cancelled"
			switch {
			case over.Status == "done":
				s.wantRef(th, "")
			case killed:
			case over.Status == "failed":
				s.wantKept(tn, expect)
			case over.Status == "cancelled":
				// The next turn's start stores the ref, or the thread's rest does.
				if move || r.IntN(2) == 0 {
					h.rest()
					s.wantKept(tn, expect)
					s.start(h.runner)
				}
			}
			if move && !killed {
				h.rest()
				if pick(r, true, false) {
					h.gone()
				}
				h = s.other(r, h)
			}
		}
		s.wantDone(s.submit(th, work("next", good)))
		s.check()
	})
}

// other returns another machine for the thread to go on: a new one, or one that
// is still there from before. Only its runner runs then.
func (s *snaps) other(r *rand.Rand, h *host) *host {
	s.t.Helper()
	var rest []*host
	for _, o := range s.hosts {
		if o != h && !o.lost {
			rest = append(rest, o)
		}
	}
	if len(rest) == 0 || len(s.hosts) < 3 && pick(r, true, false) {
		return s.addHost()
	}
	o := pick(r, rest...)
	s.start(o.runner)
	return o
}

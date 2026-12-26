//go:build unix

package killtest

import (
	"os"
	"testing"
)

// A test in this file shows what is wrong and not fixed yet. It says what has to
// be so, and fails until then. BOTCORE_AWMAN_KILL_KNOWN=1 runs it.

func runKnown() bool { return os.Getenv("BOTCORE_AWMAN_KILL_KNOWN") != "" }

// awman names a snapshot as the newest of a session that has not changed since,
// also if the snapshot was released. The runner then puts an id into the ref
// that awman can't start from. What awman should do is an open question, so
// passed only logs it when it happens elsewhere.
func TestReleasedSnapshotIsNamedAgain(t *testing.T) {
	if !runKnown() {
		t.Skip("known: awman answers changed: false with the id of a snapshot that was released")
	}
	for name, released := range map[string]func(s *snaps, h *host) *turn{
		// The good turn pushes the files as they are, and its end releases the snapshot.
		"by a good turn": func(s *snaps, _ *host) *turn {
			one, _ := s.failed(s.newThread(), "one")
			s.wantDone(s.submit(one.thread, script{name: "two", prompt: "# two\ncommit c0ffee-two"}))
			return one
		},
		// The runner dies before it has stored the id, and the next one releases
		// what no ref names.
		"by the next runner": func(s *snaps, h *host) *turn {
			kill, dead := h.kills()
			h.botcore.on(arrives, commit+stepEnd, kill)
			one := s.submit(s.newThread(), work("one", fails))
			s.recv("the kill", dead)
			s.start(h.runner)
			s.wantEnd(one, "failed", lost)
			return one
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newSnaps(t, lease)
			h := s.addHost()
			one := released(s, h)
			three := s.submit(one.thread, script{name: "three", prompt: "# three\nfail"})
			s.wantEnd(three, "failed", "(agent_turn_failed)")
			id, _ := s.ref(one.thread)
			if len(s.stored(one.thread)) == 0 {
				t.Errorf("the ref is %q, and awman has no snapshot", id)
			}
		})
	}
}

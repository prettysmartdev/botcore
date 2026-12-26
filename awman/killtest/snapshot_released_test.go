//go:build unix

package killtest

import "testing"

// awman never names a snapshot again that was released: a session that has not
// changed since gets a new one. Otherwise the runner would put an id into the
// ref that awman can't start from.
func TestReleasedSnapshotIsNamedAgain(t *testing.T) {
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

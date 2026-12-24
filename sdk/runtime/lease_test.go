package runtime

import (
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// A full runner gives back the thread that has been idle the longest, but none
// that has a turn waiting. That state is too short to set up from outside.
func TestMakeRoomSparesWaitingThreads(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name  string
		max   int
		holds map[string]*hold // in the order of how long they have been idle
		want  string
	}{
		{"the longest idle", 3, map[string]*hold{"1": {phase: idle}, "2": {phase: idle}, "3": {phase: busy}}, "1"},
		{"not full", 4, map[string]*hold{"1": {phase: idle}, "2": {phase: idle}, "3": {phase: busy}}, ""},
		{"one waiting", 2, map[string]*hold{"1": {phase: idle, waiting: true}, "2": {phase: idle}}, "2"},
		{"one unsure", 2, map[string]*hold{"1": {phase: idle, unsure: true}, "2": {phase: idle}}, "2"},
		{"all waiting", 2, map[string]*hold{"1": {phase: idle, waiting: true}, "2": {phase: idle, waiting: true}}, ""},
		{"one leaving", 2, map[string]*hold{"1": {phase: leaving}, "2": {phase: idle}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &runner{hello: wire.Hello{MaxTurns: tc.max}, held: map[core.ThreadID]*hold{}}
			for name, h := range tc.holds {
				h.owned, h.leave = t.Context(), make(chan struct{})
				h.idleSince = now.Add(time.Duration(name[0]) * time.Second)
				r.held[core.ThreadID(name)] = h
			}
			r.makeRoom()
			for name, h := range tc.holds {
				told := false
				select {
				case <-h.leave:
					told = true
				default:
				}
				if told != (name == tc.want) {
					t.Errorf("thread %s was told to leave: %v", name, told)
				}
				if !h.mu.TryLock() {
					t.Errorf("thread %s stays locked", name)
				}
			}
		})
	}
}

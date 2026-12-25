package runtimetest

import (
	"errors"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// The stand-in lets a runner read what botcore does: the thread under its lease
// and the children.
func TestReadsNeedTheLease(t *testing.T) {
	b := newBotcore("agent", Config{})
	defer b.close()
	b.addRunner("r")
	b.owner, b.epoch = "r", 3
	b.children = append(b.children, &child{Child: Child{ID: "child-1"}})
	b.append("", "", "x", "", nil)
	l := wire.Lease{Thread: threadID, Epoch: 3, RunnerID: "r"}
	for _, tc := range []struct {
		name   string
		lease  wire.Lease
		thread core.ThreadID
		events int
		want   error
	}{
		{"its thread", l, threadID, 1, nil},
		{"a child", l, "child-1", 0, nil},
		{"another thread", l, "thread-2", 0, core.ErrNotFound},
		{"no lease", wire.Lease{}, threadID, 0, core.ErrDenied},
		{"another epoch", wire.Lease{Thread: threadID, Epoch: 2, RunnerID: "r"}, threadID, 0, core.ErrLeaseLost},
		{"another runner", wire.Lease{Thread: threadID, Epoch: 3, RunnerID: "s"}, threadID, 0, core.ErrLeaseLost},
	} {
		events, _, err := b.ListEvents(tc.lease, tc.thread, 0, 0)
		if !errors.Is(err, tc.want) || len(events) != tc.events {
			t.Errorf("%s: %d events, %v; want %d, %v", tc.name, len(events), err, tc.events, tc.want)
		}
	}
	if _, _, err := b.ListEvents(l, threadID, -1, 0); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("reading after -1: %v; want invalid", err)
	}
}

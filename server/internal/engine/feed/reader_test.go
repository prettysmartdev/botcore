package feed

import (
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

type cursors struct{ last model.Cursor }

func (c *cursors) Event(_ model.Event, at model.Cursor) error { c.last = at; return nil }
func (c *cursors) Text(model.EarlyText) error                 { return nil }
func (c *cursors) Checkpoint(at model.Cursor, _ bool) error   { c.last = at; return nil }
func (c *cursors) Reload(at model.Cursor) error               { c.last = at; return nil }

// A checkpoint names no thread but the reader's own, and never goes back behind
// an event that it has.
func TestCheckpointsNameNoOtherThread(t *testing.T) {
	at := func(n int64, thread string, seq int64) model.Cursor {
		return model.Cursor{Generation: 1, At: model.Position{N: n, Thread: thread, Seq: seq}}
	}
	got := &cursors{}
	d := &discreet{Sink: got, own: at(3, "mine", 1).At}
	for _, tc := range []struct {
		event    bool
		in, want model.Cursor
	}{
		{false, at(3, "mine", 1), at(3, "mine", 1)}, // where it began
		{false, at(3, "other", 4), at(3, "mine", 1)},
		{false, at(5, "other", 4), at(5, "", 0)},
		{true, at(6, "mine", 2), at(6, "mine", 2)},
		{false, at(6, "other", 9), at(6, "mine", 2)},
		{false, at(8, "", 0), at(8, "", 0)},
	} {
		if tc.event {
			_ = d.Event(model.Event{}, tc.in)
		} else {
			_ = d.Checkpoint(tc.in, true)
		}
		if got.last != tc.want {
			t.Errorf("%+v became %+v; want %+v", tc.in, got.last, tc.want)
		}
	}
}

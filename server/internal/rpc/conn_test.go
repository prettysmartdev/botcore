package rpc

import (
	"testing"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// What was queued when the stream ended comes back once, and nothing can be
// queued after it.
func TestClosedConn(t *testing.T) {
	c := &conn{out: make(chan *botcorev1.WorkResponse, 8)}
	give := func(id string) error {
		return c.Send(t.Context(), command.RunnerWork{Assignment: &command.Assignment{Turn: model.Turn{ID: id}}})
	}
	for _, id := range []string{"a", "b"} {
		if err := give(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Send(t.Context(), command.RunnerWork{Wake: &dispatch.Wake{Thread: "x"}}); err != nil {
		t.Fatal(err)
	}
	left := c.close()
	if len(left) != 2 || left[0].GetTurn().GetId() != "a" || left[1].GetTurn().GetId() != "b" {
		t.Fatalf("close returned %v; want turns a and b", left)
	}
	if err := give("c"); err == nil {
		t.Fatal("a send after close was accepted")
	}
	if left := c.close(); len(left) != 0 {
		t.Fatalf("a second close returned %v", left)
	}
}

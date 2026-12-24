package rpc

import (
	"testing"
	"testing/synctest"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// The offers that may still count when the stream ends come back once, whether
// they were written or not, and nothing can be queued after it.
func TestClosedConn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &conn{out: make(chan *botcorev1.WorkResponse, 8)}
		give := func(thread string) error {
			return c.Send(t.Context(), command.RunnerWork{Offer: &command.Offer{Lease: model.Lease{Thread: thread}, TTL: 10 * time.Second}})
		}
		for _, thread := range []string{"old", "written", "queued"} {
			if err := give(thread); err != nil {
				t.Fatal(err)
			}
			if thread != "queued" {
				<-c.out // it is written
			}
			if thread == "old" {
				time.Sleep(10 * time.Second)
			}
		}
		if err := c.Send(t.Context(), command.RunnerWork{Wake: &dispatch.Wake{Thread: "x"}}); err != nil {
			t.Fatal(err)
		}
		left := c.close()
		if len(left) != 2 || left[0].Thread != "written" || left[1].Thread != "queued" {
			t.Fatalf("close returned %v; want the offers of the threads written and queued", left)
		}
		if err := give("late"); err == nil {
			t.Fatal("a send after close was accepted")
		}
		if left := c.close(); len(left) != 0 {
			t.Fatalf("a second close returned %v", left)
		}
	})
}

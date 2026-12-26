package rpc_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

// sentJobs is a bridge that hands on what it is sent.
type sentJobs chan string

func (sentJobs) Info() driver.BridgeInfo                             { return driver.BridgeInfo{Name: "sent jobs"} }
func (sentJobs) Receive(context.Context, string, driver.OnJob) error { return nil }
func (b sentJobs) Send(_ context.Context, queue string, j driver.Job) error {
	b <- queue + " " + j.Kind + " " + string(j.Data)
	return nil
}

// The jobs of a step and of a turn's end go out right after the commit. A
// repeat of either call adds none.
func TestJobsOverTheWire(t *testing.T) {
	sent := make(sentJobs, 10)
	s := newServer(t, config.Config{SweepInterval: time.Hour},
		command.AppOptions{Bridges: []command.BridgeOptions{{Bridge: sent, Send: []string{"mail", "log"}}}})
	work := s.work(t, "r1", &botcorev1.Capabilities{Replay: true})
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
	call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("hi")})
	a := s.assigned(t, work, &botcorev1.Capabilities{Replay: true})
	turn := a.GetTurn().GetId()
	next := func(want ...string) {
		t.Helper()
		var got []string
		for range want {
			got = append(got, await.Get(t, fmt.Sprintf("the rest of the jobs %q after %q", want, got), sent))
		}
		if slices.Sort(got); !slices.Equal(got, want) {
			t.Fatalf("got the jobs %q; want %q", got, want)
		}
	}

	call(t, s.runtime.BeginStep, &botcorev1.BeginStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "k",
		Step: &botcorev1.BeginStepRequest_Effect{Effect: botcorev1.Effect_EFFECT_PURE}})
	commit := &botcorev1.CommitStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "k",
		Result: &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: []byte("1")}},
		Outbox: []*botcorev1.OutboxJob{{Queue: "mail", Kind: "welcome", Data: []byte("7")}}}
	call(t, s.runtime.CommitStep, commit)
	next("mail welcome 7")
	call(t, s.runtime.CommitStep, commit)

	end := &botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: turn, Status: botcorev1.TurnStatus_TURN_STATUS_DONE,
		Outbox: []*botcorev1.OutboxJob{{Data: []byte("8")}}}
	if _, err := s.runtime.EndTurn(t.Context(), connect.NewRequest(end)); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("a job without a queue: %v; want it refused", err)
	}
	end.Outbox = []*botcorev1.OutboxJob{{Queue: "log", Data: []byte("8")}, {Queue: "mail", Kind: "bye", Data: []byte("9")}}
	call(t, s.runtime.EndTurn, end)
	next("log  8", "mail bye 9")
	call(t, s.runtime.EndTurn, end)
	select {
	case j := <-sent:
		t.Fatalf("a repeat sent %q", j)
	case <-time.After(50 * time.Millisecond):
	}
}

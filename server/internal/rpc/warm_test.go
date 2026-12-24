package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// call makes one unary call, which must succeed.
func call[Req, Res any](t *testing.T, fn func(context.Context, *connect.Request[Req]) (*connect.Response[Res], error), req *Req) *Res {
	t.Helper()
	res, err := fn(t.Context(), connect.NewRequest(req))
	if err != nil {
		t.Fatalf("%T: %v", req, err)
	}
	return res.Msg
}

// work dials in and hands on what the stream brings, without pings.
func (s *server) work(t *testing.T, runner string, caps *botcorev1.Capabilities) <-chan *botcorev1.WorkResponse {
	t.Helper()
	req := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: runner, MaxTurns: 4,
		Runtimes: []*botcorev1.RuntimeInfo{{Name: "echo", Version: "1", Capabilities: caps}}})
	req.Header().Set("Authorization", "Bearer "+token)
	stream, err := s.runtime.Work(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan *botcorev1.WorkResponse, 1000)
	go func() {
		defer stream.Close()
		for stream.Receive() {
			if stream.Msg().GetPing() == nil {
				out <- stream.Msg()
			}
		}
	}()
	return out
}

// want waits for the first message that match accepts. Wakes repeat, so
// other messages are dropped.
func want[T any](t *testing.T, in <-chan *botcorev1.WorkResponse, match func(*botcorev1.WorkResponse) *T) *T {
	t.Helper()
	timeout := time.After(15 * time.Second)
	for {
		select {
		case m := <-in:
			if got := match(m); got != nil {
				return got
			}
		case <-timeout:
			t.Fatalf("no %T came", new(T))
		}
	}
}

func said(text string) []*botcorev1.Message {
	return []*botcorev1.Message{{Role: "user", Text: text}}
}

// One runner whose runtime can only steer: it keeps the thread between
// turns, asks for the next one, steers, hears of a child in a new turn,
// gives the thread up with refs, and is told when the thread is deleted.
func TestWarmThreadOverTheWire(t *testing.T) {
	s := newServer(t, command.Config{}, command.AppOptions{})
	caps := &botcorev1.Capabilities{Steer: true}
	work := s.work(t, "r1", caps)

	bot := call(t, s.client.PutBot, &botcorev1.PutBotRequest{Name: "helper", Runtime: "echo", Refs: map[string]string{"model": "m", "snap": "none"}})
	if !bot.GetCreated() || bot.GetBot().GetVersion() != 1 {
		t.Fatalf("got %v; want version 1", bot)
	}
	if again := call(t, s.client.PutBot, &botcorev1.PutBotRequest{Name: "helper", Runtime: "echo", Refs: bot.GetBot().GetRefs()}); again.GetCreated() {
		t.Fatal("the same bot was stored twice")
	}
	if b := call(t, s.client.GetBot, &botcorev1.GetBotRequest{Name: "helper"}).GetBot(); b.GetRuntime() != "echo" || b.GetRefs()["model"] != "m" {
		t.Fatalf("read the bot as %v", b)
	}
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme", "eng"},
		Agent: &botcorev1.CreateThreadRequest_Bot{Bot: "helper"}}).GetThreadId()
	submit := func(text string, mode botcorev1.SubmitMode) *botcorev1.SubmitResponse {
		t.Helper()
		return call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said(text), Key: text, Mode: mode})
	}
	submit("one", botcorev1.SubmitMode_SUBMIT_MODE_UNSPECIFIED)
	a := want(t, work, (*botcorev1.WorkResponse).GetAssignment)
	if a.GetThread().GetRefs()["model"].GetValue() != "m" {
		t.Fatalf("the refs are %v; want the bot's", a.GetThread().GetRefs())
	}
	if _, err := s.client.Submit(t.Context(), connect.NewRequest(&botcorev1.SubmitRequest{ThreadId: thread, Input: said("x"), Mode: 99})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("an unknown submit mode: %v; want it refused", err)
	}

	// Steer the running turn.
	for i, created := range []bool{true, false} {
		if sent := submit("faster", botcorev1.SubmitMode_SUBMIT_MODE_STEER); !sent.GetSteered() || sent.GetCreated() != created || sent.GetTurnId() != a.GetTurn().GetId() {
			t.Fatalf("steer %d gave %v", i, sent)
		}
	}
	begin := func(a *botcorev1.Assignment, key string, step *botcorev1.BeginStepRequest) *botcorev1.BeginStepResponse {
		t.Helper()
		step.Lease, step.TurnId, step.Key = a.GetLease(), a.GetTurn().GetId(), key
		return call(t, s.runtime.BeginStep, step)
	}
	steered := begin(a, "steer", &botcorev1.BeginStepRequest{Step: &botcorev1.BeginStepRequest_Steer{Steer: &botcorev1.SteerSpec{}}})
	var input []model.Message
	if err := json.Unmarshal(steered.GetDone().GetValue(), &input); err != nil || len(input) != 1 || input[0].Text != "faster" {
		t.Fatalf("steer gave %v, %v", steered, err)
	}

	// A question holds the runner, and a join is refused.
	if q := begin(a, "ask", &botcorev1.BeginStepRequest{Step: &botcorev1.BeginStepRequest_Ask{Ask: &botcorev1.AskSpec{Question: []byte(`"?"`)}}}); q.GetWait() == nil {
		t.Fatalf("ask gave %v; want wait", q)
	}
	spawned := begin(a, "spawn", &botcorev1.BeginStepRequest{Step: &botcorev1.BeginStepRequest_Spawn{Spawn: &botcorev1.SpawnSpec{Bot: "helper", Input: said("sub")}}})
	var child struct {
		Thread string `json:"thread_id"`
	}
	if err := json.Unmarshal(spawned.GetDone().GetValue(), &child); err != nil || child.Thread == "" {
		t.Fatalf("spawn gave %v, %v", spawned, err)
	}
	_, err := s.runtime.BeginStep(t.Context(), connect.NewRequest(&botcorev1.BeginStepRequest{
		Lease: a.GetLease(), TurnId: a.GetTurn().GetId(), Key: "join",
		Step: &botcorev1.BeginStepRequest_Join{Join: &botcorev1.JoinSpec{ThreadIds: []string{child.Thread}}}}))
	var ce *connect.Error
	fix := ""
	if errors.As(err, &ce) && ce.Code() == connect.CodeInvalidArgument && len(ce.Details()) == 1 {
		if v, err := ce.Details()[0].Value(); err == nil {
			fix = v.(*botcorev1.ErrorDetail).GetFix()
		}
	}
	if !strings.Contains(fix, "child results arrive as a new turn") {
		t.Fatalf("join gave %v with fix %q", err, fix)
	}

	// The runner holds the thread after its turn, and the child's result
	// comes as the next one.
	end := func(a *botcorev1.Assignment, result string) *botcorev1.Assignment {
		t.Helper()
		return call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: a.GetTurn().GetId(),
			Status: botcorev1.TurnStatus_TURN_STATUS_DONE, Result: []byte(result)}).GetNext()
	}
	if next := end(a, `null`); next != nil {
		t.Fatalf("the thread went on with %v", next)
	}
	ca := want(t, work, (*botcorev1.WorkResponse).GetAssignment)
	if ca.GetThread().GetId() != child.Thread || ca.GetThread().GetRefs()["model"].GetValue() != "m" {
		t.Fatalf("got %v; want the child with its bot's refs", ca)
	}
	beat := func() *botcorev1.LeaseState {
		t.Helper()
		return call(t, s.runtime.Heartbeat, &botcorev1.HeartbeatRequest{RunnerId: "r1", Leases: []*botcorev1.Lease{a.GetLease()}}).GetLeases()[0]
	}
	if st := beat(); st.GetWaiting() || st.GetLost() {
		t.Fatalf("the idle thread is %v", st)
	}
	nextTurn := func(last string) *botcorev1.Assignment {
		t.Helper()
		return call(t, s.runtime.NextTurn, &botcorev1.NextTurnRequest{Lease: a.GetLease(), RuntimeVersion: "1", Capabilities: caps, LastTurnId: last}).GetNext()
	}
	if next := nextTurn(a.GetTurn().GetId()); next != nil {
		t.Fatalf("got %v; want nothing yet", next)
	}
	end(ca, `{"n":1}`)
	if w := want(t, work, (*botcorev1.WorkResponse).GetWake); w.GetThreadId() != thread {
		t.Fatalf("woken for %s; want %s", w.GetThreadId(), thread)
	}
	if st := beat(); !st.GetWaiting() {
		t.Fatalf("the heartbeat says %v; want a turn waiting", st)
	}
	if late := nextTurn(""); late != nil || !beat().GetWaiting() {
		t.Fatalf("got %v; want nothing started and the turn still waiting", late)
	}
	next := nextTurn(a.GetTurn().GetId())
	if again := nextTurn(a.GetTurn().GetId()); again.GetTurn().GetId() != next.GetTurn().GetId() {
		t.Fatalf("a repeat gave %v; want the running turn", again)
	}
	if in := next.GetTurn().GetInput(); len(in) != 1 || in[0].GetRole() != "child" || !strings.Contains(in[0].GetText(), child.Thread) {
		t.Fatalf("got %v; want the child's result", next)
	}
	if next.GetLease().GetEpoch() != a.GetLease().GetEpoch() {
		t.Fatal("the next turn came under another lease")
	}
	end(next, `null`)

	// Give the thread up with refs. The old lease is worth nothing then.
	last := call(t, s.runtime.SaveRefs, &botcorev1.SaveRefsRequest{Lease: a.GetLease(),
		Refs: map[string]string{"snap": "s1"}, Release: true}).GetLastSeq()
	if st := beat(); !st.GetLost() {
		t.Fatalf("after the release the lease is %v; want it lost", st)
	}

	call(t, s.client.Delete, &botcorev1.DeleteRequest{ThreadId: thread, Tree: true})
	got := map[string]*botcorev1.DeletedNotice{}
	for len(got) < 2 {
		d := want(t, work, (*botcorev1.WorkResponse).GetDeleted)
		got[d.GetThreadId()] = d
		for range 2 { // a repeat is fine
			call(t, s.runtime.DeletionDone, &botcorev1.DeletionDoneRequest{RunnerId: "r1", Id: d.GetId()})
		}
	}
	d := got[thread]
	if d.GetRuntime() != "echo" || fmt.Sprint(d.GetScope()) != "[acme eng]" || d.GetRefs()["model"].GetValue() != "m" ||
		d.GetRefs()["snap"].GetValue() != "s1" || d.GetRefs()["snap"].GetSeq() != last || got[child.Thread] == nil {
		t.Fatalf("got %v; want both threads, with their refs", got)
	}
}

// A turn that is handed back before it began is given out again, though its
// runtime can't replay.
func TestUnstartedTurnOverTheWire(t *testing.T) {
	s := newServer(t, command.Config{}, command.AppOptions{})
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
	turn := call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("hi")}).GetTurnId()
	work := s.work(t, "r1", &botcorev1.Capabilities{})
	for range 2 {
		a := want(t, work, (*botcorev1.WorkResponse).GetAssignment)
		if a.GetTurn().GetId() != turn || a.GetTurn().GetAttempt() != 1 {
			t.Fatalf("got %v; want the first attempt of turn %s", a, turn)
		}
		back := &botcorev1.SaveRefsRequest{Lease: a.GetLease(), UnstartedTurnId: turn}
		if _, err := s.runtime.SaveRefs(t.Context(), connect.NewRequest(back)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("without release: %v; want it refused", err)
		}
		back.Release = true
		call(t, s.runtime.SaveRefs, back)
	}
}

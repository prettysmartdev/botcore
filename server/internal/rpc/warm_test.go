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
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"google.golang.org/protobuf/proto"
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
	return s.workWith(t, runner, 4, caps)
}

func (s *server) workWith(t *testing.T, runner string, slots int32, caps *botcorev1.Capabilities) <-chan *botcorev1.WorkResponse {
	t.Helper()
	req := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: runner, MaxTurns: slots,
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

// accept accepts a turn that the runner was offered.
func (s *server) accept(t *testing.T, o *botcorev1.TurnOffer, caps *botcorev1.Capabilities) *botcorev1.Assignment {
	t.Helper()
	res := call(t, s.runtime.AcceptTurn, &botcorev1.AcceptTurnRequest{Lease: o.GetLease(), TurnId: o.GetTurnId(), RuntimeVersion: "1", Capabilities: caps})
	a := res.GetAssignment()
	if a.GetTurn().GetId() != o.GetTurnId() || !proto.Equal(a.GetLease(), o.GetLease()) || res.GetOffer() != nil {
		t.Fatalf("accepting %v gave %v", o, res)
	}
	return a
}

// assigned waits for the next offer and accepts it.
func (s *server) assigned(t *testing.T, work <-chan *botcorev1.WorkResponse, caps *botcorev1.Capabilities) *botcorev1.Assignment {
	t.Helper()
	return s.accept(t, want(t, work, (*botcorev1.WorkResponse).GetOffer), caps)
}

func said(text string) []*botcorev1.Message {
	return []*botcorev1.Message{{Role: "user", Text: text}}
}

// One runner whose runtime can only steer: it keeps the thread between
// turns, asks for the next one, steers, hears of a child in a new turn,
// gives the thread up with refs, and is told when the thread is deleted.
func TestWarmThreadOverTheWire(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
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
	a := s.assigned(t, work, caps)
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
	end := func(a *botcorev1.Assignment, result string) *botcorev1.TurnOffer {
		t.Helper()
		return call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: a.GetTurn().GetId(),
			Status: botcorev1.TurnStatus_TURN_STATUS_DONE, Result: []byte(result)}).GetOffer()
	}
	if next := end(a, `null`); next != nil {
		t.Fatalf("the thread went on with %v", next)
	}
	ca := s.assigned(t, work, caps)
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
	nextTurn := func() *botcorev1.TurnOffer {
		t.Helper()
		return call(t, s.runtime.NextTurn, &botcorev1.NextTurnRequest{Lease: a.GetLease(), RuntimeVersion: "1", Capabilities: caps}).GetOffer()
	}
	if next := nextTurn(); next != nil {
		t.Fatalf("got %v; want nothing yet", next)
	}
	end(ca, `{"n":1}`)
	if w := want(t, work, (*botcorev1.WorkResponse).GetWake); w.GetThreadId() != thread {
		t.Fatalf("woken for %s; want %s", w.GetThreadId(), thread)
	}
	if st := beat(); !st.GetWaiting() {
		t.Fatalf("the heartbeat says %v; want a turn waiting", st)
	}
	offer := nextTurn()
	if again := nextTurn(); offer == nil || !proto.Equal(again, offer) || !beat().GetWaiting() {
		t.Fatalf("got %v and then %v; want the same offer twice, and the turn still waiting", offer, again)
	}
	next := s.accept(t, offer, caps)
	if late := nextTurn(); late != nil || beat().GetWaiting() {
		t.Fatalf("a late call gave %v; want nothing, for the turn runs", late)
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

	call(t, s.runtime.SaveRefs, &botcorev1.SaveRefsRequest{Lease: ca.GetLease(), Release: true})
	call(t, s.client.Delete, &botcorev1.DeleteRequest{ThreadId: thread, Tree: true})
	got := map[string]*botcorev1.DeletedNotice{}
	for len(got) < 2 {
		d := want(t, work, (*botcorev1.WorkResponse).GetDeleted)
		got[d.GetThreadId()] = d
		for range 2 { // a repeat is fine
			call(t, s.runtime.DeletionDone, &botcorev1.DeletionDoneRequest{RunnerId: "r1", Id: d.GetId(), Take: d.GetTake()})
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
	s := newServer(t, config.Config{}, command.AppOptions{})
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
	turn := call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("hi")}).GetTurnId()
	work := s.work(t, "r1", &botcorev1.Capabilities{})
	for range 2 {
		a := s.assigned(t, work, &botcorev1.Capabilities{})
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

// A runner that has to stop hands back a turn that runs, and that doesn't use up its
// attempts. A turn that is given up without that word does.
func TestStoppedTurnOverTheWire(t *testing.T) {
	s := newServer(t, config.Config{MaxAttempts: 2}, command.AppOptions{})
	caps := &botcorev1.Capabilities{Replay: true}
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
	turn := call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("hi")}).GetTurnId()
	work := s.work(t, "r1", caps)
	for i := range 7 {
		a := s.assigned(t, work, caps)
		if want := int32(max(1, i-4)); a.GetTurn().GetId() != turn || a.GetTurn().GetAttempt() != want {
			t.Fatalf("got %v; want attempt %d of turn %s", a, want, turn)
		}
		step := call(t, s.runtime.BeginStep, &botcorev1.BeginStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "k",
			Step: &botcorev1.BeginStepRequest_Effect{Effect: botcorev1.Effect_EFFECT_PURE}})
		if got := step.GetRun().GetAttempt(); got != int32(i+1) {
			t.Errorf("the step is at attempt %d; want %d", got, i+1)
		}
		back := &botcorev1.SaveRefsRequest{Lease: a.GetLease(), StoppedTurnId: turn}
		for _, wrong := range []func(){func() {}, func() { back.Release, back.UnstartedTurnId = true, turn }} {
			wrong()
			if _, err := s.runtime.SaveRefs(t.Context(), connect.NewRequest(back)); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatalf("%v: %v; want it refused", back, err)
			}
		}
		back.UnstartedTurnId = ""
		if i >= 5 {
			back.StoppedTurnId = ""
		}
		call(t, s.runtime.SaveRefs, back)
	}
	s.awaitFailed(t, thread, "the turn to fail after two counted attempts")
}

// awaitFailed waits until the first turn of a thread has failed.
func (s *server) awaitFailed(t *testing.T, thread, what string) {
	t.Helper()
	await.Until(t, what, func() bool {
		turns := call(t, s.client.ListTurns, &botcorev1.ListTurnsRequest{ThreadId: thread}).GetTurns()
		return turns[0].GetStatus() == botcorev1.TurnStatus_TURN_STATUS_FAILED
	})
}

// A turn that makes its runner stop, and is handed back each time as one that isn't at
// fault, ends all the same.
func TestTurnThatStopsEveryRunner(t *testing.T) {
	s := newServer(t, config.Config{MaxAttempts: 2}, command.AppOptions{})
	caps := &botcorev1.Capabilities{Replay: true}
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
	turn := call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("hi")}).GetTurnId()
	work := s.work(t, "r1", caps)
	for i := range 12 { // 10 that don't count, and 2 that do
		a := s.assigned(t, work, caps)
		if want := int32(max(1, i-9)); a.GetTurn().GetId() != turn || a.GetTurn().GetAttempt() != want {
			t.Fatalf("start %d: got %v; want attempt %d of turn %s", i+1, a, want, turn)
		}
		call(t, s.runtime.SaveRefs, &botcorev1.SaveRefsRequest{Lease: a.GetLease(), Release: true, StoppedTurnId: turn})
	}
	s.awaitFailed(t, thread, "the turn to fail after ten stops and two attempts")
}

// The same for a runner that stops each time before the turn begins, as when to open its
// instance is too much for the host. A turn that has a step from an earlier run goes on
// after as many of these, and neither has a limit of its own.
func TestTurnThatStopsEveryRunnerBeforeItBegins(t *testing.T) {
	for name, before := range map[string]int{"never ran": 0, "ran before": 1} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, config.Config{MaxAttempts: 2}, command.AppOptions{})
			caps := &botcorev1.Capabilities{Replay: true}
			thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
				Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
			turn := call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("hi")}).GetTurnId()
			work := s.work(t, "r1", caps)
			for i := range 12 { // 10 that don't count, and 2 that do
				a := s.assigned(t, work, caps)
				if want := int32(max(1, i-9)); a.GetTurn().GetId() != turn || a.GetTurn().GetAttempt() != want {
					t.Fatalf("start %d: got %v; want attempt %d of turn %s", i+1, a, want, turn)
				}
				back := &botcorev1.SaveRefsRequest{Lease: a.GetLease(), Release: true, UnstartedTurnId: turn}
				if i < before {
					call(t, s.runtime.BeginStep, &botcorev1.BeginStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "k",
						Step: &botcorev1.BeginStepRequest_Effect{Effect: botcorev1.Effect_EFFECT_PURE}})
					back.UnstartedTurnId, back.StoppedTurnId = "", turn
				}
				call(t, s.runtime.SaveRefs, back)
			}
			s.awaitFailed(t, thread, "the turn to fail after ten returns and two attempts")
		})
	}
}

// The answer to AcceptTurn gets lost, or comes after the turn was cancelled or
// had ended.
func TestAcceptOverTheWire(t *testing.T) {
	s := newServer(t, config.Config{LeaseTTL: time.Minute}, command.AppOptions{})
	caps := &botcorev1.Capabilities{}
	work := s.work(t, "r1", caps)
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
	submit := func() string {
		t.Helper()
		return call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("hi")}).GetTurnId()
	}
	turn := submit()
	o := want(t, work, (*botcorev1.WorkResponse).GetOffer)
	if o.GetTurnId() != turn || o.GetRuntime() != "echo" || o.GetLeaseTtl().AsDuration() != 10*time.Second {
		t.Fatalf("got the offer %v; want turn %s for 10 s", o, turn)
	}
	if evs := s.events(t.Context(), t, thread); len(evs) != 0 {
		t.Fatalf("the offer wrote %v", evs)
	}
	for range 2 {
		if a := s.accept(t, o, caps); a.GetTurn().GetAttempt() != 1 || a.GetLeaseTtl().AsDuration() != time.Minute {
			t.Fatalf("got %v; want the first attempt, for a minute", a)
		}
	}
	if evs := s.events(t.Context(), t, thread); len(evs) != 1 || evs[0].GetType() != model.EventTurnStarted {
		t.Fatalf("got %v; want one turn.started", evs)
	}
	next := submit()
	after := call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: o.GetLease(), TurnId: turn,
		Status: botcorev1.TurnStatus_TURN_STATUS_DONE, Result: []byte(`null`)}).GetOffer()
	accept := func(id string) *botcorev1.AcceptTurnResponse {
		t.Helper()
		return call(t, s.runtime.AcceptTurn, &botcorev1.AcceptTurnRequest{Lease: o.GetLease(), TurnId: id, RuntimeVersion: "1"})
	}
	if late := accept(turn); after.GetTurnId() != next || late.GetAssignment() != nil || !proto.Equal(late.GetOffer(), after) {
		t.Fatalf("the end offered %v, and accepting it again gave %v; want turn %s both times", after, late, next)
	}
	call(t, s.client.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TurnId{TurnId: next}})
	if got := accept(next); got.GetAssignment() != nil || got.GetOffer() != nil {
		t.Fatalf("got %v; want nothing, for the turn was cancelled", got)
	}
	call(t, s.runtime.SaveRefs, &botcorev1.SaveRefsRequest{Lease: o.GetLease(), Release: true})
	_, err := s.runtime.AcceptTurn(t.Context(), connect.NewRequest(&botcorev1.AcceptTurnRequest{Lease: o.GetLease(), TurnId: next}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("after the release: %v; want the lease lost", err)
	}
}

// A stream that ends gives back what was offered on it and not accepted, also
// what the runner has read. It runs elsewhere long before the offers run out,
// though the runtime can't replay. An accepted turn stays.
func TestOffersOfABrokenStreamGoElsewhere(t *testing.T) {
	s := newServer(t, config.Config{LeaseTTL: time.Hour}, command.AppOptions{})
	const threads = 24
	caps := &botcorev1.Capabilities{}
	req := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "r1", MaxTurns: threads,
		Runtimes: []*botcorev1.RuntimeInfo{{Name: "echo", Version: "1", Capabilities: caps}}})
	req.Header().Set("Authorization", "Bearer "+token)
	stream, err := s.runtime.Work(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	for range threads {
		id := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
			Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
		call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: id, Input: said("hi")})
	}
	var last *botcorev1.TurnOffer
	for n := 0; n < threads; {
		if !stream.Receive() {
			t.Fatal(stream.Err())
		}
		if o := stream.Msg().GetOffer(); o != nil {
			last = o
			n++
		}
	}
	kept := s.accept(t, last, caps)
	broke := time.Now()
	stream.Close()
	work := s.workWith(t, "r2", threads, caps)
	for range threads - 1 {
		a := s.assigned(t, work, caps)
		if a.GetTurn().GetAttempt() != 1 || a.GetLease().GetRunnerId() != "r2" || a.GetTurn().GetId() == kept.GetTurn().GetId() {
			t.Fatalf("got %v; want the first attempt of a turn that nobody has accepted", a)
		}
	}
	if took := time.Since(broke); took > 8*time.Second {
		t.Errorf("the turns took %s to get to another runner, about as long as their offers last", took)
	}
	call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: kept.GetLease(), TurnId: kept.GetTurn().GetId(),
		Status: botcorev1.TurnStatus_TURN_STATUS_DONE, Result: []byte(`null`)})
}

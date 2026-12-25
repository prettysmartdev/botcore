package rpc_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func (s *server) thread(ctx context.Context, t *testing.T, tiers ...string) string {
	t.Helper()
	th, err := s.client.CreateThread(ctx, connect.NewRequest(&botcorev1.CreateThreadRequest{
		Scope: tiers, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}))
	if err != nil {
		t.Fatal(err)
	}
	return th.Msg.GetThreadId()
}

func (s *server) submit(ctx context.Context, t *testing.T, thread, text string) string {
	t.Helper()
	res, err := s.client.Submit(ctx, connect.NewRequest(&botcorev1.SubmitRequest{ThreadId: thread,
		Input: []*botcorev1.Message{{Role: "user", Text: text}}}))
	if err != nil {
		t.Fatal(err)
	}
	return res.Msg.GetTurnId()
}

// subscribe opens a stream. Its messages come through the channel, which is
// closed after the last one. The returned function waits for that and says why the
// stream ended: Err may not be called while Receive runs.
func (s *server) subscribe(ctx context.Context, t *testing.T, req *botcorev1.SubscribeRequest) (<-chan *botcorev1.SubscribeResponse, func() error) {
	t.Helper()
	r := connect.NewRequest(req)
	r.Header().Set("Authorization", "Bearer "+token)
	stream, err := s.client.Subscribe(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	out, ended := make(chan *botcorev1.SubscribeResponse, 1000), make(chan struct{})
	go func() {
		defer close(ended)
		defer close(out)
		for stream.Receive() {
			out <- stream.Msg()
		}
	}()
	return out, func() error {
		select {
		case <-ended:
			return stream.Err()
		case <-time.After(60 * time.Second):
			return errors.New("the stream didn't end")
		}
	}
}

func under(tiers ...string) *botcorev1.Selector {
	return &botcorev1.Selector{Rule: &botcorev1.Selector_Under{Under: &botcorev1.ScopePath{Tiers: tiers}}}
}

func byThread(id string) *botcorev1.Selector {
	return &botcorev1.Selector{Rule: &botcorev1.Selector_ThreadId{ThreadId: id}}
}

func next(t *testing.T, in <-chan *botcorev1.SubscribeResponse) *botcorev1.SubscribeResponse {
	t.Helper()
	select {
	case m, ok := <-in:
		if !ok {
			t.Fatal("the stream ended")
		}
		return m
	case <-time.After(60 * time.Second):
		t.Fatal("no message")
	}
	return nil
}

func nextEvent(t *testing.T, in <-chan *botcorev1.SubscribeResponse) (*botcorev1.Event, string) {
	t.Helper()
	for {
		if m := next(t, in); m.GetEvent() != nil {
			return m.GetEvent(), m.GetCursor()
		}
	}
}

func TestSubscribe(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	go s.runner(ctx, t, "r", 4)

	in, _ := s.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: under("acme")})
	if m := next(t, in); m.GetCheckpoint() == nil || m.GetCursor() == "" {
		t.Fatalf("the first message is %v; want a checkpoint with a cursor", m)
	}
	th := s.thread(ctx, t, "acme", "new")
	s.submit(ctx, t, th, "hi")
	var types, cursors []string
	for range 3 {
		e, cursor := nextEvent(t, in)
		if e.GetThreadId() != th || e.GetSeq() != int64(len(types)+1) || e.GetTime() == nil || cursor == "" {
			t.Fatalf("event %v with cursor %q", e, cursor)
		}
		types, cursors = append(types, e.GetType()), append(cursors, cursor)
	}
	if got := strings.Join(types, " "); got != "turn.started message turn.ended" {
		t.Fatalf("events %s", got)
	}

	// Again from each cursor, and from the beginning.
	for i, c := range append([]string{""}, cursors...) {
		req := &botcorev1.SubscribeRequest{Selector: byThread(th), Cursor: c}
		if c == "" {
			req.Start = botcorev1.SubscribeStart_SUBSCRIBE_START_BEGINNING
		}
		one, stop := context.WithCancel(ctx)
		again, _ := s.subscribe(one, t, req)
		for seq := int64(i + 1); seq <= 3; seq++ {
			if e, _ := nextEvent(t, again); e.GetSeq() != seq {
				t.Fatalf("from cursor %q: event %d; want %d", c, e.GetSeq(), seq)
			}
		}
		stop()
	}

	// One generation older.
	generation, rest, _ := strings.Cut(cursors[0], ".")
	var n int64
	if _, err := fmt.Sscan(generation, &n); err != nil {
		t.Fatal(err)
	}
	old, _ := s.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: byThread(th), Cursor: fmt.Sprintf("%d.%s", n-1, rest)})
	if m := next(t, old); m.GetReload() == nil || !strings.HasPrefix(m.GetCursor(), generation+".") {
		t.Fatalf("an old cursor got %v; want a reload with a new cursor", m)
	}
}

func TestSubscribeRefuses(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	deep := byThread("x")
	for range 20 {
		deep = &botcorev1.Selector{Rule: &botcorev1.Selector_AnyOf{AnyOf: &botcorev1.AnyOf{Selectors: []*botcorev1.Selector{deep}}}}
	}
	for name, tc := range map[string]struct {
		req  *botcorev1.SubscribeRequest
		want connect.Code
	}{
		"no selector":   {&botcorev1.SubscribeRequest{}, connect.CodeInvalidArgument},
		"no tenant":     {&botcorev1.SubscribeRequest{Selector: under()}, connect.CodeInvalidArgument},
		"nested deep":   {&botcorev1.SubscribeRequest{Selector: deep}, connect.CodeInvalidArgument},
		"a bad cursor":  {&botcorev1.SubscribeRequest{Selector: under("a"), Cursor: "x"}, connect.CodeInvalidArgument},
		"both starts":   {&botcorev1.SubscribeRequest{Selector: under("a"), Cursor: "1.1", Start: botcorev1.SubscribeStart_SUBSCRIBE_START_BEGINNING}, connect.CodeInvalidArgument},
		"no such":       {&botcorev1.SubscribeRequest{Selector: byThread("00000000-0000-4000-8000-000000000000")}, connect.CodeNotFound},
		"no id at all":  {&botcorev1.SubscribeRequest{Selector: byThread("x")}, connect.CodeNotFound},
		"one of two is": {&botcorev1.SubscribeRequest{Selector: &botcorev1.Selector{Rule: &botcorev1.Selector_AnyOf{AnyOf: &botcorev1.AnyOf{Selectors: []*botcorev1.Selector{under("a"), {}}}}}}, connect.CodeInvalidArgument},
	} {
		in, failure := s.subscribe(ctx, t, tc.req)
		for range in {
			t.Errorf("%s: got a message", name)
		}
		if got := connect.CodeOf(failure()); got != tc.want {
			t.Errorf("%s: %v; want %v", name, failure(), tc.want)
		}
	}
	bare, err := s.client.Subscribe(ctx, connect.NewRequest(&botcorev1.SubscribeRequest{Selector: under("a")}))
	if err != nil {
		t.Fatal(err)
	}
	if bare.Receive() || connect.CodeOf(bare.Err()) != connect.CodeUnauthenticated {
		t.Errorf("without a token: %v", bare.Err())
	}
}

// Refs belong to runtimes. Whatever a runner does with them, none of it shows
// in what a subscriber gets.
func TestSubscribersGetNoRefs(t *testing.T) {
	const secret = "hunter2"
	s := newServer(t, config.Config{LeaseTTL: time.Minute}, command.AppOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	in, _ := s.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: under("acme")})
	next(t, in)
	refs := map[string]string{"key": secret}
	_, err := s.client.PutBot(ctx, connect.NewRequest(&botcorev1.PutBotRequest{Name: "b", Runtime: "echo", Refs: refs}))
	ok(err)
	th, err := s.client.CreateThread(ctx, connect.NewRequest(&botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Bot{Bot: "b"}}))
	ok(err)
	work := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "r", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "echo",
		Capabilities: &botcorev1.Capabilities{Replay: true, Park: true}}}})
	work.Header().Set("Authorization", "Bearer "+token)
	stream, err := s.runtime.Work(ctx, work)
	ok(err)
	defer stream.Close()
	turn := s.submit(ctx, t, th.Msg.GetThreadId(), "go")
	var a *botcorev1.Assignment
	for a == nil && stream.Receive() {
		if o := stream.Msg().GetOffer(); o != nil {
			a = s.accept(t, o, &botcorev1.Capabilities{Replay: true, Park: true})
		}
	}
	if a.GetThread().GetRefs()["key"].GetValue() != secret {
		t.Fatalf("the runner got refs %v", a.GetThread().GetRefs())
	}
	pure := &botcorev1.BeginStepRequest_Effect{Effect: botcorev1.Effect_EFFECT_PURE}
	_, err = s.runtime.BeginStep(ctx, connect.NewRequest(&botcorev1.BeginStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "s", Step: pure}))
	ok(err)
	_, err = s.runtime.StreamText(ctx, connect.NewRequest(&botcorev1.StreamTextRequest{Lease: a.GetLease(), TurnId: turn, StepKey: "s", Text: "early", Early: true}))
	ok(err)
	_, err = s.runtime.CommitStep(ctx, connect.NewRequest(&botcorev1.CommitStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "s",
		Result: &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: []byte(`1`)}}, Refs: refs}))
	ok(err)
	_, err = s.runtime.SaveRefs(ctx, connect.NewRequest(&botcorev1.SaveRefsRequest{Lease: a.GetLease(), Refs: refs}))
	ok(err)
	_, err = s.runtime.BeginStep(ctx, connect.NewRequest(&botcorev1.BeginStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "child",
		Step: &botcorev1.BeginStepRequest_Spawn{Spawn: &botcorev1.SpawnSpec{Runtime: "echo", Refs: refs}}}))
	ok(err)
	_, err = s.runtime.EndTurn(ctx, connect.NewRequest(&botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: turn, Status: botcorev1.TurnStatus_TURN_STATUS_DONE}))
	ok(err)
	var seen []string
	for last := ""; last != model.EventTurnEnded; {
		m := next(t, in)
		if strings.Contains(m.String(), secret) {
			t.Errorf("a subscriber got a ref: %v", m)
		}
		if m.GetEvent() != nil {
			last = m.GetEvent().GetType()
			seen = append(seen, last)
		}
	}
	if got := strings.Join(seen, " "); got != "turn.started child.spawned turn.ended" {
		t.Errorf("events %s", got)
	}
}

// The bus tells an instance of what happened at another: that there is work
// for its runner, that its runner's turn was cancelled, and that there is text in
// the log for its readers. Early text stays at the instance that the runner sent it
// to. The sweep and the heartbeats would take an hour here.
func TestInstancesTellEachOther(t *testing.T) {
	db := dbtest.Open(t)
	if db.Pool() == nil {
		t.Skip("only on Postgres")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	slow := config.Config{SweepInterval: time.Hour, LeaseTTL: time.Hour, PollInterval: time.Hour}
	a, b := newServerOn(t, db, slow, command.AppOptions{}), newServerOn(t, db.Another(t), slow, command.AppOptions{})
	// Until both listen.
	for n := 0; n < 2; time.Sleep(5 * time.Millisecond) {
		db.Row(t, []any{&n}, `SELECT count(*) FROM pg_stat_activity WHERE application_name = 'botcore_' || md5(current_schema()) || '/listen' AND query ILIKE 'LISTEN%'`)
	}
	// The runner has a token of its own, which is a part of its name in the
	// database.
	log := slog.New(slog.DiscardHandler)
	tokens, err := command.OpenTokens(ctx, config.Config{DatabaseURL: db.URL}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer tokens.Close()
	_, runner, cerr := tokens.Create(ctx, command.Local(), command.NewToken{Kind: "runner", Runtimes: []string{"echo"}, Tenants: []string{"acme"}})
	if cerr != nil {
		t.Fatal(cerr)
	}
	b.runtime = botcorev1connect.NewRuntimeServiceClient(http.DefaultClient, b.url, with(http.Header{"Authorization": {"Bearer " + runner}}))
	work := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "r", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "echo"}}})
	work.Header().Set("Authorization", "Bearer "+runner)
	stream, err := b.runtime.Work(ctx, work)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() { // the ping that says that the runner is known
		t.Fatal(stream.Err())
	}
	// A turn that wasn't submitted yet, so that no wake can come from
	// connecting.
	in, _ := a.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: under("acme")})
	atB, _ := b.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: under("acme")})
	for !next(t, in).GetCheckpoint().GetLive() {
	}
	for !next(t, atB).GetCheckpoint().GetLive() {
	}
	th := a.thread(ctx, t, "acme")
	turn := a.submit(ctx, t, th, "go")
	var as *botcorev1.Assignment
	for as == nil {
		if !stream.Receive() {
			t.Fatal(stream.Err())
		}
		if o := stream.Msg().GetOffer(); o != nil {
			as = b.accept(t, o, nil)
		}
	}
	if e, _ := nextEvent(t, in); e.GetType() != model.EventTurnStarted {
		t.Fatalf("event %v", e)
	}
	if _, err := b.runtime.BeginStep(ctx, connect.NewRequest(&botcorev1.BeginStepRequest{Lease: as.GetLease(), TurnId: turn, Key: "k",
		Step: &botcorev1.BeginStepRequest_Effect{Effect: botcorev1.Effect_EFFECT_PURE}})); err != nil {
		t.Fatal(err)
	}
	text := func(text string, early bool) {
		t.Helper()
		if _, err := b.runtime.StreamText(ctx, connect.NewRequest(&botcorev1.StreamTextRequest{Lease: as.GetLease(), TurnId: turn,
			StepKey: "k", Text: text, Early: early})); err != nil {
			t.Fatal(err)
		}
	}
	text("hello", true)
	for {
		if early := next(t, atB).GetEarlyText(); early != nil {
			if early.GetText() != "hello" || early.GetThreadId() != th || early.GetTurnId() != turn || early.GetStepKey() != "k" || early.GetAttempt() != 1 {
				t.Fatalf("early text %v", early)
			}
			break
		}
	}
	text("hello world", false)
	for {
		m := next(t, in)
		if m.GetEarlyText() != nil {
			t.Fatalf("the reader at the other instance got %v", m)
		}
		if m.GetEvent().GetType() == model.EventStepText {
			if !strings.Contains(string(m.GetEvent().GetData()), `"hello world"`) {
				t.Fatalf("the stored text is %s", m.GetEvent().GetData())
			}
			break
		}
	}
	if _, err := a.client.Cancel(ctx, connect.NewRequest(&botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TurnId{TurnId: turn}})); err != nil {
		t.Fatal(err)
	}
	for {
		if !stream.Receive() {
			t.Fatal(errors.Join(errors.New("the runner didn't hear of the cancel"), stream.Err()))
		}
		if stream.Msg().GetCancel().GetTurnId() == turn {
			return
		}
	}
}

// A runner's calls can go to any instance. When one there frees its slot, the
// instance that the runner is connected to gives it the next thread at once.
func TestFreedSlotIsUsedAtOnce(t *testing.T) {
	db := dbtest.Open(t)
	if db.Pool() == nil {
		t.Skip("only on Postgres")
	}
	slow := config.Config{SweepInterval: time.Hour, LeaseTTL: time.Hour, PollInterval: time.Hour}
	a, b := newServerOn(t, db, slow, command.AppOptions{}), newServerOn(t, db.Another(t), slow, command.AppOptions{})
	for n := 0; n < 2; time.Sleep(5 * time.Millisecond) {
		db.Row(t, []any{&n}, `SELECT count(*) FROM pg_stat_activity WHERE application_name = 'botcore_' || md5(current_schema()) || '/listen' AND query ILIKE 'LISTEN%'`)
	}
	caps := &botcorev1.Capabilities{Replay: true, Park: true}
	work := b.workWith(t, "r", 1, caps)
	assigned := func(turn string) *botcorev1.Lease {
		t.Helper()
		a := b.assigned(t, work, caps)
		if a.GetTurn().GetId() != turn {
			t.Fatalf("got turn %s; want %s", a.GetTurn().GetId(), turn)
		}
		return a.GetLease()
	}
	ctx := t.Context()
	one, two, three := a.thread(ctx, t, "acme"), a.thread(ctx, t, "acme"), a.thread(ctx, t, "acme")
	first := a.submit(ctx, t, one, "go")
	l := assigned(first)
	second := a.submit(ctx, t, two, "go")
	// A turn parks, and with it the thread is given up.
	if got := call(t, a.runtime.BeginStep, &botcorev1.BeginStepRequest{Lease: l, TurnId: first, Key: "q",
		Step: &botcorev1.BeginStepRequest_Ask{Ask: &botcorev1.AskSpec{Question: []byte(`"?"`)}}}); got.GetParked() == nil {
		t.Fatalf("the turn didn't park: %v", got)
	}
	l = assigned(second)
	third := a.submit(ctx, t, three, "go")
	// A runner gives a thread up that it holds between turns.
	call(t, a.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: l, TurnId: second, Status: botcorev1.TurnStatus_TURN_STATUS_DONE})
	call(t, a.runtime.SaveRefs, &botcorev1.SaveRefsRequest{Lease: l, Release: true})
	assigned(third)
}

// An offer whose stream has ended goes to a runner at another instance at once.
func TestWithdrawnOfferGoesElsewhere(t *testing.T) {
	db := dbtest.Open(t)
	if db.Pool() == nil {
		t.Skip("only on Postgres")
	}
	slow := config.Config{SweepInterval: time.Hour, LeaseTTL: time.Hour, PollInterval: time.Hour}
	a, b := newServerOn(t, db, slow, command.AppOptions{}), newServerOn(t, db.Another(t), slow, command.AppOptions{})
	for n := 0; n < 2; time.Sleep(5 * time.Millisecond) {
		db.Row(t, []any{&n}, `SELECT count(*) FROM pg_stat_activity WHERE application_name = 'botcore_' || md5(current_schema()) || '/listen' AND query ILIKE 'LISTEN%'`)
	}
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	req := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "gone", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "echo", Version: "1"}}})
	req.Header().Set("Authorization", "Bearer "+token)
	stream, err := a.runtime.Work(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	thread := a.thread(t.Context(), t, "acme")
	turn := a.submit(t.Context(), t, thread, "go")
	for stream.Receive() && stream.Msg().GetOffer() == nil {
	}
	if stream.Msg().GetOffer().GetTurnId() != turn {
		t.Fatalf("no offer came: %v", stream.Err())
	}
	caps := &botcorev1.Capabilities{}
	work := b.workWith(t, "next", 2, caps)
	// Once it has a turn, it is connected, and looks no more for what waits.
	other := b.submit(t.Context(), t, b.thread(t.Context(), t, "acme"), "go")
	if got := b.assigned(t, work, caps); got.GetTurn().GetId() != other {
		t.Fatalf("got %v; want the other thread's turn", got)
	}
	leave()
	if got := b.assigned(t, work, caps); got.GetTurn().GetId() != turn || got.GetTurn().GetAttempt() != 1 {
		t.Fatalf("got %v; want the first attempt of the turn", got)
	}
}

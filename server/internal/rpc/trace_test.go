package rpc_test

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"connectrpc.com/connect/v2"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// secret is in everything that a caller or a runtime sends in these tests.
const secret = "zq-secret"

// exported is what several instances recorded.
type exported struct {
	*testing.T
	of []*tracetest.SpanRecorder
}

func (e *exported) options() command.AppOptions {
	r := tracetest.NewSpanRecorder()
	e.of = append(e.of, r)
	return command.AppOptions{TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(r))}
}

func (e *exported) all() (out []sdktrace.ReadOnlySpan) {
	for _, r := range e.of {
		out = append(out, r.Ended()...)
	}
	slices.SortStableFunc(out, func(a, b sdktrace.ReadOnlySpan) int { return a.EndTime().Compare(b.EndTime()) })
	return out
}

func attr(s sdktrace.ReadOnlySpan, key string) string {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value.Emit()
		}
	}
	return ""
}

// told is a turn's trace in short: the name of each span with what it says, in the
// order in which they ended.
func (e *exported) told(turn string) (out []string) {
	for _, s := range e.all() {
		if attr(s, "botcore.turn.id") != turn || s.Name() == "submit" || strings.HasPrefix(s.Name(), "outbox") {
			continue
		}
		line := s.Name()
		for _, k := range []string{"botcore.step.kind", "botcore.step.effect", "botcore.status", "botcore.outcome", "error.type"} {
			if v := attr(s, k); v != "" {
				line += " " + v
			}
		}
		if n := attr(s, "botcore.attempt"); n != "" {
			line += " #" + n
		}
		out = append(out, line)
	}
	return out
}

// until waits for the span that says this: some are recorded a moment after the
// answer to the call.
func (e *exported) until(turn, line string) {
	e.Helper()
	defer func() {
		if e.Failed() {
			e.Logf("the turn has the spans %q", e.told(turn))
		}
	}()
	await.Until(e, fmt.Sprintf("the turn's span %q", line), func() bool { return slices.Contains(e.told(turn), line) })
}

// background are the spans of what an instance does for itself, each in a trace of its own.
var background = []string{"inbox.move", "outbox.send", "sweep", "feed.read", "feed.catchup", "bus.wake"}

// check looks at each span: all but the first of a turn are below that one, which can
// be at another instance, and none says anything that it may not.
func (e *exported) check(callers ...string) {
	e.Helper()
	// None stays open, although the turns took a while.
	open := func() (names []string) {
		for _, r := range e.of {
			for _, s := range r.Started() {
				if s.EndTime().IsZero() && !slices.Contains(background, s.Name()) {
					names = append(names, s.Name())
				}
			}
		}
		return names
	}
	defer func() {
		if names := open(); len(names) > 0 {
			e.Logf("these spans are open: %q", names)
		}
	}()
	await.Until(e, "all spans to be ended", func() bool { return len(open()) == 0 })
	first := map[string]sdktrace.ReadOnlySpan{} // of each trace
	for _, s := range e.all() {
		if s.Name() != "submit" {
			continue
		}
		id := s.SpanContext().TraceID().String()
		if first[id] != nil {
			e.Errorf("the trace %s has two first spans", id)
		}
		first[id] = s
		if p := s.Parent(); p.IsValid() && !slices.Contains(callers, p.SpanID().String()) {
			e.Errorf("a submit is below %v, which nobody made", p)
		}
	}
	for _, s := range e.all() {
		if !slices.Contains(telemetry.SpanNames(), s.Name()) {
			e.Errorf("nobody knows of the span %q", s.Name())
		}
		if stub := fmt.Sprintf("%+v", tracetest.SpanStubFromReadOnlySpan(s)); strings.Contains(stub, secret) || strings.Contains(stub, token) {
			e.Errorf("a span has what it must not have: %s", stub)
		}
		for _, kv := range s.Attributes() {
			if !slices.Contains(telemetry.AttrKeys(), string(kv.Key)) {
				e.Errorf("%s has the attribute %s", s.Name(), kv.Key)
			}
			// A name of a tenant, a runtime or a runner is an identifier.
			text := kv.Value.Emit()
			if prefix, is := map[string]string{"botcore.tenant.id": "t_", "botcore.runtime.id": "r_", "botcore.runner.id": "rn_"}[string(kv.Key)]; is {
				if !regexp.MustCompile("^" + prefix + "[a-z2-7]{12}$").MatchString(text) {
					e.Errorf("%s has the %s %q", s.Name(), kv.Key, text)
				}
			} else if regexp.MustCompile(`acme|echo|nobodys|\bw[12]?\b`).MatchString(text) {
				e.Errorf("%s has the name %q as %s", s.Name(), text, kv.Key)
			}
		}
		if s.EndTime().Before(s.StartTime()) {
			e.Errorf("%s ends before it begins", s.Name())
		}
		if s.Name() == "submit" {
			continue
		}
		if slices.Contains(background, s.Name()) {
			if s.Parent().IsValid() {
				e.Errorf("%s is below %v", s.Name(), s.Parent())
			}
			continue
		}
		if of := first[s.SpanContext().TraceID().String()]; of == nil || s.Parent().SpanID() != of.SpanContext().SpanID() {
			e.Errorf("%s is an orphan below %v", s.Name(), s.Parent())
		}
	}
}

// step begins a step and says what came of it.
func (s *server) step(ctx context.Context, t *testing.T, a *botcorev1.Assignment, req *botcorev1.BeginStepRequest) *botcorev1.BeginStepResponse {
	t.Helper()
	req.Lease, req.TurnId = a.GetLease(), a.GetTurn().GetId()
	res, err := s.runtime.BeginStep(traced(ctx, callersTrace, runnersSpan), req)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func effect(key string, e botcorev1.Effect) *botcorev1.BeginStepRequest {
	return &botcorev1.BeginStepRequest{Key: key, Step: &botcorev1.BeginStepRequest_Effect{Effect: e}}
}

// A turn runs a few steps, starts a child, waits for an answer, loses its runner and
// ends at another instance. All of that is one trace.
func TestTraceOfATurn(t *testing.T) {
	db := dbtest.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	e := &exported{T: t}
	cfg := config.Config{LeaseTTL: 2 * time.Second, TraceBackground: 1}
	jobs := make(sentJobs, 10)
	o := e.options()
	o.Bridges = []command.BridgeOptions{{Bridge: jobs, Send: []string{"mail"}}}
	a, b := newServerOn(t, db, cfg, o), (*server)(nil)
	caps := &botcorev1.Capabilities{Replay: true, Park: true, Steer: true}
	work := a.work(t, "w1", caps)
	quoted := []byte(`"` + secret + `"`)

	a.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: under("acme")})
	turn := a.submitWith(ctx, t, a.newThread(t), callersTrace)
	at := a.assigned(t, work, caps)
	thread := at.GetThread().GetId()
	a.step(ctx, t, at, effect(secret+"once", botcorev1.Effect_EFFECT_ONCE))
	for _, tc := range []struct {
		key    string
		result *botcorev1.StepResult
	}{
		{"good", &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: quoted}}},
		{"bad", &botcorev1.StepResult{Result: &botcorev1.StepResult_Error{Error: &botcorev1.StepError{Message: secret}}}},
	} {
		a.step(ctx, t, at, effect(secret+tc.key, botcorev1.Effect_EFFECT_PURE))
		if tc.key == "good" {
			text := &botcorev1.StreamTextRequest{Lease: at.GetLease(), TurnId: turn, StepKey: secret + "good", Text: secret}
			call(t, a.runtime.StreamText, text)
			call(t, a.runtime.StreamText, text) // a repeat, which stores nothing
		}
		commit := &botcorev1.CommitStepRequest{Lease: at.GetLease(), TurnId: turn, Key: secret + tc.key, Result: tc.result,
			Events: []*botcorev1.NewEvent{{Type: "tool.result", Data: quoted}}, Refs: map[string]string{secret: secret},
			Outbox: []*botcorev1.OutboxJob{{Queue: "mail", Kind: secret, Data: quoted}}}
		call(t, a.runtime.CommitStep, commit)
		call(t, a.runtime.CommitStep, commit)
	}
	a.step(ctx, t, at, &botcorev1.BeginStepRequest{Key: secret + "child", Step: &botcorev1.BeginStepRequest_Spawn{
		Spawn: &botcorev1.SpawnSpec{Runtime: "echo", Input: said(secret), Refs: map[string]string{secret: secret}}}})
	child := a.assigned(t, work, caps)
	call(t, a.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: child.GetLease(), TurnId: child.GetTurn().GetId(),
		Status: botcorev1.TurnStatus_TURN_STATUS_DONE, Result: quoted})
	join := &botcorev1.BeginStepRequest{Key: secret + "join", Step: &botcorev1.BeginStepRequest_Join{
		Join: &botcorev1.JoinSpec{ThreadIds: []string{child.GetThread().GetId()}}}}
	a.step(ctx, t, at, join)
	ask := &botcorev1.BeginStepRequest{Key: secret + "ask", Step: &botcorev1.BeginStepRequest_Ask{Ask: &botcorev1.AskSpec{Question: quoted}}}
	if a.step(ctx, t, at, ask).GetParked() == nil {
		t.Fatal("the turn isn't parked")
	}
	if _, err := a.client.Answer(traced(ctx, callersTrace, callersSpan), &botcorev1.AnswerRequest{ThreadId: thread, TurnId: turn, Key: secret + "ask", Answer: quoted}); err != nil {
		t.Fatal(err)
	}
	at = a.assigned(t, work, caps)
	a.step(ctx, t, at, ask)
	resumed := at.GetTurn().GetAttempt()

	// Its runner is not heard of again, and another instance has one.
	b = newServerOn(t, db.Another(t), cfg, e.options())
	elsewhere := b.work(t, "w2", caps)
	at = b.assigned(t, elsewhere, caps)
	if at.GetTurn().GetId() != turn || at.GetTurn().GetAttempt() != resumed+1 {
		t.Fatalf("got %v; want the next attempt of the turn", at.GetTurn())
	}
	if b.step(ctx, t, at, effect(secret+"once", botcorev1.Effect_EFFECT_ONCE)).GetUnknown() == nil {
		t.Error("the step isn't unknown")
	}
	b.step(ctx, t, at, effect(secret+"good", botcorev1.Effect_EFFECT_PURE))
	if sent := call(t, b.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said(secret), Mode: botcorev1.SubmitMode_SUBMIT_MODE_STEER}); !sent.GetSteered() {
		t.Error("the input didn't go to the turn")
	}
	b.step(ctx, t, at, &botcorev1.BeginStepRequest{Key: secret + "steer", Step: &botcorev1.BeginStepRequest_Steer{Steer: &botcorev1.SteerSpec{}}})
	call(t, b.client.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TurnId{TurnId: turn}})
	end := &botcorev1.EndTurnRequest{Lease: at.GetLease(), TurnId: turn, Status: botcorev1.TurnStatus_TURN_STATUS_FAILED, Error: secret}
	call(t, b.runtime.EndTurn, end)
	call(t, b.runtime.EndTurn, end)

	n := func(more int32) string { return fmt.Sprint(" #", resumed+more) }
	want := []string{
		"queue", "offer claimed", "start started #1",
		"step.begin step once run #1",
		"step.begin step pure run #1", "step.text #1", "step.commit step pure done #1",
		"step.begin step pure run #1", "step.commit step pure failed failed #1",
		"step.begin spawn done done #1", "step.begin join done done #1", "step.begin ask parked #1", "answer",
		"offer claimed", "start resumed" + n(0), "step.begin ask done done #1",
		"offer claimed", "start taken_over" + n(1),
		"step.begin step once unknown outcome_unknown #1", "step.begin step pure done stored #1",
		"steer", "step.begin steer done done #1", "cancel", "end failed failed" + n(1),
	}
	e.until(turn, want[len(want)-1])
	e.until(child.GetTurn().GetId(), "end done #1")
	got := e.told(turn)
	// The offers are recorded by the look, at the same time as the runner accepts. So
	// their order says nothing.
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("the trace has\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := e.told(child.GetTurn().GetId()); len(got) != 4 {
		t.Errorf("the child's trace has %q", got)
	}
	e.check(callersSpan)

	var childs string
	background := map[string]bool{}
	for _, s := range e.all() {
		trace := s.SpanContext().TraceID().String()
		linked := slices.ContainsFunc(s.Links(), func(l sdktrace.Link) bool { return l.SpanContext.SpanID().String() == runnersSpan })
		switch id := attr(s, "botcore.turn.id"); {
		case id == turn && s.Name() == "submit" && attr(s, "botcore.submit.mode") == "steer":
			// This is a trace of its own, and the turn's leads to it.
			if steer := s.SpanContext().SpanID(); !slices.ContainsFunc(e.all(), func(s sdktrace.ReadOnlySpan) bool {
				return s.Name() == "steer" && len(s.Links()) == 1 && s.Links()[0].SpanContext.SpanID() == steer
			}) {
				t.Error("nothing leads to the submit that was steer")
			}
		case id == turn && s.Name() != "outbox.send":
			if trace != callersTrace {
				t.Errorf("%s of the turn is in the trace %s", s.Name(), trace)
			}
			if s.Name() == "step.begin" && !linked {
				t.Errorf("a step has the links %v; want one to the runner's span", s.Links())
			}
		case id == child.GetTurn().GetId():
			childs = trace
		}
		switch s.Name() {
		case "submit":
			if attr(s, "botcore.tenant.id") != at.GetTurn().GetTenantId() {
				t.Errorf("a submit is of the tenant %q; the runner got %q", attr(s, "botcore.tenant.id"), at.GetTurn().GetTenantId())
			}
			if s.Parent().IsValid() != (trace == callersTrace) {
				t.Errorf("a submit in the trace %s has the parent %v", trace, s.Parent())
			}
		case "step.commit":
			if n := attr(s, "botcore.events.count"); n == "" || attr(s, "botcore.events.bytes") == "" {
				t.Errorf("a commit has %v; want how many events and how large", s.Attributes())
			}
		case "start":
			if attr(s, "botcore.runner.id") == "" || attr(s, "botcore.runtime.id") != at.GetTurn().GetRuntimeId() {
				t.Errorf("a start is of the runtime %q, on %q; the runner got %q", attr(s, "botcore.runtime.id"), attr(s, "botcore.runner.id"), at.GetTurn().GetRuntimeId())
			}
			if took := attr(s, "botcore.outcome") == "taken_over"; took != (len(s.Events()) == 1) {
				t.Errorf("a start that is %v has the events %v", s.Attributes(), s.Events())
			}
		}
		background[s.Name()] = true
	}
	if childs == "" || childs == callersTrace {
		t.Errorf("the child is in the trace %q", childs)
	}
	// The step that made the child leads to its trace, and that one leads back.
	forth, back := false, false
	for _, s := range e.all() {
		for _, l := range s.Links() {
			forth = forth || attr(s, "botcore.step.kind") == "spawn" && l.SpanContext.TraceID().String() == childs
			back = back || s.Name() == "submit" && s.SpanContext().TraceID().String() == childs && l.SpanContext.SpanID().String() == runnersSpan
		}
	}
	if !forth || !back {
		t.Errorf("links from the spawn to the child: %v, and back: %v", forth, back)
	}
	for _, name := range []string{"sweep", "outbox.send", "feed.read"} {
		if !background[name] {
			t.Errorf("there is no span for the work %q", name)
		}
	}
}

// submitWith is submitTraced with input that must stay secret.
func (s *server) submitWith(ctx context.Context, t *testing.T, thread, trace string) string {
	t.Helper()
	res, err := s.client.Submit(traced(ctx, trace, callersSpan), &botcorev1.SubmitRequest{ThreadId: thread, Input: said(secret), Key: secret})
	if err != nil {
		t.Fatal(err)
	}
	return res.GetTurnId()
}

// A parent that can't park hears of its child in a turn of its own, which goes on in
// the child's trace. A start that was undone is in the trace too, and one that nobody
// ever starts ends there.
func TestTraceOfOtherTurns(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	e := &exported{T: t}
	s := newServer(t, config.Config{}, e.options())
	caps := &botcorev1.Capabilities{Replay: true}
	work := s.work(t, "w", caps)
	turn := s.submitWith(ctx, t, s.newThread(t), "")
	parent := s.assigned(t, work, caps)
	call(t, s.runtime.SaveRefs, &botcorev1.SaveRefsRequest{Lease: parent.GetLease(), UnstartedTurnId: turn, Release: true, Refs: map[string]string{secret: secret}})
	parent = s.assigned(t, work, caps)
	spawned := s.step(ctx, t, parent, &botcorev1.BeginStepRequest{Key: "c", Step: &botcorev1.BeginStepRequest_Spawn{
		Spawn: &botcorev1.SpawnSpec{Runtime: "echo", Input: said(secret)}}})
	if spawned.GetDone() == nil {
		t.Fatalf("got %v", spawned)
	}
	child := s.assigned(t, work, caps)
	done := botcorev1.TurnStatus_TURN_STATUS_DONE
	call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: child.GetLease(), TurnId: child.GetTurn().GetId(), Status: done, Result: []byte(`"` + secret + `"`)})
	offer := call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: parent.GetLease(), TurnId: turn, Status: done}).GetOffer()
	if offer == nil {
		t.Fatal("the parent doesn't hear of its child")
	}
	news := s.accept(t, offer, caps)
	call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: news.GetLease(), TurnId: news.GetTurn().GetId(), Status: done})
	e.until(news.GetTurn().GetId(), "end done #1")
	if got, want := e.told(turn), "requeue #1"; !slices.Contains(got, want) {
		t.Errorf("the trace has %q; want %q", got, want)
	}

	nobodys := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "nobodys"}}).GetThreadId()
	unborn := s.submitWith(ctx, t, nobodys, callersTrace)
	call(t, s.client.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_ThreadId{ThreadId: nobodys}})
	e.until(unborn, "end cancelled")
	e.check(callersSpan)

	traces := map[string]string{}
	for _, s := range e.all() {
		if id := attr(s, "botcore.turn.id"); id != "" {
			traces[id] = s.SpanContext().TraceID().String()
		}
	}
	if of := traces[child.GetTurn().GetId()]; of == "" || of != traces[news.GetTurn().GetId()] || of == traces[turn] {
		t.Errorf("the child is in the trace %s, its news in %s, and the parent in %s", of, traces[news.GetTurn().GetId()], traces[turn])
	}
}

// A call that is refused can have any text where ids and names go. Its span has none.
func TestSpansOfRefusedCalls(t *testing.T) {
	ctx := t.Context()
	e := &exported{T: t}
	s := newServer(t, config.Config{}, e.options())
	thread := s.newThread(t)
	long := strings.Repeat(secret, 1000) + "\n"
	for _, id := range []string{secret, long, "00000000-0000-0000-0000-000000000000"} {
		if _, err := s.client.Submit(traced(ctx, callersTrace, callersSpan), &botcorev1.SubmitRequest{ThreadId: id, Input: said("x")}); err == nil {
			t.Errorf("a submit to the thread %.20q got through", id)
		}
	}
	if _, err := s.client.ListThreads(traced(ctx, callersTrace, callersSpan), &botcorev1.ListThreadsRequest{Under: &botcorev1.ScopePath{Tiers: []string{long}}, Runtime: secret}); err == nil {
		t.Error("a list of no scope got through")
	}
	// The server's own sweep ends a span now and then, which is none of these.
	spans := slices.DeleteFunc(e.all(), func(s sdktrace.ReadOnlySpan) bool { return s.Name() != "submit" })
	if len(spans) != 2 { // the long id is refused before that
		t.Errorf("%d spans; want one for each submit that got to the store", len(spans))
	}
	for _, span := range spans {
		if got := attr(span, "botcore.thread.id"); got != "" || attr(span, "error.type") == "" {
			t.Errorf("the span of a submit that was refused has the thread %.40q and the error %q", got, attr(span, "error.type"))
		}
		if stub := fmt.Sprintf("%+v", tracetest.SpanStubFromReadOnlySpan(span)); strings.Contains(stub, secret) {
			t.Errorf("a span has what a refused call sent: %.500s", stub)
		}
	}
	turn := s.submitWith(ctx, t, thread, callersTrace)
	got := slices.DeleteFunc(e.all(), func(s sdktrace.ReadOnlySpan) bool { return s.Name() != "submit" })
	if attr(got[len(got)-1], "botcore.thread.id") != thread || attr(got[len(got)-1], "botcore.turn.id") != turn {
		t.Errorf("the span of a submit doesn't name the thread and the turn")
	}
}

// A caller whose trace is not recorded has decided that for the turn.
func TestTraceThatIsNotSampled(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	e := &exported{T: t}
	s := newServer(t, config.Config{}, e.options())
	caps := &botcorev1.Capabilities{Replay: true}
	work := s.work(t, "w", caps)
	unsampled := traced(ctx, callersTrace, callersSpan)
	info, _ := connect.CallInfoForClientContext(unsampled)
	info.RequestHeader().Set("traceparent", "00-"+callersTrace+"-"+callersSpan+"-00")
	if _, err := s.client.Submit(unsampled, &botcorev1.SubmitRequest{ThreadId: s.newThread(t), Input: said("x")}); err != nil {
		t.Fatal(err)
	}
	a := s.assigned(t, work, caps)
	if got := a.GetTurn().GetTrace().GetTraceparent(); !strings.HasPrefix(got, "00-"+callersTrace) || !strings.HasSuffix(got, "-00") {
		t.Errorf("the runner gets %q", got)
	}
	s.step(ctx, t, a, effect("s", botcorev1.Effect_EFFECT_PURE))
	call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: a.GetTurn().GetId(), Status: botcorev1.TurnStatus_TURN_STATUS_DONE})
	s.stop() // so that every span has ended
	for _, span := range e.all() {
		linked := slices.ContainsFunc(span.Links(), func(l sdktrace.Link) bool { return l.SpanContext.TraceID().String() == callersTrace })
		if linked || span.SpanContext().TraceID().String() == callersTrace || attr(span, "botcore.turn.id") != "" || attr(span, "botcore.thread.id") != "" ||
			!slices.Contains(background, span.Name()) {
			t.Errorf("there is a span %s in the trace %s, for what is not sampled: %v", span.Name(), span.SpanContext().TraceID(), span.Attributes())
		}
	}
}

// stuck is a collector that never answers.
type stuck struct{ asked chan struct{} }

func (s stuck) ExportSpans(ctx context.Context, _ []sdktrace.ReadOnlySpan) error {
	select {
	case s.asked <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}

func (stuck) Shutdown(context.Context) error { return nil }

// Turns run as ever while the collector hangs and there is no room for more spans.
func TestTraceWithoutACollector(t *testing.T) {
	to := stuck{asked: make(chan struct{}, 1)}
	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(to, sdktrace.WithMaxQueueSize(1), sdktrace.WithMaxExportBatchSize(1), sdktrace.WithBatchTimeout(time.Millisecond)))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		defer cancel()
		_ = provider.Shutdown(ctx) // it can't send what it has
	})
	s := newServer(t, config.Config{TraceBackground: 1}, command.AppOptions{TracerProvider: provider})
	caps := &botcorev1.Capabilities{Replay: true}
	work := s.workWith(t, "w", 100, caps) // it keeps all threads
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	// The exporter gives up on a batch after 30 seconds, which is longer than this.
	for i := range 20 {
		turn := s.submitWith(ctx, t, s.newThread(t), callersTrace)
		a := s.assigned(t, work, caps)
		s.step(ctx, t, a, effect("s", botcorev1.Effect_EFFECT_PURE))
		call(t, s.runtime.CommitStep, &botcorev1.CommitStepRequest{Lease: a.GetLease(), TurnId: turn, Key: "s",
			Result: &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: []byte(`1`)}}})
		call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: turn, Status: botcorev1.TurnStatus_TURN_STATUS_DONE})
		if i == 0 {
			select {
			case <-to.asked:
			case <-ctx.Done():
				t.Fatal("nobody asked the collector")
			}
		}
	}
}

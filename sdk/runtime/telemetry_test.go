package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// Ids of the form that botcore's have. A span has no others.
var threadID, turnID = wiretest.ThreadID(1), wiretest.TurnID(1)

// The identifiers of the names that the turns' thread has.
const tenantID, runtimeID = "t_90210012142c0334", "r_7ed847a4b7b754c2"

// traced has the spans of a turn below the one stored with it.
func traced(attempt int) wire.Assignment {
	a := assignment(turnID, longTTL)
	a.Lease.Thread, a.Thread.ID = threadID, threadID
	a.Thread.Scope = core.Scope{"acme", "eng"}
	a.Turn.TenantID, a.Turn.RuntimeID = tenantID, runtimeID
	a.Turn.Attempt, a.Turn.Trace = attempt, wire.TraceContext{Parent: wiretest.Remote, State: "vendor=1"}
	return a
}

// observe runs fn as one turn, on a runner that records into tel.
func observe(t *testing.T, tel *wiretest.Telemetry, hooks wiretest.Hooks, a wire.Assignment, fn func(ctx context.Context, t runtime.Turn) error) *wiretest.Server {
	t.Helper()
	s := wiretest.New(t, hooks)
	ag := &agent{run: fn}
	// The span that the program starts the runner in has nothing to do with turns.
	stop := start(t, s, ag, func(c *runtime.Config) { c.TracerProvider, c.MeterProvider = tel, tel.Meters() })
	s.Assign(a)
	wiretest.Wait(t, "the instance to close", func() bool { return ag.closed.Load() == 1 })
	stop()
	for _, sp := range tel.Spans() {
		if !sp.Ended {
			t.Errorf("the span %s never ended", sp.Name)
		}
	}
	return s
}

func one(t *testing.T, tel *wiretest.Telemetry, name string) wiretest.Span {
	t.Helper()
	found := tel.Spans(name)
	if len(found) != 1 {
		t.Fatalf("there are %d spans %q: %+v", len(found), name, tel.Spans())
	}
	return found[0]
}

func TestSpansOfATurn(t *testing.T) {
	tel := &wiretest.Telemetry{}
	hooks := wiretest.Hooks{Begin: func(b wire.Begin) (wire.Outcome, error) {
		switch {
		case b.Ask != nil:
			return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: []byte(`"blue"`)}}, nil
		case b.Spawn != nil:
			return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: []byte(`{"thread_id":"child"}`)}}, nil
		case b.Join != nil:
			return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: []byte(`[]`)}}, nil
		case b.Steer:
			return wire.Outcome{Decision: wire.Done}, nil
		case b.Key == "old":
			return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: []byte(`1`)}}, nil
		}
		return wire.Outcome{Decision: wire.Run, Attempt: 3}, nil
	}}
	var inTurn, inStep trace.SpanContext
	s := observe(t, tel, hooks, traced(2), func(ctx context.Context, tn runtime.Turn) error {
		inTurn = trace.SpanContextFromContext(ctx)
		if _, err := tn.Step(ctx, "work", runtime.Once, func(ctx context.Context, s *runtime.Step) (any, error) {
			inStep = trace.SpanContextFromContext(ctx)
			s.Text("some text")
			return nil, nil
		}); err != nil {
			return err
		}
		// A context without a span, and one with a span from elsewhere.
		if _, err := tn.Step(context.Background(), "old", runtime.Pure, nil); err != nil {
			return err
		}
		foreign, _ := tel.Tracer("").Start(context.Background(), "foreign")
		if _, err := tn.Ask(foreign, "ask", runtime.Question{}); err != nil {
			return err
		}
		trace.SpanFromContext(foreign).End()
		// A span that the runtime began below the turn's.
		loop, span := tel.Tracer("").Start(ctx, "loop")
		defer span.End()
		if _, err := tn.Spawn(loop, "spawn", runtime.Child{Runtime: "agent"}); err != nil {
			return err
		}
		if _, err := tn.Join(ctx, "child"); err != nil {
			return err
		}
		if _, err := tn.Steer(ctx, "steer"); err != nil {
			return err
		}
		for _, err := range tn.History(ctx, 0) {
			if err != nil {
				return err
			}
		}
		return nil
	})
	equal(t, "ends", s.Ends(), []wire.End{{Turn: turnID, Status: wire.TurnDone}})

	turn := one(t, tel, "turn")
	if turn.Parent.TraceID().String() != wiretest.RemoteTrace || turn.Parent.SpanID().String() != "0102030405060708" || turn.Context.TraceState().String() != "vendor=1" {
		t.Errorf("the turn's parent is %+v", turn.Parent)
	}
	equal(t, "attributes of the turn", turn.Attrs, map[string]any{
		"botcore.thread.id": string(threadID), "botcore.turn.id": string(turnID), "botcore.tenant.id": tenantID, "botcore.runtime.id": runtimeID,
		"botcore.attempt": int64(2), "botcore.status": "done",
	})
	if !inTurn.Equal(turn.Context) {
		t.Error("the turn's span is not in the context of RunTurn")
	}
	steps := tel.Spans("step")
	if len(steps) != 2 {
		t.Fatalf("there are %d steps", len(steps))
	}
	equal(t, "attributes of a step", steps[0].Attrs, map[string]any{
		"botcore.thread.id": string(threadID), "botcore.turn.id": string(turnID), "botcore.tenant.id": tenantID, "botcore.runtime.id": runtimeID,
		"botcore.step.effect": "once", "botcore.attempt": int64(3), "botcore.status": "done",
	})
	equal(t, "attributes of a replayed step", steps[1].Attrs, map[string]any{
		"botcore.thread.id": string(threadID), "botcore.turn.id": string(turnID), "botcore.tenant.id": tenantID, "botcore.runtime.id": runtimeID,
		"botcore.step.effect": "pure", "botcore.status": "replayed",
	})
	if !inStep.Equal(steps[0].Context) {
		t.Error("the step's span is not in the context of its function")
	}
	spawn, loop := one(t, tel, "spawn"), one(t, tel, "loop")
	for _, sp := range append(steps, one(t, tel, "ask"), one(t, tel, "join"), one(t, tel, "steer"), loop) {
		if !sp.Parent.Equal(turn.Context) {
			t.Errorf("%s is not below the turn", sp.Name)
		}
		if sp.Name != "loop" && (sp.Attrs["botcore.tenant.id"] != tenantID || sp.Attrs["botcore.runtime.id"] != runtimeID) {
			t.Errorf("%s has %v", sp.Name, sp.Attrs)
		}
	}
	if !spawn.Parent.Equal(loop.Context) {
		t.Error("the spawn is not below the span that the runtime began")
	}

	// Every call says which span it is for.
	equal(t, "BeginStep", s.Parents("BeginStep"), []string{steps[0].Traceparent(), steps[1].Traceparent(), one(t, tel, "ask").Traceparent(),
		spawn.Traceparent(), one(t, tel, "join").Traceparent(), one(t, tel, "steer").Traceparent()})
	equal(t, "CommitStep", s.Parents("CommitStep"), []string{steps[0].Traceparent()})
	for _, p := range s.Parents("StreamText") {
		equal(t, "StreamText", p, steps[0].Traceparent())
	}
	if len(s.Parents("StreamText")) == 0 {
		t.Error("no text was sent")
	}
	equal(t, "EndTurn", s.Parents("EndTurn"), []string{turn.Traceparent()})
	equal(t, "ListEvents", s.Parents("ListEvents"), []string{turn.Traceparent()})
	for _, method := range []string{"Work", "AcceptTurn", "SaveRefs"} {
		for _, p := range s.Parents(method) {
			equal(t, method, p, "")
		}
	}
	equal(t, "metrics", tel.Totals(), map[string]int64{
		"botcore_sdk_threads_held": 0, "botcore_sdk_threads_max": 0, "botcore_sdk_turns_total{runtime_id=" + runtimeID + ",status=done}": 1,
	})
}

const secret = "tr0ub4dor"

// What becomes of turns and steps, and that no span has the text of an error.
func TestSpansSayWhatBecameOfThem(t *testing.T) {
	decide := func(d wire.Decision) func(wire.Begin) (wire.Outcome, error) {
		return func(wire.Begin) (wire.Outcome, error) { return wire.Outcome{Decision: d}, nil }
	}
	step := func(fn runtime.StepFunc) func(context.Context, runtime.Turn) error {
		return func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "step", runtime.Once, fn)
			return err
		}
	}
	fine := func(context.Context, *runtime.Step) (any, error) { return 1, nil }
	for name, c := range map[string]struct {
		hooks                 wiretest.Hooks
		run                   func(context.Context, runtime.Turn) error
		turn, turnErr         string
		step, stepErr, detail string
	}{
		"failed": {run: step(func(context.Context, *runtime.Step) (any, error) { return nil, errors.New(secret) }),
			turn: "failed", turnErr: "other", step: "failed", stepErr: "other"},
		"a code of the runtime's own": {run: step(func(context.Context, *runtime.Step) (any, error) { return nil, &core.Error{Code: secret} }),
			turn: "failed", turnErr: "other", step: "failed", stepErr: "other"},
		"panic": {run: step(func(context.Context, *runtime.Step) (any, error) { panic(secret) }),
			turn: "failed", turnErr: "other", step: "failed", stepErr: "other"},
		"parked": {hooks: wiretest.Hooks{Begin: decide(wire.Parked)}, run: step(fine), turn: "parked", step: "parked"},
		"unknown": {hooks: wiretest.Hooks{Begin: decide(wire.Unknown)}, run: step(fine),
			turn: "failed", turnErr: "outcome_unknown", step: "unknown", stepErr: "outcome_unknown"},
		"lost": {hooks: wiretest.Hooks{Commit: func(wire.Commit) error { return core.ErrLeaseLost }}, run: step(fine),
			turn: "lost", turnErr: "lease_lost", step: "lost", stepErr: "lease_lost"},
		"the end is refused": {hooks: wiretest.Hooks{End: func(wire.End) (*wire.Assignment, error) { return nil, core.ErrDenied }}, run: step(fine),
			turn: "unknown", turnErr: "denied", step: "done"},
		"the end comes too late": {hooks: wiretest.Hooks{End: func(wire.End) (*wire.Assignment, error) { return nil, core.ErrLeaseLost }}, run: step(fine),
			turn: "lost", turnErr: "lease_lost", step: "done"},
	} {
		t.Run(name, func(t *testing.T) {
			tel := &wiretest.Telemetry{}
			observe(t, tel, c.hooks, traced(1), c.run)
			turn, step := one(t, tel, "turn"), one(t, tel, "step")
			equal(t, "turn", []any{turn.Attrs["botcore.status"], turn.Error}, []any{c.turn, c.turnErr})
			equal(t, "step", []any{step.Attrs["botcore.status"], step.Error}, []any{c.step, c.stepErr})
			if all := fmt.Sprintf("%+v %v", tel.Spans(), tel.Totals()); strings.Contains(all, secret) {
				t.Errorf("the telemetry has the text of an error: %s", all)
			}
			if tel.Totals()["botcore_sdk_turns_total{runtime_id="+runtimeID+",status="+c.turn+"}"] != 1 {
				t.Errorf("the turn is not counted as %s: %v", c.turn, tel.Totals())
			}
		})
	}
}

func TestSpansOfATurnThatIsCancelledOrStopped(t *testing.T) {
	for name, stop := range map[string]func(*wiretest.Server, func()){
		"cancelled": func(s *wiretest.Server, _ func()) { s.Cancel(threadID, turnID) },
		"stopped":   func(_ *wiretest.Server, stop func()) { stop() },
	} {
		t.Run(name, func(t *testing.T) {
			tel, s, running := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{}), make(chan struct{})
			ag := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
				_, err := tn.Step(ctx, "step", runtime.Pure, func(ctx context.Context, _ *runtime.Step) (any, error) {
					close(running)
					<-ctx.Done()
					return nil, ctx.Err()
				})
				return err
			}}
			end := start(t, s, ag, func(c *runtime.Config) { c.TracerProvider = tel })
			s.Assign(traced(1))
			<-running
			stop(s, end)
			wiretest.Wait(t, "the instance to close", func() bool { return ag.closed.Load() == 1 })
			for _, sp := range tel.Spans() {
				if sp.Attrs["botcore.status"] != name || sp.Error != "" || !sp.Ended {
					t.Errorf("%s: %+v", sp.Name, sp)
				}
			}
			end()
		})
	}
}

// Without a stored span, the turn's is the first of a trace. Each run is one then.
func TestTurnWithoutATraceBeginsOne(t *testing.T) {
	tel := &wiretest.Telemetry{}
	observe(t, tel, wiretest.Hooks{}, assignment("turn", longTTL), func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "step", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return nil, nil })
		return err
	})
	turn, step := one(t, tel, "turn"), one(t, tel, "step")
	if turn.Parent.IsValid() || !step.Parent.Equal(turn.Context) {
		t.Errorf("turn below %v, step below %v", turn.Parent, step.Parent)
	}
}

// Without a tracer the stored trace is only passed on, and without that either
// nothing is.
func TestTraceIsPassedOnWithoutATracer(t *testing.T) {
	for _, a := range []wire.Assignment{traced(1), assignment("turn", longTTL)} {
		s := wiretest.New(t, wiretest.Hooks{})
		var in trace.SpanContext
		ag := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "step", runtime.Pure, func(ctx context.Context, _ *runtime.Step) (any, error) {
				in = trace.SpanContextFromContext(ctx)
				return nil, nil
			})
			return err
		}}
		stop := start(t, s, ag)
		s.Assign(a)
		wiretest.Wait(t, "the instance to close", func() bool { return ag.closed.Load() == 1 })
		stop()
		for _, method := range []string{"BeginStep", "CommitStep", "EndTurn"} {
			equal(t, method, s.Parents(method), []string{a.Turn.Trace.Parent})
		}
		if in.IsValid() != (a.Turn.Trace.Parent != "") {
			t.Errorf("the step's context has %v", in)
		}
	}
}

func TestMetricsOfARunner(t *testing.T) {
	tel, s, running, end := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{}), make(chan struct{}), make(chan struct{})
	ag := &agent{run: func(context.Context, runtime.Turn) error { close(running); <-end; return nil }}
	stop := start(t, s, ag, func(c *runtime.Config) { c.MeterProvider = tel.Meters() })
	s.Assign(assignment("turn", longTTL))
	<-running
	got := tel.Totals()
	if got["botcore_sdk_threads_held"] != 1 || got["botcore_sdk_threads_max"] != 3 {
		t.Errorf("while the turn runs: %v", got)
	}
	s.DropStream()
	wiretest.Wait(t, "the reconnect", func() bool { return tel.Totals()["botcore_sdk_reconnects_total"] == 1 })
	close(end)
	wiretest.Wait(t, "the instance to close", func() bool { return ag.closed.Load() == 1 })
	stop()
	got = tel.Totals()
	if got["botcore_sdk_threads_held"] != 0 || got["botcore_sdk_threads_max"] != 0 {
		t.Errorf("after it: %v", got)
	}
}

// The span that a program runs the runner in belongs to none of its calls.
func TestSpanAroundRun(t *testing.T) {
	tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
	ag := &agent{run: func(context.Context, runtime.Turn) error { return nil }}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	ctx, _ = tel.Tracer("").Start(ctx, "program")
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx, runtime.Config{URL: s.URL, Runtimes: []runtime.Runtime{ag}, IdleTimeout: -1, TracerProvider: tel})
	}()
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return ag.closed.Load() == 1 })
	cancel()
	<-done
	if one(t, tel, "turn").Parent.IsValid() {
		t.Error("the turn is below the program's span")
	}
	if got := slices.Concat(s.Parents("Work"), s.Parents("AcceptTurn"), s.Parents("SaveRefs")); slices.ContainsFunc(got, func(p string) bool { return p != "" }) {
		t.Errorf("calls went with a span: %v", got)
	}
}

// pausing is an agent whose instances give refs when they are paused.
type pausing struct{ agent }

func (a *pausing) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := a.agent.Open(ctx, th)
	return pausingSession{s}, err
}

type pausingSession struct{ runtime.Session }

func (pausingSession) Pause(context.Context) (map[string]string, error) {
	return map[string]string{"snap": "1"}, nil
}

// Whatever a provider does, the turns, what is stored of them, the slots and the
// work stream are as without it.
func TestProviderThatPanics(t *testing.T) {
	otel.SetTextMapPropagator(badPropagator{})
	defer otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	serve := func(t *testing.T, tel *wiretest.Telemetry) []any {
		s := wiretest.New(t, wiretest.Hooks{Begin: func(b wire.Begin) (wire.Outcome, error) {
			if b.Steer {
				return wire.Outcome{Decision: wire.Done}, nil
			}
			return wire.Outcome{Decision: wire.Run, Attempt: 1}, nil
		}})
		var ran atomic.Int32
		ag := &pausing{agent{run: func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "work", runtime.Once, func(_ context.Context, s *runtime.Step) (any, error) {
				ran.Add(1)
				s.SetRef("box", "b2")
				return 1, nil
			})
			if err != nil {
				return err
			}
			if _, err := tn.Steer(ctx, "steer"); err != nil {
				return err
			}
			if tn.ID() == "fails" {
				return errors.New("the runtime's own")
			}
			tn.SetResult("fine")
			return nil
		}}}
		stop := start(t, s, ag, func(c *runtime.Config) {
			if tel != nil {
				c.TracerProvider, c.MeterProvider = tel, tel.Meters()
			}
		})
		for i, turn := range []core.TurnID{"one", "fails", "two"} {
			a := assignment(turn, longTTL)
			a.Lease.Epoch, a.Turn.Trace = int64(i+1), wire.TraceContext{Parent: wiretest.Remote}
			if i == 2 {
				s.DropStream()
				wiretest.Wait(t, "the reconnect", func() bool { return s.Calls("Work") == 2 })
			}
			s.Assign(a)
			wiretest.Wait(t, "the thread to be given up", func() bool { return len(s.Saves()) == i+1 && ag.closed.Load() == int32(i+1) })
		}
		stop()
		return []any{ran.Load(), s.Begins(), s.Commits(), s.Ends(), s.Saves(), len(s.Accepts()), len(s.Hellos())}
	}
	want := serve(t, nil)
	if ends := want[3].([]wire.End); len(ends) != 3 || ends[0].Status != wire.TurnDone || ends[1].Error != "the runtime's own" {
		t.Fatalf("without a provider: %+v", ends)
	}
	for _, at := range wiretest.Hostile {
		t.Run(at, func(t *testing.T) {
			equal(t, "what came of it", fmt.Sprintf("%+v", serve(t, &wiretest.Telemetry{Panics: at})), fmt.Sprintf("%+v", want))
		})
	}
}

// badPropagator is a global one. The SDK has its own.
type badPropagator struct{ propagation.TraceContext }

func (badPropagator) Inject(context.Context, propagation.TextMapCarrier) { panic("bad propagator") }
func (badPropagator) Extract(context.Context, propagation.TextMapCarrier) context.Context {
	panic("bad propagator")
}

// A provider can take its time with a span that ends. By then what the span is about
// is stored.
func TestSpanEndsAfterTheWrite(t *testing.T) {
	var s *wiretest.Server
	stored := map[string]int{}
	tel := &wiretest.Telemetry{}
	tel.OnEnd = func(name string) {
		stored[name] = map[string]int{"step": s.Calls("CommitStep"), "turn": s.Calls("EndTurn")}[name]
	}
	s = wiretest.New(t, wiretest.Hooks{})
	ag := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "step", runtime.Once, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		return err
	}}
	stop := start(t, s, ag, func(c *runtime.Config) { c.TracerProvider = tel })
	s.Assign(traced(1))
	wiretest.Wait(t, "the instance to close", func() bool { return ag.closed.Load() == 1 })
	stop()
	equal(t, "writes when the span ended", stored, map[string]int{"step": 1, "turn": 1})
}

// A worker that was started in one turn can do the steps of another. If both were
// submitted in one trace, only their identity tells them apart.
func TestStepsOfAnotherTurn(t *testing.T) {
	tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
	jobs, done := make(chan func(context.Context)), make(chan struct{})
	ag := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		if tn.ID() == turnID {
			go func() {
				(<-jobs)(ctx)
				close(done)
			}()
			<-done
			return nil
		}
		jobs <- func(theirs context.Context) {
			_, _ = tn.Step(context.WithoutCancel(theirs), "step", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		}
		<-done
		return nil
	}}
	stop := start(t, s, ag, func(c *runtime.Config) { c.TracerProvider = tel })
	other := traced(1)
	other.Lease.Thread, other.Thread.ID, other.Turn.ID = wiretest.ThreadID(2), wiretest.ThreadID(2), wiretest.TurnID(2)
	s.Assign(traced(1))
	s.Assign(other)
	wiretest.Wait(t, "the instances to close", func() bool { return ag.closed.Load() == 2 })
	stop()
	for _, sp := range tel.Spans("turn") {
		if own := sp.Attrs["botcore.turn.id"] == string(wiretest.TurnID(2)); own != one(t, tel, "step").Parent.Equal(sp.Context) {
			t.Errorf("the step of turn 2 is below %v", one(t, tel, "step").Parent)
		}
	}
}

// A step that the runtime itself gives up is no failure.
func TestStepThatTheRuntimeGivesUp(t *testing.T) {
	tel := &wiretest.Telemetry{}
	s := observe(t, tel, wiretest.Hooks{}, traced(1), func(ctx context.Context, tn runtime.Turn) error {
		mine, cancel := context.WithCancel(ctx)
		_, _ = tn.Step(mine, "step", runtime.Pure, func(ctx context.Context, _ *runtime.Step) (any, error) {
			cancel()
			<-ctx.Done()
			return nil, ctx.Err()
		})
		return nil
	})
	if sp := one(t, tel, "step"); sp.Attrs["botcore.status"] != "cancelled" || sp.Error != "" {
		t.Errorf("%+v", sp)
	}
	if len(s.Commits()) != 0 {
		t.Error("something was stored of it")
	}
}

// The cause that a runtime ends its context with can panic when it is read. The span of the
// step still ends, once.
func TestStepWithACauseThatCantBeRead(t *testing.T) {
	question := func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Ask(ctx, "ask", runtime.Question{})
		return err
	}
	work := func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "work", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		return err
	}
	for name, tc := range map[string]struct {
		span   string
		during bool
		run    func(context.Context, runtime.Turn) error
	}{
		"before a step":     {"step", false, work},
		"before a question": {"ask", false, question},
		"during a question": {"ask", true, question},
	} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			ends := map[string]int{}
			tel := &wiretest.Telemetry{OnEnd: func(name string) {
				mu.Lock()
				defer mu.Unlock()
				ends[name]++
			}}
			var cancel context.CancelCauseFunc
			over := make(chan struct{})
			hooks := wiretest.Hooks{Begin: func(wire.Begin) (wire.Outcome, error) {
				cancel(mute{})
				<-over // so that no answer comes before the end of the context is noticed
				return wire.Outcome{}, core.ErrInternal
			}}
			observe(t, tel, hooks, traced(1), func(ctx context.Context, tn runtime.Turn) error {
				ctx, cancel = context.WithCancelCause(ctx)
				if !tc.during {
					cancel(mute{})
				}
				defer close(over)
				err := tc.run(ctx, tn)
				if err != error(mute{}) {
					t.Errorf("it returned %v, want the cause", err)
				}
				return nil
			})
			if sp := one(t, tel, tc.span); sp.Attrs["botcore.status"] != "cancelled" || sp.Error != "" {
				t.Errorf("%+v", sp)
			}
			if ends[tc.span] != 1 || ends["turn"] != 1 {
				t.Errorf("the spans ended so often: %v", ends)
			}
		})
	}
}

type instrumented struct{ tel *wiretest.Telemetry }

func (i instrumented) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx, span := i.tel.Tracer("http").Start(r.Context(), "HTTP "+path.Base(r.URL.Path))
	defer span.End()
	r = r.Clone(ctx)
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(r.Header))
	return http.DefaultTransport.RoundTrip(r)
}

// A transport that makes spans has them below those of the SDK, and what belongs to
// no turn begins traces of its own.
func TestRunnerOverAnInstrumentedTransport(t *testing.T) {
	tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
	ag := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "step", runtime.Once, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		return err
	}}
	stop := start(t, s, ag, func(c *runtime.Config) {
		c.TracerProvider, c.HTTPClient = tel, &http.Client{Transport: instrumented{tel}}
	})
	s.Assign(traced(1))
	wiretest.Wait(t, "the instance to close", func() bool { return ag.closed.Load() == 1 })
	stop()
	turn, step := one(t, tel, "turn"), one(t, tel, "step")
	for method, up := range map[string]trace.SpanContext{
		"BeginStep": step.Context, "CommitStep": step.Context, "EndTurn": turn.Context, "Work": {}, "AcceptTurn": {}, "SaveRefs": {},
	} {
		request := one(t, tel, "HTTP "+method)
		if !request.Parent.Equal(up) {
			t.Errorf("%s: the request is below %v, want %v", method, request.Parent, up)
		}
		equal(t, method, s.Parents(method), []string{request.Traceparent()})
	}
}

// A botcore from before the identifiers sends none. The names are not in their place.
func TestSpansOfAnOlderBotcore(t *testing.T) {
	tel := &wiretest.Telemetry{}
	a := traced(1)
	a.Turn.TenantID, a.Turn.RuntimeID = "", ""
	observe(t, tel, wiretest.Hooks{}, a, func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "step", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return nil, nil })
		return err
	})
	equal(t, "attributes of the turn", one(t, tel, "turn").Attrs, map[string]any{
		"botcore.thread.id": string(threadID), "botcore.turn.id": string(turnID), "botcore.attempt": int64(1), "botcore.status": "done",
	})
	if n := tel.Totals()["botcore_sdk_turns_total{runtime_id=other,status=done}"]; n != 1 {
		t.Errorf("the metrics are %v", tel.Totals())
	}
	if all := fmt.Sprintf("%+v %v", tel.Spans(), tel.Totals()); strings.Contains(all, "acme") || strings.Contains(all, "agent") {
		t.Errorf("the telemetry has a name: %s", all)
	}
}

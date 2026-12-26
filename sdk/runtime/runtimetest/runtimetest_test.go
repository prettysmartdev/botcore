package runtimetest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

var all = runtime.Capabilities{Replay: true, Steer: true, Park: true}

// counter is a runtime whose instances count their turns and keep the count in a
// ref when they are paused.
type counter struct {
	mu      sync.Mutex
	calls   []string
	deletes int
}

func (c *counter) note(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, s)
}

func (c *counter) Name() string                       { return "counter" }
func (c *counter) Capabilities() runtime.Capabilities { return runtime.Capabilities{} }
func (c *counter) Open(_ context.Context, th runtime.Thread) (runtime.Session, error) {
	c.note("open " + th.Refs["count"].Value)
	return &counting{c, th.Refs["count"].Value}, nil
}
func (c *counter) Deleted(_ context.Context, th runtime.Thread) error {
	c.note("deleted " + th.Refs["count"].Value)
	if c.deletes++; c.deletes == 1 {
		return errors.New("try again")
	}
	return nil
}

type counting struct {
	c     *counter
	count string
}

func (s *counting) RunTurn(context.Context, runtime.Turn) error { s.count += "I"; return nil }
func (s *counting) Close() error                                { s.c.note("close"); return nil }
func (s *counting) Pause(context.Context) (map[string]string, error) {
	s.c.note("pause")
	return map[string]string{"count": s.count}, nil
}

func wantDone(t *testing.T, end runtimetest.End) {
	t.Helper()
	if end.Status != runtimetest.Done {
		t.Fatalf("the turn ended as %s: %s", end.Status, end.Error)
	}
}

func TestInstancesAndRefs(t *testing.T) {
	c := &counter{}
	th := runtimetest.Start(t, c, runtimetest.Config{Refs: map[string]string{"count": "-"}})
	wantDone(t, th.Wait(th.Submit("one")))
	wantDone(t, th.Wait(th.Submit("two"))) // on the same instance
	th.Stop()
	if got := th.Refs()["count"]; got.Value != "-II" || got.Seq != int64(len(th.Events())) {
		t.Errorf("after Stop: ref %+v", got)
	}

	queued := th.Submit("three")
	th.StartRunner(c)
	wantDone(t, th.Wait(queued))
	th.Kill() // nothing is saved
	th.StartRunner(c)
	wantDone(t, th.Wait(th.Submit("four")))
	th.Delete()
	want := []string{"open -", "pause", "close", "open -II", "close", "open -II", "close", "deleted -II", "deleted -II"}
	c.mu.Lock()
	defer c.mu.Unlock()
	if got := c.calls[:min(len(want), len(c.calls))]; !slices.Equal(got, want) {
		t.Errorf("calls %q\nwant  %q", c.calls, want)
	}
}

// opener is a runtime that notes the thread each instance is opened for.
type opener struct {
	runtime.Runtime
	threads chan runtime.Thread
}

func (o *opener) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	o.threads <- th
	return o.Runtime.Open(ctx, th)
}

func TestOpenSeesTheLeaseLength(t *testing.T) {
	o := &opener{&counter{}, make(chan runtime.Thread, 1)}
	th := runtimetest.Start(t, o, runtimetest.Config{})
	wantDone(t, th.Wait(th.Submit("go")))
	if got := (<-o.threads).LeaseTTL; got != 5*time.Second {
		t.Errorf("the lease lasts %v, want 5s", got)
	}
}

func TestIdleTimeout(t *testing.T) {
	c := &counter{}
	th := runtimetest.Start(t, c, runtimetest.Config{IdleTimeout: -1})
	for range 2 {
		wantDone(t, th.Wait(th.Submit("go")))
		th.WaitReleased()
	}
	if got := th.Refs()["count"].Value; got != "II" {
		t.Errorf("ref %q", got)
	}
}

func TestTakeover(t *testing.T) {
	holding := make(chan struct{})
	firstRun := true
	rt := runtime.Custom("agent", all, func(ctx context.Context, tn runtime.Turn) error {
		if _, err := tn.Step(ctx, "stored", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
			s.Emit("note", "", 1)
			s.SetRef("r", "v")
			return "x", nil
		}); err != nil {
			return err
		}
		_, err := tn.Step(ctx, "pay", runtime.Once, func(ctx context.Context, _ *runtime.Step) (any, error) {
			close(holding)
			<-ctx.Done()
			return "paid", nil // too late: the thread has another owner
		})
		if firstRun {
			firstRun = false
			if !errors.Is(err, core.ErrLeaseLost) {
				t.Errorf("the old owner's write: got %v", err)
			}
			return err
		}
		if !errors.Is(err, core.ErrOutcomeUnknown) {
			t.Errorf("the new owner: got %v", err)
		}
		_, err = tn.Step(ctx, "after", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) { return s.Attempt(), nil })
		return err
	})
	th := runtimetest.Start(t, rt, runtimetest.Config{})
	turn := th.Submit("go")
	<-holding
	th.Kill()
	th.StartRunner(rt)
	wantDone(t, th.Wait(turn))

	want := []runtimetest.Step{
		{Key: "stored", Kind: "step", Effect: runtime.Pure, State: "done", Attempts: 1, Result: json.RawMessage(`"x"`)},
		{Key: "pay", Kind: "step", Effect: runtime.Once, State: "unknown", Attempts: 1},
		{Key: "after", Kind: "step", Effect: runtime.Pure, State: "done", Attempts: 1, Result: json.RawMessage(`1`)},
	}
	got := th.Steps(turn)
	if len(got) != len(want) {
		t.Fatalf("steps %+v", got)
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.Key != w.Key || g.State != w.State || g.Effect != w.Effect || g.Attempts != w.Attempts || string(g.Result) != string(w.Result) {
			t.Errorf("step %d: got %+v, want %+v", i, g, w)
		}
	}
	var types []string
	for i, e := range th.Events() {
		if e.Seq != int64(i+1) {
			t.Errorf("event %d has number %d", i, e.Seq)
		}
		types = append(types, e.Type)
	}
	if want := []string{"turn.started", "note", "turn.started", "step.unknown", "turn.ended"}; !slices.Equal(types, want) {
		t.Errorf("events %q, want %q", types, want)
	}
	if r := th.Refs()["r"]; r != (runtime.Ref{Value: "v", Seq: 2}) {
		t.Errorf("ref %+v", r)
	}
	if e := th.WaitEvent(turn, "turn.started"); string(e.Data) != `{"attempt":1,"input":[{"role":"user","text":"go"}]}` {
		t.Errorf("turn.started has %s", e.Data)
	}
}

func TestLostRunnerWithoutReplay(t *testing.T) {
	running := make(chan struct{})
	rt := runtime.Custom("agent", runtime.Capabilities{}, func(ctx context.Context, tn runtime.Turn) error {
		if tn.Input()[0].Text == "next" {
			return nil
		}
		close(running)
		<-ctx.Done()
		return ctx.Err()
	})
	th := runtimetest.Start(t, rt, runtimetest.Config{})
	first, second := th.Submit("go"), th.Submit("next")
	<-running
	th.Stop()
	th.StartRunner(rt)
	if end := th.Wait(first); end.Status != runtimetest.Failed || !strings.Contains(end.Error, "can't replay") {
		t.Errorf("got %+v", end)
	}
	wantDone(t, th.Wait(second))
}

// A turn that a stopping runner was offered runs elsewhere, also if the runtime
// can't replay, and its log says nothing of the first runner.
func TestStopLeavesAnOfferedTurn(t *testing.T) {
	running := make(chan struct{}, 2)
	rt := runtime.Custom("agent", runtime.Capabilities{}, func(ctx context.Context, tn runtime.Turn) error {
		if tn.Input()[0].Text == "go" {
			running <- struct{}{}
			<-ctx.Done()
		}
		return nil
	})
	th := runtimetest.Start(t, rt, runtimetest.Config{})
	first, second := th.Submit("go"), th.Submit("next")
	<-running
	th.Stop()
	wantDone(t, th.Wait(first))
	th.StartRunner(rt)
	wantDone(t, th.Wait(second))
	if got := types(th, second); !slices.Equal(got, []string{"turn.started", "turn.ended"}) {
		t.Errorf("the second turn has the events %q", got)
	}
}

func types(th *runtimetest.Thread, turn core.TurnID) (types []string) {
	for _, e := range th.Events() {
		if e.Turn == turn {
			types = append(types, e.Type)
		}
	}
	return types
}

// slow is a runtime whose first instance opens only when it has to stop.
type slow struct {
	runtime.Runtime
	opening chan struct{}
	once    sync.Once
}

func (s *slow) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	first := false
	s.once.Do(func() { first = true })
	if first {
		close(s.opening)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.Runtime.Open(ctx, th)
}

// A turn that a stopping runner has accepted and never began is handed back.
func TestStopHandsBackATurnThatNeverBegan(t *testing.T) {
	rt := &slow{Runtime: runtime.Custom("agent", runtime.Capabilities{}, func(context.Context, runtime.Turn) error { return nil }), opening: make(chan struct{})}
	th := runtimetest.Start(t, rt, runtimetest.Config{})
	turn := th.Submit("go")
	<-rt.opening
	th.Stop()
	th.StartRunner(rt)
	wantDone(t, th.Wait(turn))
	// Its first start isn't left open in the log.
	if got := types(th, turn); !slices.Equal(got, []string{"turn.started", "turn.requeued", "turn.started", "turn.ended"}) {
		t.Errorf("the turn has the events %q", got)
	}
}

// asker asks and gives the answer as its result.
func asker(caps runtime.Capabilities) runtime.Runtime {
	return runtime.Custom("agent", caps, func(ctx context.Context, tn runtime.Turn) error {
		a, err := tn.Ask(ctx, "ok?", runtime.Question{Text: "Deploy?"})
		if err != nil {
			return err
		}
		tn.SetResult(a.Data)
		return nil
	})
}

func TestQuestions(t *testing.T) {
	t.Run("parks", func(t *testing.T) {
		th := runtimetest.Start(t, asker(all), runtimetest.Config{})
		turn := th.Submit("go")
		q := th.Question(turn)
		if q.Key != "ok?" || q.Text != "Deploy?" {
			t.Errorf("question %+v", q)
		}
		th.WaitReleased()
		th.Stop()
		th.Answer(turn, q.Key, "yes")
		th.StartRunner(asker(all))
		end := th.Wait(turn)
		wantDone(t, end)
		if string(end.Result) != `"yes"` {
			t.Errorf("result %s", end.Result)
		}
	})
	t.Run("waits", func(t *testing.T) {
		th := runtimetest.Start(t, asker(runtime.Capabilities{}), runtimetest.Config{})
		turn := th.Submit("go")
		th.Answer(turn, th.Question(turn).Key, 7)
		if end := th.Wait(turn); string(end.Result) != "7" {
			t.Errorf("got %+v", end)
		}
	})
	t.Run("waits too long", func(t *testing.T) {
		th := runtimetest.Start(t, asker(runtime.Capabilities{}), runtimetest.Config{AskLimit: 20 * time.Millisecond})
		turn := th.Submit("go")
		const why = "nobody answered within the limit of 20ms"
		if end := th.Wait(turn); end.Status != runtimetest.Failed || !strings.Contains(end.Error, why) {
			t.Errorf("got %+v", end)
		}
		// Whoever shows the question learns from the log that it is closed.
		if e := th.WaitEvent(turn, "question.expired"); e.StepKey != "ok?" || string(e.Data) != `{"error":"`+why+`","key":"ok?"}` {
			t.Errorf("event %+v", e)
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		for _, caps := range []runtime.Capabilities{{}, all} {
			th := runtimetest.Start(t, asker(caps), runtimetest.Config{})
			turn := th.Submit("go")
			th.Question(turn)
			th.Cancel(turn)
			if end := th.Wait(turn); end.Status != runtimetest.Cancelled {
				t.Errorf("got %+v", end)
			}
		}
	})
}

func TestJobs(t *testing.T) {
	th := runtimetest.Start(t, runtime.Custom("agent", all, func(ctx context.Context, tn runtime.Turn) error {
		tn.Send("mail", "bye", "all done")
		_, err := tn.Step(ctx, "s", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
			s.Send(tn.Input()[0].Text, "", 1)
			return nil, nil
		})
		return err
	}), runtimetest.Config{})
	turn := th.Submit("log")
	wantDone(t, th.Wait(turn))
	if end := th.Wait(th.Submit("")); end.Status != runtimetest.Failed || !strings.Contains(end.Error, "queue") {
		t.Errorf("a job without a queue: %+v", end)
	}
	want := []runtimetest.Job{
		{Turn: turn, Step: "s", Queue: "log", Data: json.RawMessage("1")},
		{Turn: turn, Queue: "mail", Kind: "bye", Data: json.RawMessage(`"all done"`)},
	}
	if got := th.Jobs(); !reflect.DeepEqual(got, want) {
		t.Errorf("jobs %+v; want %+v", got, want)
	}
}

func TestSteer(t *testing.T) {
	steered := make(chan struct{})
	ready := make(chan struct{}, 2)
	rt := runtime.Custom("agent", all, func(ctx context.Context, tn runtime.Turn) error {
		if tn.Input()[0].Text != "go" {
			return nil
		}
		ready <- struct{}{}
		<-steered
		in, err := tn.Steer(ctx, "s1")
		if err != nil {
			return err
		}
		tn.SetResult(in)
		ready <- struct{}{}
		<-steered
		return nil
	})
	th := runtimetest.Start(t, rt, runtimetest.Config{})
	turn := th.Submit("go")
	<-ready
	for _, text := range []string{"left", "right"} {
		if got, ok := th.Steer(text); !ok || got != turn {
			t.Errorf("steer went to %s, %v", got, ok)
		}
	}
	steered <- struct{}{}
	<-ready
	th.Steer("too late")
	steered <- struct{}{}
	end := th.Wait(turn)
	wantDone(t, end)
	if want := `[{"role":"user","text":"left"},{"role":"user","text":"right"}]`; string(end.Result) != want {
		t.Errorf("result %s", end.Result)
	}
	wantDone(t, th.Wait("turn-2")) // the input that came too late
	if got, ok := th.Steer("nothing runs"); ok || got != "turn-3" {
		t.Errorf("steer without a turn went to %s, %v", got, ok)
	}
}

func TestChildren(t *testing.T) {
	agent := func(caps runtime.Capabilities) runtime.Runtime {
		return runtime.Custom("agent", caps, func(ctx context.Context, tn runtime.Turn) error {
			if in := tn.Input()[0]; in.Role == "child" {
				tn.SetResult(json.RawMessage(in.Text))
				return nil
			}
			id, err := tn.Spawn(ctx, "c", runtime.Child{Bot: "helper", Input: "work"})
			if err != nil {
				return err
			}
			results, err := tn.Join(ctx, id)
			if errors.Is(err, core.ErrInvalid) && !caps.Park {
				return nil
			}
			if err == nil {
				tn.SetResult(results[0].Result)
			}
			return err
		})
	}
	const report = `{"thread_id":"child-1","status":"done","result":42}`
	for name, tt := range map[string]struct {
		caps runtime.Capabilities
		turn core.TurnID
		want string
	}{
		"join":      {all, "turn-1", "42"},
		"as a turn": {runtime.Capabilities{}, "turn-2", report},
	} {
		t.Run(name, func(t *testing.T) {
			th := runtimetest.Start(t, agent(tt.caps), runtimetest.Config{})
			turn := th.Submit("go")
			th.WaitEvent(turn, "child.spawned")
			if c := th.Children(); len(c) != 1 || c[0].Bot != "helper" || c[0].Input != "work" || c[0].Turn != turn {
				t.Errorf("children %+v", c)
			}
			if !tt.caps.Park {
				wantDone(t, th.Wait(turn))
			}
			th.EndChild("child-1", runtimetest.End{Status: runtimetest.Done, Result: json.RawMessage("42")})
			if end := th.Wait(tt.turn); string(end.Result) != tt.want {
				t.Errorf("got %+v, result %s", end, end.Result)
			}
		})
	}
}

func TestHistoryAndRefusals(t *testing.T) {
	rt := runtime.Custom("agent", all, func(ctx context.Context, tn runtime.Turn) error {
		for _, fn := range []runtime.StepFunc{
			func(_ context.Context, s *runtime.Step) (any, error) { s.Emit("turn.fake", "", nil); return nil, nil },
			func(_ context.Context, s *runtime.Step) (any, error) {
				s.SetRef("big", strings.Repeat("x", 4097))
				return nil, nil
			},
		} {
			if _, err := tn.Step(ctx, "bad", runtime.Pure, fn); !errors.Is(err, core.ErrInvalid) {
				t.Errorf("got %v", err)
			}
		}
		n := 0
		for _, err := range tn.History(ctx, 0) {
			if err != nil {
				return err
			}
			n++
		}
		tn.SetResult(n)
		return nil
	})
	th := runtimetest.Start(t, rt, runtimetest.Config{})
	for range 60 {
		th.Wait(th.Submit("go"))
	}
	// The start, the second run of the step and the end of each turn before, and
	// two of the last.
	if end := th.Wait(th.Submit("go")); string(end.Result) != "182" {
		t.Errorf("got %+v, result %s", end, end.Result)
	}
}

// A test can refuse spawns as botcore does for a runner whose token doesn't
// allow the child's runtime. The runtime can go on, or fail with the error.
func TestSpawnsAreRefused(t *testing.T) {
	const no = " may not be spawned by this runner"
	for name, tt := range map[string]struct {
		spawns []string
		child  runtime.Child
		denied string // what the error names; empty if the spawn works
	}{
		"all by default":         {nil, runtime.Child{Runtime: "helper"}, ""},
		"a bot by default":       {nil, runtime.Child{Bot: "helper"}, ""},
		"listed":                 {[]string{"helper"}, runtime.Child{Runtime: "helper"}, ""},
		"a listed bot":           {[]string{"helper"}, runtime.Child{Bot: "helper"}, ""},
		"its own":                {[]string{}, runtime.Child{Runtime: "agent"}, ""},
		"another":                {[]string{"helper"}, runtime.Child{Runtime: "other"}, `the runtime "other"`},
		"another bot":            {[]string{"helper"}, runtime.Child{Bot: "other"}, `the runtime of the bot "other"`},
		"none":                   {[]string{}, runtime.Child{Runtime: "helper"}, `the runtime "helper"`},
		"a bot named like it is": {[]string{}, runtime.Child{Bot: "agent"}, `the runtime of the bot "agent"`},
	} {
		t.Run(name, func(t *testing.T) {
			rt := runtime.Custom("agent", all, func(ctx context.Context, tn runtime.Turn) error {
				child := tt.child
				child.Input = "work"
				_, err := tn.Spawn(ctx, "c", child)
				if tn.Input()[0].Text == "go on" && errors.Is(err, core.ErrDenied) {
					tn.SetResult("did it alone")
					return nil
				}
				return err
			})
			th := runtimetest.Start(t, rt, runtimetest.Config{Spawns: tt.spawns})
			turn := th.Submit("go")
			end := th.Wait(turn)
			if tt.denied == "" {
				wantDone(t, end)
				if n := len(th.Children()); n != 1 {
					t.Errorf("%d children", n)
				}
				return
			}
			if want := `denied: spawn "c": ` + tt.denied + no; end.Status != runtimetest.Failed || end.Error != want {
				t.Errorf("the turn %s: %q; want failed: %q", end.Status, end.Error, want)
			}
			if len(th.Children()) != 0 || len(th.Steps(turn)) != 0 {
				t.Errorf("the refusal left children %+v and steps %+v", th.Children(), th.Steps(turn))
			}
			wantDone(t, th.Wait(th.Submit("go on")))
		})
	}
}

// An error that says that botcore couldn't be reached names the address that
// was tried. Everyone who can read the thread sees a turn's error and a step's,
// so only a fixed text is stored of it.
func TestUnreachedIsStoredWithoutTheAddress(t *testing.T) {
	unreached := func() error {
		return fmt.Errorf("storing the result of step %q: %w", "k", &wire.TransportError{Err: errors.New("unavailable: dial tcp 10.1.2.3:8443: connect: connection refused")})
	}
	rt := runtime.Custom("agent", runtime.Capabilities{}, func(ctx context.Context, tn runtime.Turn) error {
		if tn.Input()[0].Text == "step" {
			_, err := tn.Step(ctx, "once", runtime.Once, func(context.Context, *runtime.Step) (any, error) { return nil, unreached() })
			var stored *runtime.StepError
			if !errors.As(err, &stored) {
				return fmt.Errorf("the step returned %v", err)
			}
			return nil
		}
		return unreached()
	})
	th := runtimetest.Start(t, rt, runtimetest.Config{})
	if end := th.Wait(th.Submit("turn")); end.Status != runtimetest.Failed || end.Error != wire.Unreached {
		t.Errorf("the turn ended as %+v, want it failed with %q", end, wire.Unreached)
	}
	turn := th.Submit("step")
	wantDone(t, th.Wait(turn))
	if steps := th.Steps(turn); len(steps) != 1 || steps[0].Error != wire.Unreached {
		t.Errorf("the step is stored as %+v, want the error %q", steps, wire.Unreached)
	}
	// Any other error is stored as it is.
	other := runtime.Custom("agent", runtime.Capabilities{}, func(context.Context, runtime.Turn) error {
		return errors.New("the agent at 10.1.2.3 said no")
	})
	th = runtimetest.Start(t, other, runtimetest.Config{})
	if end := th.Wait(th.Submit("turn")); end.Error != "the agent at 10.1.2.3 said no" {
		t.Errorf("the turn ended as %+v", end)
	}
}

package openresponses

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	ort "github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

func echo(_ context.Context, c Call) (any, error) { return "echo " + string(c.Arguments), nil }

func TestTurnWithTools(t *testing.T) {
	srv, r := serve(t, ort.Rounds(
		ort.Reply{Reasoning: "need two", Calls: []ort.Call{{Name: "echo", Arguments: `{"a":1}`, ID: "c1"}, {Name: "object", ID: "c2"}}},
		ort.Reply{Text: "all done"},
	), func(c *Config) {
		c.Instructions = "be brief"
		c.Tools = []Tool{
			{Name: "echo", Effect: runtime.Pure, Func: echo},
			{Name: "object", Effect: runtime.Idempotent, Func: func(_ context.Context, c Call) (any, error) {
				return map[string]string{"key": c.IdempotencyKey}, nil
			}},
		}
	})
	th := start(t, r)
	turn, end := run(t, th, "go", runtimetest.Done)
	noProblems(t, srv)
	if string(end.Result) != `"all done"` {
		t.Errorf("result = %s", end.Result)
	}
	got := srv.Requests()[1].Transcript()
	want := []string{"user: go", "reasoning", "function_call", "function_call", `output: echo {"a":1}`, `output: {"key":"` + string(turn) + `/tool/0/1/c2"}`}
	if !slices.Equal(got, want) {
		t.Errorf("second request = %q, want %q", got, want)
	}
	var types []string
	for _, e := range th.Events() {
		if e.Type != "step.text" { // when it is sent depends on time
			types = append(types, e.StepKey+" "+e.Type)
		}
	}
	if want := []string{
		" turn.started",
		"model/0 openresponses.items", "model/0 reasoning", "model/0 tool.call", "model/0 tool.call", "model/0 usage",
		"tool/0/0/c1 openresponses.items", "tool/0/0/c1 tool.result",
		"tool/0/1/c2 openresponses.items", "tool/0/1/c2 tool.result",
		"model/1 openresponses.items", "model/1 message", "model/1 usage",
		" turn.ended",
	}; !slices.Equal(types, want) {
		t.Errorf("events = %q\nwant %q", types, want)
	}
}

// broken is a value whose encoding panics.
type broken struct{}

func (broken) MarshalJSON() ([]byte, error) { panic("no such field") }

// failure is an error whose methods panic on a nil pointer. One that is returned as an
// error by mistake isn't nil.
type failure struct{ text string }

func (f *failure) Error() string { return f.text }

// What broke is in the log of the turn's runner, and not in what the model hears.
func TestBrokenToolIsLogged(t *testing.T) {
	_, r := serve(t, ort.Rounds(ort.Reply{Calls: []ort.Call{{Name: "fails"}, {Name: "broken"}}}, ort.Reply{Text: "ok"}), func(c *Config) {
		c.Tools = []Tool{
			{Name: "fails", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return nil, mute{} }},
			{Name: "broken", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return broken{}, nil }},
		}
	})
	var log written
	run(t, runtimetest.Start(t, r, runtimetest.Config{Logger: slog.New(slog.NewTextHandler(&log, nil))}), "go", runtimetest.Done)
	for _, want := range []string{"error=\"panic: no cause\"", "error=\"panic: no such field\"", "tool=fails", "tool=broken", "turn="} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("the log has no %s:\n%s", want, log.String())
		}
	}
}

// written keeps what is written to it, also while somebody reads it.
type written struct {
	mu  sync.Mutex
	all bytes.Buffer
}

func (w *written) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.all.Write(p)
}

func (w *written) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.all.String()
}

// textless is an error whose text can't be read.
type textless struct{}

func (textless) Error() string { panic("no text") }

// mute is an error that has a text, and breaks when somebody looks at its cause.
type mute struct{}

func (mute) Error() string { return "mute" }
func (mute) Unwrap() error { panic("no cause") }

// A tool's error can break when it is read. The model hears that the tool failed, and the
// turn goes on. The test of the SDK for TypeScript has the same cases.
func TestToolErrorThatCantBeRead(t *testing.T) {
	for name, broken := range map[string]error{
		"a nil pointer": (*failure)(nil), "the text": textless{}, "the cause": mute{},
	} {
		for _, e := range []runtime.Effect{runtime.Pure, runtime.Once} {
			t.Run(fmt.Sprint(name, " ", e), func(t *testing.T) {
				srv, r := serve(t, ort.Rounds(ort.Reply{Calls: []ort.Call{{Name: "fails"}}}, ort.Reply{Text: "ok"}), func(c *Config) {
					c.Tools = []Tool{{Name: "fails", Effect: e, Func: func(context.Context, Call) (any, error) { return nil, broken }}}
				})
				run(t, start(t, r), "go", runtimetest.Done)
				noProblems(t, srv)
				if got, want := srv.Requests()[1].Outputs(), []string{"The tool failed, and its error can't be read."}; !slices.Equal(got, want) {
					t.Errorf("outputs = %q, want %q", got, want)
				}
			})
		}
	}
}

// A call that can't be run, or whose tool fails, is reported to the model.
func TestCallsWithoutAResult(t *testing.T) {
	srv, r := serve(t, ort.Rounds(
		ort.Reply{Calls: []ort.Call{{Name: "nope"}, {Name: "echo", Arguments: `{"a`}, {Name: "fails"}, {Name: "strange"}, {Name: "broken"}, {Name: "nul"}}},
		ort.Reply{Text: "ok"},
	), func(c *Config) {
		c.Tools = []Tool{
			{Name: "echo", Effect: runtime.Pure, Func: echo},
			{Name: "fails", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return nil, errors.New("card declined") }},
			{Name: "strange", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return func() {}, nil }},
			{Name: "broken", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return broken{}, nil }},
			{Name: "nul", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return "a\x00b", nil }},
		}
	})
	run(t, start(t, r), "go", runtimetest.Done)
	noProblems(t, srv)
	got := srv.Requests()[1].Outputs()
	want := []string{
		`There is no tool named "nope".`, "The arguments are not valid JSON, so the tool did not run.",
		"The tool failed: card declined", "The tool ran, but its result can't be written as JSON.",
		"The tool ran, but its result can't be written as JSON.", "a\uFFFDb",
	}
	if !slices.Equal(got, want) {
		t.Errorf("outputs = %q, want %q", got, want)
	}
}

// The model gets a tool's output as JSON that is written the same in every
// language, and not with Go's escapes for HTML.
func TestOutputIsPlainJSON(t *testing.T) {
	for v, want := range map[any]string{
		"<a> & b": "<a> & b", 1.5: "1.5", nil: "null",
		struct {
			Page string `json:"page"`
		}{"<a> & é \u2028 \\u2029"}: "{\"page\":\"<a> & é \u2028 \\\\u2029\"}",
	} {
		if got, err := encodeOutput(slog.Default(), v); err != nil || got.Output != want {
			t.Errorf("%v is written as %q (%v), want %q", v, got.Output, err, want)
		}
	}
}

func TestApproval(t *testing.T) {
	for _, c := range []struct {
		answer string
		runs   int
		output string
	}{
		{`{"approve":true}`, 1, "paid"},
		{`true`, 1, "paid"},
		{`{"approve":false,"reason":"too much"}`, 0, "The call was not approved, so the tool did not run. Reason: too much"},
		{`false`, 0, "The call was not approved, so the tool did not run."},
		{`null`, 0, "The call was not approved, so the tool did not run."},
		{`"yes"`, 0, "The call was not approved, so the tool did not run. Reason: the answer could not be read as an approval."},
	} {
		t.Run(c.answer, func(t *testing.T) {
			runs := 0
			srv, r := serve(t, ort.Rounds(ort.Reply{Calls: []ort.Call{{Name: "pay", Arguments: `{"amount":42}`, ID: "c"}}}, ort.Reply{Text: "ok"}), func(cfg *Config) {
				cfg.Tools = []Tool{{Name: "pay", Effect: runtime.Once, Approval: true, Func: func(context.Context, Call) (any, error) {
					runs++
					return "paid", nil
				}}}
			})
			th := start(t, r)
			turn := th.Submit("go")
			q := th.Question(turn)
			if q.Key != "approve/0/0/c" || q.Text != `Run the tool "pay" with {"amount":42}?` ||
				normal(q.Data) != `{"arguments":{"amount":42},"call_id":"c","tool":"pay"}` {
				t.Errorf("question = %+v", q)
			}
			th.WaitReleased() // the turn holds no runner while it waits
			th.Answer(turn, q.Key, json.RawMessage(c.answer))
			if end := th.Wait(turn); end.Status != runtimetest.Done {
				t.Fatalf("the turn %s: %s", end.Status, end.Error)
			}
			noProblems(t, srv)
			if runs != c.runs {
				t.Errorf("the tool ran %d times, want %d", runs, c.runs)
			}
			reqs := srv.Requests()
			if len(reqs) != 2 {
				t.Fatalf("%d model calls, want 2: the first must not be repeated", len(reqs))
			}
			if got := reqs[1].Outputs(); !slices.Equal(got, []string{c.output}) {
				t.Errorf("output = %q, want %q", got, c.output)
			}
		})
	}
}

func TestLimitOnModelCalls(t *testing.T) {
	srv, r := serve(t, func(ort.Request) ort.Reply { return ort.Reply{Calls: []ort.Call{{Name: "echo"}}} }, func(c *Config) {
		c.MaxModelCalls = 3
		c.Tools = []Tool{{Name: "echo", Effect: runtime.Pure, Func: echo}}
	})
	if _, end := run(t, start(t, r), "go", runtimetest.Failed); !strings.Contains(end.Error, "made 3 model calls") {
		t.Errorf("error = %s", end.Error)
	}
	if n := len(srv.Requests()); n != 3 {
		t.Errorf("%d model calls, want 3", n)
	}
	noProblems(t, srv)
}

// A Once tool whose outcome is lost: interrupted, or because it said so.
func TestUnknownOutcome(t *testing.T) {
	for _, how := range []string{"interrupted", "reported"} {
		for _, resolve := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/resolver=%v", how, resolve), func(t *testing.T) {
				var mu sync.Mutex
				var keys []string
				note := func(c Call) {
					mu.Lock()
					defer mu.Unlock()
					keys = append(keys, c.IdempotencyKey)
				}
				started := make(chan struct{}, 1)
				srv, r := serve(t, func(r ort.Request) ort.Reply {
					if r.User() == "go" && r.Round() == 0 {
						return ort.Reply{Calls: []ort.Call{{Name: "pay"}}}
					}
					return ort.Reply{Text: "ok"}
				}, func(c *Config) {
					tool := Tool{Name: "pay", Effect: runtime.Once, Func: func(ctx context.Context, c Call) (any, error) {
						note(c)
						if how == "reported" {
							return nil, fmt.Errorf("timeout: %w", core.ErrOutcomeUnknown)
						}
						started <- struct{}{}
						<-ctx.Done()
						return nil, ctx.Err()
					}}
					if resolve {
						tool.Unknown = func(_ context.Context, c Call) (any, error) {
							note(c)
							return "it was paid", nil
						}
					}
					c.Tools = []Tool{tool}
				})
				th := start(t, r)
				turn := th.Submit("go")
				if how == "interrupted" {
					<-started
					th.Kill()
					th.StartRunner(r)
				}
				end := th.Wait(turn)
				if resolve {
					if end.Status != runtimetest.Done {
						t.Fatalf("the turn %s: %s", end.Status, end.Error)
					}
					if len(keys) != 2 || keys[0] != keys[1] {
						t.Errorf("keys = %q, want the same one for the tool and the look-up", keys)
					}
					if got := srv.Requests()[1].Outputs(); !slices.Equal(got, []string{"it was paid"}) {
						t.Errorf("output = %q", got)
					}
				} else {
					if end.Status != runtimetest.Failed || !strings.Contains(end.Error, "outcome") {
						t.Fatalf("the turn %s: %s", end.Status, end.Error)
					}
					// The thread still works, and the model isn't told more than is known.
					run(t, th, "and now?", runtimetest.Done)
					if got, want := srv.Requests()[1].Transcript()[2], "output: "+noResult; got != want {
						t.Errorf("the lost call has %q, want %q", got, want)
					}
					if len(keys) != 1 {
						t.Errorf("the tool ran %d times", len(keys))
					}
				}
				noProblems(t, srv)
			})
		}
	}
}

// A tool that is cut short by the end of the turn has no result to store.
func TestToolStoppedWithTheTurn(t *testing.T) {
	started := make(chan struct{}, 1)
	_, r := serve(t, ort.Rounds(ort.Reply{Calls: []ort.Call{{Name: "slow"}}}), func(c *Config) {
		c.Tools = []Tool{{Name: "slow", Effect: runtime.Once, Func: func(ctx context.Context, _ Call) (any, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}}}
	})
	th := start(t, r)
	turn := th.Submit("go")
	<-started
	th.Cancel(turn)
	if end := th.Wait(turn); end.Status != runtimetest.Cancelled {
		t.Errorf("the turn %s: %s", end.Status, end.Error)
	}
	if got := ofType(th, eventToolResult); got != nil {
		t.Errorf("tool results = %s", got)
	}
}

type interrupted bool

func (i interrupted) Interrupted() bool { return bool(i) }

// A tool that broke because the runner stood still has none either, whatever its error.
func TestInterruptedTool(t *testing.T) {
	for _, err := range []error{errors.New("connection reset"), core.ErrOutcomeUnknown} {
		if res, got := failedTool(t.Context(), interrupted(true), slog.Default(), err); got != err || res != (toolResult{}) {
			t.Errorf("%v becomes the result %+v and the error %v, want the error alone", err, res, got)
		}
		if res, got := failedTool(t.Context(), interrupted(false), slog.Default(), err); got != nil || res.Output == "" {
			t.Errorf("%v becomes the result %+v and the error %v, want a result", err, res, got)
		}
	}
}

// boundary is a runtime that calls at around each call on its turns. at is where
// a test makes the runner die.
type boundary struct {
	runtime.Runtime
	at func(ctx context.Context, point string) error
}

func (b boundary) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := b.Runtime.Open(ctx, th)
	return boundarySession{s, b.at}, err
}

type boundarySession struct {
	runtime.Session
	at func(ctx context.Context, point string) error
}

func (s boundarySession) RunTurn(ctx context.Context, t runtime.Turn) error {
	return s.Session.RunTurn(ctx, boundaryTurn{t, s.at})
}

type boundaryTurn struct {
	runtime.Turn
	at func(ctx context.Context, point string) error
}

func around[T any](ctx context.Context, t boundaryTurn, key string, call func() (T, error)) (T, error) {
	var none T
	if err := t.at(ctx, "before "+key); err != nil {
		return none, err
	}
	v, err := call()
	if err != nil {
		return v, err
	}
	return v, t.at(ctx, "after "+key)
}

func (t boundaryTurn) Step(ctx context.Context, key string, e runtime.Effect, fn runtime.StepFunc) (json.RawMessage, error) {
	return around(ctx, t, key, func() (json.RawMessage, error) {
		return t.Turn.Step(ctx, key, e, func(ctx context.Context, s *runtime.Step) (any, error) {
			if err := t.at(ctx, "began "+key); err != nil {
				return nil, err
			}
			v, err := fn(ctx, s)
			if err != nil {
				return nil, err
			}
			return v, t.at(ctx, "ran "+key)
		})
	})
}

func (t boundaryTurn) Ask(ctx context.Context, key string, q runtime.Question) (runtime.Answer, error) {
	return around(ctx, t, key, func() (runtime.Answer, error) { return t.Turn.Ask(ctx, key, q) })
}

func (t boundaryTurn) Steer(ctx context.Context, key string) ([]core.Message, error) {
	return around(ctx, t, key, func() ([]core.Message, error) { return t.Turn.Steer(ctx, key) })
}

// scenario is what the kill test runs: two turns, the first with an approval, a
// Once tool, an Idempotent one, and input that is steered in while that runs.
type scenario struct {
	srv *ort.Server
	r   *Runtime
	th  *runtimetest.Thread

	mu      sync.Mutex
	points  []string
	charges map[string]int
	steered bool
}

// play runs the scenario to its end. The runner dies at the point with the given
// number, and another takes over. With -1 none does.
func play(t *testing.T, killAt int) *scenario {
	sc := &scenario{charges: map[string]int{}}
	sc.srv, sc.r = serve(t, func(r ort.Request) ort.Reply {
		switch {
		case r.User() == "order" && r.Round() == 0:
			return ort.Reply{Reasoning: "think", Text: "Let me see.", Calls: []ort.Call{{Name: "pay", Arguments: `{"b":2,"a":1}`, ID: "pay-1"}, {Name: "read"}}}
		case r.User() == "thanks" && r.Round() == 0:
			return ort.Reply{Calls: []ort.Call{{Name: "read"}}}
		default:
			return ort.Reply{Reasoning: "sum up", Text: strings.Join(r.Transcript(), "|")}
		}
	}, func(c *Config) {
		c.Tools = []Tool{
			{
				Name: "pay", Effect: runtime.Once, Approval: true,
				Func: func(_ context.Context, c Call) (any, error) {
					sc.mu.Lock()
					defer sc.mu.Unlock()
					sc.charges[c.IdempotencyKey]++
					return "charged", nil
				},
				Unknown: func(_ context.Context, c Call) (any, error) {
					sc.mu.Lock()
					defer sc.mu.Unlock()
					if sc.charges[c.IdempotencyKey] == 0 {
						return "not charged", nil
					}
					return "charged", nil
				},
			},
			{Name: "read", Effect: runtime.Idempotent, Func: func(context.Context, Call) (any, error) {
				sc.mu.Lock()
				defer sc.mu.Unlock()
				if !sc.steered {
					sc.steered = true
					if _, ok := sc.th.Steer("hurry"); !ok {
						return nil, errors.New("the running turn did not take the input")
					}
				}
				return "page", nil
			}},
		}
	})
	died := make(chan struct{})
	rt := boundary{sc.r, func(ctx context.Context, point string) error {
		sc.mu.Lock()
		sc.points = append(sc.points, point)
		kill := len(sc.points) == killAt+1
		sc.mu.Unlock()
		if kill {
			close(died)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}
	sc.mu.Lock()
	sc.th = start(t, rt)
	sc.mu.Unlock()
	for _, text := range []string{"order", "thanks"} {
		turn := sc.th.Submit(text)
		answered := false
		for ended := false; !ended; {
			select {
			case <-died:
				died = nil
				sc.th.Kill()
				sc.th.StartRunner(rt)
			case <-time.After(time.Millisecond):
			}
			for _, e := range sc.th.Events() {
				if e.Turn != turn {
					continue
				}
				if e.Type == "question" && !answered {
					answered = true
					sc.th.Answer(turn, e.StepKey, map[string]bool{"approve": true})
				}
				ended = ended || e.Type == "turn.ended"
			}
		}
		if end := sc.th.Wait(turn); end.Status != runtimetest.Done {
			t.Fatalf("the turn %s: %s", end.Status, end.Error)
		}
	}
	noProblems(t, sc.srv)
	return sc
}

// Killed at every point around every step: the same stored output as a clean
// run, and no Once tool repeated. example/ has the same test with real
// processes and a real botcore.
func TestKilledAtEveryStepBoundary(t *testing.T) {
	clean := play(t, -1)
	want := own(clean.th)
	if len(clean.points) < 40 {
		t.Fatalf("only %d points: %q", len(clean.points), clean.points)
	}
	for i, point := range clean.points {
		t.Run(fmt.Sprintf("%02d %s", i, strings.ReplaceAll(point, "/", ".")), func(t *testing.T) {
			t.Parallel()
			sc := play(t, i)
			if got := sc.points[i]; got != point {
				t.Errorf("died %s, and the clean run was %s there", got, point)
			}
			for key, n := range sc.charges {
				if n != 1 {
					t.Errorf("charge %q ran %d times", key, n)
				}
			}
			if point == "began tool/0/0/pay-1" {
				// Nobody can know whether it ran, and here it did not. The model is
				// told what the look-up found, so the output has to differ.
				if len(sc.charges) != 0 || !strings.Contains(strings.Join(ofType(sc.th, eventToolResult), ""), "not charged") {
					t.Errorf("charges = %v", sc.charges)
				}
				return
			}
			if len(sc.charges) != 1 {
				t.Errorf("charges = %v", sc.charges)
			}
			if got := own(sc.th); !slices.Equal(got, want) {
				t.Errorf("the log differs\n got %q\nwant %q", got, want)
			}
		})
	}
}

// An instance that stays open and a new one per turn send the same requests.
func TestWarmAndColdSessionsAgree(t *testing.T) {
	bodies := func(warm bool) []string {
		srv, r := serve(t, func(r ort.Request) ort.Reply {
			switch {
			case r.User() == "fail":
				return ort.Reply{Status: 500, Text: "out of order"}
			case r.Round() == 0:
				return ort.Reply{Reasoning: "hm", Calls: []ort.Call{{Name: "echo", Arguments: `{"z":1,"a":"<&>"}`}}}
			default:
				return ort.Reply{Text: strings.Join(r.Transcript(), "|")}
			}
		}, func(c *Config) { c.Tools = []Tool{{Name: "echo", Effect: runtime.Pure, Func: echo}} })
		cfg := runtimetest.Config{}
		if !warm {
			cfg.IdleTimeout = -1
		}
		th := runtimetest.Start(t, r, cfg)
		run(t, th, "one", runtimetest.Done)
		run(t, th, "fail", runtimetest.Failed)
		run(t, th, "two", runtimetest.Done)
		noProblems(t, srv)
		var out []string
		for _, r := range srv.Requests() {
			out = append(out, normal(r.Body))
		}
		return out
	}
	warm, cold := bodies(true), bodies(false)
	if len(warm) != 5 || !slices.Equal(warm, cold) {
		t.Errorf("warm %q\ncold %q", warm, cold)
	}
}

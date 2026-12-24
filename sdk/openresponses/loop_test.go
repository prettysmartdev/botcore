package openresponses

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
	ort "github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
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
	w := newWorld()
	if err := w.attempt(t.Context(), &session{r: r}, "T", "go", nil); err != nil {
		t.Fatal(err)
	}
	noProblems(t, srv)
	if w.results["T"] != "all done" {
		t.Errorf("result = %v", w.results["T"])
	}
	got := srv.Requests()[1].Transcript()
	want := []string{"user: go", "reasoning", "function_call", "function_call", `output: echo {"a":1}`, `output: {"key":"T/tool/0/1/c2"}`}
	if !slices.Equal(got, want) {
		t.Errorf("second request = %q, want %q", got, want)
	}
	var types []string
	for _, e := range w.events {
		types = append(types, e.StepKey+" "+e.Type)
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

// A call that can't be run, or whose tool fails, is reported to the model.
func TestCallsWithoutAResult(t *testing.T) {
	srv, r := serve(t, ort.Rounds(
		ort.Reply{Calls: []ort.Call{{Name: "nope"}, {Name: "echo", Arguments: `{"a`}, {Name: "fails"}, {Name: "strange"}, {Name: "nul"}}},
		ort.Reply{Text: "ok"},
	), func(c *Config) {
		c.Tools = []Tool{
			{Name: "echo", Effect: runtime.Pure, Func: echo},
			{Name: "fails", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return nil, errors.New("card declined") }},
			{Name: "strange", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return func() {}, nil }},
			{Name: "nul", Effect: runtime.Once, Func: func(context.Context, Call) (any, error) { return "a\x00b", nil }},
		}
	})
	w := newWorld()
	if err := w.attempt(t.Context(), &session{r: r}, "T", "go", nil); err != nil {
		t.Fatal(err)
	}
	noProblems(t, srv)
	got := srv.Requests()[1].Outputs()
	want := []string{
		`There is no tool named "nope".`, "The arguments are not valid JSON, so the tool did not run.",
		"The tool failed: card declined", "The tool ran, but its result can't be shown: json: unsupported type: func()", "a\uFFFDb",
	}
	if !slices.Equal(got, want) {
		t.Errorf("outputs = %q, want %q", got, want)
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
			w := newWorld()
			if err := w.attempt(t.Context(), &session{r: r}, "T", "go", nil); err != core.ErrParked {
				t.Fatalf("the first run returned %v, want ErrParked itself", err)
			}
			if q := w.ofType("question"); len(q) != 1 || q[0] != `{"data":{"arguments":{"amount":42},"call_id":"c","tool":"pay"},"text":"Run the tool \"pay\" with {\"amount\":42}?"}` {
				t.Errorf("questions = %s", q)
			}
			w.answers["approve/0/0/c"] = c.answer
			if err := w.attempt(t.Context(), &session{r: r}, "T", "go", nil); err != nil {
				t.Fatal(err)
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
	err := newWorld().attempt(t.Context(), &session{r: r}, "T", "go", nil)
	if !errors.Is(err, core.ErrLimitExceeded) {
		t.Errorf("err = %v", err)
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
				var keys []string
				srv, r := serve(t, ort.Rounds(ort.Reply{Calls: []ort.Call{{Name: "pay"}}}, ort.Reply{Text: "ok"}), func(c *Config) {
					tool := Tool{Name: "pay", Effect: runtime.Once, Func: func(_ context.Context, c Call) (any, error) {
						keys = append(keys, c.IdempotencyKey)
						if how == "reported" {
							return nil, fmt.Errorf("timeout: %w", core.ErrOutcomeUnknown)
						}
						return "paid", nil
					}}
					if resolve {
						tool.Unknown = func(_ context.Context, c Call) (any, error) {
							keys = append(keys, c.IdempotencyKey)
							return "it was paid", nil
						}
					}
					c.Tools = []Tool{tool}
				})
				w := newWorld()
				s := &session{r: r}
				err := w.attempt(t.Context(), s, "T", "go", func(p string) {
					if how == "interrupted" && strings.HasPrefix(p, "ran tool/") {
						panic(killed{p})
					}
				})
				if how == "interrupted" {
					s = &session{r: r}
					err = w.attempt(t.Context(), s, "T", "go", nil)
				}
				if !resolve {
					if !errors.Is(err, core.ErrOutcomeUnknown) {
						t.Fatalf("err = %v, want outcome unknown", err)
					}
					if len(keys) != 1 {
						t.Errorf("the tool ran %d times", len(keys))
					}
					// The thread still works, and the model isn't told more than is known.
					// The script pays again in this turn, and how that ends isn't the point.
					_ = w.attempt(t.Context(), s, "U", "and now?", nil)
					last := srv.Requests()[len(srv.Requests())-1]
					if got, want := last.Transcript()[2], "output: "+noResult; got != want {
						t.Errorf("the lost call has %q, want %q", got, want)
					}
					noProblems(t, srv)
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				noProblems(t, srv)
				if len(keys) != 2 || keys[0] != keys[1] {
					t.Errorf("keys = %q, want the same one for the tool and the look-up", keys)
				}
				if got := srv.Requests()[1].Outputs(); !slices.Equal(got, []string{"it was paid"}) {
					t.Errorf("output = %q", got)
				}
			})
		}
	}
}

// A tool that is cut short by the end of the turn has no result to store.
func TestToolStoppedWithTheTurn(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	_, r := serve(t, ort.Rounds(ort.Reply{Calls: []ort.Call{{Name: "slow"}}}), func(c *Config) {
		c.Tools = []Tool{{Name: "slow", Effect: runtime.Once, Func: func(ctx context.Context, _ Call) (any, error) {
			cancel()
			<-ctx.Done()
			return nil, ctx.Err()
		}}}
	})
	w := newWorld()
	if err := w.attempt(ctx, &session{r: r}, "T", "go", nil); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v", err)
	}
	if got := w.ofType(eventToolResult); got != nil {
		t.Errorf("tool results = %s", got)
	}
}

// The scenario of the kill test: two turns, the second one with steered input.
// The first needs an approval, a Once tool and an Idempotent one.
type scenario struct {
	srv     *ort.Server
	r       *Runtime
	w       *world
	charges map[string]int
	reads   int
}

func newScenario(t *testing.T) *scenario {
	sc := &scenario{w: newWorld(), charges: map[string]int{}}
	sc.w.answers["approve/0/0/pay-1"] = `{"approve":true}`
	sc.w.steers["T2/steer/1"] = []core.Message{{Role: "user", Text: "hurry"}}
	sc.srv, sc.r = serve(t, func(r ort.Request) ort.Reply {
		switch {
		case r.User() == "order" && r.Round() == 0:
			return ort.Reply{Reasoning: "think", Text: "Let me see.", Calls: []ort.Call{{Name: "pay", Arguments: `{"b":2,"a":1}`, ID: "pay-1"}, {Name: "read"}}}
		case r.User() == "thanks":
			return ort.Reply{Calls: []ort.Call{{Name: "read"}}}
		default:
			return ort.Reply{Reasoning: "sum up", Text: strings.Join(r.Transcript(), "|")}
		}
	}, func(c *Config) {
		c.Tools = []Tool{
			{
				Name: "pay", Effect: runtime.Once, Approval: true,
				Func: func(_ context.Context, c Call) (any, error) {
					sc.charges[c.IdempotencyKey]++
					return "charged", nil
				},
				Unknown: func(_ context.Context, c Call) (any, error) {
					if sc.charges[c.IdempotencyKey] == 0 {
						return "not charged", nil
					}
					return "charged", nil
				},
			},
			{Name: "read", Effect: runtime.Idempotent, Func: func(context.Context, Call) (any, error) {
				sc.reads++
				return "page", nil
			}},
		}
	})
	return sc
}

// play runs both turns to their end, each attempt on a new session, and calls
// at along the way.
func (sc *scenario) play(t *testing.T, at func(string)) {
	t.Helper()
	for _, turn := range []struct {
		id   core.TurnID
		text string
	}{{"T1", "order"}, {"T2", "thanks"}} {
		for {
			err := sc.w.attempt(t.Context(), &session{r: sc.r}, turn.id, turn.text, at)
			if err == nil {
				break
			}
			if !strings.HasPrefix(err.Error(), "killed ") {
				t.Fatal(err)
			}
		}
	}
	noProblems(t, sc.srv)
}

// Killed at every point around every step: the same stored output as a clean
// run, and no Once tool repeated.
func TestKilledAtEveryStepBoundary(t *testing.T) {
	var points []string
	clean := newScenario(t)
	clean.play(t, func(p string) { points = append(points, p) })
	want := clean.w.own()
	if len(points) < 30 {
		t.Fatalf("only %d points: %q", len(points), points)
	}
	for i, point := range points {
		sc := newScenario(t)
		n := 0
		sc.play(t, func(p string) {
			if n++; n == i+1 {
				if p != point {
					t.Errorf("point %d is %q, and was %q in the clean run", i, p, point)
				}
				panic(killed{p})
			}
		})
		for key, n := range sc.charges {
			if n != 1 {
				t.Errorf("killed %s: charge %q ran %d times", point, key, n)
			}
		}
		if point == "began tool/0/0/pay-1" {
			// Nobody can know whether it ran, and here it did not. The model is
			// told what the look-up found, so the output has to differ.
			if len(sc.charges) != 0 || !strings.Contains(strings.Join(sc.w.ofType(eventToolResult), ""), "not charged") {
				t.Errorf("killed %s: charges = %v", point, sc.charges)
			}
			continue
		}
		if len(sc.charges) != 1 {
			t.Errorf("killed %s: charges = %v", point, sc.charges)
		}
		if got := sc.w.own(); !slices.Equal(got, want) {
			t.Errorf("killed %s: the log differs\n got %q\nwant %q", point, got, want)
		}
	}
}

// An instance that stays open and a new one per turn send the same requests.
func TestWarmAndColdSessionsAgree(t *testing.T) {
	bodies := func(warm bool) []string {
		sc := newScenario(t)
		s := &session{r: sc.r}
		for i, text := range []string{"order", "thanks", "order", "more"} {
			if !warm {
				s = &session{r: sc.r}
			}
			id := core.TurnID(fmt.Sprintf("T%d", i+1))
			// The third turn calls pay-1 a second time, which the endpoint refuses
			// to see. So it fails, and the fourth goes on from there.
			err := sc.w.attempt(t.Context(), s, id, text, nil)
			if (err != nil) != (i >= 2) {
				t.Fatalf("turn %s: %v", id, err)
			}
		}
		var out []string
		for _, r := range sc.srv.Requests() {
			out = append(out, string(stored(json.RawMessage(r.Body))))
		}
		return append(out, sc.srv.Problems()...)
	}
	warm, cold := bodies(true), bodies(false)
	if !slices.Equal(warm, cold) {
		t.Errorf("warm %q\ncold %q", warm, cold)
	}
}

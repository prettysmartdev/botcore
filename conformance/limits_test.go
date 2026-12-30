package conformance

import (
	"cmp"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// What is over a limit of botcore is refused with the same error in every SDK. A
// turn or a once step whose error is too long fails with the start of it, once,
// instead of running again.
func TestConformanceSizeLimits(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_MAX_INPUT_BYTES=20000", "BOTCORE_MAX_RESULT_BYTES=2000", "BOTCORE_MAX_EVENT_BYTES=2000", "BOTCORE_MAX_REQUEST_BYTES=100000"}})
	long := strings.Repeat("é", 1500)
	cut := strings.Repeat("é", 450) + "… (cut, it had 3000 bytes)"
	ends := map[string]string{}
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		th := w.thread("root", "script")
		for name, tc := range map[string]struct {
			do   op
			want string // the turn's error; "" if it is only the same in every SDK
		}{
			"the turn's error":   {op{"op": "fail", "fail": long}, cut},
			"a once step's":      {op{"op": "step", "key": "pay", "effect": "once", "fail": long}, "step pay failed: " + cut},
			"a pure step's":      {op{"op": "step", "key": "look", "effect": "pure", "fail": long}, cut},
			"the turn's result":  {op{"op": "result", "value": long}, ""},
			"a step's result":    {op{"op": "step", "key": "look", "effect": "pure", "value": long}, ""},
			"a once step result": {op{"op": "step", "key": "pay", "effect": "once", "value": long}, ""},
			"an event":           {op{"op": "step", "key": "look", "effect": "pure", "events": []op{{"type": "big", "data": long}}}, ""},
			"a question":         {op{"op": "ask", "key": "q", "question": long}, ""},
		} {
			turn := th.run(tc.do)
			got := th.end(turn, "failed").Error
			if tc.want != "" && got != tc.want {
				t.Errorf("%s: the turn failed with %q, want %q", name, got, tc.want)
			}
			if first, ok := ends[name]; !ok {
				ends[name] = got
			} else if got != first {
				t.Errorf("%s: the turn failed with %q, and with another SDK with %q", name, got, first)
			}
			if tc.want == "" && !strings.Contains(got, "BOTCORE_MAX_") {
				t.Errorf("%s: %q doesn't name the limit", name, got)
			}
			n := 0
			for _, e := range th.events() {
				if e.GetTurnId() == turn && e.GetType() == "turn.started" {
					n++
				}
			}
			if n != 1 {
				t.Errorf("%s: the turn started %d times", name, n)
			}
		}
	})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		// The client must get the answer also if it comes late: a reset would look
		// like a botcore that can't be reached.
		c := w.client(s, "c", clientOptions{slow: true})
		th := w.thread("root", "script")
		// Over the limit of the input, over that of a request, and far over it.
		for _, size := range []int{20001, 100001, 20 << 20} {
			got := c.ask(nil, "submit", op{"thread": th.id, "text": strings.Repeat("x", size)})
			if want := (failure{Code: "invalid"}); got.Error == nil || *got.Error != want {
				t.Errorf("a submit of %d bytes gave %.200s, want %+v", size, encode(got), want)
			}
		}
	})
}

// botcore refuses the last text of a step. The step isn't stored then, and a once step
// is stored as failed, because its work was done. Whoever asks for it hears the same:
// the run that did the work, the same turn later on, and a runner that takes over. If
// the runner dies before it is stored, nobody knows the outcome.
func TestConformanceTextRefused(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease, env: []string{"BOTCORE_MAX_TEXT_BYTES=20"}})
	step := func(effect, as string) op {
		return op{"op": "step", "key": effect, "effect": effect, "text": []string{"paid in full, and more"}, "value": "paid", "catch": true, "as": as,
			"events": []op{{"type": "paid"}}, "refs": op{"receipt": effect}, "jobs": []op{{"queue": "mail", "data": effect}}}
	}
	eachSDK(t, func(t *testing.T, s sdk) {
		// The runner is killed right before and after the outcome of the once step is stored, and at the end.
		const unknown = "before CommitStep root once (turn 1, #1)"
		for _, kill := range []string{"", unknown, "after CommitStep root once (turn 1, #1)", "before EndTurn root (turn 1, #1)"} {
			t.Run(cmp.Or(kill, "no kill"), func(t *testing.T) {
				w := d.world(t)
				a := w.start(s, "a", options{net: network{killAt: kill}})
				th := w.thread("root", "script")
				turn := th.run(step("once", "once"), step("once", "once again"), step("pure", "pure"), step("idempotent", "idempotent"))
				if kill != "" {
					w.until("the runner to die", func() bool {
						select {
						case <-a.Dead():
							return true
						default:
							return false
						}
					})
					w.start(s, "b", options{})
				}
				th.end(turn, "done")
				if n := len(w.runs(turn, "once")); n != 1 {
					t.Errorf("the work of the once step was done %d times", n)
				}
				switch {
				case kill == "":
					w.check("text-refused", whole)
				case kill == unknown:
					w.check("text-refused-unknown", outcome)
				case !*update:
					w.compare("text-refused", outcome)
				}
			})
		}
	})
}

// A fault that passes makes no failure of a once step whose work is done, and what is
// repeated after a lost answer is stored once.
func TestConformanceFaultThatPasses(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		var mu sync.Mutex
		failed, lost := map[string]int{}, map[string]int{}
		count := func(n map[string]int, what string, most int) bool {
			mu.Lock()
			defer mu.Unlock()
			if n[what] >= most {
				return false
			}
			n[what]++
			return true
		}
		w.start(s, "a", options{net: network{
			// Early text is a StreamText too, and is tried once. So some are for the last text.
			fail: func(method string) error {
				if most := map[string]int{"StreamText": 4, "CommitStep": 2}[method]; count(failed, method, most) {
					return coded(connect.CodeInternal, botcorev1.ErrorCode_ERROR_CODE_INTERNAL)
				}
				return nil
			},
			lose: func(point string) bool {
				for _, method := range []string{"StreamText", "CommitStep"} {
					if strings.HasPrefix(point, "after "+method+" root pay ") {
						return count(lost, method, 3)
					}
				}
				return false
			},
		}})
		th := w.thread("root", "script")
		pay := op{"op": "step", "key": "pay", "effect": "once", "text": []string{"paid in full"}, "value": "paid", "as": "pay", "catch": true,
			"events": []op{{"type": "payment", "data": 42}}, "refs": op{"receipt": "r-1"}, "jobs": []op{{"queue": "mail", "data": "paid"}}}
		turn := th.run(pay)
		th.end(turn, "done")
		if n := len(w.runs(turn, "pay")); n != 1 {
			t.Errorf("the work of the once step was done %d times", n)
		}
		mu.Lock()
		if lost["StreamText"] != 3 || lost["CommitStep"] != 3 || failed["CommitStep"] != 2 {
			t.Errorf("failed %v and lost %v, which tests too little", failed, lost)
		}
		mu.Unlock()
		w.check("fault-that-passes", whole)
	})
}

// A result that can't be encoded fails its step or its turn, and only that. The runner
// goes on with the thread's next turn.
func TestConformanceBrokenResult(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{})
		th := w.thread("root", "script")
		step := func(effect, as string) op {
			return op{"op": "step", "key": effect, "effect": effect, "broken": true, "catch": true, "as": as}
		}
		first := th.run(step("once", "first"), step("once", "second"), step("pure", "pure"))
		var got map[string]struct{ Error, Message string }
		if err := json.Unmarshal(th.end(first, "done").Result, &got); err != nil {
			t.Fatal(err)
		}
		if got["first"].Error != "step_failed" || got["second"] != got["first"] || got["pure"].Error != "invalid" {
			t.Errorf("the steps failed as %+v", got)
		}
		if n := len(w.runs(first, "once")); n != 1 {
			t.Errorf("the work of the once step was done %d times", n)
		}
		broken := th.run(op{"op": "result", "broken": true})
		if why := th.end(broken, "failed").Error; !strings.HasPrefix(why, "encoding the turn's result: ") {
			t.Errorf("the turn failed with %q", why)
		}
		if next := th.end(th.run(op{"op": "result", "value": "fine"}), "done"); string(next.Result) != `"fine"` {
			t.Errorf("the next turn has the result %s", next.Result)
		}
		select {
		case <-a.Dead():
			t.Error("the runner ended")
		default:
		}
	})
}

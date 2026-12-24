package conformance

import (
	"strings"
	"testing"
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

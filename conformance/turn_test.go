package conformance

import (
	"fmt"
	"maps"
	"testing"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// What one runner stores when nothing goes wrong: steps of each effect, events,
// refs, results, failures, and the history a turn reads.
func TestConformanceTurns(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		th := w.thread("root", "script")
		first := th.run(
			op{"op": "step", "key": "look", "effect": "pure", "value": map[string]any{"found": []int{1, 2}}, "as": "look",
				"events": []op{{"type": "message", "id": "m-1", "data": op{"text": "héllo wörld 🌍"}}, {"type": "x.bare"}}},
			op{"op": "step", "key": "book", "effect": "idempotent", "refs": op{"box": "b-1", "other": "o-1"}, "as": "book"},
			op{"op": "step", "key": "pay", "effect": "once", "value": "paid", "refs": op{"box": "b-2"}, "as": "pay"},
			// The same key again gives the stored result, and the work isn't done.
			op{"op": "step", "key": "pay", "effect": "once", "value": "paid twice", "as": "again"},
		)
		th.end(first, "done")
		th.end(th.run(op{"op": "history", "as": "all"}, op{"op": "history", "after": 3, "as": "late"}, op{"op": "history", "after": 99, "as": "none"}), "done")

		// A once step stores its failure. The others can be tried again.
		th.end(th.run(
			op{"op": "step", "key": "once", "effect": "once", "fail": "out of luck", "events": []op{{"type": "lost"}}, "catch": true, "as": "once"},
			op{"op": "step", "key": "once", "effect": "once", "value": 1, "catch": true, "as": "once again"},
			op{"op": "step", "key": "pure", "effect": "pure", "fail": "try later", "catch": true, "as": "pure"},
			op{"op": "step", "key": "pure", "effect": "pure", "value": 2, "catch": true, "as": "pure again"},
			op{"op": "step", "key": "idempotent", "effect": "idempotent", "fail": "try later", "catch": true, "as": "idempotent"},
		), "done")
		// How a turn fails is the same text in every language.
		th.end(th.run(op{"op": "fail", "fail": "no reason"}), "failed")
		th.end(th.run(op{"op": "step", "key": "a", "effect": "pure", "fail": "from a pure step"}), "failed")
		th.end(th.run(op{"op": "step", "key": "a", "effect": "once", "fail": "from a once step"}), "failed")
		// botcore refuses an event with a type of its own, and the step isn't stored.
		th.end(th.run(op{"op": "step", "key": "a", "effect": "pure", "events": []op{{"type": "turn.mine"}}, "catch": true, "as": "a"}), "done")
		th.end(th.submit("hello"), "failed")
		// A turn without a result, and one that sets it last.
		th.end(th.run(), "done")
		th.end(th.run(op{"op": "result", "value": 1}, op{"op": "result", "value": nil}), "done")

		for key, n := range map[string]int{"look": 1, "book": 1, "pay": 1, "once": 1, "pure": 2} {
			if got := len(w.runs("", key)); got != n {
				t.Errorf("the work of step %q was done %d times, want %d", key, got, n)
			}
		}
		if n := len(w.noted(th, "open")); n != 1 {
			t.Errorf("%d instances were opened, want one for all the turns", n)
		}
		w.check("turns", whole)
	})
}

// The errors of botcore and of the SDK itself end a turn with the same text in
// every language, and have the same code where a runtime catches them.
func TestConformanceRefused(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	wrong := []op{
		{"op": "step", "key": "a \"b\" é\t\a\\", "effect": "pure", "events": []op{{"type": "turn.mine"}}},
		{"op": "step", "key": "once", "effect": "once", "events": []op{{"type": ""}}},
		{"op": "step", "key": "", "effect": "pure"},
		{"op": "step", "key": "zero \x00", "effect": "pure"},
		{"op": "step", "key": "zero", "effect": "once", "value": "a\x00b"},
		{"op": "step", "key": "zero again", "effect": "pure", "value": "a\x00b"},
		{"op": "step", "key": "zero event", "effect": "once", "events": []op{{"type": "message", "data": op{"text": "a\x00b"}}}},
		{"op": "step", "key": "zero message", "effect": "once", "fail": "a\x00b"},
		{"op": "ask", "key": "", "question": "Yes?"},
		{"op": "ask", "key": "zero question", "question": "a\x00b"},
		{"op": "spawn", "key": "nothing", "script": "[]"},
		{"op": "spawn", "key": "no bot", "bot": "no such bot", "script": "[]"},
		{"op": "spawn", "key": "both", "bot": "bot", "runtime": "script", "script": "[]"},
	}
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		th := w.thread("root", "script")
		var caught []op
		for i, o := range wrong {
			th.end(th.run(o), "failed")
			o = maps.Clone(o)
			o["catch"], o["as"] = true, fmt.Sprintf("%02d", i)
			caught = append(caught, o)
		}
		// What came of a once step can't be stored, but that its work was done
		// is: a second try doesn't do it again.
		caught = append(caught, op{"op": "step", "key": "zero", "effect": "once", "value": 1, "catch": true, "as": "zero, a second time"})
		caughtAll := th.run(caught...)
		th.end(caughtAll, "done")
		if n := len(w.runs(caughtAll, "zero")); n != 1 {
			t.Errorf("the work of the once step was done %d times", n)
		}
		th.end(th.run(op{"op": "result", "value": "a\x00b"}), "failed")
		// An error's text is cleaned, so that it can be stored.
		th.end(th.run(op{"op": "fail", "fail": "a\x00b"}), "failed")
		w.check("refused", whole)
	})
}

// A step's text is stored while the step runs, about once a second, in pieces
// that say where they start in bytes. The whole of it is stored before the step
// is, also if there is no pause to store it in.
func TestConformanceText(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		slow, fast := w.thread("slow", "script"), w.thread("fast", "script")
		text := []string{"héllo ", "wörld ", "🌍", " and", " on"}
		turn := slow.run(op{"op": "step", "key": "say", "effect": "pure", "text": text, "text_pause_ms": 600, "value": 1})
		// A database can't store a zero character.
		fast.end(fast.run(op{"op": "step", "key": "say", "effect": "pure", "text": append(text, "\x00!"), "events": []op{{"type": "said"}}}), "done")
		slow.await(turn, "step.text", 1)
		if n := len(find(slow.events(), turn, "turn.ended")); n != 0 {
			t.Error("no text was stored while the step ran")
		}
		slow.end(turn, "done")
		w.check("text", whole)
	})
}

// JSON goes through a language's own types and comes out the same: numbers as
// doubles, text as Unicode, and null as null.
func TestConformanceJSON(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	values := []any{
		nil, true, false, "", 0, raw("-0"), 1, -1, 9007199254740991, -9007199254740991,
		// More than a double can tell apart: every language rounds it alike.
		raw("9007199254740993"), raw("12345678901234567890"), raw("0.1234567890123456789"),
		raw("1.0"), raw("1e2"), raw("100000000000000000000"), raw("1e21"), raw("1e-7"), raw("0.000001"), 0.1, raw("0.30000000000000004"),
		raw("5e-324"), raw("1.7976931348623157e308"), raw("-2.5E-3"),
		"é, e\u0301, 漢字, 🌍", "<a href=\"x\">&amp;</a>", "line\nbreak\ttab \\ / \u2028 \u007f \u0001", "null", "9007199254740993",
		[]any{}, op{}, []any{nil, []any{nil, op{"n": nil}}},
		raw(`{"z":1,"a":2,"Z":3,"10":4,"9":5,"":6,"é":{"b":[],"a":{}}}`),
	}
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		th := w.thread("root", "script")
		var ops []op
		var all []any
		for i, v := range values {
			key := string(rune('a'+i/26)) + string(rune('a'+i%26))
			ops = append(ops, op{"op": "step", "key": key, "effect": "pure", "value": v, "as": key, "events": []op{{"type": "value", "id": key, "data": v}}})
			all = append(all, v)
		}
		th.end(th.run(ops...), "done")
		th.end(th.run(op{"op": "result", "value": all}), "done")

		// A question's data, and an answer, which botcore stores as it was given.
		turn := th.run(op{"op": "ask", "key": "q", "question": "é <&> \"?\"", "data": op{"n": 1.5, "none": nil}, "as": "answer"})
		th.await(turn, "turn.parked", 1)
		th.answer(turn, "q", `{"b": 1.50, "a": [null, "é"]}`)
		th.end(turn, "done")
		// A child's result on its way through a join.
		th.end(th.run(
			op{"op": "spawn", "key": "kid", "runtime": "script", "script": []op{{"op": "result", "value": all}}},
			op{"op": "join", "as": "kids"},
		), "done")
		w.check("json", outcome)
	})
}

// raw is JSON as it is written.
type raw string

func (r raw) MarshalJSON() ([]byte, error) { return []byte(r), nil }

// The server refuses a protocol version it doesn't speak with a code that every
// SDK knows, and a runner that is refused ends. aspec/architecture/apis.md: the
// current version is 2, and version 1 is refused.
func TestConformanceProtocolVersion(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	for _, version := range []string{"1", "3", "x"} {
		w := d.world(t)
		_, err := apiOf(d.url, version, d.token).GetBot(w.ctx, connect.NewRequest(&botcorev1.GetBotRequest{Name: "any"}))
		if code := codeOf(err); code != botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION {
			t.Errorf("version %s: %v (%v)", version, err, code)
		}
	}
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		if code := w.start(s, "old", options{net: network{version: "1"}}).exit(); code != 1 {
			t.Errorf("a runner on version 1 ended with code %d, want 1", code)
		}
		w.start(s, "new", options{})
		th := w.thread("root", "script")
		th.end(th.run(), "done")
	})
}

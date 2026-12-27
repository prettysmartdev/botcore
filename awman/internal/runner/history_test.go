package runner

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// talk builds what a journaled turn leaves in the log.
type talk struct {
	t *testing.T
	r *said
}

func newTalk(t *testing.T) *talk { return &talk{t, newSaid()} }

func (l *talk) event(typ string, data any) {
	l.t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		l.t.Fatal(err)
	}
	if ours, err := l.r.note(core.Event{Type: typ, Data: raw}); err != nil || !ours {
		l.t.Fatalf("%s: %v, %v", typ, ours, err)
	}
}

// messages adds messages after before, and returns the name of all.
func (l *talk) messages(before string, messages ...string) string {
	l.t.Helper()
	h, _ := journal.ParseHash(before)
	d := journalMessages{Before: before}
	for _, m := range messages {
		h = journal.Chain(h, []byte(m))
		d.Names, d.Messages = append(d.Names, h.String()), append(d.Messages, m)
	}
	l.event(EventJournalMessages, d)
	return h.String()
}

func (l *talk) want(want ...string) {
	l.t.Helper()
	got := l.r.conversation()
	var texts []string
	for _, m := range got {
		texts = append(texts, encode(m))
	}
	if strings.Join(texts, "\n") != strings.Join(want, "\n") {
		l.t.Errorf("the conversation is\n%s\nwant\n%s", strings.Join(texts, "\n"), strings.Join(want, "\n"))
	}
}

const (
	userOne    = `{"parts":[{"text":"one","type":"text"}],"role":"user"}`
	twoCalls   = `{"parts":[{"arguments":"{}","id":"a","name":"x","type":"tool-call"},{"arguments":"{}","id":"b","name":"x","type":"tool-call"}],"role":"assistant"}`
	assistantA = `{"parts":[{"text":"A","type":"text"}],"role":"assistant"}`
)

func failedText(id, text string) string {
	return fmt.Sprintf(`{"call-id":%q,"content":[{"text":%q,"type":"text"}],"is-error":true,"type":"tool-result"}`, id, text)
}

func TestHistoryEndsWhereTheRunDid(t *testing.T) {
	t.Run("no model call", func(t *testing.T) {
		l := newTalk(t)
		l.event(EventJournalBegin, journalBegin{Prompt: "one", History: l.messages(none, userOne, assistantA)})
		l.want(userOne, assistantA, userOne)
	})
	t.Run("no answer", func(t *testing.T) {
		l := newTalk(t)
		l.event(EventJournalBegin, journalBegin{Prompt: "one", History: none})
		l.event(EventJournalAsk, journalAsk{l.messages(none, userOne)})
		l.want(userOne)
	})
	t.Run("a question that was given up arrives late", func(t *testing.T) {
		l := newTalk(t)
		one := l.messages(none, userOne)
		two := l.messages(one, assistantA)
		l.event(EventJournalAsk, journalAsk{two})
		l.event(EventJournalAsk, journalAsk{one})
		l.want(userOne, assistantA)
	})
	t.Run("results", func(t *testing.T) {
		l := newTalk(t)
		asked := l.messages(none, userOne)
		// The id came before the answer, so that call is another one.
		l.event(EventJournalCall, journalCall{"b"})
		l.event(EventJournalResult, journalResult{"b", `{"call-id":"b","content":[],"is-error":false,"status":null}`})
		l.event(EventJournalAnswer, journalAnswer{"model/1", asked, twoCalls})
		l.event(EventJournalCall, journalCall{"a"})
		l.want(userOne, twoCalls, `{"parts":[`+failedText("a", cutOff)+`,`+failedText("b", notRun)+`],"role":"tool"}`)
		l.event(EventJournalCall, journalCall{"b#2"})
		l.event(EventJournalResult, journalResult{"b#2", `{"call-id":"b","content":[],"is-error":false,"status":"shown","ext":[["n","1"]]}`})
		l.want(userOne, twoCalls, `{"parts":[`+failedText("a", cutOff)+
			`,{"call-id":"b","content":[],"ext":[["n","1"]],"is-error":false,"type":"tool-result"}],"role":"tool"}`)
	})
	t.Run("a stored result in the conversation", func(t *testing.T) {
		l := newTalk(t)
		l.event(EventJournalResult, journalResult{"a", `{"call-id":"a","content":[],"is-error":false,"status":null}`})
		asked := l.messages(none, userOne, twoCalls, `{"parts":[{"call-id":"a","stored":"a","type":"tool-result"},`+failedText("b", "no")+`],"role":"tool"}`)
		l.event(EventJournalAnswer, journalAnswer{"model/2", asked, assistantA})
		l.want(userOne, twoCalls, `{"parts":[{"call-id":"a","content":[],"is-error":false,"type":"tool-result"},`+failedText("b", "no")+`],"role":"tool"}`, assistantA)
	})
	t.Run("a stored output that is none", func(t *testing.T) {
		for _, bad := range []string{`"boo"`, `{`, ``, `null`, `{}`, `{"call-id":"a","content":{},"is-error":false}`} {
			l := newTalk(t)
			l.event(EventJournalAnswer, journalAnswer{"model/1", l.messages(none, userOne), twoCalls})
			l.event(EventJournalCall, journalCall{"a"})
			l.event(EventJournalResult, journalResult{"a", bad})
			l.want(userOne, twoCalls, `{"parts":[`+failedText("a", cutOff)+`,`+failedText("b", notRun)+`],"role":"tool"}`)
		}
	})
	t.Run("an empty answer", func(t *testing.T) {
		l := newTalk(t)
		l.event(EventJournalAnswer, journalAnswer{"model/1", l.messages(none, userOne), `{"parts":[],"role":"assistant"}`})
		l.want(userOne)
	})
	t.Run("a message is missing", func(t *testing.T) {
		l := newTalk(t)
		l.event(EventJournalAnswer, journalAnswer{"model/1", l.messages(strings.Repeat("1", 64), userOne), assistantA})
		l.want(unreadMessage, userOne, assistantA)
	})
	t.Run("a message goes round in a circle", func(t *testing.T) {
		l := newTalk(t)
		one := strings.Repeat("1", 64)
		l.event(EventJournalMessages, journalMessages{Before: one, Names: []string{one}, Messages: []string{userOne}})
		l.event(EventJournalAsk, journalAsk{one})
		if got := l.r.conversation(); len(got) == 0 {
			t.Error("nothing is left")
		}
	})
	t.Run("an answer that is none", func(t *testing.T) {
		l := newTalk(t)
		l.event(EventJournalAnswer, journalAnswer{"model/1", l.messages(none, userOne), `"boo"`})
		l.want(userOne, unreadMessage)
	})
	t.Run("an event that can't be read", func(t *testing.T) {
		l := newTalk(t)
		l.event(EventJournalAnswer, journalAnswer{"model/1", l.messages(none, userOne), assistantA})
		for _, typ := range []string{EventJournalBegin, EventJournalMessages, EventJournalAsk, EventJournalAnswer, EventJournalCall, EventJournalResult} {
			for _, data := range []string{`"boo"`, `[]`, `{"names":["x"],"asked":1,"key":1,"prompt":1}`} {
				if ours, err := l.r.note(core.Event{Type: typ, Data: json.RawMessage(data)}); !ours || err == nil {
					t.Errorf("%s with %s: %v, %v", typ, data, ours, err)
				}
			}
		}
		l.want(userOne, assistantA)
	})
}

const unreadMessage = `{"parts":[{"text":"` + unread + `","type":"text"}],"role":"user"}`

// good are parts as aw writes them, for one role or for any.
var good = map[string][]string{
	"": {
		`{"type":"text","text":"a"}`, `{"type":"blob","mime":"image/png","data":"aGk="}`, `{"type":"custom","custom-type":"x","data":"{}"}`,
		`{"type":"thinking","text":"hm","signature":"s"}`, `{"type":"thinking","text":"hm","signature":null}`, `{"type":"redacted-thinking","data":"d"}`,
	},
	"assistant": {`{"type":"tool-call","id":"a","name":"x","arguments":"{}"}`},
	"tool": {`{"type":"tool-result","call-id":"a","content":[{"type":"text","text":"t"},{"type":"blob","mime":"m","data":""},{"type":"custom","custom-type":"x","data":"y"}],` +
		`"is-error":false,"status":"seen","ext":[["k","v"]]}`},
}

// bad are parts that aw takes from nobody.
var bad = []string{
	`null`, `1`, `"text"`, `[]`, `{}`, `{"type":1}`, `{"type":"video","text":"a"}`,
	`{"type":"text"}`, `{"type":"text","text":null}`, `{"type":"text","text":1}`,
	`{"type":"blob","mime":"image/png","data":"?"}`, `{"type":"blob","mime":"image/png","data":"aGk"}`, `{"type":"blob","mime":"image/png","data":"aGl="}`, `{"type":"blob","mime":"image/png","data":"aG\nk="}`,
	`{"type":"blob","data":"aGk="}`, `{"type":"custom","data":"d"}`, `{"type":"custom","custom-type":{},"data":"d"}`,
	`{"type":"thinking","signature":"s"}`, `{"type":"thinking","text":"hm","signature":1}`, `{"type":"redacted-thinking","data":[]}`,
	`{"type":"tool-call","id":"b","name":"x","arguments":{}}`, `{"type":"tool-call","id":1,"name":"x","arguments":"{}"}`, `{"type":"tool-call","id":"b","arguments":"{}"}`,
	`{"type":"tool-result","content":[],"is-error":false}`, `{"type":"tool-result","call-id":"b","is-error":false}`,
	`{"type":"tool-result","call-id":"b","content":[],"is-error":"no"}`, `{"type":"tool-result","call-id":1,"stored":"b"}`,
}

// message is one of a role with these parts, as encode writes it.
func message(t *testing.T, role string, parts ...string) string {
	t.Helper()
	o, err := decodeObject(fmt.Sprintf(`{"role":%q,"parts":[%s]}`, role, strings.Join(parts, ",")))
	if err != nil {
		t.Fatal(err)
	}
	return encode(o)
}

// aw takes a history as a whole or not at all, so nothing gets into it that aw
// doesn't know.
func TestHistoryHasOnlyWhatAwKnows(t *testing.T) {
	answered := func(messages ...string) *talk {
		l := newTalk(t)
		l.event(EventJournalAnswer, journalAnswer{"model/1", l.messages(none, messages...), assistantA})
		return l
	}
	left := message(t, "user", `{"type":"text","text":"`+unread+`"}`)
	for _, part := range good[""] {
		for role := range roles {
			m := message(t, role, part)
			answered(userOne, m).want(userOne, m, assistantA)
		}
	}
	call, result := good["assistant"][0], good["tool"][0]
	calls, results := message(t, "assistant", call), message(t, "tool", result)
	answered(userOne, calls, results).want(userOne, calls, results, assistantA)
	for _, part := range bad {
		if strings.Contains(part, `"tool-result"`) {
			continue // see below
		}
		answered(userOne, message(t, "user", part, good[""][0])).want(userOne, message(t, "user", `{"type":"text","text":"`+unread+`"}`, good[""][0]), assistantA)
	}
	for _, m := range []string{`null`, `[]`, `{`, ``, `{}`, `{"role":"evil","parts":[]}`, `{"role":"user"}`, `{"role":"user","parts":{}}`, `{"role":["user"],"parts":[]}`} {
		answered(userOne, m).want(userOne, left, assistantA)
	}
	// What is new in a later aw is left out, and the rest stays.
	answered(`{"role":"user","parts":[{"type":"text","text":"one","bold":true}],"at":3}`).want(userOne, assistantA)

	t.Run("calls and results", func(t *testing.T) {
		cut := func(id string) string { return failedText(id, cutOff) }
		for name, tc := range map[string]struct{ in, want []string }{
			"a call that can't be read": {
				[]string{message(t, "assistant", `{"type":"tool-call","id":"b","name":1,"arguments":""}`, call), message(t, "tool", `{"type":"tool-result","call-id":"b","content":[],"is-error":false}`, result)},
				[]string{message(t, "assistant", `{"type":"text","text":"`+unread+`"}`, call), results},
			},
			"only one that can't": {
				[]string{message(t, "assistant", `{"type":"tool-call","id":"b"}`), message(t, "tool", `{"type":"tool-result","call-id":"b","content":[],"is-error":false}`)},
				[]string{message(t, "assistant", `{"type":"text","text":"`+unread+`"}`)},
			},
			"a result that can't be read": {
				[]string{calls, message(t, "tool", `{"type":"tool-result","call-id":"a","content":1}`)},
				[]string{calls, message(t, "tool", cut("a"))},
			},
			"a result of nothing": {
				[]string{calls, message(t, "tool", `{"type":"tool-result"}`)},
				[]string{calls, message(t, "tool", cut("a"), `{"type":"text","text":"`+unread+`"}`)},
			},
			"a part of a result": {
				[]string{calls, message(t, "tool", `{"type":"tool-result","call-id":"a","content":[{"type":"video"},{"type":"text","text":"t"}],"is-error":true,"status":3,"ext":{}}`)},
				[]string{calls, message(t, "tool", `{"type":"tool-result","call-id":"a","content":[{"type":"text","text":"`+unread+`"},{"type":"text","text":"t"}],"is-error":true}`)},
			},
			"a call without a result": {[]string{calls, userOne}, []string{calls, message(t, "tool", cut("a")), userOne}},
			"a result without a call": {[]string{results, assistantA, results}, []string{assistantA}},
			"a result twice":          {[]string{calls, results, results}, []string{calls, results}},
			"results in two messages": {
				[]string{twoCalls, results, message(t, "tool", failedText("b", "no"))},
				[]string{twoCalls, results, message(t, "tool", failedText("b", "no"))},
			},
			"a call by the user":        {[]string{message(t, "user", call), results}, []string{left}},
			"a result by the assistant": {[]string{message(t, "assistant", result)}, []string{message(t, "assistant", `{"type":"text","text":"`+unread+`"}`)}},
		} {
			t.Run(name, func(t *testing.T) {
				answered(append([]string{userOne}, tc.in...)...).want(append(append([]string{userOne}, tc.want...), assistantA)...)
			})
		}
	})
}

// However a turn's messages are, each call in the history has its result, right
// after it, and each part can be read.
func TestHistoryIsWholeWhateverIsStored(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 4))
	any := func(from ...[]string) string {
		all := from[random.IntN(len(from))]
		return all[random.IntN(len(all))]
	}
	for range 3000 {
		l := newTalk(t)
		var in []string
		for range random.IntN(8) {
			role := any([]string{"user", "assistant", "tool", "evil"})
			var parts []string
			for range random.IntN(4) {
				parts = append(parts, strings.ReplaceAll(any(good[""], good["assistant"], good["tool"], bad), `"a"`, any([]string{`"a"`, `"b"`})))
			}
			in = append(in, fmt.Sprintf(`{"role":%q,"parts":[%s]}`, role, strings.Join(parts, ",")))
		}
		l.event(EventJournalAsk, journalAsk{l.messages(none, in...)})
		open := map[string]int{}
		for i, m := range l.r.conversation() {
			if again := encode(readMessage(m)); again != encode(m) {
				t.Fatalf("message %d is %s, and is read as %s, of %q", i, encode(m), again, in)
			}
			if m["role"] != "tool" && len(open) > 0 {
				t.Fatalf("message %d comes before the results of %v, of %q", i, open, in)
			}
			for _, p := range partsOf(m) {
				switch part := p.(object); part["type"] {
				case "tool-call":
					open[part["id"].(string)]++
				case "tool-result":
					id := part["call-id"].(string)
					if open[id] == 0 {
						t.Fatalf("message %d has a result without a call: %q", i, in)
					}
					if open[id]--; open[id] == 0 {
						delete(open, id)
					}
				}
			}
		}
		if len(open) > 0 {
			t.Fatalf("%v have no result, of %q", open, in)
		}
	}
}

func TestAnswerMessage(t *testing.T) {
	events, err := decode(`[
		{"type":"text-delta","text":""},
		{"type":"thinking-delta","text":"h"},{"type":"thinking-delta","text":"m"},{"type":"thinking-signature","signature":"s"},
		{"type":"thinking-delta","text":"more"},
		{"type":"redacted-thinking","data":"d"},
		{"type":"text-delta","text":"a"},{"type":"text-delta","text":"<b>"},{"type":"usage","input":1},
		{"type":"tool-call","id":"1","name":"x","arguments":"{}"},
		{"type":"text-delta","text":"c"},{"type":"stop","reason":"end"}]`)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"parts":[{"signature":"s","text":"hm","type":"thinking"},{"signature":null,"text":"more","type":"thinking"},` +
		`{"data":"d","type":"redacted-thinking"},{"text":"a<b>","type":"text"},` +
		`{"arguments":"{}","id":"1","name":"x","type":"tool-call"},{"text":"c","type":"text"}],"role":"assistant"}`
	if got := encode(answerMessage(events)); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// A short history begins with the user, each call has its result, and nothing is
// lost that had room.
func TestShorten(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		var messages []object
		text := func() string { return strings.Repeat("x", random.IntN(400)) }
		for range 1 + random.IntN(4) {
			messages = append(messages, object{"role": "user", "parts": []any{textPart(text())}})
			for range random.IntN(4) {
				id := fmt.Sprint(random.IntN(5))
				messages = append(messages,
					object{"role": "assistant", "parts": []any{textPart(text()), object{"type": "tool-call", "id": id, "name": "x", "arguments": "{}"}}},
					object{"role": "tool", "parts": []any{object{"type": "tool-result", "call-id": id, "is-error": false, "content": []any{textPart(text())}}}})
			}
			messages = append(messages, object{"role": "assistant", "parts": []any{textPart("end")}})
		}
		whole, limit := 0, 600+random.IntN(3000)
		for _, m := range messages {
			whole += len(encode(m))
		}
		last := encode(messages[len(messages)-1])
		count := len(messages)
		got := shorten(messages, limit)
		size, open := 0, ""
		for i, m := range got {
			size += len(m)
			o, err := decodeObject(m)
			if err != nil {
				t.Fatal(err)
			}
			parts := partsOf(o)
			switch o["role"] {
			case "tool":
				if parts[0].(object)["call-id"] != open {
					t.Fatalf("a result without its call: %q", got)
				}
				open = ""
			case "assistant":
				if i == 0 || open != "" {
					t.Fatalf("message %d is not in its place: %q", i, got)
				}
				if len(parts) > 1 {
					open = parts[1].(object)["id"].(string)
				}
			}
		}
		if open != "" || size > limit || got[len(got)-1] != last {
			t.Fatalf("%d bytes with the limit %d, the call %q is open: %q", size, limit, open, got)
		}
		if whole <= limit && len(got) != count {
			t.Fatalf("%d of %d messages are left with room for all", len(got), count)
		}
	}
	if got := shorten([]object{{"role": "assistant", "parts": []any{}}}, 100); len(got) != 0 {
		t.Errorf("a history without a user is %q", got)
	}
}

func TestSlim(t *testing.T) {
	big := strings.Repeat("<", 1<<20) // six bytes each on the way to botcore
	for name, in := range map[string]object{
		"output":   {"call-id": "a", "is-error": false, "content": []any{textPart(big)}},
		"call":     {"role": "assistant", "parts": []any{textPart("t"), object{"type": "tool-call", "id": "a", "name": "x", "arguments": big}}},
		"result":   {"role": "tool", "parts": []any{object{"type": "tool-result", "call-id": "a", "is-error": false, "content": []any{textPart(big)}}}},
		"user":     {"role": "user", "parts": []any{textPart(big)}},
		"many":     {"role": "assistant", "parts": []any{textPart(big[:200000]), textPart(big[:200000]), textPart(big[:200000])}},
		"thinking": {"role": "assistant", "parts": []any{object{"type": "thinking", "text": big, "signature": nil}}},
	} {
		got := slim(encode(in), maxEvent)
		if weight(got) > maxEvent || !strings.Contains(got, tooBig) {
			t.Errorf("%s has %d bytes and is %.200s", name, weight(got), got)
		}
		if _, ok := in["parts"]; ok != strings.Contains(got, `"parts"`) {
			t.Errorf("%s is %.200s", name, got)
		}
		if strings.Contains(encode(in), `"a"`) && !strings.Contains(got, `"a"`) {
			t.Errorf("%s lost its id: %.200s", name, got)
		}
	}
	if small := `{"role":"user",  "parts":[]}`; slim(small, maxEvent) != small {
		t.Error("a small message was changed")
	}
}

package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// talk builds what a journaled turn leaves in the log.
type talk struct {
	t   *testing.T
	r   *said
	log []core.Event
	// reads is how many events were read once more.
	reads int
}

func newTalk(t *testing.T) *talk { return &talk{t: t, r: newSaid()} }

// after reads the log.
func (l *talk) after(after int64) iter.Seq2[core.Event, error] {
	return func(yield func(core.Event, error) bool) {
		for _, e := range l.log[after:] {
			if l.reads++; !yield(e, nil) {
				return
			}
		}
	}
}

func (l *talk) conversation() []object {
	l.t.Helper()
	got, err := l.r.conversation(l.after)
	if err != nil {
		l.t.Fatal(err)
	}
	return got
}

func (l *talk) event(typ string, data any) {
	l.t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		l.t.Fatal(err)
	}
	l.log = append(l.log, core.Event{Seq: int64(len(l.log)) + 1, Type: typ, Data: raw})
	if ours, err := l.r.note(l.log[len(l.log)-1]); err != nil || !ours {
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
	got := l.conversation()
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
		l.event(EventJournalAnswer, journalAnswer{"model/1", one, assistantA})
		l.event(EventJournalAsk, journalAsk{one})
		l.conversation()
		l.r.answer = nil
		l.conversation()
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
		for i, m := range l.conversation() {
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

// What a history can't need isn't read again, and that changes nothing of it.
func TestALongTurnIsNotReadAgainAsAWhole(t *testing.T) {
	random := rand.New(rand.NewPCG(5, 6))
	for i := range 6 {
		// A few exchanges with many calls, many exchanges, or large messages.
		exchanges, calls, result, call := 3, 60, 80_000, 9000
		switch i % 3 {
		case 1:
			exchanges, calls = 60, 2
		case 2:
			result, call = 9000, 90_000
		}
		l := newTalk(t)
		var whole []object
		var in []string
		add := func(role string, parts ...any) {
			m := object{"role": role, "parts": parts}
			whole, in = append(whole, m), append(in, encode(m))
		}
		// A text that is written with six bytes for each of its own.
		wide := func(n int) string { return strings.Repeat(`\u0061`, n) }
		n := 0
		for range 1 + exchanges/2 + random.IntN(exchanges) {
			add("user", textPart(strings.Repeat("u", random.IntN(100_000))))
			for range random.IntN(calls) {
				n++
				key, size := fmt.Sprint("c", n), random.IntN(result)
				add("assistant", object{"type": "tool-call", "id": key, "name": "x", "arguments": strings.Repeat("y", random.IntN(call))})
				l.event(EventJournalResult, journalResult{key, `{"call-id":"` + key + `","content":[{"type":"text","text":"` + wide(size) + `"}],"is-error":false}`})
				whole = append(whole, object{"role": "tool", "parts": []any{object{"type": "tool-result", "call-id": key, "is-error": false,
					"content": []any{textPart(strings.Repeat("a", size))}}}})
				in = append(in, `{"role":"tool","parts":[{"type":"tool-result","call-id":"`+key+`","stored":"`+key+`"}]}`)
			}
			add("assistant", textPart("end"))
		}
		before := none
		for _, m := range in { // each in an event of its own
			before = l.messages(before, m)
		}
		l.event(EventJournalAsk, journalAsk{before})
		names, _ := l.r.back(l.r.asks[0])
		b, err := l.r.read(l.after, names)
		if err != nil {
			t.Fatal(err)
		}
		messages, all := 0, 0
		for _, name := range names {
			messages += l.r.messages[name].size
		}
		for _, text := range b.texts {
			all += len(text)
		}
		// The last one of each may go over the limit.
		if messages > maxRead+200_000 || all-messages > maxRead+600_000 {
			t.Fatalf("%d bytes of messages and %d of results were read again", messages, all-messages)
		}
		if got, want := shorten(l.conversation(), maxHistory), shorten(whole, maxHistory); !slices.Equal(got, want) {
			t.Fatalf("the history of %d messages has %d, want %d", len(whole), len(got), len(want))
		}
	}
}

// The last question is found in a time that grows with their number, not with its
// square.
func TestTheLastQuestionOfMany(t *testing.T) {
	random := rand.New(rand.NewPCG(7, 8))
	begins := func(r *said, beginning, whole journal.Hash) bool {
		for whole != beginning {
			m, ok := r.messages[whole]
			if !ok {
				return false
			}
			whole = m.before
		}
		return true
	}
	for range 500 {
		l := newTalk(t)
		names := []string{none}
		for i := range 1 + random.IntN(8) {
			names = append(names, l.messages(names[random.IntN(len(names))], message(t, "user", fmt.Sprintf(`{"type":"text","text":"%d"}`, i))))
		}
		for range 1 + random.IntN(5) {
			l.event(EventJournalAsk, journalAsk{names[random.IntN(len(names))]})
		}
		var want journal.Hash
		for _, asked := range slices.Backward(l.r.asks) {
			if !slices.ContainsFunc(l.r.asks, func(other journal.Hash) bool { return other != asked && begins(l.r, asked, other) }) {
				want = asked
				break
			}
		}
		if got, ok := l.r.lastAsked(); !ok || got != want {
			t.Fatalf("the last question is %s, want %s", got, want)
		}
	}

	r := newSaid()
	var last journal.Hash
	for i := range 100_000 {
		next := journal.Chain(last, fmt.Append(nil, i))
		r.messages[next] = heard{before: last}
		r.asks, last = append(r.asks, next), next
	}
	start := time.Now()
	if got, _ := r.lastAsked(); got != last {
		t.Errorf("the last question is %s, want %s", got, last)
	}
	// It takes a fraction of a second, and minutes if each is compared with each.
	if took := time.Since(start); took > 20*time.Second {
		t.Errorf("it took %s", took)
	}
}

// oldTurn is a turn whose thread has a log. It can do nothing else.
type oldTurn struct {
	runtime.Turn
	log *talk
}

func (o oldTurn) ID() core.TurnID { return "now" }

func (o oldTurn) History(_ context.Context, after int64) iter.Seq2[core.Event, error] {
	return o.log.after(after)
}

// An event that can't be read is left out of the conversation, but if it is of the
// turn itself, a call could be done twice for want of it.
func TestAnEventOfTheLogCannotBeRead(t *testing.T) {
	l := newTalk(t)
	l.event(EventJournalAsk, journalAsk{l.messages(none, userOne)})
	l.log = append(l.log, core.Event{Seq: 3, Type: EventJournalAnswer, Data: json.RawMessage(`"boo"`)})
	r := newRecord(Attempt{Turn: oldTurn{log: l}, session: &session{}, turn: t.Context()}, "", slog.Default())
	now, before, at, err := r.read(t.Context())
	if err != nil || now != nil || before == nil || at != 3 {
		t.Fatalf("this turn %v, the one before %v, up to %d: %v", now, before, at, err)
	}
	// One that has nothing but such an event takes the place of none.
	l.log = append(l.log, core.Event{Seq: 4, Turn: "other", Type: EventJournalBegin, Data: json.RawMessage(`"boo"`)})
	if _, again, _, err := r.read(t.Context()); err != nil || again == nil || len(again.asks) != 1 {
		t.Fatalf("the turn before is %v: %v", again, err)
	}
	l.log = append(l.log, core.Event{Seq: 5, Turn: "now", Type: EventJournalResult, Data: json.RawMessage(`"boo"`)})
	if _, _, _, err := r.read(t.Context()); err == nil {
		t.Error("a turn goes on without a part of what it did")
	}
}

// A log that can't be reached is no hole in it.
func TestHistoryWithoutTheLog(t *testing.T) {
	l := newTalk(t)
	l.event(EventJournalAsk, journalAsk{l.messages(none, userOne)})
	away := errors.New("away")
	if _, err := l.r.conversation(func(int64) iter.Seq2[core.Event, error] {
		return func(yield func(core.Event, error) bool) { yield(core.Event{}, away) }
	}); !errors.Is(err, away) {
		t.Errorf("the error is %v", err)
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

package fakeaw

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The examples of the protocol's page, as they stand there.
const (
	pageModel1  = `{"system":["You are a helpful assistant."],"system_sha256":"0e66e5597254e63726a912a331317c7674ba0913bbe5fd3af2150521145aaf62","messages":{"base":null,"new":[{"role":"user","parts":[{"type":"text","text":"what do my notes say?"}]}],"sha256":"6aef83c3d51ebf8dbb14ceb6376602c5c6127a3b8fb67a58dfb368212d42526d"},"tools":[{"name":"read_file","description":"Reads a file.","input-schema":"{\"type\":\"object\"}","ext":[["aw.effect","\"pure\""]]}],"tools_sha256":"eab6eefb265d53148a1970c57170851fee0accca1714f20b225e7928f72f7733","params":[["max-tokens","1024"]],"meta":[]}`
	pageTool    = `{"id":"toolu_01","name":"read_file","arguments":{"path":"notes.txt"}}`
	pageModel2  = `{"system_sha256":"0e66e5597254e63726a912a331317c7674ba0913bbe5fd3af2150521145aaf62","messages":{"base":{"count":1,"sha256":"6aef83c3d51ebf8dbb14ceb6376602c5c6127a3b8fb67a58dfb368212d42526d"},"new":[{"role":"assistant","parts":[{"type":"text","text":"Let me look."},{"type":"tool-call","id":"toolu_01","name":"read_file","arguments":"{\"path\":\"notes.txt\"}"}]},{"role":"tool","parts":[{"type":"tool-result","call-id":"toolu_01","stored":"toolu_01"}]}],"sha256":"cc237fe3ffcab1c8c83c4a3eb67fbc23088f7154ce335caec8e567c60781b2f3"},"tools_sha256":"eab6eefb265d53148a1970c57170851fee0accca1714f20b225e7928f72f7733","params":[["max-tokens","1024"]],"meta":[]}`
	pageModel3  = `{"system_sha256":"0e66e5597254e63726a912a331317c7674ba0913bbe5fd3af2150521145aaf62","messages":{"base":{"count":1,"sha256":"6aef83c3d51ebf8dbb14ceb6376602c5c6127a3b8fb67a58dfb368212d42526d"},"new":[{"role":"user","parts":[{"type":"text","text":"Summary so far: the notes say \"buy milk\"."}]}],"sha256":"6f16038bd10bd0bfe18439592f9aa7d5863635607e71ff49ea547a9021721d67"},"tools_sha256":"eab6eefb265d53148a1970c57170851fee0accca1714f20b225e7928f72f7733","params":[["max-tokens","1024"]],"meta":[]}`
	pageHistory = `{"messages": [
  {"role":"user","parts":[{"type":"text","text":"what do my notes say?"}]},
  {"role":"assistant","parts":[{"type":"text","text":"Let me look."},{"type":"tool-call","id":"toolu_01","name":"read_file","arguments":"{\"path\":\"notes.txt\"}"}]},
  {"role":"tool","parts":[{"type":"tool-result","call-id":"toolu_01","content":[{"type":"text","text":"buy milk"}],"is-error":false}]},
  {"role":"assistant","parts":[{"type":"text","text":"They say to buy milk."}]}
]}`
	pageCarriesOn = `{"system":["You are a helpful assistant."],"system_sha256":"0e66e5597254e63726a912a331317c7674ba0913bbe5fd3af2150521145aaf62","messages":{"base":{"count":4,"sha256":"ad46da2590a95e782b785a0b3ca5cff92d98c446b51a23ca6c6be55cb3b5d027"},"new":[{"role":"user","parts":[{"type":"text","text":"Is the shop still open?"}]}],"sha256":"225b71e5f431d85126b25e72e54c6a132f4c315964c7234d874311274cbfaa08"},"tools":[{"name":"read_file","description":"Reads a file.","input-schema":"{\"type\":\"object\"}","ext":[["aw.effect","\"pure\""]]}],"tools_sha256":"eab6eefb265d53148a1970c57170851fee0accca1714f20b225e7928f72f7733","params":[["max-tokens","1024"]],"meta":[]}`
	pageEndModel  = `{"kind": "model", "key": "model/1",
 "messages_sha256": "6aef83c3d51ebf8dbb14ceb6376602c5c6127a3b8fb67a58dfb368212d42526d",
 "output": [{"type": "text-delta", "text": "Let me look."},
            {"type": "tool-call", "id": "toolu_01", "name": "read_file", "arguments": "{\"path\":\"notes.txt\"}"},
            {"type": "usage", "input-tokens": 412, "output-tokens": 38, "cache-read-tokens": null,
             "cache-write-tokens": null, "model": "claude-opus-5-5", "cost-usd": null, "reasoning-tokens": null},
            {"type": "stop", "reason": "tool-use"}]}`
	pageEndTool = `{"kind": "tool", "key": "toolu_01",
 "output": {"call-id": "toolu_01", "content": [{"type": "text", "text": "buy milk"}],
            "is-error": false, "status": null}}`
)

// pageBegin is a begin of the page, without the white space between its fields.
func pageBegin(kind, key, name, effect, input, hash string) string {
	return `{"kind":"` + kind + `","key":"` + key + `","name":` + name + `,"effect":` + effect + `,"input":` + input + `,"input_sha256":"` + hash + `"}`
}

func same(t *testing.T, what string, got []byte, want string) {
	t.Helper()
	if string(got) != want {
		t.Errorf("%s is\n%s\nwant\n%s", what, got, want)
	}
}

func compact(t *testing.T, text string) string {
	t.Helper()
	var b bytes.Buffer
	if err := json.Compact(&b, []byte(text)); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func pageOptions(j *journal) Options {
	return Options{
		URL: j.url, Token: testToken,
		System: []string{"You are a helpful assistant."},
		Tools: []Tool{{Name: "read_file", Description: "Reads a file.", Schema: `{"type":"object"}`, Effect: Pure,
			Run: func(context.Context, Call) (Result, error) { return Returns("buy milk"), nil }}},
		Params: []Pair{{"max-tokens", "1024"}},
	}
}

func TestTheExamplesOfThePage(t *testing.T) {
	j := startJournal(t)
	o := pageOptions(j)
	o.Model = func(_ context.Context, c []Message) ([]Event, error) {
		if len(c) == 1 && c[0].Text() == "what do my notes say?" {
			model := "claude-opus-5-5"
			a := Answer("Let me look.", Call{"toolu_01", "read_file", `{"path":"notes.txt"}`})
			a[2].Usage = &Usage{Input: 412, Output: 38, Model: &model}
			same(t, "the end of model/1", endModel("model/1", last(sentAs(c)), a), compact(t, pageEndModel))
			return a, nil
		}
		return Answer("They say to buy milk."), nil
	}
	s := New(o)
	if answer, err := s.Turn(t.Context(), "what do my notes say?"); err != nil || answer != "They say to buy milk." {
		t.Fatalf("%q, %v", answer, err)
	}
	// The conversation was made shorter.
	s.Edit(func(m []Message) []Message { return m[:1] })
	if _, err := s.Turn(t.Context(), `Summary so far: the notes say "buy milk".`); err != nil {
		t.Fatal(err)
	}
	same(t, "model/1", j.bodies["model/1"], pageBegin("model", "model/1", "null", "null", pageModel1, "0ed2bc0b14550a4cf043d59caf8293c95814a67b3937403270c2a8f5d5fadbd5"))
	same(t, "toolu_01", j.bodies["toolu_01"], pageBegin("tool", "toolu_01", `"read_file"`, `"pure"`, pageTool, "92c680d4f676096882471d181da8b459af0d5340aa16469d6755c3a85fb892c3"))
	same(t, "model/2", j.bodies["model/2"], pageBegin("model", "model/2", "null", "null", pageModel2, "5ff7c31be9903f51fb7b69ffbdc3bc3be0627c7d83d5657cc921756cdcd5845f"))
	same(t, "model/3", j.bodies["model/3"], pageBegin("model", "model/3", "null", "null", pageModel3, "341931628a7b0536eed547df0fe56dff1b475cde79172dad458ec79d5d0f3c4a"))
	r := Returns("buy milk")
	r.CallID = "toolu_01"
	same(t, "the end of toolu_01", endTool("toolu_01", r), compact(t, pageEndTool))
	want := []string{"begin model/1 run", "end model/1 204", "begin toolu_01 run", "end toolu_01 204",
		"begin model/2 run", "end model/2 204", "begin model/3 run", "end model/3 204"}
	if got := j.did(); !slices.Equal(got, want) {
		t.Errorf("the service was asked %q", got)
	}
}

func sentAs(c []Message) []sent {
	var out []sent
	for _, m := range c {
		out = append(out, sent{chain: last(out).then(m.same())})
	}
	return out
}

func TestTheHistoryOfThePage(t *testing.T) {
	j := startJournal(t)
	j.history = []byte(pageHistory)
	var in struct{ Messages []json.RawMessage }
	if err := json.Unmarshal(j.history, &in); err != nil {
		t.Fatal(err)
	}
	j.known[check(t, strings.Repeat("0", 64), in.Messages)] = in.Messages
	o := pageOptions(j)
	o.History = true
	o.Model = func(_ context.Context, c []Message) ([]Event, error) {
		if len(c) != 5 && len(c) != 7 {
			t.Errorf("the model is asked\n%s", String(c))
		}
		return Answer("It is."), nil
	}
	s := New(o)
	if _, err := s.Turn(t.Context(), "Is the shop still open?"); err != nil {
		t.Fatal(err)
	}
	same(t, "model/1", j.bodies["model/1"], pageBegin("model", "model/1", "null", "null", pageCarriesOn, "551f58252aebeab7542f159931012ba2f3d418e76e508cf3c99cc6ea72e69d96"))
	if _, err := s.Turn(t.Context(), "Sure?"); err != nil {
		t.Fatal(err)
	}
	want := []string{"history 200", "begin model/1 run", "end model/1 204", "begin model/2 run", "end model/2 204"}
	if got := j.did(); !slices.Equal(got, want) {
		t.Errorf("the service was asked %q", got)
	}
}

// The history comes back in the bytes that the service gave it in, whatever
// their form, also when all of a call is asked for. The calls that it left open
// are closed.
func TestHistoryKeepsItsBytes(t *testing.T) {
	odd := ` { "parts" : [ {"text":"a\u002Fb <&>", "type":"text"} ] , "role":"user" }`
	open := `{"role":"assistant","parts":[{"type":"tool-call","id":"a","name":"act","arguments":"{}"},{"type":"tool-call","id":"b","name":"act","arguments":"{}"}]}`
	result := `{"role":"tool","parts":[{"type":"tool-result","is-error":false,"call-id":"a","content":[{"type":"text","text":"did a"}],"status":"in 2 s"}]}`
	j := startJournal(t)
	j.history = []byte(`{"messages":[` + odd + ` ,` + open + "\n," + result + `],"more":true}`)
	l := &ledger{}
	o := l.options(j)
	o.History = true
	s := New(o)
	// The service does not know its own history, so it asks for all of it.
	if _, err := s.Turn(t.Context(), "act a"); err != nil {
		t.Fatal(err)
	}
	body := string(j.bodies["model/1"])
	for _, want := range []string{`"base":null`, strings.TrimSpace(odd), open, result, cutOff, "act a"} {
		if !strings.Contains(body, want) {
			t.Errorf("model/1 has no %s:\n%s", want, body)
		}
	}
	if strings.Contains(string(j.bodies["model/2"]), `"stored"`) {
		t.Error("a result that the history has too is named")
	}
	want := []string{"history 200", "begin model/1 whole", "begin model/1 run"}
	if got := j.did(); !slices.Equal(got[:3], want) {
		t.Errorf("the service was asked %q", got)
	}
	s.Restart()
	if _, err := s.Turn(t.Context(), "act b"); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(strings.Join(j.did(), "\n"), "history"); n != 2 {
		t.Errorf("the history was asked for %d times, want 2", n)
	}
}

func TestStringsAreWrittenAsAwDoes(t *testing.T) {
	for in, want := range map[string]string{
		"<a>&\u2028\u2029é\x7f": "\"<a>&\u2028\u2029é\x7f\"",
		"\"\\/":                 `"\"\\/"`,
		"\b\f\n\r\t\x00\x1f":    `"\b\f\n\r\t\u0000\u001f"`,
		"a\xffb":                "\"a\uFFFDb\"",
	} {
		if got := quoted(in); got != want {
			t.Errorf("%q is written %s, want %s", in, got, want)
		}
	}
	for in, want := range map[string]string{
		` { "a" : 1 } `: `{ "a" : 1 }`,
		`{"a":1`:        `"{\"a\":1"`,
		``:              `""`,
		`"x"`:           `"x"`,
	} {
		if got := arguments(in); got != want {
			t.Errorf("the arguments %q are written %s, want %s", in, got, want)
		}
	}
}

// ledger counts what tools really did. Its model reads its script from the last
// prompt: "act X Y" calls the tool act for X and for Y at once, and "same X"
// calls it twice with one id.
type ledger struct {
	mu   sync.Mutex
	done []string
	log  []string
}

func (l *ledger) add(to *[]string, what string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	*to = append(*to, what)
}

func (l *ledger) options(j *journal) Options {
	tool := func(name string, effect Effect) Tool {
		return Tool{Name: name, Schema: "{}", Effect: effect, Run: func(_ context.Context, c Call) (Result, error) {
			l.add(&l.done, c.ID)
			if c.Arguments == `"fail"` {
				return Result{}, errors.New("no such thing")
			}
			return Returns("did " + c.ID), nil
		}}
	}
	return Options{
		URL: j.url, Token: testToken, Timeout: 2 * time.Second,
		Tools: []Tool{tool("act", ""), tool("look", Pure), tool("put", Idempotent)},
		On:    func(m Moment) { l.add(&l.log, m.What+" "+m.Key) },
		Model: func(_ context.Context, c []Message) ([]Event, error) {
			at := len(c) - 1
			for c[at].Role != User {
				at--
			}
			words := strings.Fields(c[at].Text())
			steps := (len(c) - 1 - at) / 2
			switch words[0] {
			case "same": // one answer after another with one id
				if steps < 2 {
					return Answer("", Call{words[1], "act", "{}"}), nil
				}
			default:
				if steps == 0 {
					var calls []Call
					for _, w := range words[1:] {
						calls = append(calls, Call{w, words[0], "{}"})
					}
					return Answer("on it", calls...), nil
				}
			}
			return Answer("done: " + c[len(c)-1].Text()), nil
		},
	}
}

// An agent that ends at any moment, and is run again, does nothing twice that
// can't be repeated, and says what the journal made of it.
func TestRerunAfterAnEnd(t *testing.T) {
	for name, tc := range map[string]struct {
		prompt, at string
		done       []string // by both runs
		answer     string
		log        string // what the second run must have seen
	}{
		"before the first answer":   {"act a b", Began + " model/1", []string{"a", "b"}, "done: did adid b", Began + " model/1"},
		"before the answer is sent": {"act a b", Ran + " model/1", []string{"a", "b"}, "done: did adid b", Began + " model/1"},
		"after the answer":          {"act a b", Stored + " model/1", []string{"a", "b"}, "done: did adid b", Replayed + " model/1"},
		"before the action":         {"act a b", Began + " a", []string{"b"}, "done: " + cutOff + "did b", Unknown + " a"},
		"after the action":          {"act a b", Ran + " a", []string{"a", "b"}, "done: " + cutOff + "did b", Unknown + " a"},
		"after it is stored":        {"act a b", Stored + " a", []string{"a", "b"}, "done: did adid b", Replayed + " a"},
		"after one that reads":      {"look a b", Ran + " a", []string{"a", "a", "b"}, "done: did adid b", Began + " a"},
		"after one that puts":       {"put a b", Ran + " b", []string{"a", "b", "b"}, "done: did adid b", Began + " b"},
		"in the second with an id":  {"same a", Ran + " a#2", []string{"a", "a"}, "done: " + cutOff, Unknown + " a#2"},
		"at the end":                {"same a", Stored + " a#2", []string{"a", "a"}, "done: did a", Replayed + " a#2"},
	} {
		t.Run(name, func(t *testing.T) {
			j := startJournal(t)
			l := &ledger{}
			o := l.options(j)
			ctx, kill := context.WithCancel(t.Context())
			first := o
			first.On = func(m Moment) {
				if m.What+" "+m.Key == tc.at {
					kill()
				}
			}
			if _, err := Run(ctx, first, tc.prompt); !errors.Is(err, context.Canceled) {
				t.Fatalf("the first run ended with %v", err)
			}
			for range 2 { // a rerun of a finished run changes nothing
				got, err := Run(t.Context(), o, tc.prompt)
				if err != nil || got != tc.answer {
					t.Fatalf("got %q, %v, want %q", got, err, tc.answer)
				}
			}
			if !slices.Equal(l.done, tc.done) {
				t.Errorf("the tools did %q, want %q", l.done, tc.done)
			}
			if !slices.Contains(l.log, tc.log) {
				t.Errorf("the second run saw %q, and not %q", l.log, tc.log)
			}
		})
	}
}

// Calls at the same time have the keys that they would have one after another.
func TestCallsAtTheSameTime(t *testing.T) {
	j := startJournal(t)
	l := &ledger{}
	o := l.options(j)
	o.Parallel = true
	var both sync.WaitGroup
	both.Add(2)
	run := o.Tools[0].Run
	o.Tools[0].Run = func(ctx context.Context, c Call) (Result, error) {
		both.Done()
		both.Wait()
		return run(ctx, c)
	}
	if got, err := Run(t.Context(), o, "act a b"); err != nil || got != "done: did adid b" {
		t.Fatalf("got %q, %v", got, err)
	}
	if got, err := Run(t.Context(), o, "act a b"); err != nil || got != "done: did adid b" || len(l.done) != 2 {
		t.Errorf("the rerun got %q, %v, after %q", got, err, l.done)
	}
	// Twice the same id in one answer.
	j = startJournal(t)
	o = l.options(j)
	o.Parallel = true
	if _, err := Run(t.Context(), o, "act a a"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "a#2"} {
		if j.bodies[key] == nil {
			t.Errorf("there was no call %s", key)
		}
	}
	if s := string(j.bodies["model/2"]); strings.Count(s, `"stored":"a"`) != 2 {
		t.Errorf("two equal results are not named by the first: %s", s)
	}
}

func TestServiceForgets(t *testing.T) {
	j := startJournal(t)
	l := &ledger{}
	s := New(l.options(j))
	for _, prompt := range []string{"act a", "act b", "act c"} {
		if _, err := s.Turn(t.Context(), prompt); err != nil {
			t.Fatal(err)
		}
		j.forget()
	}
	if got := strings.Count(strings.Join(j.did(), "\n"), "whole"); got != 2 {
		t.Errorf("the whole of a call was asked for %d times, want 2: %q", got, j.did())
	}
	if len(l.done) != 3 {
		t.Errorf("the tools did %q", l.done)
	}
	// Another system prompt is sent once, and the rest is not.
	s.SetSystem("be brief")
	if _, err := s.Turn(t.Context(), "act d"); err != nil {
		t.Fatal(err)
	}
	if b := string(j.bodies["model/8"]); strings.Contains(b, `"system":`) || !strings.Contains(b, `"base":{`) {
		t.Errorf("model/8 is %s", b)
	}
}

// Conversations that take turns each send only what is new.
func TestConversationsTakeTurns(t *testing.T) {
	j := startJournal(t)
	l := &ledger{}
	s := New(l.options(j))
	main, side := []Message{Says(User, "look")}, []Message{Says(User, "act")}
	for range 3 {
		for _, c := range []*[]Message{&main, &side} {
			if _, err := s.Ask(t.Context(), *c); err != nil {
				t.Fatal(err)
			}
			*c = append(*c, Says(Assistant, "x"), Says(User, "act"))
		}
	}
	for n, base := range map[int]string{3: `{"count":1,`, 4: `{"count":1,`, 5: `{"count":3,`, 6: `{"count":3,`} {
		if b := string(j.bodies[fmt.Sprintf("model/%d", n)]); !strings.Contains(b, `"base":`+base) {
			t.Errorf("model/%d is %s", n, b)
		}
	}
	if strings.Contains(strings.Join(j.did(), "\n"), "whole") {
		t.Errorf("the service was asked %q", j.did())
	}
}

// What the service must not answer, or answers with a refusal, ends the run
// before anything more is done.
func TestAnswersThatStopTheRun(t *testing.T) {
	const refused = `{"error":"no, run-token-1"}`
	for name, tc := range map[string]struct {
		path, key string
		status    int
		answer    string
		want      string
		done      int // actions of the tools
	}{
		"a refused model call":      {"begin", "model/1", 409, refused, "it answered HTTP 409: no, [redacted]", 0},
		"a refused token":           {"begin", "a", 401, refused, "it answered HTTP 401", 0},
		"a refused output":          {"end", "a", 409, refused, "it answered HTTP 409", 1},
		"a refused answer":          {"end", "model/1", 409, refused, "it answered HTTP 409", 0},
		"a redirect":                {"begin", "a", 307, "", "it answered HTTP 307", 0},
		"unknown for a model call":  {"begin", "model/1", 200, `{"action":"unknown"}`, "for tool calls only", 0},
		"whole twice":               {"begin", "model/1", 200, `{"action":"whole"}`, "that it was sent whole", 0},
		"whole for a tool call":     {"begin", "a", 200, `{"action":"whole"}`, "for model calls only", 0},
		"another action":            {"begin", "a", 200, `{"action":"skip"}`, "`skip`", 0},
		"no action":                 {"begin", "a", 200, `{}`, "action", 0},
		"not JSON":                  {"begin", "a", 200, `run`, "not JSON", 0},
		"a replay of nothing":       {"begin", "a", 200, `{"action":"replay"}`, "without an `output`", 0},
		"a result with more":        {"begin", "a", 200, `{"action":"replay","output":{"call-id":"a","content":[],"is-error":false,"status":null,"x":1}}`, `unknown field "x"`, 0},
		"a result without is-error": {"begin", "a", 200, `{"action":"replay","output":{"call-id":"a","content":[],"status":null}}`, `no "is-error"`, 0},
		"a field in other letters":  {"begin", "a", 200, `{"action":"replay","output":{"Call-id":"a","content":[],"is-error":false}}`, `no "call-id"`, 0},
		"an answer without a stop":  {"begin", "model/1", 200, `{"action":"replay","output":[{"type":"text-delta","text":"x"}]}`, "no `stop`", 0},
		"an event that isn't known": {"begin", "model/1", 200, `{"action":"replay","output":[{"type":"sound"},{"type":"stop","reason":"end-turn"}]}`, `unknown type "sound"`, 0},
	} {
		t.Run(name, func(t *testing.T) {
			j := startJournal(t)
			j.answer = func(path, key string) (int, string) {
				if path == "/v1/calls/"+tc.path && key == tc.key {
					return tc.status, tc.answer
				}
				return 0, ""
			}
			l := &ledger{}
			_, err := Run(t.Context(), l.options(j), "act a b")
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), testToken) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
			if len(l.done) != tc.done {
				t.Errorf("the tools did %q", l.done)
			}
			if got := j.did(); !strings.HasPrefix(got[len(got)-1], tc.path+" "+tc.key+" ") {
				t.Errorf("the service was asked %q after that", got)
			}
			if !slices.Contains(l.log, Refused+" "+tc.key) {
				t.Errorf("the client saw %q", l.log)
			}
		})
	}
}

func TestHistoryThatCannotBeUsed(t *testing.T) {
	for name, history := range map[string]string{
		"a role":             `{"messages":[{"role":"system","parts":[]}]}`,
		"a part":             `{"messages":[{"role":"user","parts":[{"type":"video"}]}]}`,
		"a field":            `{"messages":[{"role":"user","parts":[],"id":1}]}`,
		"a named result":     `{"messages":[{"role":"tool","parts":[{"type":"tool-result","call-id":"a","stored":"a"}]}]}`,
		"no messages":        `{}`,
		"a field twice":      `{"messages":[{"role":"user","role":"user","parts":[]}]}`,
		"half a character":   `{"messages":[{"role":"user","parts":[{"type":"text","text":"\ud800"}]}]}`,
		"a blob of no bytes": `{"messages":[{"role":"user","parts":[{"type":"blob","mime":"image/png","data":"?"}]}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			j := startJournal(t)
			j.history = []byte(history)
			l := &ledger{}
			o := l.options(j)
			o.History = true
			if _, err := Run(t.Context(), o, "act a"); err == nil || !strings.Contains(err.Error(), "did not give the history") {
				t.Errorf("got %v", err)
			}
			if got := j.did(); len(got) != 1 {
				t.Errorf("the service was asked %q", got)
			}
		})
	}
}

// An end is sent again, with the same body, until the service has it.
func TestEndIsSentAgain(t *testing.T) {
	j := startJournal(t)
	left := 3
	j.answer = func(path, key string) (int, string) {
		if path == "/v1/calls/end" && key == "a" && left > 0 {
			left--
			if left == 0 { // stored, and the answer got lost
				j.end("a", "tool", "", []byte(`{"call-id":"a","content":[{"type":"text","text":"did a"}],"is-error":false,"status":null}`))
			}
			return 503, ""
		}
		return 0, ""
	}
	l := &ledger{}
	if got, err := Run(t.Context(), l.options(j), "act a"); err != nil || got != "done: did a" {
		t.Fatalf("got %q, %v", got, err)
	}
	if got := strings.Count(strings.Join(j.did(), "\n"), "end a "); got != 4 || len(l.done) != 1 {
		t.Errorf("the output was sent %d times, and the tools did %q", got, l.done)
	}
	// It gives up in the end, and says why.
	j = startJournal(t)
	j.answer = func(path, _ string) (int, string) {
		if path == "/v1/calls/end" {
			return 500, `{"error":"the disk is full"}`
		}
		return 0, ""
	}
	o := l.options(j)
	o.Timeout = 200 * time.Millisecond
	if _, err := Run(t.Context(), o, "act a"); err == nil || !strings.Contains(err.Error(), "the disk is full") {
		t.Errorf("got %v", err)
	}
}

// A model whose answer breaks off stores nothing, and the next try has the same
// key.
func TestAnswerThatBreaksOff(t *testing.T) {
	j := startJournal(t)
	l := &ledger{}
	o := l.options(j)
	model, tries := o.Model, 0
	o.Model = func(ctx context.Context, c []Message) ([]Event, error) {
		tries++
		switch tries {
		case 1:
			return nil, errors.New("overloaded")
		case 2:
			return []Event{{Type: TextDelta, Text: "well"}}, nil
		}
		return model(ctx, c)
	}
	s := New(o)
	for _, want := range []string{"overloaded", "ended early"} {
		if _, err := s.Turn(t.Context(), "act a"); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want %q", err, want)
		}
	}
	if _, err := s.Turn(t.Context(), "act a"); err != nil {
		t.Fatal(err)
	}
	want := []string{"begin model/1 run", "begin model/1 run", "begin model/1 run", "end model/1 204"}
	if got := j.did(); !slices.Equal(got[:4], want) {
		t.Errorf("the service was asked %q", got)
	}
}

// A tool that fails, and one that does not exist, are told to the model.
func TestToolsThatFail(t *testing.T) {
	j := startJournal(t)
	l := &ledger{}
	o := l.options(j)
	o.Model = func(_ context.Context, c []Message) ([]Event, error) {
		if len(c) == 1 {
			return Answer("", Call{"a", "act", `"fail"`}, Call{"b", "fly", "{}"}), nil
		}
		return Answer(c[2].Text()), nil
	}
	want := "no such thing" + "the call was refused: there is no tool named `fly`"
	for range 2 {
		if got, err := Run(t.Context(), o, "x"); err != nil || got != want {
			t.Errorf("got %q, %v", got, err)
		}
	}
	if j.bodies["b"] != nil || !strings.Contains(string(j.calls["a"].output), `"is-error":true`) || len(l.done) != 1 {
		t.Errorf("the service was asked %q, and the tools did %q", j.did(), l.done)
	}
}

// Everything that a model or a tool can give comes back as it was.
func TestEveryPartComesBack(t *testing.T) {
	seven, name, status := uint64(7), "m", "exit 0"
	events := []Event{
		{Type: ThinkingDelta, Text: "hm"}, {Type: Signature, Text: "sig"}, {Type: RedactedEvent, Data: "xx"},
		{Type: TextDelta, Text: "a"}, {Type: TextDelta, Text: "b"}, {Type: CustomEvent, CustomType: "c", Data: "{}"},
		{Type: CallEvent, Call: &Call{"i", "n", "{}"}},
		{Type: UsageEvent, Usage: &Usage{Input: 1, Output: 2, CacheRead: &seven, Model: &name, Ext: []Pair{{"k", "v"}}}},
		{Type: Stop, Reason: "paused"},
	}
	back, err := readEvents([]byte(list(events, Event.write)))
	if err != nil || list(back, Event.write) != list(events, Event.write) {
		t.Errorf("got %s, %v", list(back, Event.write), err)
	}
	m, calls := assemble(events)
	want := `{"role":"assistant","parts":[{"type":"thinking","text":"hm","signature":"sig"},{"type":"redacted-thinking","data":"xx"},{"type":"text","text":"ab"},{"type":"custom","custom-type":"c","data":"{}"},{"type":"tool-call","id":"i","name":"n","arguments":"{}"}]}`
	if m.same() != want || len(calls) != 1 {
		t.Errorf("the message is %s", m.same())
	}
	if again, err := readMessage([]byte(want)); err != nil || again.same() != want {
		t.Errorf("got %s, %v", again.same(), err)
	}
	r := Result{CallID: "i", Content: []Part{Image("image/png", []byte{1, 2, 3}), {Type: Custom, CustomType: "c", Data: "1"}}, Status: &status, Ext: []Pair{{"k", "v"}}}
	out := `{"call-id":"i","content":[{"type":"blob","mime":"image/png","data":"AQID"},{"type":"custom","custom-type":"c","data":"1"}],"is-error":false,"status":"exit 0","ext":[["k","v"]]}`
	if again, err := readResult([]byte(out)); err != nil || r.output() != out || again.output() != out {
		t.Errorf("got %s, %v, from %s", again.output(), err, r.output())
	}
	if strings.Contains(r.same(), "exit 0") {
		t.Error("the model is told the status")
	}
}

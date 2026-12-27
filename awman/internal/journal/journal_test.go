package journal

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The tests of the example service, which package journaltest has, cover a run
// that goes on under one token. Here an attempt ends and another begins with
// nothing but the Log, as in the runner.

// memory is a Log that keeps a run in memory. A second Journal on it is a new
// attempt.
type memory struct {
	mu      sync.Mutex
	asked   map[string]Asked
	calls   map[id]*memoryCall
	ended   int
	history []json.RawMessage
	// before is called at the start of each method, without the lock, with its
	// name and the call's key. An error is that of the method.
	before func(ctx context.Context, method, key string) error
	did    []string
}

type memoryCall struct {
	log       *memory
	id        id
	output    *Output
	failed    bool
	abandoned error
	asks      []Names
}

func newMemory() *memory {
	return &memory{asked: map[string]Asked{}, calls: map[id]*memoryCall{}}
}

func (m *memory) enter(ctx context.Context, method, key string) error {
	m.mu.Lock()
	m.did = append(m.did, strings.TrimSpace(method+" "+key))
	before := m.before
	m.mu.Unlock()
	if before != nil {
		return before(ctx, method, key)
	}
	return nil
}

func (m *memory) on(before func(ctx context.Context, method, key string) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.before = before
}

func (m *memory) Asked(ctx context.Context, key string, now Asked) (Asked, bool, error) {
	if err := m.enter(ctx, "asked", key); err != nil {
		return Asked{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	was, known := m.asked[key]
	next := was
	if !known {
		next = now
		next.Ended = m.ended
		was = next
	}
	if now.Effect.Stricter(next.Effect) {
		next.Effect = now.Effect
	}
	m.asked[key] = next
	return was, !known, nil
}

func (m *memory) Ended() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ended
}

func (m *memory) Open(ctx context.Context, r Request) (Opened, error) {
	if err := m.enter(ctx, "open", r.Key); err != nil {
		return Opened{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	was := m.calls[id{r.Kind, r.Key}]
	switch {
	case was != nil && was.output != nil:
		return Opened{Decision: Replay, Output: *was.output}, nil
	case was != nil && (was.abandoned == ErrUnknown || r.Kind == Tool && r.Effect != Pure && r.Effect != Idempotent):
		return Opened{Decision: Unknown}, nil
	}
	c := &memoryCall{log: m, id: id{r.Kind, r.Key}}
	if r.Asks != nil {
		c.asks = []Names{r.Asks.Names}
	}
	m.calls[c.id] = c
	return Opened{Decision: Run, Call: c}, nil
}

func (m *memory) History(ctx context.Context) ([]json.RawMessage, error) {
	if err := m.enter(ctx, "history", ""); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.history, nil
}

func (c *memoryCall) Ask(ctx context.Context, r Request) error {
	if err := c.log.enter(ctx, "ask", c.id.key); err != nil {
		return err
	}
	c.log.mu.Lock()
	defer c.log.mu.Unlock()
	c.asks = append(c.asks, r.Asks.Names)
	return nil
}

func (c *memoryCall) Store(ctx context.Context, o Output) error {
	if err := c.log.enter(ctx, "store", c.id.key); err != nil {
		return err
	}
	c.log.mu.Lock()
	defer c.log.mu.Unlock()
	if c.output != nil || c.abandoned != nil {
		return errors.New("the call is over already")
	}
	if c.output = &o; c.id.kind == Tool {
		c.log.ended++
	}
	return nil
}

func (c *memoryCall) Abandon(reason error) {
	_ = c.log.enter(context.Background(), "abandon", c.id.key)
	c.log.mu.Lock()
	defer c.log.mu.Unlock()
	if c.output != nil || c.abandoned != nil {
		reason = errors.New("the call was over already")
	}
	c.abandoned = reason
}

func attempt(t *testing.T, log Log) *Journal {
	j := New(log, slog.New(slog.DiscardHandler))
	t.Cleanup(j.Close)
	return j
}

func beginBody(kind Kind, key, effect, input string) []byte {
	if effect = `"` + effect + `"`; effect == `""` {
		effect = "null"
	}
	return fmt.Appendf(nil, `{"kind":%q,"key":%q,"name":null,"effect":%s,"input":%s,"input_sha256":"%x"}`,
		kind, key, effect, input, sha256.Sum256([]byte(input)))
}

func toolBody(key, effect string) []byte {
	return beginBody(Tool, key, effect, `{"id":"i","name":"t","arguments":{"n":1}}`)
}

func endBody(key, output string) []byte {
	return fmt.Appendf(nil, `{"kind":"tool","key":%q,"output":%s}`, key, output)
}

func message(text string) string {
	return fmt.Sprintf(`{"role":"user","parts":[{"type":"text","text":%q}]}`, text)
}

func name(messages ...string) Hash {
	var last Hash
	for _, m := range messages {
		last = Chain(last, []byte(m))
	}
	return last
}

// modelBody asks with these messages, without the first count of them.
func modelBody(key string, count int, messages ...string) []byte {
	base := "null"
	if count > 0 {
		base = fmt.Sprintf(`{"count":%d,"sha256":"%s"}`, count, name(messages[:count]...))
	}
	empty := sha256.Sum256([]byte("[]"))
	return beginBody(Model, key, "", fmt.Sprintf(
		`{"system":[],"system_sha256":"%x","messages":{"base":%s,"new":[%s],"sha256":"%s"},"tools":[],"tools_sha256":"%x","params":[],"meta":[]}`,
		empty, base, strings.Join(messages[count:], ","), name(messages...), empty))
}

func modelEnd(key, output string, messages ...string) []byte {
	return fmt.Appendf(nil, `{"kind":"model","key":%q,"messages_sha256":"%s","output":%s}`, key, name(messages...), output)
}

// say is the outcome of a request in short: "run", "unknown", "whole", "replay
// <output>", "stored", or a status and its text.
func say(answer []byte, err error) string {
	var refusal *Refusal
	switch {
	case errors.As(err, &refusal):
		return fmt.Sprintf("%d %s", refusal.Status, refusal.Text)
	case err != nil:
		return err.Error()
	case answer == nil:
		return "stored"
	}
	var a struct {
		Action string
		Output json.RawMessage
	}
	if err := json.Unmarshal(answer, &a); err != nil {
		return err.Error()
	}
	return strings.TrimSpace(a.Action + " " + string(a.Output))
}

func begins(j *Journal, body []byte) string { return say(j.Begin(context.Background(), body)) }
func ends(j *Journal, body []byte) string   { return say(nil, j.End(context.Background(), body)) }

func want(t *testing.T, about, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("%s: got %q, want %q", about, got, want)
	}
}

// The bodies of the protocol page, as they stand there but for the name of the
// model in the first `end`.
func TestTheBodiesOfTheProtocolPage(t *testing.T) {
	read := func(file string) []byte {
		t.Helper()
		text, err := os.ReadFile("testdata/" + file + ".json")
		if err != nil {
			t.Fatal(err)
		}
		return text
	}
	part := func(body []byte, path ...string) string {
		t.Helper()
		for _, field := range path {
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(body, &fields); err != nil {
				t.Fatal(err)
			}
			body = fields[field]
		}
		return string(body)
	}
	log := newMemory()
	j := attempt(t, log)
	want(t, "the second call first", begins(j, read("begin-model-2")), "whole")
	answers := func(begin []byte) []byte {
		return fmt.Appendf(nil, `{"kind":"model","key":%s,"messages_sha256":%s,"output":[]}`,
			part(begin, "key"), part(begin, "input", "messages", "sha256"))
	}
	for _, call := range []struct {
		begin string
		end   []byte
	}{
		{"begin-model-1", read("end-model-1")},
		{"begin-tool", read("end-tool")},
		{"begin-model-2", answers(read("begin-model-2"))},
		{"begin-model-3", answers(read("begin-model-3"))},
	} {
		begin := read(call.begin)
		want(t, call.begin, begins(j, begin), "run")
		want(t, call.begin+", its end", ends(j, call.end), "stored")
		// The answer has the output with the bytes that it had in the page.
		f, err := readFields(call.end, "output")
		if err != nil {
			t.Fatal(err)
		}
		answer, err := j.Begin(t.Context(), begin)
		if err != nil || string(answer) != `{"action":"replay","output":`+string(f["output"])+`}` {
			t.Errorf("%s again: got %s, %v", call.begin, answer, err)
		}
	}

	// The run after it, which builds on the history.
	log = newMemory()
	err := items([]byte(part(read("history"), "messages")), func(message []byte) error {
		log.history = append(log.history, message)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	j = attempt(t, log)
	want(t, "before the history was given", begins(j, read("begin-carried-on")), "whole")
	answer, err := j.History(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	raws := make([]string, len(log.history))
	for i, m := range log.history {
		raws[i] = string(m)
	}
	want(t, "the history", string(answer), `{"messages":[`+strings.Join(raws, ",")+`]}`)
	want(t, "on the history", begins(j, read("begin-carried-on")), "run")
}

// What an attempt answers to a tool call that an earlier one was cut off in.
func TestACallThatAnEarlierAttemptLeft(t *testing.T) {
	const other, own = "another call ended", "it ended itself"
	for _, test := range []struct {
		recorded, declared string
		since              []string
		want               string
	}{
		{"pure", "pure", nil, "run"},
		{"pure", "pure", []string{other}, "run"},
		{"idempotent", "idempotent", nil, "run"},
		{"idempotent", "idempotent", []string{other}, "unknown"},
		{"once", "once", nil, "unknown"},
		{"", "", nil, "unknown"},
		{"Pure", "Pure", nil, "unknown"},
		// What the tool declares by now doesn't count.
		{"once", "pure", nil, "unknown"},
		{"once", "idempotent", nil, "unknown"},
		{"pure", "once", nil, "run"},
		{"idempotent", "pure", []string{other}, "unknown"},
		{"idempotent", "once", nil, "run"},
		// An output is given back, whatever came after it.
		{"pure", "pure", []string{own, other}, "replay 1"},
		{"idempotent", "idempotent", []string{own}, "replay 1"},
		{"idempotent", "idempotent", []string{own, other}, "replay 1"},
		{"idempotent", "idempotent", []string{other, own}, "replay 1"},
		{"once", "once", []string{own, other}, "replay 1"},
	} {
		log := newMemory()
		first := attempt(t, log)
		want(t, "a call before", begins(first, toolBody("before", "once")), "run")
		want(t, "its end", ends(first, endBody("before", "0")), "stored")
		want(t, "the call", begins(first, toolBody("c", test.recorded)), "run")
		want(t, "the other call", begins(first, toolBody("other", "once")), "run")
		for _, what := range test.since {
			key := map[string]string{other: "other", own: "c"}[what]
			want(t, what, ends(first, endBody(key, "1")), "stored")
		}
		first.Close()
		<-first.Idle()
		second := attempt(t, log)
		about := fmt.Sprintf("recorded %q, declared %q, since then %v", test.recorded, test.declared, test.since)
		want(t, about, begins(second, toolBody("c", test.declared)), test.want)
		if test.want == "unknown" {
			want(t, about+", once more", begins(second, toolBody("c", test.declared)), "unknown")
			want(t, about+", its end", ends(second, endBody("c", "1")), "409 call c was already given up as `unknown` in this run")
			want(t, about+", in a third attempt", begins(attempt(t, log), toolBody("c", test.declared)), "unknown")
		}
	}
}

// A tool that became stricter may do its work under the new effect, so from
// then on the call goes by that.
func TestACallThatRanAgainUnderAStricterEffect(t *testing.T) {
	log := newMemory()
	for i, step := range []struct{ declared, want string }{
		{"pure", "run"}, {"once", "run"}, {"pure", "unknown"}, {"once", "unknown"},
	} {
		want(t, fmt.Sprintf("attempt %d", i+1), begins(attempt(t, log), toolBody("c", step.declared)), step.want)
	}
}

// While the call is open, it isn't let through again under a stricter effect.
func TestACallThatBeginsAgainWhileItIsOpen(t *testing.T) {
	for _, test := range []struct{ recorded, declared, want string }{
		{"pure", "pure", "run"},
		{"idempotent", "idempotent", "run"},
		{"idempotent", "pure", "run"},
		{"pure", "idempotent", "unknown"},
		{"pure", "once", "unknown"},
		{"idempotent", "once", "unknown"},
		{"once", "pure", "unknown"},
		{"once", "idempotent", "unknown"},
	} {
		log := newMemory()
		j := attempt(t, log)
		about := fmt.Sprintf("recorded %q, declared %q", test.recorded, test.declared)
		want(t, about, begins(j, toolBody("c", test.recorded)), "run")
		want(t, about+", again", begins(j, toolBody("c", test.declared)), test.want)
		var reason error
		if test.want == "unknown" {
			reason = ErrUnknown
		}
		if got := log.calls[id{Tool, "c"}].abandoned; got != reason {
			t.Errorf("%s: the call was abandoned with %v, want %v", about, got, reason)
		}
	}
}

// fixed is a Log that can't change its record of what a tool call asked. It says
// Unknown of a call that is opened under a stricter effect.
type fixed struct {
	*memory
	stricter map[string]bool
}

func (f fixed) Asked(ctx context.Context, key string, now Asked) (Asked, bool, error) {
	f.mu.Lock()
	was, known := f.asked[key]
	f.mu.Unlock()
	if f.stricter[key] = known && now.Effect.Stricter(was.Effect); f.stricter[key] {
		now.Effect = was.Effect
	}
	return f.memory.Asked(ctx, key, now)
}

func (f fixed) Open(ctx context.Context, r Request) (Opened, error) {
	if f.stricter[r.Key] {
		return Opened{Decision: Unknown}, nil
	}
	return f.memory.Open(ctx, r)
}

// The tool does its work under the first effect at most, so it is never done
// under a strict one that nobody recorded.
func TestAStricterEffectThatIsNotRecorded(t *testing.T) {
	log := newMemory()
	first := attempt(t, fixed{log, map[string]bool{}})
	want(t, "pure", begins(first, toolBody("c", "pure")), "run")
	want(t, "once, while it is open", begins(first, toolBody("c", "once")), "unknown")
	want(t, "its end", ends(first, endBody("c", "1")), "409 call c was already given up as `unknown` in this run")
	want(t, "another", begins(first, toolBody("d", "pure")), "run")
	first.Close()
	<-first.Idle()
	second := attempt(t, fixed{log, map[string]bool{}})
	want(t, "pure, in the next attempt", begins(second, toolBody("c", "pure")), "unknown")
	want(t, "the other as once, in the next attempt", begins(second, toolBody("d", "once")), "unknown")
}

// Another call can end while the first `begin` of an idempotent one is being
// written down. The call has not run yet, so it may.
func TestAnIdempotentCallThatBeginsWhileAnotherEnds(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	want(t, "edit", begins(j, toolBody("edit", "once")), "run")
	log.on(func(_ context.Context, method, key string) error {
		if method == "open" && key == "write" {
			want(t, "the end of edit", ends(j, endBody("edit", "1")), "stored")
		}
		return nil
	})
	want(t, "write", begins(j, toolBody("write", "idempotent")), "run")
	log.on(nil)
	want(t, "write in another attempt", begins(attempt(t, log), toolBody("write", "idempotent")), "unknown")
}

// Nothing of an earlier attempt is needed in memory: what is missing is asked
// for.
func TestANewAttemptReplaysFromTheLogAlone(t *testing.T) {
	log := newMemory()
	first := attempt(t, log)
	a, b := message("a"), `{"role":"tool","parts":[{"type":"tool-result","call-id":"i","stored":"c"}]}`
	want(t, "model/1", begins(first, modelBody("model/1", 0, a)), "run")
	want(t, "its end", ends(first, modelEnd("model/1", "[1]", a)), "stored")
	want(t, "c", begins(first, toolBody("c", "once")), "run")
	want(t, "its end", ends(first, endBody("c", `{"x": 1}`)), "stored")
	want(t, "model/2", begins(first, modelBody("model/2", 1, a, b)), "run")

	second := attempt(t, log)
	want(t, "an end without its begin", ends(second, modelEnd("model/2", "[2]", a, b)), "409 call model/2 never began in this run")
	want(t, "model/2 on what it does not have", begins(second, modelBody("model/2", 1, a, b)), "whole")
	want(t, "model/1", begins(second, modelBody("model/1", 0, a)), "replay [1]")
	missing := "409 the conversation of call model/2 has the result of call c, which is not stored in this run"
	want(t, "model/2 before c", begins(second, modelBody("model/2", 1, a, b)), missing)
	want(t, "c", begins(second, toolBody("c", "once")), `replay {"x": 1}`)
	want(t, "the end of c again", ends(second, endBody("c", `{"x": 1}`)), "stored")
	want(t, "another end of c", ends(second, endBody("c", `{"x":1}`)), "409 call c already has another output in this run")
	want(t, "model/2", begins(second, modelBody("model/2", 1, a, b)), "run")
	want(t, "its end", ends(second, modelEnd("model/2", "[2]", a, b)), "stored")

	third := attempt(t, log)
	differs := "409 this run asks for something else than the recorded one: the conversation of call model/1 differs"
	want(t, "another question", begins(third, modelBody("model/1", 0, message("z"))), differs)
	// What a refused call came with is not something to build on.
	want(t, "on the refused one", begins(third, modelBody("model/2", 1, message("z"), a)), "whole")
}

// Two arguments are the same only if their values are.
func TestWhichArgumentsAreTheSame(t *testing.T) {
	for _, test := range []struct {
		a, b string
		same bool
	}{
		{`{"a":1,"b":[true,null]}`, "{ \"b\" : [ true , null ],\n\"a\":1}", true},
		{`"A\/é😀"`, `"\u0041/\u00e9\ud83d\ude00"`, true},
		{`1.10`, `11e-1`, true},
		{`0.00`, `0e7`, true},
		{`1.5E+3`, `1500.0`, true},
		{`[]`, `{}`, false},
		{`[]`, `null`, false},
		{`[[1],2]`, `[1,[2]]`, false},
		{`["a","b"]`, `["b","a"]`, false},
		{`["ab"]`, `["a","b"]`, false},
		{`{"a":"b"}`, `["a","b"]`, false},
		{`{"a":{"b":1}}`, `{"a":{},"b":1}`, false},
		{`"1"`, `1`, false},
		{`"null"`, `null`, false},
		{`true`, `false`, false},
		// A float64 has the same value for both.
		{`12345678901234567890123`, `12345678901234567890124`, false},
		{`0.1`, `0.10000000000000000001`, false},
		// A tool may tell them apart.
		{`1`, `1.0`, false},
		{`{"a":1,"a":2}`, `{"a":2}`, false},
		{`{"a":1,"a":2}`, `{"a":2,"a":1}`, false},
		{`{"a":1}`, `{"A":1}`, false},
	} {
		log := newMemory()
		call := func(arguments string) []byte {
			return beginBody(Tool, "c", "pure", `{"name":"t","arguments":`+arguments+`}`)
		}
		want(t, test.a, begins(attempt(t, log), call(test.a)), "run")
		got := begins(attempt(t, log), call(test.b))
		if same := got == "run"; same != test.same || !same && !strings.HasPrefix(got, "409 ") {
			t.Errorf("%s after %s: %s", test.b, test.a, got)
		}
	}
}

// A body that two readers could take for two things is refused, and nothing of
// it reaches the Log.
func TestABodyThatIsNotClear(t *testing.T) {
	input := `{"name":"t","arguments":{}}`
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(input)))
	tool := func(change func(string) string) []byte {
		return []byte(change(`{"kind":"tool","key":"c","name":"t","effect":"once","input":` + input + `,"input_sha256":"` + sum + `"}`))
	}
	swap := func(old, new string) func(string) string {
		return func(text string) string {
			if !strings.Contains(text, old) {
				t.Errorf("no %s in %s", old, text)
			}
			return strings.Replace(text, old, new, 1)
		}
	}
	ofInput := func(input string) []byte { return beginBody(Tool, "c", "once", input) }
	model := func(change func(string) string) []byte {
		q := modelBody("model/1", 0, message("a"))
		f, err := readFields(q, "input")
		if err != nil {
			t.Fatal(err)
		}
		return beginBody(Model, "model/1", "", change(string(f["input"])))
	}
	deep := strings.Repeat("[", maxDepth) + strings.Repeat("]", maxDepth)
	for about, body := range map[string][]byte{
		"nothing":                      nil,
		"not an object":                []byte("[]"),
		"cut off":                      tool(func(s string) string { return s[:len(s)-1] }),
		"more after it":                tool(func(s string) string { return s + "{}" }),
		"not UTF-8":                    tool(swap(`"t"`, "\"\xff\"")),
		"a key twice":                  tool(swap(`"key":"c"`, `"key":"c","key":"d"`)),
		"a key twice, once escaped":    tool(swap(`"key":"c"`, `"key":"c","\u006bey":"d"`)),
		"an effect twice":              tool(swap(`"effect":"once"`, `"effect":"once","effect":"pure"`)),
		"an effect twice, once null":   tool(swap(`"effect":"once"`, `"effect":null,"effect":"pure"`)),
		"an input twice":               tool(swap(`"input":`, `"input":{},"input":`)),
		"a key in capitals":            tool(swap(`"key"`, `"KEY"`)),
		"no key":                       tool(swap(`"key"`, `"k"`)),
		"an empty key":                 tool(swap(`"c"`, `""`)),
		"a key that is a number":       tool(swap(`"c"`, `1`)),
		"a key with half a character":  tool(swap(`"c"`, `"\ud800"`)),
		"a key with a line break":      tool(swap(`"c"`, `"a\nb"`)),
		"a long key":                   tool(swap(`"c"`, `"`+strings.Repeat("k", maxKey+1)+`"`)),
		"the runner's own key":         tool(swap(`"c"`, `"awman/history"`)),
		"a key of a join":              tool(swap(`"c"`, `"join/1"`)),
		"another kind":                 tool(swap(`"tool"`, `"Tool"`)),
		"an effect that is a number":   tool(swap(`"once"`, `1`)),
		"another hash":                 tool(swap(sum, strings.Repeat("0", 64))),
		"a hash in capitals":           tool(swap(sum, strings.ToUpper(sum))),
		"no hash":                      tool(swap(`input_sha256`, `sha256`)),
		"an input that is a list":      ofInput(`[]`),
		"no name in the input":         ofInput(`{"arguments":{}}`),
		"arguments twice":              ofInput(`{"name":"t","arguments":1,"arguments":2}`),
		"a name twice":                 ofInput(`{"name":"t","name":"u","arguments":1}`),
		"a number out of range":        ofInput(`{"name":"t","arguments":{},"new":[-1e999]}`),
		"half a character":             ofInput(`{"name":"t","arguments":"\udc00"}`),
		"half a character and another": ofInput(`{"name":"t","arguments":"\ud800\u0041"}`),
		"a number like 01":             ofInput(`{"name":"t","arguments":01}`),
		"a number like 1.":             ofInput(`{"name":"t","arguments":1.}`),
		"a word":                       ofInput(`{"name":"t","arguments":nul}`),
		"a comma too many":             ofInput(`{"name":"t","arguments":[1,]}`),
		"a tab in a string":            ofInput("{\"name\":\"t\",\"arguments\":\"\t\"}"),
		"an unknown escape":            ofInput(`{"name":"t","arguments":"\x41"}`),
		"arguments that nest too deep": ofInput(`{"name":"t","arguments":` + deep + `}`),
		"no messages":                  model(swap(`"messages"`, `"Messages"`)),
		"messages twice":               model(swap(`"messages":`, `"messages":{},"messages":`)),
		"new twice":                    model(swap(`"new":`, `"new":[],"new":`)),
		"a base without a count":       model(swap(`"base":null`, `"base":{"sha256":"00"}`)),
		"a base with a count of 1.0":   model(swap(`"base":null`, `"base":{"count":1.0,"sha256":"00"}`)),
		"a base with a count of -1":    model(swap(`"base":null`, `"base":{"count":-1,"sha256":"00"}`)),
	} {
		log := newMemory()
		if got := begins(attempt(t, log), body); !strings.HasPrefix(got, "400 ") {
			t.Errorf("%s: %s", about, got)
		}
		if len(log.did) > 0 {
			t.Errorf("%s: the log was asked %v", about, log.did)
		}
	}
	for about, body := range map[string]string{
		"an output twice":    `{"kind":"tool","key":"c","output":1,"output":2}`,
		"no output":          `{"kind":"tool","key":"c"}`,
		"a hash that is a 1": `{"kind":"model","key":"c","messages_sha256":1,"output":2}`,
		"no key":             `{"kind":"tool","output":1}`,
	} {
		if got := ends(attempt(t, newMemory()), []byte(body)); !strings.HasPrefix(got, "400 ") {
			t.Errorf("an end with %s: %s", about, got)
		}
	}
}

// A result that is named twice in one part would be two answers to the model.
func TestAReferenceThatIsNotClear(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	want(t, "c", begins(j, toolBody("c", "once")), "run")
	want(t, "its end", ends(j, endBody("c", "1")), "stored")
	twice := `{"role":"tool","parts":[{"type":"tool-result","call-id":"i","stored":"d","stored":"c"}]}`
	if got := begins(j, modelBody("model/1", 0, twice)); !strings.HasPrefix(got, "400 ") {
		t.Errorf("got %s", got)
	}
	// Only a field with this name in a part of this type is a reference.
	other := `{"role":"tool","stored":"x","parts":[{"type":"text","stored":"x"},{"type":"tool-result","Stored":"x"},{"type":"tool-result","stored":null},1]}`
	want(t, "no reference", begins(j, modelBody("model/1", 0, other)), "run")
}

// The base of no messages is a base that everyone has. A whole call must never be
// answered with `whole` again.
func TestABaseOfNoMessages(t *testing.T) {
	body := modelBody("model/1", 0, message("a"))
	f, _ := readFields(body, "input")
	for count, expected := range map[int]string{0: "run", 1: "whole"} {
		input := strings.Replace(string(f["input"]), `"base":null`, fmt.Sprintf(`"base":{"count":%d,"sha256":"%s"}`, count, Hash{}), 1)
		want(t, fmt.Sprint("a count of ", count), begins(attempt(t, newMemory()), beginBody(Model, "model/1", "", input)), expected)
	}
}

func TestWhatAJournalForgetsIsAskedFor(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	a, b := message("a"), message("b")
	want(t, "model/1", begins(j, modelBody("model/1", 0, a)), "run")
	j.mu.Lock()
	for i := range maxMessages - 1 {
		j.messages[Chain(Hash{}, fmt.Append(nil, i))] = 1
	}
	j.mu.Unlock()
	// It has room for one more.
	want(t, "model/2", begins(j, modelBody("model/2", 1, a, b)), "run")
	if n := len(j.messages); n != 1 {
		t.Errorf("it has %d messages, want only the new one", n)
	}
	want(t, "on the first", begins(j, modelBody("model/3", 1, a, message("c"))), "whole")
	want(t, "on the second", begins(j, modelBody("model/3", 2, a, b, message("c"))), "run")
}

var errDisk = errors.New("/var/lib/secret: no space left")

// The Log says nothing of its own to aw, and a request that failed leaves the
// call as it was.
func TestALogThatFails(t *testing.T) {
	log := newMemory()
	var fails string
	log.on(func(_ context.Context, method, _ string) error {
		if method == fails {
			return errDisk
		}
		return nil
	})
	j := attempt(t, log)
	lost := func(key string) string { return "500 the record of call " + key + " could not be read or stored" }

	fails = "asked"
	want(t, "asked", begins(j, toolBody("c", "once")), lost("c"))
	fails = "open"
	want(t, "open", begins(j, toolBody("c", "once")), lost("c"))
	want(t, "an end of a call that did not begin", ends(j, endBody("c", "1")), "409 call c never began in this run")
	fails = ""
	want(t, "c", begins(j, toolBody("c", "once")), "run")

	// The output may be there all the same, so no other can take its place.
	fails = "store"
	want(t, "store", ends(j, endBody("c", "1")), lost("c"))
	fails = ""
	want(t, "another output", ends(j, endBody("c", "2")), "409 call c already has another output in this run")
	want(t, "the same output", ends(j, endBody("c", "1")), "stored")
	want(t, "c again", begins(j, toolBody("c", "once")), "replay 1")

	// After a store that failed, the Log decides what the call is.
	for effect, again := range map[string]string{"pure": "run", "once": "unknown"} {
		want(t, effect, begins(j, toolBody(effect, effect)), "run")
		fails = "store"
		want(t, effect+", its end", ends(j, endBody(effect, "1")), lost(effect))
		fails = ""
		want(t, effect+" again", begins(j, toolBody(effect, effect)), again)
	}
	want(t, "the new output of a call that ran again", ends(j, endBody("pure", "2")), "stored")

	a, b := message("a"), message("b")
	want(t, "model/1", begins(j, modelBody("model/1", 0, a)), "run")
	fails = "ask"
	want(t, "ask", begins(j, modelBody("model/1", 0, b)), lost("model/1"))
	want(t, "the end of what was not asked", ends(j, modelEnd("model/1", "[]", b)), "409 call model/1 was never asked with this conversation in this run")
	want(t, "the end of what was", ends(j, modelEnd("model/1", "[]", a)), "stored")
	fails = "history"
	want(t, "history", say(j.History(t.Context())), "500 the history of this run could not be read or stored")
}

// A Log can say what aw is told.
func TestARefusalOfTheLog(t *testing.T) {
	log := newMemory()
	log.on(func(context.Context, string, string) error {
		return refuse(409, "there is no conversation to carry on")
	})
	want(t, "history", say(attempt(t, log).History(t.Context())), "409 there is no conversation to carry on")
}

func TestAHistoryThatIsNotTheSame(t *testing.T) {
	log := newMemory()
	log.history = []json.RawMessage{json.RawMessage(" " + message("a") + "\n"), json.RawMessage(message("b"))}
	j := attempt(t, log)
	answer, err := j.History(t.Context())
	if err != nil || string(answer) != `{"messages":[`+message("a")+","+message("b")+`]}` {
		t.Errorf("got %s, %v", answer, err)
	}
	want(t, "on the first of its messages", begins(j, modelBody("model/1", 1, message("a"), message("c"))), "run")
	for _, other := range []string{" " + message("b"), "[]", "{"} {
		log.history = []json.RawMessage{json.RawMessage(other)}
		want(t, other, say(j.History(t.Context())), "500 the history of this run could not be read or stored")
	}
}

// block makes the Log wait in a method for a key until the returned function is
// called or the attempt ends. arrived gets a value each time.
func block(log *memory, method, key string) (arrived chan struct{}, release func()) {
	arrived, gate := make(chan struct{}, 100), make(chan struct{})
	log.on(func(ctx context.Context, m, k string) error {
		if m != method || k != key {
			return nil
		}
		arrived <- struct{}{}
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})
	return arrived, sync.OnceFunc(func() { close(gate) })
}

// in runs f beside the test and gives its result.
func in(f func() string) chan string {
	c := make(chan string, 1)
	go func() { c <- f() }()
	return c
}

func get(t *testing.T, about string, c chan string) string {
	t.Helper()
	select {
	case got := <-c:
		return got
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: no answer", about)
		return ""
	}
}

// still checks that something has not been answered.
func still(t *testing.T, about string, c chan string) {
	t.Helper()
	select {
	case got := <-c:
		t.Errorf("%s was answered with %q while the log was busy", about, got)
	case <-time.After(20 * time.Millisecond):
	}
}

// An `end` that comes again while the first is being stored gets the same
// answer, and the output is stored once.
func TestTheSameEndTwiceAtOnce(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	want(t, "c", begins(j, toolBody("c", "once")), "run")
	arrived, release := block(log, "store", "c")
	defer release()
	first := in(func() string { return ends(j, endBody("c", "1")) })
	<-arrived
	second := in(func() string { return ends(j, endBody("c", "1")) })
	other := in(func() string { return ends(j, endBody("c", "2")) })
	again := in(func() string { return begins(j, toolBody("c", "once")) })
	still(t, "the second end", second)
	still(t, "another end", other)
	still(t, "a begin", again)
	release()
	want(t, "the first", get(t, "the first", first), "stored")
	want(t, "the second", get(t, "the second", second), "stored")
	want(t, "another", get(t, "another", other), "409 call c already has another output in this run")
	want(t, "a begin", get(t, "a begin", again), "replay 1")
	if log.ended != 1 || len(arrived) != 0 {
		t.Errorf("%d outputs were stored, and the log was asked %d times more", log.ended, len(arrived))
	}
}

// aw gives up on an `end` that hangs and sends it again. What the first one
// began goes on.
func TestAnEndWhoseRequestIsGivenUp(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	want(t, "c", begins(j, toolBody("c", "once")), "run")
	arrived, release := block(log, "store", "c")
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	first := in(func() string { return say(nil, j.End(ctx, endBody("c", "1"))) })
	<-arrived
	waiting, stop := context.WithCancel(t.Context())
	second := in(func() string { return say(nil, j.End(waiting, endBody("c", "1"))) })
	cancel()
	stop()
	want(t, "one that waited", get(t, "the second", second), context.Canceled.Error())
	still(t, "the first", first)
	third := in(func() string { return ends(j, endBody("c", "1")) })
	release()
	want(t, "the third", get(t, "the third", third), "stored")
	// A `begin` that nobody waits for any more must not count as begun.
	want(t, "a begin that was given up", say(j.Begin(ctx, toolBody("d", "once"))), context.Canceled.Error())
	want(t, "the next one", begins(j, toolBody("d", "once")), "run")
}

// Of any number of requests to begin a once call, one is let through.
func TestAOnceCallThatBeginsManyTimesAtOnce(t *testing.T) {
	log := newMemory()
	// Two attempts, for good measure.
	journals := []*Journal{attempt(t, log), attempt(t, log)}
	var wg sync.WaitGroup
	got := make([]string, 40)
	for i := range got {
		wg.Go(func() { got[i] = begins(journals[i%2], toolBody("c", "once")) })
	}
	wg.Wait()
	slices.Sort(got)
	if got[0] != "run" || got[1] != "unknown" || got[len(got)-1] != "unknown" {
		t.Errorf("got %v, want one run", got)
	}
}

// Calls that overlap don't wait for each other.
func TestToolCallsThatOverlap(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	want(t, "slow", begins(j, toolBody("slow", "once")), "run")
	arrived, release := block(log, "store", "slow")
	defer release()
	slow := in(func() string { return ends(j, endBody("slow", "0")) })
	<-arrived
	var wg sync.WaitGroup
	for i := range 50 {
		key, output := fmt.Sprint("c", i), fmt.Sprint(i)
		wg.Go(func() {
			want(t, key, begins(j, toolBody(key, "once")), "run")
			want(t, key+", its end", ends(j, endBody(key, output)), "stored")
			want(t, key+" again", begins(j, toolBody(key, "once")), "replay "+output)
		})
		wg.Go(func() {
			key, asks := fmt.Sprint("model/", i), []string{message("a"), message(key)}
			want(t, key, begins(j, modelBody(key, 0, asks...)), "run")
			want(t, key+", its end", ends(j, modelEnd(key, "[]", asks...)), "stored")
		})
	}
	wg.Wait()
	still(t, "slow", slow)
	release()
	want(t, "slow", get(t, "slow", slow), "stored")
	if log.ended != 51 {
		t.Errorf("%d outputs of tools are stored, want 51", log.ended)
	}
}

// The second question under a key joins the first. The Log hears of both, and the
// output names the one that it answers.
func TestAModelCallThatIsAskedAgainWhileItIsOpen(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	const n = 20
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { want(t, "a begin", begins(j, modelBody("model/1", 0, message(fmt.Sprint(i)))), "run") })
	}
	wg.Wait()
	c := log.calls[id{Model, "model/1"}]
	if len(c.asks) != n {
		t.Errorf("the log heard of %d questions, want %d", len(c.asks), n)
	}
	want(t, "its end", ends(j, modelEnd("model/1", "[]", message("7"))), "stored")
	if c.output.Asked.Messages != name(message("7")) {
		t.Error("the output is stored with another conversation")
	}
	want(t, "that question", begins(attempt(t, log), modelBody("model/1", 0, message("7"))), "replay []")
	want(t, "another", begins(attempt(t, log), modelBody("model/1", 0, message("8"))),
		"409 this run asks for something else than the recorded one: the conversation of call model/1 differs")

	for i := range maxQuestions {
		want(t, "a begin", begins(j, modelBody("model/2", 0, message(fmt.Sprint(i)))), "run")
	}
	want(t, "one too many", begins(j, modelBody("model/2", 0, message("more"))), "429 call model/2 was asked with too many conversations")
	want(t, "one it was asked with", begins(j, modelBody("model/2", 0, message("0"))), "run")
}

// When an attempt ends, nothing of it is answered any more, and each call
// without an output is abandoned once.
func TestTheEndOfAnAttempt(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	for _, key := range []string{"done", "open", "storing"} {
		want(t, key, begins(j, toolBody(key, "once")), "run")
	}
	want(t, "the end of done", ends(j, endBody("done", "1")), "stored")
	arrived, release := block(log, "store", "storing")
	defer release()
	storing := in(func() string { return ends(j, endBody("storing", "1")) })
	<-arrived
	waiting := in(func() string { return ends(j, endBody("storing", "1")) })
	still(t, "the attempt", in(func() string { <-j.Idle(); return "idle" }))
	j.Close()
	j.Close()
	want(t, "an end in flight", get(t, "an end in flight", storing), ErrEnded.Error())
	want(t, "one that waited", get(t, "one that waited", waiting), ErrEnded.Error())
	select {
	case <-j.Idle():
	case <-time.After(10 * time.Second):
		t.Fatal("the journal is never idle")
	}
	for key, reason := range map[string]error{"done": nil, "open": ErrEnded, "storing": ErrEnded} {
		if got := log.calls[id{Tool, key}].abandoned; got != reason {
			t.Errorf("%s was abandoned with %v, want %v", key, got, reason)
		}
	}
	did := len(log.did)
	want(t, "a begin", begins(j, toolBody("open", "once")), ErrEnded.Error())
	want(t, "an end", ends(j, endBody("open", "1")), ErrEnded.Error())
	want(t, "the history", say(j.History(t.Context())), ErrEnded.Error())
	if len(log.did) != did {
		t.Errorf("the log was still asked %v", log.did[did:])
	}
}

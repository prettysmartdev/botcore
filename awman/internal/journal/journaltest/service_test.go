package journaltest

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
)

// The tests in this file are those of the example service in aw's repository
// (`mod tests` of examples/journal-service.rs), one for one and in its order.
// They ask over HTTP handlers, and a service that is started again has nothing
// but its files.

// result is what a request got: an answer, or a status other than success and
// its error.
type result struct {
	status int
	text   string
}

var (
	letRun  = result{200, `{"action":"run"}`}
	unknown = result{200, `{"action":"unknown"}`}
	whole   = result{200, `{"action":"whole"}`}
	stored  = result{204, ""}
)

func replay(output string) result {
	return result{200, `{"action":"replay","output":` + output + `}`}
}

func conflict(format string, args ...any) result {
	return result{409, fmt.Sprintf(format, args...)}
}

func differs(what string) result {
	return conflict("this run asks for something else than the recorded one: the %s differs", what)
}

// client asks a service as aw does.
type client struct {
	t         *testing.T
	directory string
	service   *Service
	log       *[]string
}

func start(t *testing.T) client {
	return startIn(t, t.TempDir())
}

func startIn(t *testing.T, directory string) client {
	log := new([]string)
	return client{t, directory, NewService(directory, Lines(func(line string) { *log = append(*log, line) })), log}
}

// again is the same service after a restart.
func (c client) again() client { return startIn(c.t, c.directory) }

func (c client) send(function, token, body string) result {
	c.t.Helper()
	method, path, _ := strings.Cut(function, " ")
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	c.service.ServeHTTP(w, r)
	if w.Code < 300 {
		return result{w.Code, w.Body.String()}
	}
	var refusal map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &refusal); err != nil || len(refusal) != 1 || refusal["error"] == "" {
		c.t.Errorf("the body of a %d is %q, want an error", w.Code, w.Body)
	}
	return result{w.Code, refusal["error"]}
}

func (c client) want(got, want result, about ...any) {
	c.t.Helper()
	if got != want {
		c.t.Errorf("%v: got %d %s\nwant %d %s", fmt.Sprint(about...), got.status, got.text, want.status, want.text)
	}
}

func sum(text string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(text))) }

// js writes a value as JSON.
func js(v any) string {
	raw, err := encode(v)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

// value reads JSON, for comparing.
func value(t *testing.T, raw string) any {
	t.Helper()
	v, err := decode(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("%v: %s", err, raw)
	}
	return v
}

func (c client) same(got, want string, about ...any) {
	c.t.Helper()
	if !reflect.DeepEqual(value(c.t, got), value(c.t, want)) {
		c.t.Errorf("%s: got %s\nwant %s", fmt.Sprint(about...), got, want)
	}
}

func (c client) beginAs(token, kind, key, effect, input string) result {
	c.t.Helper()
	declared := "null"
	if effect != "" {
		declared = js(effect)
	}
	return c.send("POST /v1/calls/begin", token, fmt.Sprintf(
		`{"kind":%q,"key":%q,"name":null,"effect":%s,"input":%s,"input_sha256":"%s"}`, kind, key, declared, input, sum(input)))
}

// tool begins the call key of a tool that is named after its effect.
func (c client) tool(key, effect string) result {
	c.t.Helper()
	return c.beginAs("t", "tool", key, effect, fmt.Sprintf(`{"id":%q,"name":%q,"arguments":{"n":1}}`, key, effect))
}

func (c client) end(kind, key, output string) result {
	c.t.Helper()
	return c.endAs("t", kind, key, output)
}

func (c client) endAs(token, kind, key, output string) result {
	c.t.Helper()
	return c.send("POST /v1/calls/end", token, fmt.Sprintf(`{"kind":%q,"key":%q,"output":%s}`, kind, key, output))
}

// request is what a model call asks. All but messages is JSON.
type request struct {
	system, tools string
	messages      []string
}

func (q request) with(messages ...string) request {
	q.messages = messages
	return q
}

// input is the `input` that asks for q without its first count messages, which
// are named. setup says whether `system` and `tools` are there.
func (q request) input(count int, setup bool) string {
	base := "null"
	if count > 0 {
		base = fmt.Sprintf(`{"count":%d,"sha256":%q}`, count, chainOf(q.messages[:count]))
	}
	system, tools := "", ""
	if setup {
		system, tools = `"system":`+q.system+`,`, `"tools":`+q.tools+`,`
	}
	return fmt.Sprintf(`{%s"system_sha256":%q,"messages":{"base":%s,"new":[%s],"sha256":%q},%s"tools_sha256":%q,"params":[],"meta":[]}`,
		system, sum(q.system), base, strings.Join(q.messages[count:], ","), chainOf(q.messages), tools, sum(q.tools))
}

// json is q as `GET /requests/<key>` answers it.
func (q request) json() string {
	return fmt.Sprintf(`{"system":%s,"tools":%s,"messages":[%s],"params":[],"meta":[]}`, q.system, q.tools, strings.Join(q.messages, ","))
}

// chainOf is the chain over messages, as the protocol page describes it.
func chainOf(messages []string) string {
	chain := make([]byte, 32)
	for _, m := range messages {
		one := sha256.Sum256([]byte(m))
		both := sha256.Sum256(append(chain, one[:]...))
		chain = both[:]
	}
	return fmt.Sprintf("%x", chain)
}

func user(text string) string {
	return `{"role":"user","parts":[{"type":"text","text":` + js(text) + `}]}`
}

func assistant(text string) string {
	return `{"role":"assistant","parts":[{"type":"text","text":` + js(text) + `}]}`
}

// says is a request with these messages of the user.
func says(texts ...string) request {
	q := request{system: "[]", tools: "[]"}
	for _, text := range texts {
		q.messages = append(q.messages, user(text))
	}
	return q
}

func asks(system, tool string, texts ...string) request {
	q := says(texts...)
	q.system, q.tools = js([]string{system}), `[{"name":`+js(tool)+`}]`
	return q
}

// withTool is a request whose conversation has a tool call and its result.
func withTool(system, path string) request {
	return request{system: js([]string{system}), tools: "[]", messages: []string{
		user("go"),
		`{"role":"assistant","parts":[{"type":"tool-call","id":"c","name":"read","arguments":` + js(path) + `}]}`,
		`{"role":"tool","parts":[{"type":"tool-result","call-id":"c","content":[],"is-error":false}]}`,
	}}
}

// model begins a model call with all of q in it.
func (c client) model(key string, q request) result {
	c.t.Helper()
	return c.beginAs("t", "model", key, "", q.input(0, true))
}

// modelAfter begins it without the first count messages, `system` and `tools`.
func (c client) modelAfter(key string, q request, count int) result {
	c.t.Helper()
	return c.beginAs("t", "model", key, "", q.input(count, false))
}

// modelOn begins it for the run token, without the first count messages.
func (c client) modelOn(token, key string, messages []string, count int) result {
	c.t.Helper()
	return c.beginAs(token, "model", key, "", says().with(messages...).input(count, true))
}

func (c client) answered(key string, q request, output string) result {
	c.t.Helper()
	return c.answeredAs("t", key, q.messages, output)
}

func (c client) answeredAs(token, key string, messages []string, output string) result {
	c.t.Helper()
	return c.send("POST /v1/calls/end", token, fmt.Sprintf(
		`{"kind":"model","key":%q,"messages_sha256":%q,"output":%s}`, key, chainOf(messages), output))
}

// asked is the request of a model call, put together again.
func (c client) asked(token, key string) string {
	c.t.Helper()
	got := c.send("GET /requests/"+key, token, "")
	if got.status != 200 {
		c.t.Fatalf("the request of %s: %v", key, got)
	}
	return got.text
}

func (c client) path(token string) string {
	return filepath.Join(c.directory, sum(token)+".jsonl")
}

func (c client) kept(token string) string {
	c.t.Helper()
	text, err := os.ReadFile(c.path(token))
	if err != nil {
		c.t.Fatal(err)
	}
	return string(text)
}

func TestAnOutputIsGivenBackByteForByte(t *testing.T) {
	c := start(t)
	output := "{\"b\": 1.10,\n \"a\": 123456789012345678901234567890}"
	c.want(c.tool("c", "once"), letRun)
	c.want(c.end("tool", "c", output), stored)
	c.want(c.tool("c", "once"), replay(output))
	c.want(c.again().tool("c", "once"), replay(output), "after a restart")
}

func TestAToolCallThatDiffersIsRefused(t *testing.T) {
	c := start(t)
	begin := func(key, input string) result { return c.beginAs("t", "tool", key, "pure", input) }
	for _, call := range []struct {
		key   string
		ended bool
	}{{"done", true}, {"cut-off", false}} {
		c.want(begin(call.key, `{"name":"add","arguments":{"a":1,"b":2}}`), letRun)
		again := letRun
		if call.ended {
			c.want(c.end("tool", call.key, "3"), stored)
			again = replay("3")
		}
		c.want(begin(call.key, `{"name":"add","arguments":{"b":2, "a":1}}`), again, "the same in another order")
		for _, other := range []struct{ name, input string }{
			{"add", `{"name":"add","arguments":{"a":1,"b":3}}`},
			{"sub", `{"name":"sub","arguments":{"a":1,"b":2}}`},
		} {
			c.want(begin(call.key, other.input), differs(fmt.Sprintf("tool or its arguments of call %s (%s)", call.key, other.name)))
		}
	}
}

func TestAModelCallIsComparedByItsConversation(t *testing.T) {
	c := start(t)
	recorded := withTool("Be brief.", "a.txt")
	c.want(c.model("model/1", recorded), letRun)
	c.want(c.answered("model/1", recorded, "[]"), stored)
	c.want(c.model("model/1", recorded), replay("[]"))
	if len(*c.log) != 0 {
		t.Errorf("logged %q of an equal call", *c.log)
	}
	c.want(c.model("model/1", withTool("Be kind.", "a.txt")), replay("[]"), "another system prompt")
	if want := []string{"model/1: `system` differs from the recorded call; replaying it"}; !slices.Equal(*c.log, want) {
		t.Errorf("logged %q, want %q", *c.log, want)
	}
	c.want(c.model("model/1", withTool("Be brief.", "b.txt")), differs("conversation of call model/1"))
	c.want(c.model("model/1", recorded.with(recorded.messages[:2]...)), differs("conversation of call model/1"), "a shorter one")
}

func TestAModelCallThatWasCutOffRunsAgainWithAnyInput(t *testing.T) {
	c := start(t)
	first, second := withTool("", "a.txt"), withTool("", "b.txt")
	c.want(c.model("model/1", first), letRun)
	c.want(c.model("model/1", second), letRun)
	c.want(c.answered("model/1", second, "[]"), stored)
	c.want(c.model("model/1", second), replay("[]"))
	c.want(c.model("model/1", first), differs("conversation of call model/1"))
}

// A `begin` that aw gave up on can arrive after that of the call that took its
// key.
func TestAnOutputIsStoredWithTheConversationItAnswers(t *testing.T) {
	givenUp := asks("Work.", "read", "a", "b")
	wentOn := asks("Rest.", "none", "a", "b", "c")
	for _, restarted := range []bool{false, true} {
		t.Run(fmt.Sprint("restarted=", restarted), func(t *testing.T) {
			c := start(t)
			c.want(c.model("model/1", wentOn), letRun)
			c.want(c.model("model/1", givenUp), letRun)
			c.same(c.asked("t", "model/1"), givenUp.json(), "the last to arrive")
			if restarted {
				c = c.again()
			}
			c.want(c.answered("model/1", wentOn, "[1]"), stored)
			if restarted {
				c = c.again()
			}
			c.same(c.asked("t", "model/1"), wentOn.json())
			c.want(c.model("model/1", wentOn), replay("[1]"))
			c.want(c.model("model/1", givenUp), differs("conversation of call model/1"))
			c.want(c.answered("model/1", givenUp, "[2]"), conflict("call model/1 already has another output in this run"))
			c.want(c.answered("model/1", wentOn, "[1]"), stored)
			c.same(c.asked("t", "model/1"), wentOn.json())
		})
	}
}

// Two runs that share a token by mistake may get the same answer.
func TestTheSameBytesForAnotherConversationAreAnotherOutput(t *testing.T) {
	one, two := says("one"), says("two")
	for _, order := range [][2]request{{one, two}, {two, one}} {
		c := start(t)
		first, second := order[0], order[1]
		c.want(c.model("model/1", one), letRun)
		c.want(c.model("model/1", two), letRun)
		c.want(c.answered("model/1", first, "[]"), stored)
		for _, c := range []client{c, c.again()} {
			c.want(c.answered("model/1", second, "[]"), conflict("call model/1 already has another output in this run"))
			c.want(c.answered("model/1", first, "[]"), stored, "sent again")
			c.want(c.model("model/1", first), replay("[]"))
		}
	}
}

func TestAnOutputForAConversationNeverAskedIsRefused(t *testing.T) {
	c := start(t)
	asked, other := says("a"), says("b")
	c.want(c.model("model/1", asked), letRun)
	c.want(c.model("model/2", other), letRun)
	never := conflict("call model/1 was never asked with this conversation in this run")
	c.want(c.answered("model/1", other, "[]"), never)
	c.want(c.model("model/1", asked), letRun, "nothing was stored")
	c.want(c.answered("model/1", asked, "[]"), stored)
	c.want(c.answered("model/1", other, "[]"), never)
	c.want(c.end("model", "model/2", "[]"), result{400, "the `end` of model call model/2 has no `messages_sha256`"})
}

func TestAConversationIsPutTogetherFromWhatIsNew(t *testing.T) {
	c := start(t)
	long := strings.Repeat("x", 10_000)
	calls := []struct {
		key   string
		asks  request
		after int // or -1 for all of it
	}{
		{"model/1", says(long, "b"), -1},
		// Appended to, then compacted, then edited in the middle.
		{"model/2", says(long, "b", "c", "d"), 2},
		{"model/3", says("short", "d"), 0},
		{"model/4", says(long, "b", "x", "d"), 2},
		{"model/5", says(long, "b", "x", "d"), 4},
		{"model/6", says(), 0},
	}
	for _, call := range calls {
		if call.after < 0 {
			c.want(c.model(call.key, call.asks), letRun, call.key)
		} else {
			c.want(c.modelAfter(call.key, call.asks, call.after), letRun, call.key)
		}
		c.want(c.answered(call.key, call.asks, "[]"), stored)
	}
	for _, c := range []client{c, c.again()} {
		for _, call := range calls {
			c.same(c.asked("t", call.key), call.asks.json(), call.key)
			// A rerun may split a conversation in another way.
			c.want(c.model(call.key, call.asks), replay("[]"), call.key)
		}
	}
	// The reruns were compared by name, and none was written down again.
	if n := strings.Count(c.kept("t"), long); n != 1 {
		t.Errorf("the file has the long message %d times", n)
	}
}

// A key is given out again when its answer was cut off, also for another
// conversation. What it had asked stays, for those that build on it.
func TestACallBuildsOnAnyConversationTheRunHas(t *testing.T) {
	c := start(t)
	main, side := asks("Work.", "read", "a", "b"), asks("Sum up.", "none", "x")
	c.want(c.model("model/1", main), letRun)
	c.want(c.model("model/1", side), letRun)
	more := asks("Work.", "read", "a", "b", "c")
	c.want(c.modelAfter("model/1", more, 2), letRun)
	// On the first message alone, and with a prompt from elsewhere.
	other := asks("Sum up.", "read", "a", "z")
	for _, c := range []client{c, c.again()} {
		c.want(c.modelAfter("model/2", other, 1), letRun)
		c.same(c.asked("t", "model/1"), more.json())
		c.same(c.asked("t", "model/2"), other.json())
	}
}

func TestWhatTheRunDoesNotHaveIsAskedFor(t *testing.T) {
	c := start(t)
	known := asks("Work.", "read", "a", "b")
	next := asks("Work.", "read", "a", "b", "c")
	c.want(c.modelAfter("model/1", next, 2), whole)
	c.want(c.model("model/1", known), letRun)
	for _, ask := range []struct {
		about string
		asks  request
		count int
	}{
		{"other messages", asks("Work.", "read", "a", "c", "d"), 2},
		{"not from the beginning", asks("Work.", "read", "b"), 1},
		{"another system prompt", asks("Rest.", "read", "a", "b"), 2},
		{"other tools", asks("Work.", "write", "a", "b"), 2},
		{"another system prompt and no messages", asks("Rest.", "read"), 0},
	} {
		c.want(c.modelAfter("model/2", ask.asks, ask.count), whole, ask.about)
	}
	miscounted := strings.Replace(next.input(2, false), `"count":2`, `"count":1`, 1)
	c.want(c.beginAs("t", "model", "model/2", "", miscounted), whole, "a count that is not that of the messages")
	// Nothing of that was noted.
	c.want(c.modelAfter("model/2", next, 2), letRun)
	c.same(c.asked("t", "model/2"), next.json())
}

func TestWhatAReplayedCallWasAskedWithIsKeptAndItsRecordStays(t *testing.T) {
	c := start(t)
	recorded := asks("It is Monday.", "read", "a")
	c.want(c.model("model/1", recorded), letRun)
	c.want(c.answered("model/1", recorded, "[]"), stored)
	var kept []string
	for range 2 {
		c.want(c.model("model/1", asks("It is Friday.", "read", "a")), replay("[]"))
		c.same(c.asked("t", "model/1"), recorded.json())
		kept = append(kept, c.kept("t"))
	}
	if strings.Count(kept[0], "Friday") != 1 || kept[0] != kept[1] {
		t.Errorf("the file after one replay and after two:\n%s\n%s", kept[0], kept[1])
	}
	second := c.again()
	next := asks("It is Friday.", "read", "a", "b")
	c.want(second.modelAfter("model/2", next, 1), letRun)
	c.same(second.asked("t", "model/2"), next.json())
	c.same(second.asked("t", "model/1"), recorded.json())
}

func TestARequestThatIsWrongInItselfIsRefused(t *testing.T) {
	c := start(t)
	q := asks("s", "t", "a")
	for _, wrong := range []struct{ is, not, text string }{
		{chainOf(q.messages), chainOf([]string{user("b")}), "the conversation of call model/1 is not the one its `sha256` names"},
		{sum(q.system), sum("[1]"), "the `system_sha256` of call model/1 is not the SHA-256 of its `system`"},
		{sum(q.tools), sum("[1]"), "the `tools_sha256` of call model/1 is not the SHA-256 of its `tools`"},
	} {
		input := strings.Replace(q.input(0, true), wrong.is, wrong.not, 1)
		c.want(c.beginAs("t", "model", "model/1", "", input), result{400, wrong.text})
	}
}

func TestANameIsLowercaseHex(t *testing.T) {
	hash := journal.Hash(sha256.Sum256([]byte("a")))
	if got, ok := journal.ParseHash(hash.String()); !ok || got != hash {
		t.Errorf("ParseHash(%s) = %s, %v", hash, got, ok)
	}
	for _, text := range []string{"", "ab", strings.ToUpper(hash.String()), hash.String()[2:] + "é", hash.String() + "0"} {
		if _, ok := journal.ParseHash(text); ok {
			t.Errorf("ParseHash takes %q", text)
		}
	}
}

func TestAReferenceStandsForTheStoredResult(t *testing.T) {
	c := start(t)
	asked := func(parts string) request {
		return says().with(user("a"), `{"role":"tool","parts":[`+parts+`]}`)
	}
	named := asked(`{"type":"tool-result","call-id":"c","stored":"c#2"}`)
	missing := conflict("the conversation of call model/1 has the result of call c#2, which is not stored in this run")
	c.want(c.model("model/1", named), missing)
	c.want(c.tool("c#2", "once"), letRun)
	c.want(c.model("model/1", named), missing, "it has not ended")
	// One that does not come to its own hash is that first of all.
	wrong := strings.Replace(named.input(0, true), chainOf(named.messages), chainOf(nil), 1)
	if got := c.beginAs("t", "model", "model/1", "", wrong); got.status != 400 {
		t.Errorf("a wrong hash and a missing result: %v", got)
	}
	c.want(c.end("tool", "c#2", `{"call-id":"c","content":[{"type":"text","text":"ok"}],"is-error":false,"status":"exit 0","ext":[["k","1"]]}`), stored)
	c.want(c.model("model/1", named), letRun)
	told := asked(`{"type":"tool-result","call-id":"c","content":[{"type":"text","text":"ok"}],"is-error":false,"ext":[["k","1"]]}`)
	for _, c := range []client{c, c.again()} {
		c.same(c.asked("t", "model/1"), told.json())
	}
	c.want(c.send("GET /requests/model/9", "t", ""), result{404, "call model/9 never began in this run"})
}

func TestAToolCallThatWasCutOffGoesByItsEffect(t *testing.T) {
	c := start(t)
	for effect, again := range map[string]result{"pure": letRun, "idempotent": letRun, "once": unknown, "new": unknown} {
		c.want(c.tool(effect, effect), letRun)
		c.want(c.tool(effect, effect), again, effect)
		c.want(c.tool(effect, effect), again, effect, ", once more")
	}
}

func TestAnIdempotentCallRunsAgainOnlyWhileNoLaterOneIsStored(t *testing.T) {
	// Whether the other call began before or after it does not matter.
	for _, order := range [][2]string{{"write", "edit"}, {"edit", "write"}} {
		c := start(t)
		c.want(c.tool("before", "once"), letRun)
		c.want(c.end("tool", "before", "1"), stored)
		effects := map[string]string{"write": "idempotent", "edit": "once"}
		for _, key := range order {
			c.want(c.tool(key, effects[key]), letRun)
		}
		c.want(c.tool("read", "pure"), letRun)
		// A model call changes nothing.
		asked := withTool("", "a.txt")
		c.want(c.model("model/2", asked), letRun)
		c.want(c.answered("model/2", asked, "[]"), stored)
		c.want(c.tool("write", "idempotent"), letRun)
		c.want(c.end("tool", "edit", "1"), stored)
		c.want(c.again().tool("write", "idempotent"), unknown, "after a restart")
		c.want(c.tool("write", "idempotent"), unknown, "it began when it first did")
		c.want(c.tool("read", "pure"), letRun)
	}
}

func TestAnEndAfterUnknownIsRefused(t *testing.T) {
	c := start(t)
	c.want(c.tool("c", "once"), letRun)
	c.want(c.tool("c", "once"), unknown)
	late := conflict("call c was already given up as `unknown` in this run")
	c.want(c.end("tool", "c", "1"), late)
	second := c.again()
	c.want(second.end("tool", "c", "1"), late, "after a restart")
	c.want(second.tool("c", "once"), unknown)
}

// Two attempts of one run, both alive, in turns.
func TestOfTwoAttemptsTheFirstOutputWins(t *testing.T) {
	c := start(t)
	asked := withTool("", "a.txt")
	for range 2 {
		c.want(c.model("model/1", asked), letRun)
		c.want(c.tool("read", "pure"), letRun)
	}
	for key, end := range map[string]func(output string) result{
		"read":    func(output string) result { return c.end("tool", "read", output) },
		"model/1": func(output string) result { return c.answered("model/1", asked, output) },
	} {
		c.want(end(`["new"]`), stored)
		c.want(end(`["old"]`), conflict("call %s already has another output in this run", key))
		c.want(end(`["new"]`), stored, "sent again")
	}
	c.want(c.model("model/1", asked), replay(`["new"]`))
	c.want(c.tool("read", "pure"), replay(`["new"]`))
}

func TestAnInputWithoutAValueIsRefused(t *testing.T) {
	c := start(t)
	unreadable := func(got result, key string) {
		t.Helper()
		if got.status != 400 || !strings.HasPrefix(got.text, "the `input` of call "+key+" cannot be read: ") {
			t.Errorf("got %v, want it unreadable", got)
		}
	}
	for _, number := range []string{"1e999", "2e999"} {
		unreadable(c.beginAs("t", "tool", "c", "pure", `{"name":"add","arguments":{"a":`+number+`}}`), "c")
	}
	model := func(messages, setup string) result {
		return c.beginAs("t", "model", "m", "", `{"messages":`+messages+setup+`}`)
	}
	empty := sum("[]")
	setup := fmt.Sprintf(`,"system":[],"tools":[],"system_sha256":%q,"tools_sha256":%q`, empty, empty)
	unreadable(model("[]", setup), "m")
	unreadable(model(`{"base":null,"new":[1e999],"sha256":""}`, setup), "m")
	// The example takes a message that is not an object as far as its hash.
	unreadable(model(`{"base":null,"new":["x"],"sha256":""}`, setup), "m")
	odd := `{"base":null,"new":[{"role":"x"},{"parts":1}],"sha256":""}`
	c.want(model(odd, setup), result{400, "the conversation of call m is not the one its `sha256` names"})
	if got := model(odd, ""); got.status != 400 {
		t.Errorf("without the hashes: %v", got)
	}
}

func TestFieldsItDoesNotKnowAreIgnored(t *testing.T) {
	c := start(t)
	input := `{"name":"t","arguments":{},"new":1}`
	begin := fmt.Sprintf(`{"kind":"tool","key":"c","name":"t","effect":"once","input":%s,"input_sha256":%q,"new":1,"KEY":"d","new":2}`, input, sum(input))
	c.want(c.send("POST /v1/calls/begin", "t", begin), letRun)
	c.want(c.send("POST /v1/calls/end", "t", `{"kind":"tool","key":"c","output":1,"new":1}`), stored)
	c.want(c.send("POST /v1/calls/begin", "t", begin), replay("1"))
}

func TestAnEndMayComeTwiceButNotWithoutABegin(t *testing.T) {
	c := start(t)
	never := conflict("call c never began in this run")
	c.want(c.end("tool", "c", "1"), never)
	c.want(c.tool("c", "once"), letRun)
	c.want(c.end("model", "c", "1"), never, "a key belongs to its kind")
	for range 2 {
		c.want(c.end("tool", "c", "1"), stored)
	}
	c.want(c.tool("c", "once"), replay("1"))
}

func TestATokenNamesARunAndStaysOffTheDisk(t *testing.T) {
	c := start(t)
	begin := func(token string) result {
		return c.beginAs(token, "tool", "c", "once", `{"name":"t","arguments":{}}`)
	}
	c.want(begin("s3cret"), letRun)
	c.want(begin("other"), letRun)
	c.want(begin("s3cret"), unknown)
	entries, err := os.ReadDir(c.directory)
	if err != nil || len(entries) != 2 {
		t.Fatalf("%d files, %v", len(entries), err)
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0o077 != 0 {
			t.Errorf("others than its owner may read %s: %v", entry.Name(), info.Mode())
		}
		text, _ := os.ReadFile(filepath.Join(c.directory, entry.Name()))
		if strings.Contains(entry.Name(), "s3cret") || bytes.Contains(text, []byte("s3cret")) {
			t.Errorf("the token is in %s", entry.Name())
		}
	}
	if got := c.send("POST /v1/calls/begin", "", "{}"); got.status != 401 {
		t.Errorf("without a token: %v", got)
	}
}

func TestARequestItCannotTakeIsRefused(t *testing.T) {
	c := start(t)
	for _, wrong := range []struct {
		function, body string
		status         int
	}{
		{"GET /v1/calls/begin", "", 404},
		{"POST /v1/calls/begin", "{", 400},
		{"POST /v1/calls/begin", `{"kind":"tool","key":"c","name":"t","effect":"pure","input":{},"input_sha256":"00"}`, 400},
	} {
		if got := c.send(wrong.function, "t", wrong.body); got.status != wrong.status {
			t.Errorf("%s %s: %v, want a %d", wrong.function, wrong.body, got, wrong.status)
		}
	}
}

// talks records a run that asks the model with messages and gets an answer that
// calls the tools ids.
func (c client) talks(token string, messages []string, ids ...string) {
	c.t.Helper()
	c.want(c.modelOn(token, "model/1", messages, 0), letRun)
	events := []string{`{"type":"text-delta","text":"Let me "}`, `{"type":"text-delta","text":"look."}`}
	for _, id := range ids {
		events = append(events, `{"type":"tool-call","id":`+js(id)+`,"name":"t","arguments":"{}"}`)
	}
	events = append(events, `{"type":"stop","reason":"end-turn"}`)
	c.want(c.answeredAs(token, "model/1", messages, "["+strings.Join(events, ",")+"]"), stored)
}

// history is the messages of the history of the run token, as they were given.
func (c client) history(token string) []string {
	c.t.Helper()
	got := c.send("GET /v1/history", token, "")
	if got.status != 200 {
		c.t.Fatalf("the history of %s: %v", token, got)
	}
	var answer map[string][]json.RawMessage
	if err := json.Unmarshal([]byte(got.text), &answer); err != nil || len(answer) != 1 {
		c.t.Fatalf("the history of %s is %s, %v", token, got.text, err)
	}
	messages := []string{}
	for _, m := range answer["messages"] {
		messages = append(messages, string(m))
	}
	return messages
}

func (c client) wantHistory(token string, want []string, about ...any) {
	c.t.Helper()
	c.same("["+strings.Join(c.history(token), ",")+"]", "["+strings.Join(want, ",")+"]", about...)
}

func TestANumberedTokenNamesTheRunBeforeIt(t *testing.T) {
	for token, want := range map[string]string{
		"trip.2": "trip.1", "a.b.10": "a.b.9", "trip.1": "", "trip.0": "", "trip.two": "", "trip": "", "7": "",
	} {
		if before, ok := carriesOn(token); before != want || ok != (want != "") {
			t.Errorf("%s carries on %q, want %q", token, before, want)
		}
	}
}

func TestTheFirstRunOfAConversationHasNoHistory(t *testing.T) {
	c := start(t)
	for _, token := range []string{"trip.1", "t"} {
		c.want(c.send("GET /v1/history", token, ""), result{200, `{"messages":[]}`})
	}
	c.want(c.send("GET /v1/history", "trip.2", ""),
		conflict("the run before this one has no model call, so there is no conversation to carry on"))
	if files, _ := os.ReadDir(c.directory); len(files) != 0 {
		t.Errorf("asking started a run: %v", files)
	}
}

func TestARunCarriesOnTheWholeConversationBeforeIt(t *testing.T) {
	c := start(t)
	answer := assistant("Let me look.")
	c.talks("trip.1", []string{user("one")})
	first := []string{user("one"), answer}
	c.wantHistory("trip.2", first)
	// The run's requests have its history in them, so the next one gets the
	// conversation from the beginning.
	c.talks("trip.2", []string{user("one"), answer, user("two")})
	c.wantHistory("trip.3", []string{user("one"), answer, user("two"), answer})
}

func failedResult(id, text string) string {
	return fmt.Sprintf(`{"type":"tool-result","call-id":%q,"content":[{"type":"text","text":%q}],"is-error":true}`, id, text)
}

func TestAHistoryHasAResultForEachCall(t *testing.T) {
	c := start(t)
	c.talks("trip.1", []string{user("one")}, "never", "a", "b", "b")
	for _, call := range []struct {
		key, id string
		ends    bool
	}{{"b#2", "b", true}, {"a", "a", false}, {"b#3", "b", false}, {"x", "x", true}} {
		c.want(c.beginAs("trip.1", "tool", call.key, "once", fmt.Sprintf(`{"id":%q,"name":"t","arguments":{}}`, call.id)), letRun)
		if call.ends {
			c.want(c.endAs("trip.1", "tool", call.key, `{"call-id":"b","content":[],"is-error":false,"status":null}`), stored)
		}
	}
	messages := c.history("trip.2")
	if len(messages) != 3 {
		t.Fatalf("%d messages: %v", len(messages), messages)
	}
	// In the order of the calls, and none of `x`, which the answer did not ask
	// for.
	c.same(messages[2], `{"role":"tool","parts":[`+strings.Join([]string{
		failedResult("never", notRun),
		failedResult("a", cutOff),
		`{"type":"tool-result","call-id":"b","content":[],"is-error":false,"status":null}`,
		failedResult("b", cutOff),
	}, ",")+`]}`)
	if n := strings.Count(messages[1], `"type"`); n != 5 {
		t.Errorf("the answer has %d parts: %s", n, messages[1])
	}
}

// An id that comes again is taken for the last answer only when its call began
// after that was stored.
func TestAHistoryHasTheResultsOfTheLastAnswer(t *testing.T) {
	c := start(t)
	tool := func(key string) {
		c.want(c.beginAs("trip.1", "tool", key, "once", `{"id":"a","name":"t","arguments":{}}`), letRun)
		c.want(c.endAs("trip.1", "tool", key, `{"call-id":"a","content":[{"type":"text","text":"`+key+`"}],"is-error":false}`), stored)
	}
	c.want(c.modelOn("trip.1", "model/1", []string{user("one")}, 0), letRun)
	// It began while the model still thought, so another answer asked.
	tool("a")
	c.talks("trip.1", []string{user("one")}, "a")
	tool("a#2")
	messages := c.history("trip.2")
	c.same(messages[2], `{"role":"tool","parts":[{"type":"tool-result","call-id":"a","content":[{"type":"text","text":"a#2"}],"is-error":false}]}`)
}

func TestALeftoverBeginDoesNotCutAHistoryShort(t *testing.T) {
	one, two, answer := user("one"), user("two"), assistant("Let me look.")
	whole := []string{one, two, answer}
	next := []string{one, two, answer, user("three")}
	other := []string{user("summary")}
	for _, test := range []struct {
		about string
		asked [][]string
		want  []string
	}{
		{"the beginning of the answered one", [][]string{{one}}, whole},
		{"the same", [][]string{{one, two}}, whole},
		{"both", [][]string{{one, two}, {one}}, whole},
		{"what the run was about to ask", [][]string{next}, next},
		{"the same, behind a leftover", [][]string{next, {one}}, next},
		{"another conversation, such as a compacted one", [][]string{other}, other},
	} {
		c := start(t)
		c.talks("trip.1", []string{one, two})
		for i, messages := range test.asked {
			c.want(c.modelOn("trip.1", fmt.Sprint("model/", i+2), messages, 0), letRun)
		}
		c.wantHistory("trip.2", test.want, test.about)
	}
}

// The `begin` of a question that the user took back arrives after that of the
// next one, which is answered.
func TestALateBeginDoesNotChangeTheHistory(t *testing.T) {
	c := start(t)
	wentOn := []string{user("one"), user("two")}
	c.want(c.modelOn("trip.1", "model/1", wentOn, 0), letRun)
	c.want(c.modelOn("trip.1", "model/1", wentOn[:1], 0), letRun)
	c.want(c.answeredAs("trip.1", "model/1", wentOn, `[{"type":"text-delta","text":"Yes."},{"type":"stop","reason":"end-turn"}]`), stored)
	c.wantHistory("trip.2", append(wentOn, assistant("Yes.")))
}

// The run was cut off before the call that went on had an answer, and the
// `begin` that it gave up on arrives after that call's.
func TestALateBeginDoesNotCutTheHistoryOfACutOffRunShort(t *testing.T) {
	type begin struct {
		key      string
		messages []string
	}
	wentOn := []string{user("one"), assistant("Yes."), user("two"), user("three")}
	endsWith := func(want []string, begins ...begin) {
		t.Helper()
		c := start(t)
		for _, b := range begins {
			c.want(c.modelOn("trip.1", b.key, b.messages, 0), letRun, b.key)
		}
		c.again().wantHistory("trip.2", want, begins)
	}
	asked, whole := begin{"model/1", wentOn[:1]}, begin{"model/2", wentOn}
	for _, late := range []string{"model/1", "model/2"} {
		endsWith(wentOn, asked, whole, begin{late, wentOn[:3]})
		// It may be the first to arrive under its key, or one of several.
		endsWith(wentOn, whole, begin{late, wentOn[:3]})
		endsWith(wentOn, whole, begin{late, wentOn[:3]}, begin{late, wentOn[:1]})
	}
	// Of two that go on in another way, the last to arrive counts.
	other := []string{user("one"), user("four")}
	endsWith(other, whole, begin{"model/2", other}, begin{"model/2", wentOn[:1]})
}

func TestAHistoryStaysAsItWasFirstGiven(t *testing.T) {
	c := start(t)
	c.want(c.modelOn("trip.1", "model/1", []string{user("one")}, 0), letRun)
	// The run before was cut off before it had an answer.
	c.wantHistory("trip.2", []string{user("one")})
	c.talks("trip.1", []string{user("one")})
	c.wantHistory("trip.2", []string{user("one")})
	c.again().wantHistory("trip.2", []string{user("one")}, "after a restart")
}

func TestAHistoryIsGivenInTheSameBytesAfterARestart(t *testing.T) {
	c := start(t)
	c.talks("trip.1", []string{user("é \"one\"\n")}, "a")
	c.want(c.beginAs("trip.1", "tool", "a", "once", `{"id":"a","name":"t","arguments":{}}`), letRun)
	c.want(c.endAs("trip.1", "tool", "a", `{"call-id": "a", "content":[],"is-error":false,"more":0.10000000000000003}`), stored)
	ask := func(c client) string { return c.send("GET /v1/history", "trip.2", "").text }
	given := ask(c)
	if strings.Count(given, "role") != 3 {
		t.Errorf("the history is %s", given)
	}
	if again, restarted := ask(c), ask(c.again()); again != given || restarted != given {
		t.Errorf("given as\n%s\nthen as\n%s\nand after a restart as\n%s", given, again, restarted)
	}
	// What is kept is what was given, whatever would be written now.
	odd := func(text string) string {
		return strings.Replace(text, `"parts":[`, `"parts" : [ `, 1)
	}
	kept := c.kept("trip.2")
	if odd(kept) == kept {
		t.Fatalf("no parts in %s", kept)
	}
	if err := os.WriteFile(c.path("trip.2"), []byte(odd(kept)), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := ask(c.again()); got != odd(given) {
		t.Errorf("got %s\nwant %s", got, odd(given))
	}
}

func TestAModelCallCanBuildOnTheHistory(t *testing.T) {
	c := start(t)
	long := strings.Repeat("x", 10_000)
	c.talks("trip.1", []string{user(long)})
	c.want(c.modelOn("trip.2", "model/1", []string{user(long), user("two")}, 1), whole, "it was never given")
	all := append(c.history("trip.2"), user("two"))
	// One that was shortened after its first message.
	shorter := []string{all[0], user("three")}
	calls := []struct {
		key      string
		messages []string
		count    int
	}{{"model/1", all, 2}, {"model/2", shorter, 1}}
	for _, call := range calls {
		c.want(c.modelOn("trip.2", call.key, call.messages, call.count), letRun)
		c.want(c.answeredAs("trip.2", call.key, call.messages, "[]"), stored)
	}
	for _, c := range []client{c, c.again()} {
		for _, call := range calls {
			c.same(c.asked("trip.2", call.key), says().with(call.messages...).json(), call.key)
			// However a rerun splits the conversation.
			c.want(c.modelOn("trip.2", call.key, call.messages, 1), replay("[]"), call.key)
			c.want(c.modelOn("trip.2", call.key, call.messages, 0), replay("[]"), call.key)
		}
		c.want(c.modelOn("trip.2", "model/1", shorter, 1), differs("conversation of call model/1"))
	}
	if n := strings.Count(c.kept("trip.2"), long); n != 1 {
		t.Errorf("the file has the long message %d times, want it in the history only", n)
	}
}

func TestAnAnswerIsPutTogetherFromItsEvents(t *testing.T) {
	events := `[
		{"type":"thinking-delta","text":"h"}, {"type":"thinking-delta","text":"m"},
		{"type":"thinking-signature","signature":"s1"}, {"type":"thinking-delta","text":"so"},
		{"type":"redacted-thinking","data":"enc"},
		{"type":"text-delta","text":""}, {"type":"text-delta","text":"Let me "},
		{"type":"usage","input-tokens":1,"output-tokens":2}, {"type":"text-delta","text":"look."},
		{"type":"tool-call","id":"c","name":"t","arguments":"{}"},
		{"type":"text-delta","text":"Then."}, {"type":"stop","reason":"tool-use"}]`
	client{t: t}.same(js(answerParts(value(t, events))), `[
		{"type":"thinking","text":"hm","signature":"s1"},
		{"type":"thinking","text":"so","signature":null},
		{"type":"redacted-thinking","data":"enc"},
		{"type":"text","text":"Let me look."},
		{"type":"tool-call","id":"c","name":"t","arguments":"{}"},
		{"type":"text","text":"Then."}]`)
}

func TestARecordCutOffByAKillIsDropped(t *testing.T) {
	c := start(t)
	c.want(c.tool("a", "once"), letRun)
	c.want(c.end("tool", "a", "1"), stored)
	whole := c.kept("t")
	if err := os.WriteFile(c.path("t"), []byte(whole+whole[:40]), 0o600); err != nil {
		t.Fatal(err)
	}
	second := c.again()
	c.want(second.tool("a", "once"), replay("1"))
	c.want(second.tool("b", "once"), letRun)
	third := c.again()
	c.want(third.tool("a", "once"), replay("1"))
	c.want(third.tool("b", "once"), unknown)
}

// Not a test of the example, which lets such a call run: a stricter effect while
// the call is open. The answer stays after a restart.
func TestAStricterEffectWhileACallIsOpen(t *testing.T) {
	c := start(t)
	const input = `{"name":"x","arguments":{}}`
	for _, key := range []string{"a", "b"} {
		c.want(c.beginAs("t", "tool", key, "pure", input), letRun, key)
	}
	c.want(c.beginAs("t", "tool", "a", "once", input), unknown, "a as once")
	c = c.again()
	c.want(c.beginAs("t", "tool", "a", "pure", input), unknown, "a after a restart")
	c.want(c.beginAs("t", "tool", "b", "pure", input), letRun, "b after a restart")
	c.want(c.end("tool", "b", "1"), stored, "the end of b")
}

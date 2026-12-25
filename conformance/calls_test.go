package conformance

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

// same compares JSON by what it means.
func same(t *testing.T, what string, got json.RawMessage, want any) {
	t.Helper()
	form := func(raw []byte) string {
		v, err := parse(raw)
		if err != nil {
			t.Fatalf("%s is not JSON: %q", what, raw)
		}
		return string(encode(plainNumbers(v)))
	}
	if a, b := form(got), form(encode(want)); a != b {
		t.Errorf("%s is %s, want %s", what, a, b)
	}
}

func plainNumbers(v any) any {
	switch v := v.(type) {
	case json.Number:
		return json.RawMessage(number(v.String()))
	case []any:
		for i := range v {
			v[i] = plainNumbers(v[i])
		}
	case map[string]any:
		for k := range v {
			v[k] = plainNumbers(v[k])
		}
	}
	return v
}

func read[T any](t *testing.T, raw json.RawMessage) (v T) {
	t.Helper()
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("%s: %v", raw, err)
	}
	return v
}

type submitted struct {
	Turn    string `json:"turn"`
	Created bool   `json:"created"`
	Steered bool   `json:"steered"`
}

// adopt gives a thread that an SDK made its name in the record.
func (w *world) adopt(name, id string) *thread {
	th := &thread{w: w, id: id, name: name, from: "the answer that an SDK got"}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.threads = append(w.threads, th)
	return th
}

// Every call of the client part does what the call of the API does, and says
// what botcore said.
func TestConformanceClientCalls(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		runtime := w.runtime("script")

		th := w.adopt("root", read[string](t, c.do("create", op{"scope": []string{"acme", "eng"}, "runtime": runtime, "labels": op{"team": "é"}})))
		// A key makes a submit safe to repeat.
		ask := w.script(op{"op": "ask", "key": "deploy", "question": "Deploy?", "as": "answer"})
		first := read[submitted](t, c.do("submit", op{"thread": th.id, "text": ask, "key": "one"}))
		if !first.Created || first.Steered || first.Turn == "" {
			t.Errorf("the first submit is %+v", first)
		}
		same(t, "the second submit", c.do("submit", op{"thread": th.id, "text": ask, "key": "one"}),
			submitted{Turn: first.Turn})
		th.await(first.Turn, "turn.parked", 1)
		answer := op{"thread": th.id, "turn": first.Turn, "key": "deploy"}
		answer["answer"] = op{"ok": true, "note": "<é>", "none": nil}
		same(t, "the first answer", c.do("answer", answer), op{"accepted": true, "refusal": ""})
		answer["answer"] = "too late"
		same(t, "the second answer", c.do("answer", answer), op{"accepted": false, "refusal": "answered"})
		if got := th.end(first.Turn, "done"); string(got.Result) == "" {
			t.Error("the turn has no result")
		}

		// Messages come before the text, and roles stay.
		second := read[submitted](t, c.do("submit", op{"thread": th.id, "text": "[]", "mode": "queue",
			"messages": []op{{"role": "child", "text": `{"a":1}`}, {"role": "system", "text": "[]"}}}))
		th.end(second.Turn, "done")

		// Input for a running turn, and a cancel of each kind.
		busy := w.script(op{"op": "gate", "gate": "never"})
		running := read[submitted](t, c.do("submit", op{"thread": th.id, "text": busy}))
		th.await(running.Turn, "turn.started", 1)
		same(t, "a steered submit", c.do("submit", op{"thread": th.id, "text": "[]", "mode": "steer"}),
			submitted{Turn: running.Turn, Created: true, Steered: true})
		same(t, "a cancel", c.do("cancel", op{"turn": running.Turn}), nil)
		th.end(running.Turn, "cancelled")
		for _, target := range []string{"thread", "tree"} {
			turn := read[submitted](t, c.do("submit", op{"thread": th.id, "text": busy})).Turn
			th.await(turn, "turn.started", 1)
			c.do("cancel", op{target: th.id})
			th.end(turn, "cancelled")
		}

		// The log, whole and in pages.
		log := th.events()
		var want []json.RawMessage
		for _, e := range log {
			want = append(want, json.RawMessage(eventJSON(t, e)))
		}
		same(t, "the log", c.do("events", op{"thread": th.id}), op{"events": want, "last_seq": len(log)})
		same(t, "a page", c.do("events", op{"thread": th.id, "after": 2, "limit": 3}), op{"events": want[2:5], "last_seq": len(log)})
		same(t, "a page after the end", c.do("events", op{"thread": th.id, "after": len(log)}), op{"events": []op{}, "last_seq": len(log)})

		// A thread with children is only deleted with them.
		family := w.thread("family", "script")
		family.end(family.run(op{"op": "spawn", "key": "kid", "runtime": "script", "script": []op{}}, op{"op": "join"}), "done")
		if got := c.ask(nil, "delete", op{"thread": family.id}).outcome(); got != "has_children" {
			t.Errorf("the delete of a thread with a child: %s", got)
		}
		same(t, "a delete", c.do("delete", op{"tree": family.id}), nil)
		same(t, "a delete", c.do("delete", op{"thread": th.id}), nil)
		if got := c.ask(nil, "events", op{"thread": th.id}).outcome(); got != "not_found" {
			t.Errorf("the log of a deleted thread: %s", got)
		}

		// A bot has a version for each change.
		name := w.runtime("bot")
		bot := func(version int, box string, created ...bool) op {
			o := op{"name": name, "version": version, "runtime": runtime, "refs": op{"box": box}}
			for _, v := range created {
				o["created"] = v
			}
			return o
		}
		put := func(box string) json.RawMessage {
			return c.do("put_bot", op{"name": name, "runtime": runtime, "refs": op{"box": box}})
		}
		same(t, "a new bot", put("b-1"), bot(1, "b-1", true))
		same(t, "the same bot", put("b-1"), bot(1, "b-1", false))
		same(t, "a changed bot", put("b-2"), bot(2, "b-2", true))
		same(t, "the newest version", c.do("get_bot", op{"name": name}), bot(2, "b-2"))
		same(t, "the first version", c.do("get_bot", op{"name": name, "version": 1}), bot(1, "b-1"))
		of := w.adopt("of bot", read[string](t, c.do("create", op{"scope": []string{"acme"}, "bot": name})))
		of.end(of.submit("[]"), "done")
		wantRefs(t, "a thread of the bot", w.awaitNote(of, "open", 1).refs(w), map[string]string{"box": "b-2"})
		c.stop()
	})
}

// A client learns that a question was given up, and that its turn has ended.
func TestConformanceClientLateAnswer(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_ASK_HOLD_LIMIT=1s"}})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		held := scripted
		held.Capabilities.Park = false
		w.start(s, "a", options{runtimes: []runtimeSpec{held}})
		c := w.client(s, "c", clientOptions{})
		expired, cancelled := w.thread("expired", "script"), w.thread("cancelled", "script")
		e, x := expired.run(ask("q")), cancelled.run(ask("q"))
		cancelled.await(x, "question", 1)
		w.cancel(x)
		cancelled.end(x, "cancelled")
		expired.await(e, "question.expired", 1)
		for th, late := range map[*thread]struct{ turn, why string }{expired: {e, "expired"}, cancelled: {x, "turn_ended"}} {
			same(t, "an answer to a question that is "+late.why,
				c.do("answer", op{"thread": th.id, "turn": late.turn, "key": "q", "answer": 1}), op{"accepted": false, "refusal": late.why})
		}
	})
}

// access is what each of some grants may do. The rows are the calls, and a cell
// is the outcome.
var logins = map[string]*grant{
	"token":  nil,
	"all":    {Scope: []string{"acme", "eng"}, Verbs: []string{"read", "write", "decide"}},
	"read":   {Scope: []string{"acme", "eng"}, Verbs: []string{"read"}},
	"write":  {Scope: []string{"acme", "eng"}, Verbs: []string{"write"}},
	"decide": {Scope: []string{"acme", "eng"}, Verbs: []string{"decide"}},
	// The name of its tier begins like that of another one.
	"other": {Scope: []string{"acme", "en"}, Verbs: []string{"read", "write", "decide"}},
	"odd":   {Scope: []string{"acme", "é,; %"}, Verbs: []string{"read", "write", "decide"}},
	"empty": {Scope: []string{}, Verbs: []string{"read"}},
}

// Calls are made under the grant they are given, and its refusals arrive as
// botcore's codes. The SDK itself decides nothing.
func TestConformanceClientGrants(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		turn := th.run(op{"op": "ask", "key": "q", "question": "?"})
		th.await(turn, "turn.parked", 1)
		done := w.thread("done", "script")
		over := done.run()
		done.end(over, "done")

		runtime, nobody := w.runtime("script"), "00000000-0000-4000-8000-000000000000"
		calls := []struct {
			name, op string
			fields   op
			want     map[string]string // the rest is "ok"
		}{
			{"create", "create", op{"scope": []string{"acme", "eng", "ann"}, "runtime": runtime},
				map[string]string{"read": "denied", "decide": "denied", "other": "denied", "odd": "denied", "empty": "invalid"}},
			{"create in an odd scope", "create", op{"scope": []string{"acme", "é,; %"}, "runtime": runtime},
				map[string]string{"all": "denied", "read": "denied", "write": "denied", "decide": "denied", "other": "denied", "empty": "invalid"}},
			{"submit", "submit", op{"thread": done.id, "text": "[]"},
				map[string]string{"read": "denied", "decide": "denied", "other": "not_found", "odd": "not_found", "empty": "invalid"}},
			{"cancel", "cancel", op{"turn": over},
				map[string]string{"read": "denied", "decide": "denied", "other": "not_found", "odd": "not_found", "empty": "invalid"}},
			{"events", "events", op{"thread": th.id},
				map[string]string{"write": "denied", "decide": "denied", "other": "not_found", "odd": "not_found", "empty": "invalid"}},
			{"events of no thread", "events", op{"thread": nobody},
				map[string]string{"token": "not_found", "all": "not_found", "read": "not_found", "write": "denied", "decide": "denied",
					"other": "not_found", "odd": "not_found", "empty": "invalid"}},
			// The question stays open for the next one: nobody has an answer that counts.
			{"answer to no question", "answer", op{"thread": th.id, "turn": turn, "key": "none", "answer": 1},
				map[string]string{"token": "not_found", "all": "not_found", "read": "denied", "write": "denied", "decide": "not_found",
					"other": "not_found", "odd": "not_found", "empty": "invalid"}},
			{"put_bot", "put_bot", op{"name": w.runtime("bot"), "runtime": runtime},
				map[string]string{"all": "denied", "read": "denied", "write": "denied", "decide": "denied", "other": "denied", "odd": "denied", "empty": "invalid"}},
		}
		for _, call := range calls {
			for name, g := range logins {
				want := "ok"
				if v := call.want[name]; v != "" {
					want = v
				}
				if got := c.ask(g, call.op, call.fields).outcome(); got != want {
					t.Errorf("%s with the grant %q: %s, want %s", call.name, name, got, want)
				}
			}
		}

		// A subscription ends with the refusal.
		follows := []struct {
			name     string
			selector op
			want     map[string]string // the rest is "live"
		}{
			{"a thread", op{"thread": th.id}, map[string]string{"write": "denied", "decide": "denied", "other": "not_found", "odd": "not_found", "empty": "invalid"}},
			{"a tree", op{"tree": th.id}, map[string]string{"write": "denied", "decide": "denied", "other": "not_found", "odd": "not_found", "empty": "invalid"}},
			{"a scope", op{"under": []string{"acme", "eng"}}, map[string]string{"write": "denied", "decide": "denied", "other": "denied", "odd": "denied", "empty": "invalid"}},
			{"a tenant", op{"under": []string{"acme"}}, map[string]string{"all": "denied", "read": "denied", "write": "denied", "decide": "denied", "other": "denied", "odd": "denied", "empty": "invalid"}},
			{"several", op{"any_of": []op{{"thread": th.id}, {"under": []string{"acme", "en"}}}},
				map[string]string{"all": "denied", "read": "denied", "write": "denied", "decide": "denied", "other": "not_found", "odd": "denied", "empty": "invalid"}},
		}
		for i, f := range follows {
			for name, g := range logins {
				sub := fmt.Sprintf("%s %d", name, i)
				want := f.want[name]
				if r := c.ask(g, "subscribe", op{"sub": sub, "selector": f.selector}); r.Error != nil {
					// A grant that can't be one can fail before anything is sent.
					if r.outcome() != want {
						t.Errorf("following %s with the grant %q: %s, want %s", f.name, name, r.outcome(), want)
					}
					continue
				}
				if want != "" {
					if got := c.awaitEnd(sub); got != want {
						t.Errorf("following %s with the grant %q ended with %q, want %q", f.name, name, got, want)
					}
					continue
				}
				c.awaitUpdate(sub, "that it is live", func(u updated) bool { return u.Type == "checkpoint" && u.Live })
				c.ask(nil, "unsubscribe", op{"sub": sub})
				if got := c.awaitEnd(sub); got != "" {
					t.Errorf("a subscription that was given up ended with %q", got)
				}
			}
		}
		c.stop()
	})
}

// A thread takes only so many turns, and then says so until one has ended.
func TestConformanceClientBusy(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_MAX_QUEUED=2"}})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script") // which nobody runs
		submit := op{"thread": th.id, "text": "[]"}
		first := read[submitted](t, c.do("submit", submit))
		c.do("submit", op{"thread": th.id, "text": "[]", "key": "k"})
		if got := c.ask(nil, "submit", submit).outcome(); got != "busy" {
			t.Errorf("a submit to a full queue: %s, want busy", got)
		}
		browser := func() string {
			got, _ := c.request(logins["write"], "POST", "/threads/"+th.id+"/submit", "application/json", `{"text":"[]"}`)
			return got
		}
		if got := browser(); got != "429 busy" {
			t.Errorf("a browser's submit to a full queue: %s, want 429 busy", got)
		}
		// What was there before is no new turn.
		same(t, "a repeated submit", c.ask(nil, "submit", op{"thread": th.id, "text": "[]", "key": "k"}).OK,
			submitted{Turn: w.turns(th)[1][0]})
		c.do("cancel", op{"turn": first.Turn})
		th.end(first.Turn, "cancelled")
		if got := browser(); got != "200" {
			t.Errorf("a browser's submit after a turn has ended: %s, want 200", got)
		}
	})
}

// A call whose connection breaks is made again if that does no harm.
func TestConformanceClientBroken(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		c.do("events", op{"thread": th.id})
		// botcore is gone when the call is made.
		d.process().kill()
		again := make(chan struct{})
		go func() { time.Sleep(300 * time.Millisecond); d.start(); close(again) }()
		same(t, "the log", c.do("events", op{"thread": th.id}), op{"events": []op{}, "last_seq": 0})
		<-again
		d.process().kill()
		// Nobody knows whether this one arrived.
		if got := c.ask(nil, "submit", op{"thread": th.id, "text": "[]"}).outcome(); got != "" {
			t.Errorf("a submit without a key while botcore is down: %s", got)
		}
		d.start()
		if n := len(w.turns(th)); n != 0 {
			t.Errorf("there are %d turns, want none", n)
		}
	})
}

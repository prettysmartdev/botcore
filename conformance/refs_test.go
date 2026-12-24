package conformance

import (
	"fmt"
	"strings"
	"testing"
)

// Subscribers and browsers get every type of event that botcore itself writes,
// and none has the value of a ref: not of the thread's own refs, nor of its
// bot's or its child's. Only an administrator is told the refs of a bot.
func TestConformanceRefsStayHidden(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		const secret = "hidden-ref-"
		name, runtime := w.runtime("bot"), w.runtime("script")
		c.do("put_bot", op{"name": name, "runtime": runtime, "refs": op{"box": secret + "bot"}})
		bot := func(refs op) op { return op{"name": name, "version": 1, "runtime": runtime, "refs": refs} }
		same(t, "the bot for the administrator", c.do("get_bot", op{"name": name}), bot(op{"box": secret + "bot"}))
		same(t, "the bot for a user", c.ask(logins["read"], "get_bot", op{"name": name}).OK, bot(op{}))

		create := func(as string) *thread {
			return w.adopt(as, read[string](t, c.do("create", op{"scope": []string{"acme", "eng"}, "bot": name})))
		}
		one, two := create("one"), create("two")
		login := *logins["read"]
		c.follow("all", &login, op{"selector": op{"any_of": []op{{"tree": one.id}, {"tree": two.id}}}, "start": "beginning"})
		browser := c.listen(login, "tree="+one.id+"&tree="+two.id+"&start=beginning", "")

		// A step that sets refs. The script is in the log, as the turn's input, so
		// the value is written there in another way.
		refs := func(key string) op { return op{"box": raw(`"\u0068idden-ref-` + key + `"`)} }
		step := func(key, effect, gate string) op {
			return op{"op": "step", "key": key, "effect": effect, "gate": gate, "text": []string{"some text"}, "refs": refs(key),
				"events": []op{{"type": "said"}}, "value": key, "catch": true}
		}
		// The runner dies in a step that is repeated and in one that must not be.
		first := one.run(step("again", "pure", "again"), op{"op": "steer", "key": "steer"}, op{"op": "ask", "key": "ask", "question": "?"},
			op{"op": "spawn", "key": "kid", "runtime": "script", "refs": refs("spawned"), "script": string(encode([]op{step("kid", "pure", "")}))},
			op{"op": "join"})
		second := two.run(step("before", "pure", ""), step("once", "once", "never"))
		one.await(first, "step.text", 1)
		two.await(second, "step.text", 2)
		a.kill()
		w.start(s, "b", options{})
		one.await(first, "step.retried", 1)
		one.steer("[]")
		w.open("again")
		one.await(first, "question", 1)
		one.answer(first, "ask", "true")
		one.end(first, "done")
		two.end(second, "done")

		for _, turn := range []string{first, second} {
			last := func(raw string) bool { return ended([]byte(raw)) && strings.Contains(raw, turn) }
			c.awaitUpdate("all", "the end", func(u updated) bool { return last(string(u.Event)) })
			browser.await("the end", func(e sse) bool { return last(e.data) })
		}
		browser.mu.Lock()
		got := map[string]string{"the stream": browser.raw, "the subscription": string(encode(c.said("all")))}
		browser.mu.Unlock()
		for what, text := range got {
			for _, typ := range []string{"turn.started", "turn.steered", "turn.parked", "turn.ended", "step.text", "step.retried", "step.unknown",
				"question", "answer", "child.spawned", "child.joined"} {
				if !strings.Contains(text, `"type":"`+typ+`"`) {
					t.Errorf("%s has no %s", what, typ)
				}
			}
		}
		for _, th := range []*thread{one, two} {
			_, page := c.request(&login, "GET", "/threads/"+th.id+"/events?limit=1000", "", "")
			got["a page of "+th.name] = string(page)
			got["the client's page of "+th.name] = string(c.ask(&login, "events", op{"thread": th.id}).OK)
		}
		for what, text := range got {
			if i := strings.Index(text, secret); i >= 0 {
				t.Errorf("%s has a ref: %q", what, text[max(0, i-200):min(len(text), i+50)])
			}
			if !strings.Contains(text, "turn.ended") {
				t.Errorf("%s is %q", what, text)
			}
		}
		// The refs were there to be told.
		stored := fmt.Sprint(one.refs()["box"].Value, two.refs()["box"].Value, w.below(one)[1].refs()["box"].Value)
		if want := secret + "again" + secret + "before" + secret + "kid"; stored != want {
			t.Errorf("the refs are %q, want %q", stored, want)
		}
	})
}

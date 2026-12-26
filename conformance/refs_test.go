package conformance

import (
	"fmt"
	"maps"
	"strings"
	"testing"
)

// Subscribers and browsers get every type of event that botcore itself writes,
// and none has the value of a ref: not of the thread's own refs, nor of its
// bot's or its child's. Only an administrator is told the refs of a bot. The one
// type that is missing here is turn.requeued, because for that a runner has to
// stop before it knows that it has accepted a turn: see
// TestConformanceStopWhileAccepting. It has nothing but the attempt.
func TestConformanceRefsStayHidden(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease, env: []string{"BOTCORE_ASK_HOLD_LIMIT=1s"}})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		held := scripted
		held.Name, held.Capabilities.Park = "held", false
		a := w.start(s, "a", options{runtimes: []runtimeSpec{scripted, held}})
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
		one, two, three := create("one"), create("two"), w.thread("three", "held")
		login := *logins["read"]
		c.follow("all", &login, op{"selector": op{"any_of": []op{{"tree": one.id}, {"tree": two.id}, {"thread": three.id}}}, "start": "beginning"})
		browser := c.listen(login, "tree="+one.id+"&tree="+two.id+"&thread="+three.id+"&start=beginning", "")

		// A step that sets refs. The script is in the log, as the turn's input, so
		// the value is written there in another way.
		refs := func(key string) op { return op{"box": raw(`"\u0068idden-ref-` + key + `"`)} }
		step := func(key, effect, gate string) op {
			return op{"op": "step", "key": key, "effect": effect, "gate": gate, "text": []string{"some text"}, "refs": refs(key),
				"events": []op{{"type": "said"}}, "value": key, "catch": true}
		}
		third := three.run(step("before", "pure", ""), ask("q"))
		three.end(third, "failed")
		// The runner dies in a step that is repeated and in one that must not be.
		first := one.run(step("again", "pure", "again"), op{"op": "steer", "key": "steer"}, op{"op": "ask", "key": "ask", "question": "?"},
			op{"op": "spawn", "key": "kid", "runtime": "script", "refs": refs("spawned"), "script": string(encode([]op{step("kid", "pure", "")}))},
			op{"op": "join"})
		second := two.run(step("before", "pure", ""), step("once", "once", "never"))
		one.await(first, "step.text", 1)
		two.await(second, "step.text", 2)
		a.Kill()
		w.start(s, "b", options{})
		one.await(first, "step.retried", 1)
		one.steer("[]")
		w.open("again")
		one.await(first, "question", 1)
		one.answer(first, "ask", "true")
		one.end(first, "done")
		two.end(second, "done")

		for _, turn := range []string{first, second, third} {
			last := func(raw string) bool { return ended([]byte(raw)) && strings.Contains(raw, turn) }
			c.awaitUpdate("all", "the end", func(u updated) bool { return last(string(u.Event)) })
			browser.await("the end", func(e sse) bool { return last(e.data) })
		}
		browser.mu.Lock()
		got := map[string]string{"the stream": browser.raw, "the subscription": string(encode(c.said("all")))}
		browser.mu.Unlock()
		for what, text := range got {
			for _, typ := range []string{"turn.started", "turn.steered", "turn.parked", "turn.ended", "step.text", "step.retried", "step.unknown",
				"question", "question.expired", "answer", "child.spawned", "child.joined"} {
				if !strings.Contains(text, `"type":"`+typ+`"`) {
					t.Errorf("%s has no %s", what, typ)
				}
			}
		}
		for _, th := range []*thread{one, two, three} {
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

// The names of refs and labels are the app's own. None of these is special,
// whatever it means to a language.
func TestConformanceAwkwardNames(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	names := []string{"__proto__", "constructor", "toString", "hasOwnProperty", " ", "\t", "\u200b", "0", "Ünï.çødé/🌍 \"q\"", "a\nb"}
	named := func(prefix string) (map[string]string, op) {
		want, fields := map[string]string{}, op{}
		for i, name := range names {
			want[name] = fmt.Sprintf("%s-%d", prefix, i)
			fields[name] = want[name]
		}
		return want, fields
	}
	of := func(refs map[string]refRow) map[string]string {
		out := map[string]string{}
		for k, r := range refs {
			out[k] = r.Value
		}
		return out
	}
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		w.start(s, "a", options{runtimes: []runtimeSpec{pausing}, idle: -1})
		fromBot, botRefs := named("bot")
		fromStep, stepRefs := named("step")
		fromSpawn, spawnRefs := named("spawn")
		labels, labelFields := named("label")

		name, runtime := w.runtime("bot"), w.runtime("script")
		same(t, "a new bot", c.do("put_bot", op{"name": name, "runtime": runtime, "refs": botRefs}),
			op{"name": name, "version": 1, "runtime": runtime, "refs": botRefs, "created": true})
		same(t, "the bot", c.do("get_bot", op{"name": name}), op{"name": name, "version": 1, "runtime": runtime, "refs": botRefs})
		th := w.adopt("root", read[string](t, c.do("create", op{"scope": []string{"acme", "eng"}, "bot": name, "labels": labelFields})))
		rows := w.d.query(w.ctx, "CAST(labels AS text) FROM threads", "id", th.id, "")
		if got := read[map[string]string](t, []byte(rows[0][0])); !maps.Equal(got, labels) {
			t.Errorf("the labels are %q, want %q", got, labels)
		}

		// The first turn sees the bot's refs, and its step replaces them.
		th.end(th.run(op{"op": "step", "key": "box", "effect": "pure", "refs": stepRefs}), "done")
		th.released()
		// The second one opens with those, and has a child with refs of its own.
		th.end(th.run(op{"op": "spawn", "key": "kid", "runtime": "script", "refs": spawnRefs, "script": []op{}}, op{"op": "join"}), "done")
		th.released()
		opened := func(n int) map[string]string {
			refs := w.awaitNote(th, "open", n).refs(w)
			delete(refs, "snap")
			return refs
		}
		wantRefs(t, "opened first", opened(1), fromBot)
		wantRefs(t, "opened again", opened(2), fromStep)
		stored := of(th.refs())
		delete(stored, "snap")
		wantRefs(t, "stored", stored, fromStep)
		child := of(w.below(th)[1].refs())
		delete(child, "snap")
		wantRefs(t, "the child", child, fromSpawn)
	})
}

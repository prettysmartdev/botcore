package conformance

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// agent is the Open Responses runtime. The suite is its model and its tools: pay
// can be done once and needs a yes, and shop knows whether it was done.
func agent(lookup bool) runtimeSpec {
	return runtimeSpec{Kind: "openresponses", Name: "agent", Tools: []toolSpec{
		{Name: "pay", Effect: "once", Approval: true, Unknown: lookup},
		{Name: "read", Effect: "idempotent"},
		{Name: "add", Effect: "pure"},
	}}
}

// shop has the tools of a world, and counts the payments.
type shop struct {
	mu   sync.Mutex
	paid int
}

func (w *world) shop() *shop {
	p := &shop{}
	w.model = &model{w: w, reply: orderScript}
	w.tool = func(c toolCall) (any, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		switch c.Tool {
		case "pay":
			if !c.Unknown {
				p.paid++
			} else if p.paid == 0 {
				return "not charged", nil
			}
			return "charged", nil
		case "read":
			// While the tool runs, the user has more to say. The key makes this
			// happen once, however often the tool runs.
			w.mu.Lock()
			th := w.threads[0]
			w.mu.Unlock()
			th.steer("hurry")
			return op{"page": "é <&> 🌍 \u2028 \\u2028"}, nil
		case "add":
			var v struct{ A, B float64 }
			if err := json.Unmarshal(c.Arguments, &v); err != nil {
				return nil, err
			}
			return v.A + v.B, nil
		}
		return nil, errors.New("out of order")
	}
	return p
}

func (p *shop) payments() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.paid
}

// orderScript pays, reads and adds in the first turn, and adds in the second.
// Each ends with a message that holds the whole conversation.
func orderScript(p prompt) reply {
	switch {
	case p.user() == "order" && !p.answered():
		return reply{reasoning: "three things to do", text: "Let me see.", calls: []modelCall{
			{"pay-1", "pay", `{"order":"o-1"}`}, {"read-1", "read", `{}`}, {"add-1", "add", `{"b":2,"a":40}`}}}
	case p.user() == "thanks" && !p.answered():
		return reply{calls: []modelCall{{"add-2", "add", `{"a":0.1,"b":0.2}`}}}
	}
	return reply{reasoning: "done", text: p.transcript()}
}

// playAgent runs both turns and approves what is asked. If the first runner
// dies, one of the next SDK takes over.
func playAgent(w *world, s, next sdk, rt runtimeSpec, n network) *runner {
	w.t.Helper()
	first := w.start(s, "a", options{runtimes: []runtimeSpec{rt}, net: n})
	th := w.thread("root", "agent")
	var once sync.Once
	successor := func() bool {
		select {
		case <-first.dead:
			once.Do(func() { w.start(next, "b", options{runtimes: []runtimeSpec{rt}}) })
			return true
		default:
			return false
		}
	}
	for _, text := range []string{"order", "thanks"} {
		turn := th.submit(text)
		answered := false
		w.until("the turn to end", func() bool {
			successor()
			evs := th.events()
			if parked := find(evs, turn, "turn.parked"); !answered && len(parked) > 0 {
				answered = th.answer(turn, find(evs, turn, "question")[0].GetStepKey(), `{"approve":true}`)
			}
			return len(find(evs, turn, "turn.ended")) > 0
		})
	}
	if n.killAt != "" {
		w.until("the runner to die "+n.killAt, successor)
	}
	return first
}

// The Open Responses runtime is killed at every boundary, once per run. The
// conversation goes on as if nothing had happened, and the once tool is never
// called twice: if its outcome is unknown, the tool is asked.
func TestConformanceOpenResponses(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: 3 * time.Second})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		shop := w.shop()
		clean := playAgent(w, s, s, agent(true), network{})
		w.threads[0].idleOn(clean)
		w.check("agent", whole)
		if n := shop.payments(); n != 1 {
			t.Fatalf("paid %d times without a kill", n)
		}
		points := clean.repeatable()
		const pay = "Step root tool/0/0/pay-1 (turn 1, #1)"
		for _, p := range []string{"after Begin" + pay, "before Commit" + pay, "after BeginStep root steer/1 (turn 1, #1)",
			"before CommitStep root model/0 (turn 1, #1)", "before StreamText root model/1 (turn 1, #1)", "after EndTurn root (turn 2, #1)"} {
			if !slices.Contains(points, p) {
				t.Fatalf("there is no point %q in\n%s", p, strings.Join(points, "\n"))
			}
		}
		t.Logf("%d points", len(points))
		parallel(t, points, func(t *testing.T, i int) {
			w := d.world(t)
			shop := w.shop()
			playAgent(w, s, s, agent(true), network{killAt: points[i]})
			want, name := 1, "agent"
			switch points[i] {
			case "after Begin" + pay:
				want, name = 0, "agent-not-charged"
			case "before Commit" + pay:
				name = "agent-looked-up"
			}
			if n := shop.payments(); n != want {
				t.Errorf("paid %d times, want %d", n, want)
			}
			if name == "agent" {
				w.compare(name, outcome)
			} else {
				w.check(name, outcome)
			}
		})
	})
}

// Without a way to look it up, an unknown outcome fails the turn, and the next
// one tells the model.
func TestConformanceOpenResponsesUnknown(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: time.Second})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		shop := w.shop()
		playAgent(w, s, s, agent(false), network{killAt: "before CommitStep root tool/0/0/pay-1 (turn 1, #1)"})
		if n := shop.payments(); n != 1 {
			t.Errorf("paid %d times, want 1", n)
		}
		w.check("agent-unknown", outcome)
	})
}

// What a tool can't do is told to the model: one that fails, one that isn't
// there, arguments that are no JSON, and a no to an approval. An agent is also a
// child like any other.
func TestConformanceOpenResponsesRefusals(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.shop()
		rt := agent(true)
		rt.Tools = append(rt.Tools, toolSpec{Name: "broken", Effect: "once"})
		w.model.reply = func(p prompt) reply {
			if p.answered() {
				return reply{text: p.transcript()}
			}
			return reply{calls: []modelCall{{"c-1", "nope", `{}`}, {"c-2", "add", `{"a`}, {"c-3", "broken", `{}`}, {"c-4", "pay", `{"order":"é"}`}, {"c-5", "pay", `{}`}}}
		}
		w.start(s, "a", options{runtimes: []runtimeSpec{rt, scripted}})
		th := w.thread("root", "agent")
		turn := th.submit("go")
		for i, answer := range []string{`{"approve":false,"reason":"too much"}`, `"maybe"`} {
			th.await(turn, "turn.parked", i+1)
			th.answer(turn, th.await(turn, "question", i+1).GetStepKey(), answer)
		}
		th.end(turn, "done")

		parent := w.thread("parent", "script")
		w.model.reply = func(p prompt) reply { return reply{text: "you said " + p.user()} }
		parent.end(parent.run(op{"op": "spawn", "key": "kid", "runtime": "agent", "script": "hi"}, join()), "done")
		w.check("agent-refusals", whole)
	})
}

// A cancel stops the turn between and in its calls, and the conversation goes on
// from there.
func TestConformanceOpenResponsesCancel(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.shop()
		stuck := make(chan struct{})
		tool := w.tool
		w.tool = func(c toolCall) (any, error) {
			if c.Tool == "read" {
				close(stuck)
				<-w.ctx.Done()
				return nil, w.ctx.Err()
			}
			return tool(c)
		}
		w.model.reply = func(p prompt) reply {
			if p.answered() || p.user() != "wait" {
				return reply{text: p.transcript()}
			}
			return reply{text: "I'll look.", calls: []modelCall{{"add-1", "add", `{"a":1,"b":1}`}, {"read-1", "read", `{}`}, {"add-2", "add", `{"a":2,"b":2}`}}}
		}
		w.start(s, "a", options{runtimes: []runtimeSpec{agent(true)}})
		th := w.thread("root", "agent")
		turn := th.submit("wait")
		select {
		case <-stuck:
		case <-w.ctx.Done():
			t.Fatal("the tool was not called")
		}
		w.cancel(turn)
		th.end(turn, "cancelled")
		th.end(th.submit("and now?"), "done")
		w.check("agent-cancel", whole)
		if n := fmt.Sprint(len(w.calls)); n != "2" {
			t.Errorf("%s tools were called, want 2", n)
		}
	})
}

// How a model call fails is told in the same words in every language, and the
// next turn works. What the endpoint adds to the protocol is kept as it was.
func TestConformanceOpenResponsesEndpoint(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	answer := func(status int, contentType, body string) reply {
		return reply{raw: func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", contentType)
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}}
	}
	stream := func(events ...string) reply {
		return answer(200, "text/event-stream", "data: "+strings.Join(events, "\n\ndata: ")+"\n\n")
	}
	answers := map[string]reply{
		"busy":       answer(429, "application/json", `{"error":{"type":"rate_limit","code":429,"message":{"slow":"<down>", "n":[1.50,null]}}}`),
		"proxy":      answer(502, "text/html", " <h1>Bad Gateway é</h1>\n"),
		"text":       answer(400, "application/json", `{"error":"no such model"}`),
		"empty":      answer(503, "text/plain", ""),
		"failed":     stream(`{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"it broke"}}}`),
		"no reason":  stream(`{"type":"response.failed","response":{"status":"failed"}}`),
		"incomplete": stream(`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`),
		"error":      stream(`{"type":"error","code":"overloaded","message":"later"}`),
		"cut off":    stream(`{"type":"response.output_text.delta","delta":"half"}`),
		"done early": stream(`{"type":"response.created"}`, "[DONE]"),
		"no item":    stream(`{"type":"response.output_item.done"}`),
		"extended": stream(
			`{"type":"acme:trace","n":[1.50,1e2,12345678901234567890123],"s":"<é & 😀 \u2028>"}`,
			`{"type":"response.output_item.done","output_index":1,"item":{"type":"message","id":"m-1","role":"assistant","content":[{"type":"refusal","refusal":"I won't."}],"acme":1.50}}`,
			`{"type":"response.output_item.done","output_index":0,"item":{"type":"acme:note","id":"n-1","content":"ours","text":{"n":1e2}}}`,
			`{"type":"response.completed","response":{"id":"r-1","model":"scripted","status":"completed","output":[],"usage":{"input_tokens":1.0,"cost":0.10}}}`),
		"whole": answer(200, "application/json; charset=utf-8", `{"id":"r-2","model":"scripted","status":"completed","usage":null,"output":[
			{"type":"message","id":"m-2","role":"assistant","content":[{"type":"output_text","text":"one"},{"type":"output_text","text":" é"}]},
			{"type":"message","id":"m-3","role":"assistant","content":[{"type":"output_text","text":"two"}]}]}`),
		// botcore can't store a zero character.
		"zero":     answer(200, "application/json", `{"id":"r-3","status":"completed","output":[{"type":"message","id":"m-4","role":"assistant","content":[{"type":"output_text","text":"a\u0000b"}]}]}`),
		"zero pay": {calls: []modelCall{{"pay-0", "pay", `{"order":"a\u0000b"}`}}},
	}
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.shop()
		w.model.reply = func(p prompt) reply {
			if r, ok := answers[p.user()]; ok {
				return r
			}
			return reply{text: p.transcript()}
		}
		w.start(s, "a", options{runtimes: []runtimeSpec{agent(true)}})
		th := w.thread("root", "agent")
		for _, name := range []string{"busy", "proxy", "text", "empty", "failed", "no reason", "incomplete", "error", "cut off", "done early", "no item", "zero", "zero pay"} {
			th.end(th.submit(name), "failed")
		}
		for _, name := range []string{"extended", "whole", "and then?"} {
			th.end(th.submit(name), "done")
		}
		w.check("agent-endpoint", whole)
	})
}

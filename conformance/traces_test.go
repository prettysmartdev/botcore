package conformance

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// Everything that happens in a turn is in one trace, also if a runner is lost in
// the middle of it, and the trace of a child has a link to the step that began it.
// The spans are the same for every SDK, and nothing that a user or a runtime wrote
// is in any of them, or in botcore's log. Nor is a name of a tenant, a runtime or a
// runner in one: they have the identifiers that botcore's metrics have.
func TestConformanceTraces(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease, traced: true})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		secrets := []string{}
		// secret is a text that must not get out.
		secret := func(of string) string {
			text := fmt.Sprintf("SECRET-%s-%s", of, strings.TrimPrefix(w.suffix, "."))
			secrets = append(secrets, text)
			return text
		}
		c := w.client(s, "client", clientOptions{})
		first := w.start(s, "a", options{slots: 1, net: network{killAt: "before CommitStep root look (turn 1, #1)"}})

		tenant := w.runtime("TENANT-traces")
		th := &thread{w: w, name: "root", from: "the client"}
		th.id = read[string](t, c.do("create", op{"scope": []string{tenant, "TIER-traces"}, "runtime": w.runtime("script"), "labels": op{"about": secret("label")}}))
		w.mu.Lock()
		w.threads = append(w.threads, th) // so that the kill point finds it
		w.mu.Unlock()
		c.follow("all", nil, op{"selector": op{"thread": th.id}, "start": "beginning"})
		turn := read[struct{ Turn string }](t, c.do("submit", op{"thread": th.id, "key": secret("key"), "text": w.script(
			op{"op": "step", "key": "plan", "effect": "idempotent", "value": secret("result"), "as": "plan", "text": []string{secret("early-text")},
				"events": []op{{"type": "message", "data": secret("event")}}, "refs": op{"box": secret("ref")}, "jobs": []op{{"queue": "log", "data": secret("job")}}},
			op{"op": "step", "key": "fails", "effect": "once", "fail": secret("step-error"), "catch": true, "as": "fails"},
			op{"op": "step", "key": "look", "effect": "pure", "value": secret("lost-result")},
			op{"op": "ask", "key": "approve", "question": secret("question"), "data": secret("question-data"), "as": "answer"},
			op{"op": "steer", "key": "steer"},
			op{"op": "spawn", "key": "kid", "runtime": "script", "refs": op{"box": secret("child-ref")}, "script": []op{
				{"op": "step", "key": "fails", "effect": "pure", "fail": secret("child-step-error"), "catch": true},
				{"op": "step", "key": "work", "effect": "once", "value": secret("child-result"), "gate": "measured"},
				{"op": "fail", "fail": secret("turn-error")},
			}},
			op{"op": "join", "as": "kid"},
			op{"op": "result", "value": secret("turn-result")},
		)})).Turn
		<-first.Dead()
		b := w.start(s, "b", options{slots: 1})
		c.awaitUpdate("all", "that the turn is parked", func(u updated) bool { return strings.Contains(string(u.Event), `"turn.parked"`) })
		// holds waits until the runner says that it holds so many threads, and no longer
		// one whose park it has no answer to yet. If that one was offered again before the
		// answer, its run would count as lost. The first number that comes may have been
		// read before.
		holds := func(want int64) {
			held := func() counted {
				for _, n := range d.telemetry.numbers(t, w.runtime("b")) {
					if strings.HasPrefix(n.metric, "botcore_sdk_threads_held ") {
						return *n
					}
				}
				return counted{}
			}
			before := held().times
			w.until(fmt.Sprintf("the runner to say that it holds %d threads", want), func() bool {
				n := held()
				return n.times >= before+2 && n.last == want
			})
		}
		holds(0)
		c.do("answer", op{"thread": th.id, "turn": turn, "key": "approve", "answer": secret("answer")})
		w.awaitRun("", "work", 1)
		holds(1) // the child
		w.open("measured")
		th.end(turn, "done")
		th.released()
		if r := c.ask(nil, "submit", op{"thread": turn, "text": secret("refused-input")}); r.outcome() != "not_found" {
			t.Errorf("a submit to a thread that isn't there: %s", r.outcome())
		}
		// The BFF doesn't go on in the trace that a browser names.
		const browsers = "0102030405060708090a0b0c0d0e0f10"
		if status, _ := c.request(&grant{Scope: []string{tenant}, Verbs: []string{"write"}}, "POST", "/turns/"+turn+"/cancel", "application/json", "{}",
			"traceparent", "00-"+browsers+"-0102030405060708-01"); status != "200" {
			t.Errorf("the cancel of the browser: %s", status)
		}
		// Each breaks its connection once, and makes another.
		c.relay.cut()
		w.until("the client to subscribe again", func() bool {
			again := func(sp span) bool {
				return sp.from == w.runtime("client") && sp.name == "client.subscribe" && sp.attributes["botcore.attempt"] != int64(1)
			}
			return slices.ContainsFunc(d.telemetry.spans(t), again)
		})
		c.do("unsubscribe", op{"sub": "all"})
		c.awaitEnd("all")
		b.breakStream()
		w.until("the runner to connect again", func() bool { return b.streams() == 2 })
		b.terminate()
		// botcore finds the names behind the identifiers that both have.
		id := func(kind, name string) string {
			for _, n := range read[knownPage](t, c.do("list_"+kind+"s", op{"ids": w.metricIDs(kind)})).Names {
				if n.Name == name {
					return n.ID
				}
			}
			t.Fatalf("/metrics has no identifier of the %s %s", kind, name)
			return ""
		}
		known := map[string]string{"botcore.tenant.id": id("tenant", tenant), "botcore.runtime.id": id("runtime", w.runtime("script"))}
		known["runtime_id"] = known["botcore.runtime.id"]
		c.stop()

		kids := w.below(th)
		if len(kids) != 2 {
			t.Fatalf("there are %d threads, want 2", len(kids))
		}
		child := w.turns(kids[1])[0][0]
		var spans []span
		ofBotcore := func(name, thread string) *span { // each has only one turn
			for i, sp := range spans {
				if sp.from == "botcore" && sp.name == name && sp.attributes["botcore.thread.id"] == thread {
					return &spans[i]
				}
			}
			return nil
		}
		submitted := func(thread string) *span { return ofBotcore("submit", thread) }
		w.until("botcore to send the spans of both turns", func() bool { // the end is the last of a turn
			spans = d.telemetry.spans(t)
			return submitted(th.id) != nil && submitted(kids[1].id) != nil && ofBotcore("end", th.id) != nil && ofBotcore("end", kids[1].id) != nil
		})
		tree := &traces{t: t, w: w, lost: w.runtime("a"), client: w.runtime("client"), scope: s.Telemetry, known: known, byID: map[string]span{}}
		for _, sp := range spans {
			tree.byID[sp.id] = sp
			if sp.trace == browsers {
				t.Errorf("%s made a span %q in the trace that a browser named", sp.from, sp.name)
			}
		}
		rows := map[string][][]string{
			"root":    tree.turn(turn, *submitted(th.id), spans),
			"child":   tree.turn(child, *submitted(kids[1].id), spans),
			"client":  {tree.calls(spans)},
			"metrics": tree.metrics(d.telemetry, spans),
		}
		if up := tree.byID[submitted(th.id).parent]; up.name != "client.submit" || up.from != tree.client {
			t.Errorf("the submit is below %q of %q, want the client's call", up.name, up.from)
		}
		// The child's trace is its own, and says where it comes from.
		if sub := submitted(kids[1].id); sub.parent != "" || sub.trace == submitted(th.id).trace || len(sub.links) != 1 ||
			tree.byID[sub.links[0]].name != "spawn" || tree.byID[sub.links[0]].attributes["botcore.turn.id"] != turn {
			t.Errorf("the submit of the child is %+v, want one with a link to the spawn", *sub)
		}
		tree.botcore(turn, *submitted(th.id), spans, "started on a", "taken_over on b", "resumed on b")
		tree.botcore(child, *submitted(kids[1].id), spans, "started on b")
		// The function of a step runs with the step's span.
		for _, key := range []string{"plan", "look", "work"} {
			for _, r := range w.runs("", key) {
				if sp, sent := tree.byID[r.Span]; r.Span == "" || sent && (sp.name != "step" || sp.attributes["botcore.turn.id"] != r.Turn || sp.attributes["botcore.attempt"] != int64(r.Attempt)) ||
					!sent && r.runner != "a" {
					t.Errorf("step %q ran on %s with the span %q active, which is %+v", key, r.runner, r.Span, sp)
				}
			}
		}
		tree.check(rows)
		if n := len(secrets); n < 15 {
			t.Fatalf("only %d texts to look for", n)
		}
		d.noLeaks(t, secrets)
		d.noNames(t)
	})
}

// traces looks at the spans of one world.
type traces struct {
	t *testing.T
	w *world
	// lost is the runner that was killed. The spans that were open then never came,
	// and those that had just ended may not have.
	lost   string
	client string
	scope  string // of the SDK's instrumentation
	byID   map[string]span
	// known has the identifiers of the thread's tenant and runtime, by the attributes
	// and labels that have them.
	known map[string]string
	// runners has the names of those whose spans botcore's have links to, by the
	// identifiers in botcore's.
	runners map[any]string
}

// turn checks that all spans of a turn are in the trace of its submit, and returns
// those of the runner that lived: for each of its runs, the span of the turn and all
// that are below it.
func (tr *traces) turn(turn string, submit span, spans []span) [][]string {
	runs := map[string][]string{} // by the id of the turn's span
	for _, sp := range spans {
		if sp.from == "botcore" || sp.from == tr.client || sp.attributes["botcore.turn.id"] != turn {
			continue
		}
		if sp.trace != submit.trace {
			tr.t.Errorf("the span %q of %s is in another trace than its turn", sp.name, sp.from)
		}
		up, sent := tr.byID[sp.parent]
		switch {
		case sp.name == "turn":
			if sp.parent != submit.id {
				tr.t.Errorf("a turn's span of %s is below %q, want the submit", sp.from, up.name)
			}
		case !sent && sp.from == tr.lost:
		case up.name != "turn" || up.from != sp.from || up.attributes["botcore.turn.id"] != turn:
			tr.t.Errorf("the span %q of %s is below %q of %q, want its turn", sp.name, sp.from, up.name, up.from)
		}
		if sp.from != tr.lost {
			run := sp.parent
			if sp.name == "turn" {
				run = sp.id
			}
			runs[run] = append(runs[run], tr.row(sp, up.name))
		}
	}
	rows := slices.Collect(maps.Values(runs))
	for _, run := range rows {
		slices.Sort(run)
	}
	slices.SortFunc(rows, slices.Compare)
	return slices.CompactFunc(rows, slices.Equal) // a turn that is woken twice has a run once more
}

// botcore checks that botcore's own spans of a turn are right below its submit, and
// have a link to the span in which the runner made the call. starts are the ways in
// which the turn started, in order, without what comes again.
func (tr *traces) botcore(turn string, submit span, spans []span, starts ...string) {
	began, stored := map[string]bool{}, map[string]bool{} // by the id of the runner's span
	tr.meet(spans)
	var started []string
	for _, sp := range spans {
		if sp.from != "botcore" || sp.name == "submit" || sp.attributes["botcore.turn.id"] != turn {
			continue
		}
		if sp.trace != submit.trace || sp.parent != submit.id {
			tr.t.Errorf("botcore's span %q is not right below the submit of its turn: %+v", sp.name, sp)
		}
		below := map[string]string{"end": "turn", "step.commit": "step", "step.text": "step"}[sp.name]
		switch sp.name {
		case "start":
			how := fmt.Sprintf("%s on %s", sp.attributes["botcore.outcome"], tr.w.unscoped(tr.runner(sp)))
			if len(started) == 0 || started[len(started)-1] != how {
				started = append(started, how)
			}
			continue
		case "step.begin":
			below = fmt.Sprint(sp.attributes["botcore.step.kind"])
		case "end", "step.commit", "step.text":
		default:
			continue // the others are of no call of a runner's
		}
		if len(sp.links) == 0 {
			tr.t.Errorf("botcore's span %q has no link to the runner's: %+v", sp.name, sp)
			continue
		}
		from, sent := tr.byID[sp.links[0]]
		if !sent && tr.runner(sp) == tr.lost {
			continue
		}
		if from.name != below || from.attributes["botcore.turn.id"] != turn || from.trace != sp.trace || from.from != tr.runner(sp) {
			tr.t.Errorf("botcore's span %q of %v has a link to %q of %q, want %q: %+v", sp.name, tr.runner(sp), from.name, from.from, below, sp)
		}
		if sp.name == "step.begin" {
			began[from.id] = true
			if below == "spawn" && sp.attributes["botcore.outcome"] == "done" && (len(sp.links) != 2 || tr.byID[sp.links[1]].name != "submit") {
				tr.t.Errorf("the span of the spawn has no link to the submit of the child: %+v", sp)
			}
		} else {
			stored[from.id] = true
		}
	}
	if !slices.Equal(started, starts) {
		tr.t.Errorf("the turn has the starts %q, want %q", started, starts)
	}
	// And the other way round: each call of a runner that lived left something.
	for _, sp := range spans {
		if sp.from == "botcore" || sp.from == tr.client || sp.from == tr.lost || sp.attributes["botcore.turn.id"] != turn {
			continue
		}
		status := sp.attributes["botcore.status"]
		switch {
		case sp.name != "turn" && !began[sp.id]:
			tr.t.Errorf("no span of botcore's has a link to the beginning of %q: %+v", sp.name, sp)
		case (sp.name == "turn" && status != "parked" || sp.name == "step" && status == "done") && !stored[sp.id]:
			tr.t.Errorf("no span of botcore's has a link to the end of %q: %+v", sp.name, sp)
		}
	}
}

var runnerID = regexp.MustCompile(`^rn_[0-9a-f]{16}$`)

// meet finds out which runner has which identifier: that of a span of botcore's is of
// the runner whose span it has a link to. Each runner has one.
func (tr *traces) meet(spans []span) {
	if tr.runners != nil {
		return
	}
	tr.runners = map[any]string{}
	ids := map[string]any{}
	for _, sp := range spans {
		id := sp.attributes["botcore.runner.id"]
		if sp.from != "botcore" || id == nil || len(sp.links) == 0 {
			continue
		}
		from, sent := tr.byID[sp.links[0]]
		if !sent || from.from == "botcore" || from.from == tr.client || !strings.HasSuffix(from.from, tr.w.suffix) {
			continue
		}
		if had, is := ids[from.from]; is && had != id || !runnerID.MatchString(fmt.Sprint(id)) {
			tr.t.Errorf("the runner %s has the identifiers %v and %v", from.from, had, id)
		}
		ids[from.from], tr.runners[id] = id, from.from
	}
}

// runner is the name of the one that a span of botcore's is about. If none of its own
// spans came, it is the one that was killed.
func (tr *traces) runner(sp span) string {
	if name, met := tr.runners[sp.attributes["botcore.runner.id"]]; met {
		return name
	}
	return tr.lost
}

// calls returns the spans of the client.
func (tr *traces) calls(spans []span) []string {
	var rows []string
	for _, sp := range spans {
		if sp.from == tr.client {
			if sp.parent != "" {
				tr.t.Errorf("the span %q of the client has a parent, and nobody gave it one", sp.name)
			}
			rows = append(rows, tr.row(sp, ""))
		}
	}
	slices.Sort(rows)
	return rows
}

// metrics returns the metrics of the client and of the runner that lived, and checks
// that they fit what happened. How often a turn runs isn't always the same, so the
// numbers are not in the rows.
func (tr *traces) metrics(c *telemetry, spans []span) [][]string {
	var rows [][]string
	for _, from := range []string{tr.client, tr.w.runtime("b")} {
		rows = append(rows, []string{})
		for _, n := range c.numbers(tr.t, from) {
			if n.scope != tr.scope {
				tr.t.Errorf("a metric of %s is from %q, want %q: %s", from, n.scope, tr.scope, n.metric)
			}
			name, _, _ := strings.Cut(n.metric, " ")
			most, last := int64(1), int64(1) // one slot, one thread at a time, and each connection broke once
			over := int64(0)                 // how far above most it can be
			switch name {
			case "botcore_sdk_turns_total":
				most = 0
				for _, sp := range spans {
					if sp.from == from && sp.name == "turn" && sp.attributes["botcore.status"] == n.labels["status"] {
						most++
					}
				}
				last = most
			case "botcore_sdk_threads_held":
				// botcore can offer the next thread before the runner has the answer that
				// frees the slot. The runner has both until then, and may say so.
				last, over = 0, 1
			case "botcore_sdk_threads_max":
				last = 0
			}
			if n.last != last || n.most < most || n.most > most+over || n.least < 0 {
				tr.t.Errorf("%s of %s with %v is %d at the end and was from %d to %d, want %d at the end, a highest of %d to %d, and none below 0",
					name, from, n.labels, n.last, n.least, n.most, last, most, most+over)
			}
			rows[len(rows)-1] = append(rows[len(rows)-1], fmt.Sprintf("%s %s", n.metric, tr.named(n.labels)))
		}
		slices.Sort(rows[len(rows)-1])
	}
	return rows
}

// named returns attributes as JSON, with the names that every world has.
func (tr *traces) named(attributes map[string]any) []byte {
	attributes = maps.Clone(attributes)
	for key, v := range attributes {
		if id, is := tr.known[key]; is {
			if v != id {
				tr.t.Errorf("%s is %v, and in botcore's metrics %s", key, v, id)
			}
			attributes[key] = "<id>"
		} else if s, ok := v.(string); ok {
			attributes[key] = tr.w.unscoped(ids.ReplaceAllString(s, "<id>"))
		}
	}
	return encode(attributes)
}

// row has everything about a span but its times and its ids.
func (tr *traces) row(sp span, below string) string {
	if sp.scope != tr.scope {
		tr.t.Errorf("the span %q of %s is from %q, want %q", sp.name, sp.from, sp.scope, tr.scope)
	}
	row := fmt.Sprintf("%s %s below=%q state=%q flags=%x %s", sp.name, sp.kind, below, sp.state, sp.flags, tr.named(sp.attributes))
	if sp.failed != "" {
		row += " failed=" + sp.failed
	}
	if len(sp.links)+len(sp.events) > 0 {
		row += fmt.Sprintf(" links=%d events=%q", len(sp.links), sp.events)
	}
	return row
}

// check compares the spans with testdata/traces.json, which every SDK has to make.
func (tr *traces) check(rows map[string][][]string) {
	tr.t.Helper()
	got := string(indent(rows)) + "\n"
	if *update {
		if err := os.WriteFile(expected("traces"), []byte(got), 0o644); err != nil {
			tr.t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(expected("traces"))
	if err != nil {
		tr.t.Fatal(err)
	}
	var want map[string][][]string
	if err := json.Unmarshal(raw, &want); err != nil {
		tr.t.Fatal(err)
	}
	for _, of := range slices.Sorted(maps.Keys(want)) {
		has := func(all [][]string, one []string) bool {
			return slices.ContainsFunc(all, func(other []string) bool { return slices.Equal(one, other) })
		}
		for _, group := range want[of] {
			if !has(rows[of], group) {
				tr.t.Errorf("%s: there is no group of these:\n%s", of, strings.Join(group, "\n"))
			}
		}
		for _, group := range rows[of] {
			if !has(want[of], group) {
				tr.t.Errorf("%s: there is a group of these:\n%s", of, strings.Join(group, "\n"))
			}
		}
	}
}

// A search that finds nothing means something: it knows what is stored, and finds
// what is there.
func TestConformanceLeaksAreFound(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{traced: true})
	w := d.world(t)
	r := w.start(build(t).sdks[0], "a", options{})
	th := w.thread("root", "script")
	th.end(th.run(op{"op": "step", "key": "k", "effect": "pure", "value": op{"a": "a stored\nresult of 1"}, "refs": op{"box": "a stored ref"}},
		op{"op": "fail", "fail": "a stored \"error\""}), "failed")
	r.terminate()
	texts := d.stored()
	for _, want := range []string{"a stored", "result of 1", "a stored ref"} {
		if !slices.Contains(texts, want) {
			t.Errorf("%q is not among %q", want, texts)
		}
	}
	w.until("botcore to send its span", func() bool {
		return slices.ContainsFunc(d.telemetry.spans(t), func(sp span) bool { return sp.name == "submit" })
	})
	d.noLeaks(t, texts)
	there := []string{"botcore.step.effect", "botcore.input.bytes", "botcore is serving"} // in the runner's spans, in botcore's, and in the log
	if found := d.leaks(t, there); len(found) != len(there) {
		t.Errorf("of %q it found only %q", there, found)
	}
	d.scrape()
	page := d.telemetry.all()
	id := regexp.MustCompile(`"(r_\w+)"`).FindStringSubmatch(string(page[len(page)-1].raw))
	if id == nil {
		t.Fatal("no identifier of a runtime is in /metrics")
	}
	places := []string{"page of botcore", "traces of botcore", "traces of " + w.runtime("a"), "metrics of " + w.runtime("a")}
	// The span of the submit is sent by then, and those that name the runtime may follow.
	w.until("every place to have the runtime's identifier", func() bool {
		page = d.telemetry.all()
		found := strings.Join(named(t, page, []string{id[1]}), "\n")
		return !slices.ContainsFunc(places, func(where string) bool { return !strings.Contains(found, where) })
	})
	for _, text := range []string{id[1], id[1][1:10]} { // as a whole and in part
		found := strings.Join(named(t, page, []string{text}), "\n")
		for _, where := range places {
			if !strings.Contains(found, where) {
				t.Errorf("%s was not found in the %s, but only in\n%s", text, where, found)
			}
		}
	}
	d.noNames(t)
}

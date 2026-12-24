package conformance

import (
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// eventJSON writes a stored event as the BFF of every SDK has to, byte for
// byte. aspec/architecture/apis.md, "BFF: server-sent events", says how.
func eventJSON(t *testing.T, e *botcorev1.Event) string {
	t.Helper()
	b, err := json.Marshal(struct {
		Thread  string          `json:"thread"`
		Seq     int64           `json:"seq"`
		Turn    string          `json:"turn,omitempty"`
		StepKey string          `json:"step_key,omitempty"`
		Type    string          `json:"type"`
		ID      string          `json:"id,omitempty"`
		Data    json.RawMessage `json:"data,omitempty"`
		Time    string          `json:"time"`
	}{e.GetThreadId(), e.GetSeq(), e.GetTurnId(), e.GetStepKey(), e.GetType(), e.GetId(), e.GetData(),
		e.GetTime().AsTime().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000Z")})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// frame is the server-sent event for a message of Subscribe.
func frame(t *testing.T, m *botcorev1.SubscribeResponse) string {
	t.Helper()
	name, data := "", ""
	switch v := m.GetMessage().(type) {
	case *botcorev1.SubscribeResponse_Event:
		name, data = "event", eventJSON(t, v.Event)
		if v.Event.GetType() == "step.retried" {
			name = "void"
		}
	case *botcorev1.SubscribeResponse_Checkpoint:
		name, data = "checkpoint", fmt.Sprintf(`{"live":%t}`, v.Checkpoint.GetLive())
	case *botcorev1.SubscribeResponse_Reload:
		name, data = "reload", "{}"
	default:
		t.Fatalf("there is no frame for %v", m)
	}
	return fmt.Sprintf("id: %s\nevent: %s\ndata: %s\n\n", m.GetCursor(), name, data)
}

// replay reads a thread from its start through botcore's own API. On Postgres a
// stream holds an event back while an older transaction is open, of anyone in
// the whole cluster. So it reads until every event is there, and from then on
// each stream has them all.
func (th *thread) replay() (all []*botcorev1.SubscribeResponse) {
	th.w.t.Helper()
	want := len(th.events())
	th.w.until("the streams to have every event", func() bool {
		all = th.replayed()
		n := 0
		for _, m := range all {
			if m.GetEvent() != nil {
				n++
			}
		}
		return n == want
	})
	return all
}

func (th *thread) replayed() (all []*botcorev1.SubscribeResponse) {
	t := th.w.t
	t.Helper()
	req := connect.NewRequest(&botcorev1.SubscribeRequest{
		Selector: &botcorev1.Selector{Rule: &botcorev1.Selector_ThreadId{ThreadId: th.id}},
		Start:    botcorev1.SubscribeStart_SUBSCRIBE_START_BEGINNING,
	})
	req.Header().Set("Authorization", "Bearer "+token)
	req.Header().Set(versionHeader, protocolVersion)
	stream, err := th.w.api.Subscribe(th.w.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	for stream.Receive() {
		all = append(all, stream.Msg())
		if stream.Msg().GetCheckpoint().GetLive() {
			return all
		}
	}
	t.Fatalf("the stream of %s ended: %v", th.name, stream.Err())
	return nil
}

// seen is what a reader made of the events of one thread.
type seen struct {
	t    *testing.T
	what string
	seqs []int64
	step map[string]stepText // the newest text of each step
}

func (w *world) seen(what string) *seen {
	return &seen{t: w.t, what: what, step: map[string]stepText{}}
}

// event notes a stored event, and checks that none is missing or there twice.
func (s *seen) event(raw []byte) (typ string) {
	s.t.Helper()
	var e struct {
		Seq  int64  `json:"seq"`
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &e); err != nil {
		s.t.Fatalf("%s: %q: %v", s.what, raw, err)
	}
	if n := len(s.seqs); n > 0 && e.Seq != s.seqs[n-1]+1 {
		s.t.Errorf("%s: event %d comes after %d", s.what, e.Seq, s.seqs[n-1])
	}
	s.seqs = append(s.seqs, e.Seq)
	return e.Type
}

// text notes what a step's text is now. It only grows, but for a new attempt.
func (s *seen) text(now stepText) {
	s.t.Helper()
	before := s.step[now.StepKey]
	if now.Attempt < before.Attempt || now.Attempt == before.Attempt && !strings.HasPrefix(now.Text, before.Text) {
		s.t.Errorf("%s: the text %q (attempt %d) comes after %q (attempt %d)", s.what, now.Text, now.Attempt, before.Text, before.Attempt)
	}
	s.step[now.StepKey] = now
}

// add puts a piece of text to what is there, by the rules of Subscribe. stored
// says that the piece is, so there can be no gap before it.
func (s *seen) add(p stepText, stored bool) {
	s.t.Helper()
	have, known := s.step[p.StepKey]
	if known && p.Attempt < have.Attempt {
		return
	}
	if !known || p.Attempt > have.Attempt {
		have = stepText{StepKey: p.StepKey, Attempt: p.Attempt}
	}
	skip := len(have.Text) - p.Offset
	if skip < 0 {
		if stored {
			s.t.Errorf("%s: stored text starts at %d, after the %d bytes that are there", s.what, p.Offset, len(have.Text))
		}
		return
	}
	if skip < len(p.Text) {
		if got := have.Text[p.Offset:]; !strings.HasPrefix(p.Text, got) {
			s.t.Errorf("%s: the text at %d is %q and was %q", s.what, p.Offset, p.Text, got)
		}
		have.Text += p.Text[skip:]
	}
	s.step[p.StepKey] = have
}

// updates takes what a subscription said.
func (s *seen) updates(all []followed) (early int, cursor string) {
	s.t.Helper()
	for _, f := range all {
		if f.Update == nil {
			continue
		}
		u := *f.Update
		if (u.Type == "text") != (u.Cursor == "") {
			s.t.Errorf("%s: a %q has the cursor %q", s.what, u.Type, u.Cursor)
		}
		if u.Cursor != "" {
			cursor = u.Cursor
		}
		switch u.Type {
		case "event":
			s.event(u.Event)
		case "text":
			early++
		}
		if u.Step != nil {
			s.text(*u.Step)
		}
	}
	return early, cursor
}

// stream takes what a browser got.
func (s *seen) stream(all []sse) (early int, cursor string) {
	s.t.Helper()
	for _, e := range all {
		if e.hasID == (e.name == "text" || e.name == "end") {
			s.t.Errorf("%s: this event has an id, or has none, where it is the other way round: %q", s.what, e.raw)
		}
		if e.hasID {
			cursor = e.id
		}
		switch e.name {
		case "text":
			early++
			s.add(read[stepText](s.t, []byte(e.data)), false)
		case "event", "void":
			typ := s.event([]byte(e.data))
			v := read[struct {
				StepKey string `json:"step_key"`
				Data    struct {
					Attempt, Offset int
					Text            string
				}
			}](s.t, []byte(e.data))
			if typ == "step.text" || typ == "step.retried" {
				s.add(stepText{StepKey: v.StepKey, Attempt: v.Data.Attempt, Offset: v.Data.Offset, Text: v.Data.Text}, typ == "step.text")
			}
		}
	}
	return early, cursor
}

// stored is the text of a step as the log has it, from its last attempt.
func (th *thread) stored(turn, key string) string {
	th.w.t.Helper()
	text := ""
	for _, e := range th.events() {
		if e.GetTurnId() != turn || e.GetStepKey() != key {
			continue
		}
		switch e.GetType() {
		case "step.retried":
			text = ""
		case "step.text":
			text += read[stepText](th.w.t, e.GetData()).Text
		}
	}
	return text
}

func (s *seen) whole(th *thread, turn, key string) {
	s.t.Helper()
	if n := len(th.events()); len(s.seqs) != n {
		s.t.Errorf("%s: %d events, and the log has %d", s.what, len(s.seqs), n)
	}
	if got, want := s.step[key].Text, th.stored(turn, key); got != want {
		s.t.Errorf("%s: the text is %q, and the stored one %q", s.what, got, want)
	}
}

func ended(raw []byte) bool { return strings.Contains(string(raw), `"type":"turn.ended"`) }

func endOfTurn(u updated) bool { return u.Type == "event" && ended(u.Event) }

func endInStream(e sse) bool { return e.name == "event" && ended([]byte(e.data)) }

// slow is a step that says a lot, bit by bit, and waits at gates in between.
func slow(key, gate string, words int) op {
	var text []string
	for i := range words {
		text = append(text, fmt.Sprintf("%d é漢🌍 ", i))
	}
	return op{"op": "step", "key": key, "effect": "pure", "text": text, "text_pause_ms": 40, "gate": gate}
}

// A connection that breaks costs a reader nothing: neither the subscription of
// the client part nor a browser misses anything or gets it twice, wherever the
// break is. A program that starts again goes on from the last cursor.
func TestConformanceFollow(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		c.follow("all", nil, op{"selector": op{"thread": th.id}, "start": "beginning"})
		c.awaitUpdate("all", "that it is live", func(u updated) bool { return u.Type == "checkpoint" && u.Live })
		login := grant{Scope: []string{"acme", "eng"}, Verbs: []string{"read"}}
		query := "thread=" + th.id + "&start=beginning"
		browser := c.listen(login, query, "")
		turn := th.run(slow("one", "one", 80), slow("two", "two", 1))

		// Early text comes long before it is stored for the first time.
		browser.await("early text", func(e sse) bool { return e.name == "text" })
		c.awaitUpdate("all", "early text", func(u updated) bool { return u.Type == "text" })
		part := browser.await("stored text", func(e sse) bool { return strings.Contains(e.data, "step.text") })
		browser.cancel()
		inBrowser := w.seen("the browser")
		early, cursor := inBrowser.stream(part)
		if early == 0 {
			t.Error("the browser had no early text")
		}

		for range 4 {
			c.relay.cut()
			time.Sleep(150 * time.Millisecond)
		}
		// The browser comes back with its last id, which counts more than the
		// cursor in its URL, and what it had of early text it drops.
		browser = c.listen(login, query+"&cursor=nonsense", cursor)

		w.open("one")
		n := c.awaitUpdate("all", "text of the second step", func(u updated) bool { return u.Step != nil && u.Step.StepKey == "two" })
		// Early text can overtake what is stored, so the end of the first step may
		// still have to come.
		n = max(n, c.awaitUpdate("all", "the stored end of the first step", func(u updated) bool {
			return strings.Contains(string(u.Event), `"step.text"`) && strings.Contains(string(u.Event), "79 ")
		}))
		before := c.said("all")[:n]
		c.stop()

		// This part of the stream the first program relayed, and it died with that.
		w.until("the stream to end", func() bool { _, ended := browser.events(); return ended })
		rest, _ := browser.events()
		if _, at := inBrowser.stream(rest); at != "" {
			cursor = at
		}

		c = w.client(s, "c2", clientOptions{})
		mine := w.seen("the subscription")
		early, at := mine.updates(before)
		if early == 0 {
			t.Error("the subscription had no early text")
		}
		c.follow("rest", nil, op{"selector": op{"any_of": []op{{"thread": th.id}}}, "cursor": at})
		browser = c.listen(login, "thread="+th.id+"&cursor="+cursor, "")
		w.open("two")
		th.end(turn, "done")
		n = c.awaitUpdate("rest", "the end", endOfTurn)
		_, _ = mine.updates(joined(before, c.said("rest")[:n])[len(before):])
		inBrowser.stream(browser.await("the end", endInStream))
		for _, key := range []string{"one", "two"} {
			inBrowser.whole(th, turn, key)
		}
		// Its texts began anew with the program, so the end of it is enough.
		if got, all := mine.step["two"].Text, th.stored(turn, "two"); !strings.HasSuffix(all, got) {
			t.Errorf("the subscription has the text %q, which is no end of %q", got, all)
		}
		if n := len(th.events()); len(mine.seqs) != n {
			t.Errorf("the subscription had %d events, and the log has %d", len(mine.seqs), n)
		}

		// From the start it is whole again, in a stream of everything too.
		c.follow("again", &login, op{"selector": op{"under": login.Scope}, "start": "beginning"})
		c.awaitUpdate("again", "that it is live", func(u updated) bool { return u.Type == "checkpoint" && u.Live })
		again := w.seen("the subscription to a scope")
		again.updates(slices.DeleteFunc(c.said("again"), func(f followed) bool {
			return f.Update != nil && f.Update.Type == "event" && !strings.Contains(string(f.Update.Event), th.id)
		}))
		again.whole(th, turn, "one")
	})
}

func joined(a, b []followed) []followed { return append(slices.Clone(a), b...) }

// When a step runs again, what it said before is void.
func TestConformanceFollowVoid(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		c.follow("all", nil, op{"selector": op{"tree": th.id}, "start": "beginning"})
		browser := c.listen(grant{Scope: []string{"acme"}, Verbs: []string{"read"}}, "tree="+th.id+"&start=beginning", "")
		turn := th.run(slow("say", "never", 30))
		browser.await("stored text", func(e sse) bool { return strings.Contains(e.data, "step.text") })
		a.kill()
		w.start(s, "b", options{})
		void := browser.await("that text is void", func(e sse) bool { return e.name == "void" })
		w.open("never")
		th.end(turn, "done")
		n := c.awaitUpdate("all", "the end", endOfTurn)

		if data := void[len(void)-1].data; !strings.Contains(data, `"type":"step.retried"`) {
			t.Errorf("a void is %s", data)
		}
		inBrowser, mine := w.seen("the browser"), w.seen("the subscription")
		inBrowser.stream(browser.await("the end", endInStream))
		inBrowser.whole(th, turn, "say")
		mine.updates(c.said("all")[:n])
		mine.whole(th, turn, "say")
		if got := mine.step["say"].Attempt; got != 2 {
			t.Errorf("the text is from attempt %d, want 2", got)
		}
	})
}

// A cursor from before the store was replaced leads to a reload, after which
// the reader goes on. A thread that is deleted ends the streams that name it.
func TestConformanceFollowReload(t *testing.T) {
	t.Parallel()
	eachClient(t, func(t *testing.T, s sdk) {
		d := deploy(t, settings{})
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		th.end(th.run(), "done")
		live := func(u updated) bool { return u.Type == "checkpoint" && u.Live }
		c.follow("all", nil, op{"selector": op{"thread": th.id}})
		n := c.awaitUpdate("all", "that it is live", live)
		login := grant{Scope: []string{"acme"}, Verbs: []string{"read"}}
		first := c.listen(login, "thread="+th.id, "").await("a checkpoint", func(e sse) bool { return e.name == "checkpoint" })

		d.process().kill()
		// While botcore is away, the BFF says so.
		if got, _ := c.request(&grant{Scope: []string{"acme"}, Verbs: []string{"write"}}, "POST", "/threads/"+th.id+"/submit", "application/json",
			`{"text":"[]"}`); got != "503 unavailable" {
			t.Errorf("a submit while botcore is down: %s", got)
		}
		raise := exec.Command(d.programs.botcore, "generation", "raise")
		raise.Env = d.cmd().Env
		if out, err := raise.CombinedOutput(); err != nil {
			t.Fatalf("generation raise: %v\n%s", err, out)
		}
		d.start()

		c.awaitUpdate("all", "reload", func(u updated) bool { return u.Type == "reload" && u.Cursor != "" })
		browser := c.listen(login, "thread="+th.id, first[0].id)
		got := browser.await("reload", func(e sse) bool { return e.name == "reload" })
		if want := "id: " + got[0].id + "\nevent: reload\ndata: {}\n\n"; len(got) != 1 || got[0].raw != want {
			t.Errorf("a stream from an old cursor starts with %d events up to the reload, the first is %q", len(got), got[0].raw)
		}
		turn := th.run()
		of := func(raw []byte) bool { return ended(raw) && strings.Contains(string(raw), turn) }
		c.awaitUpdate("all", "the end of the new turn", func(u updated) bool { return of(u.Event) })
		browser.await("the end of the new turn", func(e sse) bool { return of([]byte(e.data)) })
		if n == 0 {
			t.Error("there was no update before")
		}

		c.do("delete", op{"thread": th.id})
		if got := c.awaitEnd("all"); got != "not_found" {
			t.Errorf("the subscription to a deleted thread ended with %q", got)
		}
		all := browser.await("end", func(e sse) bool { return e.name == "end" })
		last := all[len(all)-1]
		// The words are botcore's.
		var refusal *connect.Error
		if _, err := w.api.ListEvents(w.ctx, connect.NewRequest(&botcorev1.ListEventsRequest{ThreadId: th.id})); !errors.As(err, &refusal) {
			t.Fatalf("the log of a deleted thread: %v", err)
		}
		want := fmt.Sprintf("event: end\ndata: {\"code\":\"not_found\",\"message\":%s}\n\n", encode(refusal.Message()))
		if last.raw != want {
			t.Errorf("the last event is %q, want %q", last.raw, want)
		}
		w.until("the BFF to close the stream", func() bool { _, ended := browser.events(); return ended })
	})
}

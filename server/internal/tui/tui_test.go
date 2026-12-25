package tui

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/botcoretest"
)

// *client.Client is what the view is made for.
var _ Client = (*client.Client)(nil)

// screen runs a model as Bubble Tea does, without a terminal: it runs the commands
// and gives their messages back, one at a time.
type screen struct {
	t    *testing.T
	m    *Model
	msgs chan tea.Msg
	quit bool
}

func show(t *testing.T, c Client, s Settings) *screen {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	s.Plain = true
	out := &screen{t: t, m: New(ctx, c, s), msgs: make(chan tea.Msg, 1000)}
	t.Cleanup(func() { stop(); out.m.Wait() })
	out.m.Update(tea.WindowSizeMsg{Width: 140, Height: 50})
	out.run(out.m.Init())
	return out
}

func (s *screen) run(cmd tea.Cmd) {
	if cmd == nil {
		return
	}
	go func() {
		msg := cmd()
		select {
		case s.msgs <- msg:
		case <-s.t.Context().Done():
		}
	}()
}

func (s *screen) take(msg tea.Msg) {
	switch msg := msg.(type) {
	case nil:
	case tea.QuitMsg:
		s.quit = true
	case tea.BatchMsg:
		for _, cmd := range msg {
			s.run(cmd)
		}
	default:
		_, cmd := s.m.Update(msg)
		s.run(cmd)
	}
}

func (s *screen) text() string { return ansi.Strip(s.m.View().Content) }

// until works until the screen has all of these texts.
func (s *screen) until(what string, want ...string) {
	s.t.Helper()
	s.wait(what, func() bool {
		text := s.text()
		return !slices.ContainsFunc(want, func(w string) bool { return !strings.Contains(text, w) })
	})
}

func (s *screen) wait(what string, done func() bool) {
	s.t.Helper()
	late := time.After(30 * time.Second)
	for !done() {
		select {
		case msg := <-s.msgs:
			s.take(msg)
		case <-late:
			s.t.Fatalf("timed out waiting for %s:\n%s", what, s.text())
		}
	}
}

var named = map[string]rune{"enter": tea.KeyEnter, "esc": tea.KeyEscape, "tab": tea.KeyTab, "up": tea.KeyUp, "down": tea.KeyDown,
	"pgup": tea.KeyPgUp, "pgdown": tea.KeyPgDown, "home": tea.KeyHome, "end": tea.KeyEnd, "left": tea.KeyLeft, "right": tea.KeyRight,
	"backspace": tea.KeyBackspace, "delete": tea.KeyDelete}

func pressed(name string) tea.KeyPressMsg {
	if code, ok := named[name]; ok {
		return tea.KeyPressMsg{Code: code}
	}
	if key, ok := strings.CutPrefix(name, "ctrl+"); ok {
		return tea.KeyPressMsg{Code: rune(key[0]), Mod: tea.ModCtrl}
	}
	return tea.KeyPressMsg{Code: []rune(name)[0], Text: name}
}

func (s *screen) press(keys ...string) {
	for _, k := range keys {
		s.take(pressed(k))
	}
}

func (s *screen) typed(text string) {
	for _, r := range text {
		s.press(string(r))
	}
}

// world is a botcore with a runner that does as it is told.
type world struct {
	t       *testing.T
	bc      *botcoretest.Botcore
	c       *client.Client
	release chan struct{} // lets a turn of "slow" go on
}

func newWorld(t *testing.T) *world {
	bc := botcoretest.Start(t, server.Options{})
	return &world{t: t, bc: bc, c: client.New(client.Config{Handler: bc.Handler()}), release: make(chan struct{}, 10)}
}

// runner runs until the test ends, or until stop is called.
func (w *world) runner(names ...string) (stop func()) {
	ctx, end := context.WithCancel(context.Background())
	done := make(chan struct{})
	agent := func(ctx context.Context, turn runtime.Turn) error {
		said := turn.Input()[0].Text
		if said == "ask" {
			answer, err := turn.Ask(ctx, "approve/1", runtime.Question{Text: "May I?"})
			if err != nil {
				return err
			}
			said = "the answer was " + string(answer.Data)
		}
		_, err := turn.Step(ctx, "reply", runtime.Pure, func(ctx context.Context, step *runtime.Step) (any, error) {
			step.Text("You said: ")
			if said == "slow" {
				select {
				case <-w.release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			step.Emit("tool.used", "", map[string]any{"name": "hammer\x1b[31m"})
			step.Text(said)
			return nil, nil
		})
		return err
	}
	var all []runtime.Runtime
	for _, n := range names {
		all = append(all, runtime.Custom(n, runtime.Capabilities{Replay: true, Park: true}, agent))
	}
	go func() {
		defer close(done)
		_ = runtime.Run(ctx, runtime.Config{Handler: w.bc.Handler(), Runtimes: all, RunnerID: "runner-" + names[0]})
	}()
	stop = func() { end(); <-done }
	w.t.Cleanup(stop)
	return stop
}

func (w *world) thread(runtime string, scope ...string) core.ThreadID {
	w.t.Helper()
	id, err := w.c.Create(w.t.Context(), client.NewThread{Scope: scope, Runtime: runtime})
	if err != nil {
		w.t.Fatal(err)
	}
	return id
}

func (w *world) submit(th core.ThreadID, text string) core.TurnID {
	w.t.Helper()
	got, err := w.c.Submit(w.t.Context(), th, client.Input{Text: text})
	if err != nil {
		w.t.Fatal(err)
	}
	return got.Turn
}

func TestThreadsAppear(t *testing.T) {
	w := newWorld(t)
	s := show(t, w.c, Settings{URL: "http://here"})
	s.until("an empty list", "No threads yet", "http://here")
	eng, sales := w.thread("echo", "acme", "eng"), w.thread("other", "acme", "sales")
	s.until("the threads", string(eng), string(sales), "acme / eng", "acme / sales", "idle")

	// A turn that nobody can run says so, once it is sure.
	w.submit(eng, "hello")
	s.until("the queued turn", "queued")
	began := time.Now()
	s.until("that it has no runner", "no runner for echo")
	if took := time.Since(began); took > 15*time.Second {
		t.Errorf("that took %s", took)
	}
	w.runner("echo")
	s.wait("the turn to be done", func() bool {
		return !strings.Contains(s.text(), "no runner") && !strings.Contains(s.text(), "queued") && strings.Contains(s.text(), "runner-echo")
	})

	// Filters and the search.
	has := func(want ...core.ThreadID) {
		t.Helper()
		s.wait("the filter", func() bool { return s.m.threads.loaded && !s.m.threads.waiting })
		var got []core.ThreadID
		for _, r := range s.m.threads.rows {
			got = append(got, r.ID)
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("with %+v: %v; want %v", s.m.threads.filter, got, want)
		}
	}
	s.press("s")
	s.typed("acme/sales")
	s.press("enter")
	has(sales)
	s.press("x")
	has(eng, sales)
	s.press("r")
	s.typed("echo")
	s.press("enter")
	has(eng)
	s.press("x", "/")
	s.typed(string(sales)[:13])
	s.press("enter")
	has(sales)
	s.press("t") // running
	has()
	s.until("that none fits", "No thread fits", "status=running")
	s.press("x", "/", "ctrl+a", "z", "z", "enter")
	has()
	s.press("/", "ctrl+u", "enter")
	has(eng, sales)
}

func TestThreadLive(t *testing.T) {
	w := newWorld(t)
	w.runner("echo")
	th := w.thread("echo", "acme")
	w.submit(th, "before")
	s := show(t, w.c, Settings{})
	s.until("the thread", string(th))
	s.press("enter")
	s.until("what is stored", "user: before", "step reply", "You said: before", "tool.used", "done", "acme  echo")
	if strings.Contains(s.m.View().Content, "\x1b[31m") {
		t.Error("an event gives orders to the terminal")
	}

	// What comes while it shows.
	s.press("i")
	s.typed("slow")
	s.press("enter")
	s.until("early text", "user: slow", "running", "held by runner-echo")
	s.wait("the text of the step that runs", func() bool {
		of := s.m.open.current()
		return of != nil && len(of.steps) == 1 && of.steps[0].text.Text == "You said: "
	})
	w.release <- struct{}{}
	s.until("the end", "You said: slow")
	s.wait("no turn to run", func() bool { return s.m.open.current() == nil })

	// Its events, without gaps.
	s.press("e")
	s.until("the events", "turn.started", "step.text", "turn.ended")
	for i, e := range s.m.open.events {
		if e.Seq != int64(i+1) {
			t.Fatalf("event %d has the number %d", i, e.Seq)
		}
	}
	s.press("e", "esc")
	if s.m.open != nil {
		t.Error("the thread is still open")
	}
}

func TestActions(t *testing.T) {
	w := newWorld(t)
	w.runner("echo")
	th := w.thread("echo", "acme")
	s := show(t, w.c, Settings{})
	s.until("the thread", string(th))
	s.press("enter")
	s.until("nothing", "Nothing has happened yet")

	s.press("c")
	s.until("no turn", "No turn runs")
	s.press("i", "enter") // nothing to send
	if s.m.prompt == nil {
		t.Error("an empty input was sent")
	}
	s.typed("ask")
	s.press("enter")
	s.until("the question", "asks approve/1: May I?", "parked", "for an answer", "asks a question")
	s.press("a")
	s.typed(`{"yes":true}`)
	s.press("enter")
	s.until("the answer", `the answer was {"yes":true}`, `answered with {"yes":true}`)
	s.wait("the turn to end", func() bool { return s.m.open.current() == nil })
	s.press("a")
	s.until("no question", "There is no open question")

	// A text that is no JSON arrives as a text.
	s.press("i")
	s.typed("ask")
	s.press("enter")
	s.wait("another question", func() bool { _, q := s.m.open.asked(); return q != nil })
	s.press("a")
	s.typed("go on")
	s.press("enter")
	s.until("the answer", `the answer was "go on"`)
	s.wait("the turn to end", func() bool { return s.m.open.current() == nil })

	s.press("i")
	s.typed("slow")
	s.press("enter")
	s.wait("a turn that runs", func() bool { return s.m.open.current() != nil })
	w.submit(th, "after it")
	s.press("c")
	s.until("the end of the turn", "cancelled the turn", "You said: after it")

	// Only y deletes.
	s.press("d", "enter")
	s.press("d", "n")
	if s.m.confirm != nil || s.m.prompt != nil {
		t.Error("it still asks")
	}
	if _, err := w.c.Events(t.Context(), th, 0, 1); err != nil {
		t.Fatal(err)
	}
	s.press("d", "y")
	s.until("the empty list", "deleted", "No threads yet")
	if _, err := w.c.Events(t.Context(), th, 0, 1); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("after deleting: %v", err)
	}
}

func TestDeletedMeanwhile(t *testing.T) {
	w := newWorld(t)
	th := w.thread("echo", "acme")
	s := show(t, w.c, Settings{})
	s.until("the thread", string(th))
	s.press("enter")
	s.until("nothing", "Nothing has happened yet")
	if err := w.c.Delete(t.Context(), th); err != nil {
		t.Fatal(err)
	}
	s.until("that it is gone", "This thread is deleted")
	s.press("i", "esc")
	if s.m.open != nil {
		t.Error("input for a thread that is gone")
	}
}

func TestRunners(t *testing.T) {
	w := newWorld(t)
	stop := w.runner("echo", "other")
	th := w.thread("echo", "acme")
	w.submit(th, "slow")
	s := show(t, w.c, Settings{})
	s.press("2")
	s.until("the runner and what it runs", "runner-echo", "runs echo", "other", "all tenants", "holds 1 of", "running "+string(th))
	w.release <- struct{}{}
	stop()
	s.until("that it is gone", "No runner is connected")
}

// A service token sees what its grant allows, and not the runners.
func TestServiceToken(t *testing.T) {
	w := newWorld(t)
	mine, other := w.thread("echo", "acme"), w.thread("echo", "umbrella")
	c := w.c.WithGrant(core.Grant{Scope: core.Scope{"acme"}, Verbs: []core.Verb{core.Read}})
	s := show(t, c, Settings{})
	s.until("its thread", string(mine))
	if text := s.text(); strings.Contains(text, string(other)) || strings.Contains(text, "admin token") {
		t.Errorf("with a grant:\n%s", text)
	}
	s.press("d", "y")
	s.until("a refusal", "Fix: ")
	s.press("2")
	s.until("why there are no runners", "needs an admin token")
	s.press("1", "s")
	s.typed("umbrella")
	s.press("enter")
	s.until("why there are no threads", "outside of the grant", "Fix: ")
}

// broken is a client whose calls can fail.
type broken struct {
	Client
	err    error
	mu     sync.Mutex
	keys   []string
	unsaid bool // a submit works and its answer gets lost
}

func (b *broken) ListThreads(ctx context.Context, f client.ThreadFilter, o client.PageOptions) (client.ThreadPage, error) {
	if b.err != nil {
		return client.ThreadPage{}, b.err
	}
	return b.Client.ListThreads(ctx, f, o)
}

func (b *broken) Submit(ctx context.Context, th core.ThreadID, in client.Input) (client.Submitted, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.keys = append(b.keys, in.Key)
	got, err := b.Client.Submit(ctx, th, in)
	if b.unsaid {
		b.unsaid = false
		return client.Submitted{}, core.ErrUnavailable
	}
	return got, err
}

// A submit whose answer gets lost is sent again without being there twice.
func TestSubmitAgain(t *testing.T) {
	w := newWorld(t)
	th := w.thread("echo", "acme")
	b := &broken{Client: w.c, unsaid: true}
	s := show(t, b, Settings{})
	s.until("the thread", string(th))
	s.press("i")
	s.typed("hello")
	s.press("enter")
	s.wait("the text again", func() bool { return s.m.prompt != nil })
	if got := s.m.prompt.field.text(); got != "hello" {
		t.Errorf("the prompt has %q", got)
	}
	s.until("why", "Enter sends it again")
	s.press("enter")
	s.until("that it worked", "submitted")
	s.wait("the turn", func() bool { one, ok := s.m.threads.chosen(); return ok && one.UnfinishedTurns > 0 })
	if one, _ := s.m.threads.chosen(); one.UnfinishedTurns != 1 || len(b.keys) != 2 || b.keys[0] != b.keys[1] {
		t.Errorf("%d turns, keys %q", one.UnfinishedTurns, b.keys)
	}
	// Another text is another input.
	s.press("i")
	s.typed("hello")
	s.press("enter")
	s.until("that it worked", "submitted")
	if len(b.keys) != 3 || b.keys[2] == b.keys[0] {
		t.Error("another input has the same key")
	}
}

// If something else is asked when the failure comes, the text and its key wait
// until that is over.
func TestSubmitAgainLater(t *testing.T) {
	m := layout(t)
	f := &lost{}
	m.client = f
	m.Update(tea.WindowSizeMsg{Width: 140, Height: 30})
	send := func(text string) tea.Msg {
		m.Update(pressed("i"))
		for _, r := range text {
			m.Update(pressed(string(r)))
		}
		_, cmd := m.Update(pressed("enter"))
		return cmd()
	}
	one, two := send("one"), send("two")
	m.Update(pressed("/"))
	m.Update(pressed("a"))
	m.Update(one)
	m.Update(two)
	if got := m.prompt.field.text(); got != "a" {
		t.Fatalf("the failure took the prompt: it has %q", got)
	}
	m.Update(pressed("esc"))
	if m.prompt == nil || m.prompt.field.text() != "one" {
		t.Fatalf("the first text isn't back: %+v", m.prompt)
	}
	_, cmd := m.Update(pressed("enter"))
	if m.prompt == nil || m.prompt.field.text() != "two" {
		t.Fatalf("the second text isn't back: %+v", m.prompt)
	}
	m.Update(pressed("d")) // "twod", and a confirm can't open here
	m.Update(cmd())
	m.Update(pressed("esc")) // drops the second
	if m.prompt == nil || m.prompt.field.text() != "one" {
		t.Fatalf("the first text isn't back after it failed again: %+v", m.prompt)
	}
	m.Update(pressed("esc"))
	if m.prompt != nil || len(m.unsure) != 0 {
		t.Error("what was dropped comes back")
	}
	if len(f.keys) != 3 || f.keys[0] != f.keys[2] || f.keys[0] == f.keys[1] {
		t.Errorf("the keys are %q", f.keys)
	}
}

// lost is a botcore whose answers to a submit get lost.
type lost struct {
	Client
	keys []string
}

func (l *lost) Submit(_ context.Context, _ core.ThreadID, in client.Input) (client.Submitted, error) {
	l.keys = append(l.keys, in.Key)
	return client.Submitted{}, core.ErrUnavailable
}

// A panic while a thread is followed is an error of that thread, and not the end of
// the program with the terminal as it is.
func TestPanicWhileFollowing(t *testing.T) {
	m := layout(t)
	m.client = panics{}
	m.Update(tea.WindowSizeMsg{Width: 140, Height: 30})
	t1 := m.threads.rows[0]
	m.openThread(t1)
	m.Update(receive(m.open.view, m.open.from)())
	m.Wait()
	if text := ansi.Strip(m.View().Content); !strings.Contains(text, "a mistake in the view: oh no") || !m.open.over {
		t.Errorf("after a panic:\n%s", text)
	}
}

type panics struct{ Client }

func (panics) Subscribe(client.Selector, client.From) *client.Subscription { panic("oh no") }

func TestClean(t *testing.T) {
	for r := range rune(unicode.MaxRune + 1) {
		got := clean("a" + string(r) + "b")
		switch {
		case unicode.Is(unicode.Bidi_Control, r):
			if got != "ab" {
				t.Errorf("%U, which turns text around, is still there: %q", r, got)
			}
		case unicode.IsControl(r), r == 0x2028, r == 0x2029:
			if got != "a b" {
				t.Errorf("the control character %U is %q", r, got)
			}
		}
	}
	// Bytes that are no text: a terminal can take 0x9b for the start of an order.
	if got := clean("a\x9b31mb"); strings.Contains(got, "\x9b") {
		t.Errorf("%q", got)
	}
}

func TestDeleteTree(t *testing.T) {
	m := layout(t)
	m.Update(doneMsg{then: nil})
	f := &refuser{}
	m.client = f
	msg := m.delete("t1", false)()
	m.Update(msg)
	if m.confirm == nil || f.tree {
		t.Fatalf("it didn't ask: %+v", msg)
	}
	cmd := m.key(pressed("y"))
	if m.Update(cmd()); !f.tree || !strings.Contains(m.said, "deleted") {
		t.Errorf("tree %v, %q", f.tree, m.said)
	}
}

type refuser struct {
	Client
	tree bool
}

func (f *refuser) Delete(context.Context, core.ThreadID) error     { return core.ErrHasChildren }
func (f *refuser) DeleteTree(context.Context, core.ThreadID) error { f.tree = true; return nil }

// layout is a view with everything in it, without a botcore.
func layout(t *testing.T) *Model {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	log := NewLog()
	fmt.Fprintf(log, "12:00:00  turn started   echo\n          Fix: \x1b[2Jnothing\n")
	m := New(t.Context(), nil, Settings{URL: "http://127.0.0.1:8080", Log: log, Now: func() time.Time { return now }})
	m.logLines = log.snapshot()
	var rows []client.ThreadSummary
	for i := range 120 {
		rows = append(rows, client.ThreadSummary{ID: core.ThreadID(fmt.Sprintf("%08d-0000-4000-8000-000000000000", i)), Scope: core.Scope{"日本語", fmt.Sprint(i % 7)},
			Runtime: "écho-with-a-very-long-name", Status: statuses[1+i%4], UnfinishedTurns: i, Runner: "runner", Active: now, QuestionOpen: i%5 == 0})
	}
	m.threads.asked = 1
	m.gotThreads(threadsMsg{asked: 1, rows: rows, next: place{token: "more"}})
	m.gotRunners(runnersMsg{asked: true, running: rows, list: []client.ConnectedRunner{{ID: "runner", Runtimes: []client.RuntimeInfo{{Name: rows[0].Runtime, Version: "1"}}}}})
	return m
}

func events(n int) []core.Event {
	var out []core.Event
	add := func(turn, typ, step, data string) {
		out = append(out, core.Event{Seq: int64(len(out) + 1), Turn: core.TurnID(turn), Type: typ, StepKey: step, Data: json.RawMessage(data)})
	}
	for i := range n {
		turn := fmt.Sprintf("turn-%d", i)
		add(turn, "turn.started", "", `{"attempt":1,"input":[{"role":"user","text":"line one\nline \u001b[31mtwo 👩‍👩‍👧"}]}`)
		add(turn, "step.text", "a", `{"attempt":1,"offset":0,"text":"`+strings.Repeat("日本 word ", 30)+`"}`)
		add(turn, "step.retried", "a", `{"attempt":2}`)
		add(turn, "step.unknown", "b", ``)
		add(turn, "question", "q", `{"key":"q","question":{"text":"May I?"}}`)
		add(turn, "x.custom", "", `not JSON`)
		add(turn, "child.spawned", "c", `{"key":"c","thread_id":"t9"}`)
		if i < n-1 {
			add(turn, "turn.ended", "", `{"status":"failed","error":"it broke","result":{"a":1}}`)
		}
	}
	return out
}

// Whatever the size, nothing panics, and the screen has no line too many or too wide.
func TestAnySize(t *testing.T) {
	stopped := func(m *Model) {
		m.open = &thread{id: "t1", stop: func() {}, about: m.threads.rows[3], known: true, read: true}
		m.open.begin(events(3))
		m.open.listed([]client.TurnSummary{{ID: "a-turn-that-waits", Status: client.TurnQueued, Created: m.now()},
			{ID: "turn-2", Status: client.TurnRunning, MoreSteps: "more", Steps: []client.StepSummary{{Key: strings.Repeat("日本", 30), Effect: client.Once, Status: client.StepRunning}}}})
		m.choose(1)
	}
	for name, set := range map[string]func(*Model){
		"threads": func(*Model) {},
		"empty":   func(m *Model) { m.threads.rows = nil },
		"runners": func(m *Model) { m.tab = tabRunners },
		"denied":  func(m *Model) { m.tab = tabRunners; m.runners.err = core.ErrDenied },
		"log":     func(m *Model) { m.tab = tabLog },
		"thread":  stopped,
		"events":  func(m *Model) { stopped(m); m.open.raw = true },
		"help":    func(m *Model) { m.help = true },
		"error":   func(m *Model) { m.fail(&core.Error{Message: strings.Repeat("long ", 100), Fix: "a fix"}) },
		"prompt":  func(m *Model) { m.ask("a label that is long", strings.Repeat("日本語 ", 20), nil) },
		"confirm": func(m *Model) { m.confirm = &confirm{question: "Delete the thread? y/n"} },
	} {
		for _, w := range []int{-1, 0, 1, 2, 3, 10, 39, 80, 130} {
			for _, h := range []int{-1, 0, 1, 2, 3, 4, 6, 9, 24} {
				m := layout(t)
				set(m)
				m.Update(tea.WindowSizeMsg{Width: w, Height: h})
				check := func(after string) {
					t.Helper()
					text := m.View().Content
					if w < 1 || h < 1 {
						if text != "" {
							t.Errorf("%s at %dx%d%s: %q", name, w, h, after, text)
						}
						return
					}
					lines := strings.Split(text, "\n")
					if len(lines) != h {
						t.Errorf("%s at %dx%d%s: %d lines", name, w, h, after, len(lines))
					}
					for _, l := range lines {
						if got := ansi.StringWidth(l); got > w {
							t.Errorf("%s at %dx%d%s: a line of %d: %q", name, w, h, after, got, l)
						}
					}
				}
				check("")
				for _, k := range []string{"down", "pgdown", "end", "up", "pgup", "home"} {
					m.key(pressed(k))
					check(" after " + k)
				}
			}
		}
	}
}

// Without colours, the text says all of it, and a chosen row has a mark.
func TestNoColours(t *testing.T) {
	m := layout(t)
	m.theme = newTheme(true)
	m.Update(tea.WindowSizeMsg{Width: 100, Height: 40})
	text := m.View().Content
	for _, code := range []string{"\x1b[3", "\x1b[9", ";3"} {
		if strings.Contains(text, code) {
			t.Errorf("a colour %q", code)
		}
	}
	if plain := ansi.Strip(text); !strings.Contains(plain, "> 00000000") || !strings.Contains(plain, "running") {
		t.Errorf("without colours:\n%s", plain)
	}
}

func TestLongLog(t *testing.T) {
	all := events(1500) // 8 events each
	c := &pages{events: all}
	m := layout(t)
	m.client = c
	m.Update(tea.WindowSizeMsg{Width: 80, Height: 30})
	page, err := lastEvents(t.Context(), c, "t1")
	if err != nil || len(page.Events) != history || page.Events[history-1].Seq != all[len(all)-1].Seq {
		t.Fatalf("the end of the log: %d events, %v", len(page.Events), err)
	}
	m.open = &thread{id: "t1", stop: func() {}, read: true}
	m.open.begin(page.Events)
	if m.open.current() == nil {
		t.Fatal("no turn runs")
	}
	// Going up reads what is before, and what shows stays where it is.
	m.key(pressed("e"))
	cmd := m.key(pressed("home"))
	if cmd == nil || m.key(pressed("up")) != nil {
		t.Fatal("it didn't ask for older events")
	}
	seen := func() string { return m.threadLines(80)[m.open.place.from(len(m.threadLines(80)), m.threadHeight())+1] }
	before := seen()
	m.Update(cmd())
	if got := len(m.open.events); got != 2*history || seen() != before {
		t.Errorf("%d events; the line %q became %q", got, before, seen())
	}
	// Following for long doesn't keep it all.
	m.key(pressed("end"))
	last := m.open.last()
	for i := range int64(keptEvents) {
		m.open.take(client.Update{Event: &core.Event{Seq: last + 1 + i, Type: "x.more", Turn: "turn-1499"}})
	}
	m.open.trim()
	if got := len(m.open.events); got > keptEvents || m.open.last() != last+keptEvents {
		t.Errorf("%d events up to %d", got, m.open.last())
	}
}

// pages is the log of one thread.
type pages struct {
	Client
	events []core.Event
}

func (p *pages) Events(_ context.Context, _ core.ThreadID, after int64, limit int) (client.Page, error) {
	return client.Page{Events: p.events[after:min(after+int64(limit), int64(len(p.events)))], LastSeq: int64(len(p.events))}, nil
}

// The list has one page at a time, however many threads there are.
func TestPages(t *testing.T) {
	c := &many{total: 1 << 40}
	m := layout(t)
	m.client = c
	m.Update(m.loadThreads()())
	first := m.threads.rows[0].ID
	if len(m.threads.rows) != perPage {
		t.Fatalf("%d threads", len(m.threads.rows))
	}
	m.Update(m.turnPage(1)())
	if m.threads.rows[0].ID == first || len(m.threads.rows) != perPage {
		t.Errorf("the second page begins with %s", m.threads.rows[0].ID)
	}
	m.Update(m.turnPage(-1)())
	if m.threads.rows[0].ID != first || m.turnPage(-1) != nil {
		t.Error("it isn't the first page again")
	}
	// A filter that hardly anything fits has an end to its looking.
	c.calls, c.none = 0, true
	m.Update(m.filterBy(client.ThreadFilter{Runtime: "rare"})())
	if c.calls != callsPerPage || !strings.Contains(strings.Join(m.viewThreads(80, 20), "\n"), "Press n") {
		t.Errorf("%d calls", c.calls)
	}
	// An answer to an earlier question changes nothing.
	old := m.loadThreads()
	m.loadThreads()
	c.none = false
	if m.Update(old()); len(m.threads.rows) != 0 {
		t.Error("an old answer was taken")
	}
}

type many struct {
	Client
	total, calls int
	none         bool
}

func (c *many) ListThreads(_ context.Context, _ client.ThreadFilter, o client.PageOptions) (client.ThreadPage, error) {
	c.calls++
	at := 0
	fmt.Sscan(o.Page, &at)
	var p client.ThreadPage
	for i := range o.Limit {
		if !c.none {
			p.Threads = append(p.Threads, client.ThreadSummary{ID: core.ThreadID(fmt.Sprintf("%012d", at+i)), Scope: core.Scope{"a"}})
		}
	}
	if at+o.Limit < c.total {
		p.Next = fmt.Sprint(at + o.Limit)
	}
	return p, nil
}

// Threads that come in odd portions fill whole pages, without one missing or there
// twice, and botcore is always asked for a whole page.
func TestPagesOfPortions(t *testing.T) {
	c := &portions{sizes: []int{99, 0, 100, 3, 57, 100, 1, 40}}
	m := layout(t)
	m.client = c
	m.Update(m.loadThreads()())
	var all, pages []string
	for {
		m.Update(m.loadThreads()()) // the same again
		for _, r := range m.threads.rows {
			all = append(all, string(r.ID))
		}
		pages = append(pages, fmt.Sprint(len(m.threads.rows)))
		next := m.turnPage(1)
		if next == nil {
			break
		}
		m.Update(next())
	}
	if got := strings.Join(pages, " "); got != "100 100 100 100" || len(all) != 400 || !slices.IsSorted(all) || len(slices.Compact(all)) != 400 {
		t.Errorf("%d threads on pages of %s", len(all), got)
	}
	if c.small {
		t.Error("botcore was asked for less than a page")
	}
}

// portions is a list whose pages have as many threads as sizes says.
type portions struct {
	Client
	sizes []int
	small bool
}

func (c *portions) ListThreads(_ context.Context, _ client.ThreadFilter, o client.PageOptions) (client.ThreadPage, error) {
	c.small = c.small || o.Limit != perPage
	at, first := 0, 0
	fmt.Sscan(o.Page, &at)
	for _, n := range c.sizes[:at] {
		first += n
	}
	var p client.ThreadPage
	for i := range c.sizes[at] {
		p.Threads = append(p.Threads, client.ThreadSummary{ID: core.ThreadID(fmt.Sprintf("%012d", first+i)), Scope: core.Scope{"a"}})
	}
	if at+1 < len(c.sizes) {
		p.Next = fmt.Sprint(at + 1)
	}
	return p, nil
}

// A thread that is gone when a page is read again doesn't bring back those before it.
func TestPageAfterAThreadThatIsGone(t *testing.T) {
	c := &shrinking{Client: &portions{sizes: []int{50, 100, 100}}, gone: map[string]bool{}}
	m := layout(t)
	m.client = c
	m.Update(m.loadThreads()())
	seen := map[core.ThreadID]bool{}
	for _, r := range m.threads.rows {
		seen[r.ID] = true
	}
	m.Update(m.turnPage(1)())
	c.gone[fmt.Sprintf("%012d", 99)], c.gone[fmt.Sprintf("%012d", 98)] = true, true // the last ones of the first page
	m.Update(m.loadThreads()())
	if len(m.threads.rows) != perPage {
		t.Errorf("%d threads", len(m.threads.rows))
	}
	for _, r := range m.threads.rows {
		if seen[r.ID] {
			t.Fatalf("%s is on the first page and on the second", r.ID)
		}
	}
}

type shrinking struct {
	Client
	gone map[string]bool
}

func (c *shrinking) ListThreads(ctx context.Context, f client.ThreadFilter, o client.PageOptions) (client.ThreadPage, error) {
	p, err := c.Client.ListThreads(ctx, f, o)
	p.Threads = slices.DeleteFunc(p.Threads, func(t client.ThreadSummary) bool { return c.gone[string(t.ID)] })
	return p, err
}

func TestUnserved(t *testing.T) {
	now := time.Now()
	m := New(t.Context(), nil, Settings{Now: func() time.Time { return now }})
	th := client.ThreadSummary{ID: "t", Scope: core.Scope{"acme", "eng"}, Runtime: "a", Status: client.Queued}
	runner := client.ConnectedRunner{ID: "r", Runtimes: []client.RuntimeInfo{{Name: "a", Version: "2"}}}
	for name, tc := range map[string]struct {
		thread func(*client.ThreadSummary)
		runner func(*client.ConnectedRunner)
		says   bool
	}{
		"served":          {nil, nil, false},
		"another runtime": {func(t *client.ThreadSummary) { t.Runtime = "b" }, nil, true},
		"its tenant":      {nil, func(r *client.ConnectedRunner) { r.Tenants = []string{"x", "acme"} }, false},
		"another tenant":  {nil, func(r *client.ConnectedRunner) { r.Tenants = []string{"eng"} }, true},
		"its version":     {func(t *client.ThreadSummary) { t.RuntimeVersion = "2" }, nil, false},
		"an old version":  {func(t *client.ThreadSummary) { t.RuntimeVersion = "1" }, nil, true},
		"idle":            {func(t *client.ThreadSummary) { t.Runtime, t.Status = "b", client.Idle }, nil, false},
		"held":            {func(t *client.ThreadSummary) { t.Runtime, t.Runner = "b", "r" }, nil, false},
		"lost while it ran": {func(t *client.ThreadSummary) {
			t.Runtime, t.Status, t.Runner, t.LeaseExpired = "b", client.Running, "r", true
		}, nil, true},
	} {
		th, r := th, runner
		if tc.thread != nil {
			tc.thread(&th)
		}
		if tc.runner != nil {
			tc.runner(&r)
		}
		clear(m.unserved)
		m.gotRunners(runnersMsg{list: []client.ConnectedRunner{r}})
		m.look(th)
		if note, _ := m.note(th); strings.Contains(note, "no runner") {
			t.Errorf("%s: it says so at once", name)
		}
		now = now.Add(unservedAfter)
		if note, _ := m.note(th); strings.Contains(note, "no runner") != tc.says {
			t.Errorf("%s: %q", name, note)
		}
		// Who can't see the runners says nothing about them.
		now = now.Add(staleAfter)
		if note, _ := m.note(th); strings.Contains(note, "no runner") {
			t.Errorf("%s: it says so with an old list", name)
		}
	}
}

func TestLine(t *testing.T) {
	var l line
	keys := func(names ...string) {
		for _, n := range names {
			l.key(n, map[bool]string{true: n}[len(n) == 1])
		}
	}
	keys("a", "b", "left", "c")
	l.insert("👩‍👩‍👧\r\nx")
	if l.text() != "ac👩‍👩‍👧\nxb" {
		t.Errorf("%q", l.text())
	}
	keys("backspace", "backspace", "backspace")
	if l.text() != "acb" {
		t.Errorf("a character was cut apart: %q", l.text())
	}
	keys("delete", "delete", "home", "right", "ctrl+k", "backspace", "backspace", "left", "right")
	if l.text() != "" {
		t.Errorf("%q", l.text())
	}
	l.insert("one two  ")
	if keys("ctrl+w"); l.text() != "one " {
		t.Errorf("%q", l.text())
	}
}

func TestExplain(t *testing.T) {
	for want, err := range map[string]error{
		"it isn't. Fix: do it":    fmt.Errorf("x: %w", &core.Error{Message: "it isn't", Fix: "do it"}),
		"took too long":           context.DeadlineExceeded,
		"can't be reached at URL": unreachable(t),
		"on one line":             errors.New("on\none line"),
	} {
		if got := explain(err, "URL"); !strings.Contains(got, want) {
			t.Errorf("%v: %q", err, got)
		}
	}
}

func unreachable(t *testing.T) error {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err := client.New(client.Config{URL: "http://127.0.0.1:1"}).ListThreads(ctx, client.ThreadFilter{}, client.PageOptions{})
	return err
}

// buffer is a bytes.Buffer for many goroutines.
type buffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// The whole program, on something that isn't a terminal: it ends with its context
// and with a key, and gives the terminal back.
func TestRun(t *testing.T) {
	bc := botcoretest.Start(t, server.Options{})
	url, token := bc.Listen()
	th, err := client.New(client.Config{Handler: bc.Handler()}).Create(t.Context(), client.NewThread{Scope: core.Scope{"acme"}, Runtime: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	for _, by := range []string{"context", "key"} {
		in, keys, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer in.Close()
		defer keys.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var out buffer
		ended := make(chan error, 1)
		var logs io.Writer
		given := make(chan struct{})
		go func() {
			ended <- run(ctx, Options{URL: url, Token: token, Input: in, Output: &out, Environ: []string{"TERM=xterm", "NO_COLOR=1"},
				Logs: func(w io.Writer) { logs = w; close(given) }}, tea.WithWindowSize(100, 30))
		}()
		<-given
		fmt.Fprintln(logs, "a line of the log")
		for range 1000 {
			if text := out.String(); strings.Contains(text, short(string(th))) && strings.Contains(text, "a line of the log") {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if by == "key" {
			fmt.Fprint(keys, "q")
		} else {
			cancel()
		}
		select {
		case err := <-ended:
			if err != nil {
				t.Errorf("by %s: %v", by, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("by %s: it goes on", by)
		}
		text := out.String()
		for _, want := range []string{"\x1b[?1049h", short(string(th)), "a line of the log", "\x1b[?1049l"} {
			if !strings.Contains(text, want) {
				t.Errorf("by %s: the terminal didn't get %q: %q", by, want, text)
			}
		}
	}
	if err := Run(t.Context(), Options{URL: "nowhere"}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("a wrong URL: %v", err)
	}
}

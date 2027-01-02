package tui

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// The turns that wait are there one by one, and one of them can be cancelled while
// the turn that runs and the others go on.
func TestCancelOneThatWaits(t *testing.T) {
	w := newWorld(t)
	w.runner("echo")
	th := w.thread("echo", "acme")
	running := w.submit(th, "slow")
	one, two, three := w.submit(th, "one"), w.submit(th, "two"), w.submit(th, "three")
	s := show(t, w.c, Settings{})
	s.until("the thread", string(th))
	s.press("enter")
	s.until("the turns with the step that runs", "turn "+short(string(running))+"  running  attempt 1", "step reply  pure  attempt 1  running",
		"turn "+short(string(one))+"  queued", "turn "+short(string(two))+"  queued", "turn "+short(string(three))+"  queued")
	s.press("n", "n")
	s.until("the choice", "> turn "+short(string(two)))
	s.press("c")
	s.until("the turn to go", "cancelled the turn "+short(string(two)), "turn "+short(string(two))+"  cancelled")
	if of := s.m.open.current(); of == nil || of.id != running {
		t.Fatalf("the turn that runs is %+v", of)
	}
	w.release <- struct{}{}
	s.until("the others", "You said: one", "You said: three", "step reply  pure  attempt 1  done")
	s.wait("no turn to wait", func() bool { return s.m.open.current() == nil && len(s.m.open.waiting()) == 0 })
	if text := s.text(); strings.Contains(text, "You said: two") {
		t.Errorf("the cancelled turn ran:\n%s", text)
	}
	s.press("n")
	s.until("that no turn waits", "No turn waits")
}

// turnList is a botcore with the turns of one thread, in pages of two.
type turnList struct {
	Client
	turns     []client.TurnSummary            // the newest first
	more      map[string][]client.StepSummary // the steps after a token, whose next token is itself with a +
	calls     int
	err       error
	cancelled []core.TurnID
}

func (c *turnList) ListThreads(context.Context, client.ThreadFilter, client.PageOptions) (client.ThreadPage, error) {
	return client.ThreadPage{Threads: []client.ThreadSummary{{ID: "t1", Scope: core.Scope{"a"}, Status: client.Running}}}, nil
}

func (c *turnList) ListTurns(_ context.Context, _ core.ThreadID, o client.PageOptions) (client.TurnPage, error) {
	c.calls++
	if c.err != nil {
		return client.TurnPage{}, c.err
	}
	if steps, ok := c.more[o.Page]; ok {
		one := client.TurnSummary{Steps: steps}
		if _, ok := c.more[o.Page+"+"]; ok {
			one.MoreSteps = o.Page + "+"
		}
		return client.TurnPage{Turns: []client.TurnSummary{one}}, nil
	}
	at := 0
	fmt.Sscan(o.Page, &at)
	p := client.TurnPage{Turns: slices.Clone(c.turns[at:min(at+2, len(c.turns))])}
	if at+2 < len(c.turns) {
		p.Next = fmt.Sprint(at + 2)
	}
	return p, nil
}

func (c *turnList) CancelTurn(_ context.Context, turn core.TurnID) error {
	c.cancelled = append(c.cancelled, turn)
	return nil
}

// opened is a view of the thread t1 with these events.
func opened(t *testing.T, c Client, events ...core.Event) *Model {
	m := layout(t)
	m.client = c
	m.theme = newTheme(true)
	m.open = &thread{id: "t1", view: 1, stop: func() {}, read: true, changed: true}
	m.open.begin(events)
	m.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	return m
}

func (m *Model) lookNow(t *testing.T) string {
	t.Helper()
	m.open.changed = true
	if cmd := m.askAbout(); cmd == nil {
		t.Fatal("it doesn't ask")
	} else {
		m.Update(cmd())
	}
	return ansi.Strip(strings.Join(m.threadLines(120), "\n"))
}

func event(seq int, turn, typ, step, data string) core.Event {
	return core.Event{Seq: int64(seq), Turn: core.TurnID(turn), Type: typ, StepKey: step, Data: []byte(data)}
}

func TestStepsOfATurn(t *testing.T) {
	at := func(n int) time.Time { return time.Date(2026, 12, 25, 12, 0, n, 0, time.UTC) }
	c := &turnList{
		turns: []client.TurnSummary{{ID: "q", Status: client.TurnQueued}, {ID: "b", Status: client.TurnParked, Attempts: 3, MoreSteps: "s", Steps: []client.StepSummary{
			{Key: "charge", Effect: client.Once, Status: client.StepUnknown, Attempts: 1, Began: at(2)},
			{Key: "fetch", Effect: client.Idempotent, Status: client.StepUnfinished, Attempts: 4, Began: at(1)}}}},
		more: map[string][]client.StepSummary{"s": {{Key: "q1", Status: client.StepRunning, Attempts: 1, Began: at(4)}},
			"s+": {{Key: "write", Effect: client.Pure, Status: client.StepDone, Attempts: 2, Began: at(3)}}},
	}
	// Only the middle of the turn is among the events.
	m := opened(t, c, event(700, "b", "step.text", "write", `{"attempt":1,"offset":0,"text":"hello"}`), event(701, "b", "x.new", "newer", `{}`))
	text := m.lookNow(t)
	last := -1
	for _, want := range []string{"turn b  parked  attempt 3", "step fetch  idempotent  attempt 4  unfinished", "step charge  once  attempt 1  outcome unknown",
		"step write  pure  attempt 2  done\n    hello", "step q1  attempt 1  running", "step newer  attempt 1\n", "turn q  queued"} {
		i := strings.Index(text, want)
		if i <= last {
			t.Errorf("%q isn't there, or not in its place:\n%s", want, text)
		}
		last = i
	}

	// What a turn that ended was, it stays.
	m.open.take(client.Update{Event: &core.Event{Seq: 702, Turn: "b", Type: "turn.ended", Data: []byte(`{"status":"done"}`)}})
	c.turns = []client.TurnSummary{{ID: "b", Status: client.TurnDone, MoreSteps: "s"}}
	m.lookNow(t)
	if c.calls = 0; !strings.Contains(m.lookNow(t), "turn b  done") || c.calls != 1 {
		t.Errorf("%d calls for a thread in which nothing has happened", c.calls)
	}

	// Without the list, the events still show.
	c.err = errors.New("unimplemented")
	m = opened(t, c, event(1, "b", "turn.started", "", `{"attempt":1}`), event(2, "b", "x.new", "one", `{}`))
	if text := m.lookNow(t); !strings.Contains(text, "turn b  running  attempt 1") || !strings.Contains(text, "step one  attempt 1") || m.failed != nil {
		t.Errorf("without the list:\n%s", text)
	}
}

// One look at a long thread has an end.
func TestLookEnds(t *testing.T) {
	c := &turnList{more: map[string][]client.StepSummary{}}
	for i := range 100 {
		c.turns = append(c.turns, client.TurnSummary{ID: core.TurnID(fmt.Sprintf("w%03d", 99-i)), Status: client.TurnQueued, MoreSteps: "s"})
	}
	for i := range 100 {
		c.more["s"+strings.Repeat("+", i)] = []client.StepSummary{{Key: fmt.Sprint(i)}}
	}
	m := opened(t, c, event(1, "old", "turn.started", "", `{"attempt":1}`))
	if text := m.lookNow(t); c.calls != turnPages+stepPages || !strings.Contains(text, "turn w099") {
		t.Errorf("%d calls:\n%s", c.calls, text)
	}
	// A turn that isn't among them isn't looked for again and again.
	c.turns = append([]client.TurnSummary{{ID: "new", Status: client.TurnRunning}}, c.turns[90:]...)
	c.calls = 0
	if m.lookNow(t); c.calls > 1+stepPages {
		t.Errorf("%d calls", c.calls)
	}
}

func TestChooseATurn(t *testing.T) {
	c := &turnList{turns: []client.TurnSummary{{ID: "c", Status: client.TurnQueued}, {ID: "b", Status: client.TurnQueued}, {ID: "a", Status: client.TurnRunning}}}
	m := opened(t, c, event(1, "a", "turn.started", "", `{"attempt":1}`))
	m.lookNow(t)
	press := func(keys ...string) {
		for _, k := range keys {
			if cmd := m.key(pressed(k)); cmd != nil {
				cmd()
			}
		}
	}
	press("c")                     // the one that runs
	press("n", "c")                // the first that waits
	press("n", "n", "n", "c")      // the last
	press("n", "p", "c")           // none, so the one that runs
	press("n", "e", "n", "e", "c") // the events have none to choose
	if want := []core.TurnID{"a", "b", "c", "a", "a"}; !slices.Equal(c.cancelled, want) {
		t.Fatalf("cancelled %v; want %v", c.cancelled, want)
	}

	// The chosen turn ends, and the next one runs, before the key comes.
	press("n")
	for i, e := range []string{"a turn.ended", "b turn.started", "b turn.ended", "c turn.started"} {
		turn, typ, _ := strings.Cut(e, " ")
		one := event(i+2, turn, typ, "", `{"attempt":1,"status":"done"}`)
		m.open.take(client.Update{Event: &one})
	}
	if press("c"); len(c.cancelled) != 5 || !strings.Contains(m.said, "has ended") {
		t.Errorf("c cancelled %v and said %q", c.cancelled[5:], m.said)
	}

	// A choice out of sight comes into sight.
	c.turns = nil
	for i := range 90 {
		c.turns = append(c.turns, client.TurnSummary{ID: core.TurnID(fmt.Sprintf("w%03d", 89-i)), Status: client.TurnQueued})
	}
	m.lookNow(t)
	m.Update(tea.WindowSizeMsg{Width: 120, Height: 24})
	for range 3 * len(m.open.waiting()) / 2 {
		press("n")
		if text := ansi.Strip(m.View().Content); !strings.Contains(text, "> turn "+string(m.open.list.chosen)) {
			t.Fatalf("%s is out of sight:\n%s", m.open.list.chosen, text)
		}
	}
}

// The name that a line of the log begins with has its component's colour, and no
// other line has one. Without colours the lines stay as they are.
func TestLogComponents(t *testing.T) {
	lines := func() []string {
		return []string{"botcore | 10:00:00  serving", "app     | hello | there", "other | not a component", "10:00:00  a | b"}
	}
	got := newTheme(false).with([]string{"botcore", "app"}).components(lines())
	want := []string{"\x1b[36mbotcore | \x1b[m10:00:00  serving", "\x1b[32mapp     | \x1b[mhello | there", "other | not a component", "10:00:00  a | b"}
	if !slices.Equal(got, want) {
		t.Errorf("with colours: %q, want %q", got, want)
	}
	if got := newTheme(true).with([]string{"botcore", "app"}).components(lines()); !slices.Equal(got, lines()) {
		t.Errorf("without colours: %q", got)
	}
}

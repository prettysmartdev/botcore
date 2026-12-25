package tui

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// keptEvents is how many events of a thread the view keeps while it follows
	// the end. It drops the oldest, and reads them again if somebody goes up.
	keptEvents = 4000
	// shownText is how much of a step's text shows, in bytes from its end.
	shownText = 64 << 10
)

// thread is the live view of one thread.
type thread struct {
	id    core.ThreadID
	view  int // which opening of a thread it is
	stop  context.CancelFunc
	from  <-chan live
	about client.ThreadSummary
	known bool // about is what botcore said

	events []core.Event // without gaps
	texts  client.Texts
	turns  []*turn
	list   listing
	read   bool // the end of the log has come
	live   bool
	err    error
	over   bool // no more updates come

	raw     bool // show the events and not the turns
	place   scroll
	older   bool // older events were asked for
	asking  bool // about was asked for
	changed bool // about may have
	stepped bool // the steps may have
	when    time.Time

	// The lines of the events, one for each, for rawWidth columns.
	rawLines []string
	rawWidth int
}

type turn struct {
	id      core.TurnID
	status  string // running, parked, queued, or how it ended
	told    bool   // an event said so
	waits   string // what a parked one waits for
	attempt int
	input   []core.Message
	steps   []*step
	asks    []*question
	notes   []string
	began   time.Time
	ended   bool
	took    time.Duration
	why     string
	result  json.RawMessage

	// What it looks like. It is made again if the turn or the width changes.
	lines []string
	width int
}

type step struct {
	key     string
	attempt int
	text    client.StepText
	unknown bool
	events  []core.Event // of the runtime
}

type question struct {
	key  string
	text json.RawMessage
	// became is what became of it. Empty while it is open.
	became string
}

func (t *thread) first() int64 {
	if len(t.events) == 0 {
		return 0
	}
	return t.events[0].Seq
}

func (t *thread) last() int64 {
	if len(t.events) == 0 {
		return 0
	}
	return t.events[len(t.events)-1].Seq
}

// begin drops what was there and takes these events.
func (t *thread) begin(events []core.Event) {
	t.events, t.turns, t.texts, t.rawLines = nil, nil, client.Texts{}, nil
	for _, e := range events {
		t.add(e)
	}
}

// before puts older events in front of those that are there.
func (t *thread) before(events []core.Event) {
	first := t.first()
	if i := slices.IndexFunc(events, func(e core.Event) bool { return e.Seq >= first }); i >= 0 {
		events = events[:i]
	}
	if len(events) > 0 && events[len(events)-1].Seq == first-1 {
		t.begin(append(slices.Clone(events), t.events...))
	}
}

func (t *thread) take(u client.Update) {
	switch {
	case u.Event != nil:
		t.add(*u.Event)
	case u.Text != nil:
		if of := t.turn(u.Text.Turn); !of.ended {
			if text, ok := t.texts.Add(u); ok {
				of.step(u.Text.StepKey).shows(text)
				of.lines = nil
			}
		}
	}
	if u.Live {
		t.live = true
	}
}

// add takes a stored event. One that came before is passed over.
func (t *thread) add(e core.Event) {
	if len(t.events) > 0 && e.Seq <= t.last() {
		return
	}
	t.events = append(t.events, e)
	if e.Turn == "" {
		return
	}
	of := t.turn(e.Turn)
	of.lines = nil
	var d struct {
		Attempt  int             `json:"attempt"`
		Input    []core.Message  `json:"input"`
		On       string          `json:"on"`
		Status   string          `json:"status"`
		Result   json.RawMessage `json:"result"`
		Error    string          `json:"error"`
		Key      string          `json:"key"`
		Question json.RawMessage `json:"question"`
		Answer   json.RawMessage `json:"answer"`
		Thread   string          `json:"thread_id"`
	}
	kind, _, _ := strings.Cut(e.Type, ".")
	own := slices.Contains([]string{"turn", "step", "question", "answer", "child"}, kind)
	if own && len(e.Data) > 0 {
		_ = json.Unmarshal(e.Data, &d) // what isn't as expected shows as nothing
	}
	of.told = of.told || kind == "turn"
	switch e.Type {
	case "turn.started":
		of.status, of.attempt = "running", d.Attempt
		if of.began.IsZero() {
			of.began = e.Time
		}
		if len(of.input) == 0 {
			of.input = d.Input
		}
	case "turn.requeued":
		of.status = "queued"
	case "turn.steered":
		of.input = append(of.input, d.Input...)
	case "turn.parked":
		of.status = "parked"
		of.waits = map[string]string{"ask": "for an answer", "join": "for its children"}[d.On]
	case "turn.ended":
		of.status, of.ended, of.why, of.result = d.Status, true, d.Error, d.Result
		if !of.began.IsZero() {
			of.took = e.Time.Sub(of.began)
		}
		for _, q := range of.asks {
			q.became = cmp.Or(q.became, "the turn has ended")
		}
	case "step.unknown":
		of.step(e.StepKey).unknown = true
	case "question":
		if e.StepKey != "" {
			of.step(e.StepKey)
		}
		of.asks = append(of.asks, &question{key: d.Key, text: d.Question})
	case "question.expired":
		of.settle(d.Key, "nobody answered in time")
	case "answer":
		of.settle(d.Key, "answered with "+inline(d.Answer))
	case "child.spawned":
		of.notes = append(of.notes, "started the child "+clean(d.Thread))
	case "child.joined":
		of.notes = append(of.notes, "has the results of its children")
	case "step.text", "step.retried":
		s := of.step(e.StepKey)
		s.attempt = max(s.attempt, d.Attempt)
	default:
		if e.StepKey != "" {
			s := of.step(e.StepKey)
			s.events = append(s.events, e)
		} else {
			of.notes = append(of.notes, clean(e.Type)+" "+inline(e.Data))
		}
	}
	if text, ok := t.texts.AddEvent(e); ok {
		of.step(e.StepKey).shows(text)
	}
}

func (t *thread) turn(id core.TurnID) *turn {
	for _, one := range slices.Backward(t.turns) {
		if one.id == id {
			return one
		}
	}
	// Events of a turn that began before the ones that are there: it runs.
	t.turns = append(t.turns, &turn{id: id, status: "running"})
	return t.turns[len(t.turns)-1]
}

func (o *turn) step(key string) *step {
	for _, s := range slices.Backward(o.steps) {
		if s.key == key {
			return s
		}
	}
	o.steps = append(o.steps, &step{key: key, attempt: 1})
	return o.steps[len(o.steps)-1]
}

func (s *step) shows(text client.StepText) {
	s.text, s.attempt = text, max(s.attempt, text.Attempt)
}

func (o *turn) settle(key, became string) {
	for _, q := range slices.Backward(o.asks) {
		if q.key == key {
			q.became = cmp.Or(q.became, became)
			return
		}
	}
}

// words is what is asked, in the form that the SDK gives a question, or as it is.
func (q *question) words() string {
	var asked struct {
		Text string          `json:"text"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(q.text, &asked) != nil || asked.Text == "" {
		return inline(q.text)
	}
	if len(asked.Data) > 0 {
		return clean(asked.Text) + " " + inline(asked.Data)
	}
	return clean(asked.Text)
}

// current is the turn that has begun and not ended. There is one at most.
func (t *thread) current() *turn {
	for _, one := range slices.Backward(t.turns) {
		if !one.ended {
			return one
		}
	}
	return nil
}

// asked is the first question that waits for an answer.
func (t *thread) asked() (*turn, *question) {
	if of := t.current(); of != nil {
		for _, q := range of.asks {
			if q.became == "" {
				return of, q
			}
		}
	}
	return nil, nil
}

// trim drops the oldest events of a long log.
func (t *thread) trim() {
	if len(t.events) > keptEvents && !t.place.away {
		t.begin(slices.Clone(t.events[len(t.events)-keptEvents/2:]))
	}
}

// openThread shows a thread.
func (m *Model) openThread(about client.ThreadSummary) tea.Cmd {
	m.closeThread()
	m.opened++
	ctx, stop := context.WithCancel(m.ctx)
	t := &thread{id: about.ID, view: m.opened, about: about, known: true, stop: stop, from: m.follow(ctx, about.ID), when: m.now()}
	m.open = t
	t.changed = true
	return tea.Batch(receive(t.view, t.from), m.askAbout())
}

func (m *Model) closeThread() {
	if m.open != nil {
		m.open.stop()
		m.open = nil
	}
}

func (m *Model) gotLive(msg liveMsg) tea.Cmd {
	t := m.open
	if t == nil || t.view != msg.id {
		return nil
	}
	for _, l := range msg.items {
		switch {
		case l.err != nil:
			t.err, t.over, t.live = l.err, l.over, false
		case l.page != nil:
			t.err, t.read = nil, true
			t.begin(l.page.Events)
			t.changed = true
		default:
			t.err = nil
			t.take(l.update)
			if e := l.update.Event; e != nil && (strings.HasPrefix(e.Type, "turn.") || strings.HasPrefix(e.Type, "question") || e.Type == "answer") {
				t.changed = true
			} else if e != nil && e.StepKey != "" {
				t.stepped = true
			}
		}
	}
	t.trim()
	if msg.over {
		return nil
	}
	return tea.Batch(receive(t.view, t.from), m.askAbout())
}

type aboutMsg struct {
	view  int
	found []client.ThreadSummary
	err   error
	turns []client.TurnSummary
	// noTurns is why there are none.
	noTurns error
}

// askAbout asks for the open thread's status and its turns, once something has changed.
func (m *Model) askAbout() tea.Cmd {
	t := m.open
	if t == nil || t.asking || t.over || !t.changed {
		return nil
	}
	t.asking, t.changed, t.stepped = true, false, false
	turns := m.seekTurns()
	return m.call(func(ctx context.Context) tea.Msg {
		p, err := m.client.ListThreads(ctx, client.ThreadFilter{IDPrefix: string(t.id)}, client.PageOptions{Limit: 1})
		out := aboutMsg{view: t.view, found: p.Threads, err: err}
		if err == nil {
			out.turns, out.noTurns = turns(ctx)
		}
		return out
	})
}

func (m *Model) gotAbout(msg aboutMsg) tea.Cmd {
	t := m.open
	if t == nil || t.view != msg.view {
		return nil
	}
	t.asking, t.when = false, m.now()
	if msg.err == nil && len(msg.found) == 1 {
		t.about, t.known = msg.found[0], true
		m.look(t.about)
	}
	// Without the list, as from a botcore that is too old for it, the events still
	// show.
	if msg.err == nil && msg.noTurns == nil {
		t.listed(msg.turns)
	} else {
		t.list.sought = nil
	}
	return m.askAbout()
}

type olderMsg struct {
	view int
	page client.Page
	err  error
}

// loadOlder reads the events before the first one that is there.
func (m *Model) loadOlder() tea.Cmd {
	t := m.open
	first := t.first()
	if first <= 1 || t.older {
		return nil
	}
	t.older = true
	return m.call(func(ctx context.Context) tea.Msg {
		p, err := m.client.Events(ctx, t.id, max(0, first-1-history), int(min(history, first-1)))
		return olderMsg{view: t.view, page: p, err: err}
	})
}

func (m *Model) gotOlder(msg olderMsg) {
	t := m.open
	if t == nil || t.view != msg.view {
		return
	}
	t.older = false
	if msg.err != nil {
		m.fail(msg.err)
		return
	}
	// What shows stays where it is.
	had := len(m.threadLines(m.w))
	t.before(msg.page.Events)
	if t.place.away {
		t.place.top += len(m.threadLines(m.w)) - had
	}
}

// threadHead says what the thread is and does.
func (m *Model) threadHead(w int) []string {
	t, look := m.open, m.theme
	a := t.about
	lines := []string{look.bold.Render(clean(string(t.id)))}
	state := m.statusStyle(a.Status).Render(string(a.Status)) + "  " + count(a.UnfinishedTurns, "unfinished turn", "unfinished turns")
	if a.Runner != "" {
		state += "  held by " + clean(a.Runner)
	}
	note, how := m.note(a)
	if note != "" {
		state += "  " + how.Render(note)
	}
	where := clean(strings.Join(a.Scope, "/")) + "  " + clean(a.Runtime)
	if a.Bot != "" {
		where += fmt.Sprintf("  bot %s %d", clean(a.Bot), a.BotVersion)
	}
	return append(lines, cut(where, w), cut(state, w))
}

// threadLines is all that there is to show of the open thread.
func (m *Model) threadLines(w int) []string {
	t, look := m.open, m.theme
	var lines []string
	switch {
	case errors.Is(t.err, core.ErrNotFound):
		lines = append(lines, look.bad.Render("This thread is deleted."))
	case !t.read:
		return append(lines, look.dim.Render("reading the log"))
	case len(t.events) == 0 && len(t.turns) == 0 && (t.raw || len(t.waiting()) == 0):
		return append(lines, look.dim.Render("Nothing has happened yet."))
	case t.first() > 1:
		lines = append(lines, look.dim.Render(fmt.Sprintf("%d older events, go up to read them", t.first()-1)))
	}
	if t.raw {
		if t.rawWidth != w {
			t.rawLines, t.rawWidth = nil, w
		}
		for _, e := range t.events[len(t.rawLines):] {
			t.rawLines = append(t.rawLines, m.eventLine(e, w))
		}
		return append(lines, t.rawLines...)
	}
	for _, one := range t.turns {
		if one.lines == nil || one.width != w {
			one.lines, one.width = m.turnLines(one, w), w
		}
		lines = append(lines, one.lines...)
	}
	return append(lines, m.waitingLines(w)...)
}

func (m *Model) eventLine(e core.Event, w int) string {
	from := short(string(e.Turn))
	if e.StepKey != "" {
		from += " " + clean(e.StepKey)
	}
	return cut(fmt.Sprintf("%5d  %s  ", e.Seq, e.Time.Local().Format(time.TimeOnly))+m.theme.bold.Render(clean(e.Type))+
		"  "+m.theme.dim.Render(from)+"  "+inline(e.Data), w)
}

func (m *Model) turnLines(o *turn, w int) []string {
	t, look := m.open, m.theme
	listed := t.list.turns[o.id]
	status := o.status
	if !o.told && listed.Status != "" {
		status = string(listed.Status)
	}
	add := func(out []string, look style, indent, text string) []string {
		for _, l := range wrap(text, w-len(indent)) {
			out = append(out, indent+look.Render(l))
		}
		return out
	}
	plain := style(nil)
	state := look.dim
	switch status {
	case "running":
		state = look.good
	case "parked":
		state = look.warn
	case "failed":
		state = look.bad
	}
	head := look.bold.Render("turn "+short(string(o.id))) + "  " + state.Render(clean(status)) + attempts(max(o.attempt, listed.Attempts))
	if status == "parked" && o.waits != "" {
		head += "  waits " + o.waits
	}
	if !o.began.IsZero() {
		head += look.dim.Render("  " + o.began.Local().Format(time.DateTime))
	}
	if o.ended && !o.began.IsZero() {
		head += look.dim.Render("  took " + o.took.Round(time.Millisecond).String())
	}
	out := []string{"", head}
	for _, in := range o.input {
		out = add(out, plain, "  ", in.Role+": "+in.Text)
	}
	for _, s := range t.stepsOf(o) {
		out = append(out, s.about(look))
		if text := s.text.Text; text != "" {
			if from := len(text) - shownText; from > 0 || s.text.Offset > 0 {
				if from > 0 {
					for text = text[from:]; len(text) > 0 && text[0]&0xc0 == 0x80; {
						text = text[1:]
					}
				}
				out = append(out, look.dim.Render("    … the text begins before this"))
			}
			out = add(out, plain, "    ", text)
		}
		for _, e := range s.events {
			out = append(out, "    "+look.dim.Render(clean(e.Type)+" "+inline(e.Data)))
		}
	}
	if listed.MoreSteps != "" {
		out = append(out, "  "+look.dim.Render("… more steps than the view reads"))
	}
	for _, q := range o.asks {
		line, how := "asks "+clean(q.key)+": "+q.words(), look.warn
		if q.became != "" {
			line, how = line+"  ("+q.became+")", look.dim
		}
		out = add(out, how, "  ", line)
	}
	for _, n := range o.notes {
		out = append(out, "  "+look.dim.Render(n))
	}
	if o.why != "" {
		out = add(out, look.bad, "  ", o.why)
	}
	if len(o.result) > 0 && string(o.result) != "null" {
		out = add(out, plain, "  ", "result "+inline(o.result))
	}
	return out
}

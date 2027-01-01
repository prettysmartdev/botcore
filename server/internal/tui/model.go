package tui

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// tick is how often the view looks whether something is due, and refresh how
	// long after an answer a list is asked for again.
	tick    = time.Second
	refresh = 2 * time.Second
	// refusedAgain is the same for the list of runners once the token was refused.
	refusedAgain = 30 * time.Second
	// callFor is how long a call may take. A submit waits for its place in the
	// queue for up to 10 seconds.
	callFor = 20 * time.Second
	// saidFor is how long what came of an action shows.
	saidFor = 10 * time.Second
)

type tab int

const (
	tabThreads tab = iota
	tabRunners
	tabLog
)

// Settings say how a Model looks and where it gets things from.
type Settings struct {
	// URL is for the heading and for errors.
	URL string
	// Log is that of a botcore in this process, which ends with the view. Nil for
	// one elsewhere.
	Log *Log
	// Components are the names that lines of the log begin with: see Options.
	Components []string
	// Plain is for a terminal without colours.
	Plain bool
	// Now is the clock. Nil means time.Now.
	Now func() time.Time
}

// Model is the state of the view, in Bubble Tea's terms. Only Update changes it.
type Model struct {
	ctx     context.Context
	client  Client
	url     string
	now     func() time.Time
	theme   theme
	streams sync.WaitGroup
	w, h    int

	tab      tab
	threads  threads
	runners  runners
	open     *thread // over the list of threads
	opened   int
	unserved map[core.ThreadID]time.Time // since when nobody can run its turn

	log      *Log
	logLines []string
	logPlace scroll

	prompt  *prompt
	confirm *confirm
	pick    *pick
	unsure  []unsure
	help    bool
	said    string // what came of an action
	saidAt  time.Time
	failed  error // of an action
}

// prompt asks for a line of text.
type prompt struct {
	label string
	field line
	// send takes the text. If it returns false, the prompt stays.
	send func(text string) (tea.Cmd, bool)
}

// unsure is input that may have got through. It is kept until somebody sends it
// again or drops it.
type unsure struct {
	to        core.ThreadID
	text, key string
}

// confirm asks whether to do something that can't be undone.
type confirm struct {
	question string
	yes      func() tea.Cmd
}

type (
	tickMsg struct{}
	logMsg  struct{}
	// doneMsg is what came of an action.
	doneMsg struct {
		said string
		err  error
		then func() tea.Cmd // nil if there is nothing more to do
	}
)

// New returns the view of what c sees. Its calls end with ctx, and Wait returns
// after that.
func New(ctx context.Context, c Client, s Settings) *Model {
	if s.Now == nil {
		s.Now = time.Now
	}
	return &Model{ctx: ctx, client: c, url: s.URL, now: s.Now, theme: newTheme(s.Plain).with(s.Components), log: s.Log,
		threads: threads{pages: []place{{}}}, unserved: map[core.ThreadID]time.Time{}}
}

// Wait waits for what the view started by itself. Its context has to be over.
func (m *Model) Wait() { m.streams.Wait() }

// Init begins to ask.
func (m *Model) Init() tea.Cmd {
	return tea.Batch(m.loadThreads(), m.loadRunners(), again(), m.awaitLog())
}

func again() tea.Cmd { return tea.Tick(tick, func(time.Time) tea.Msg { return tickMsg{} }) }

// call runs f with a context that ends in time.
func (m *Model) call(f func(context.Context) tea.Msg) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(m.ctx, callFor)
		defer cancel()
		return f(ctx)
	}
}

func (m *Model) awaitLog() tea.Cmd {
	if m.log == nil {
		return nil
	}
	return func() tea.Msg {
		select {
		case <-m.log.more:
			return logMsg{}
		case <-m.ctx.Done():
			return nil
		}
	}
}

func (m *Model) fail(err error) { m.failed, m.said, m.saidAt = err, "", m.now() }

func (m *Model) say(text string) { m.failed, m.said, m.saidAt = nil, text, m.now() }

// Update takes one message.
func (m *Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	return m, m.update(msg)
}

// asks reports whether the view waits for the user to answer something.
func (m *Model) asks() bool { return m.prompt != nil || m.confirm != nil || m.pick != nil }

func (m *Model) update(msg tea.Msg) tea.Cmd {
	cmd := m.take(msg)
	// What the user was at comes first.
	if len(m.unsure) > 0 && !m.asks() {
		in := m.unsure[0]
		m.unsure = m.unsure[1:]
		m.askInputAgain(in.to, in.text, in.key)
	}
	return cmd
}

func (m *Model) take(msg tea.Msg) tea.Cmd {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.w, m.h = max(msg.Width, 0), max(msg.Height, 0)
	case tickMsg:
		return tea.Batch(m.due(), again())
	case logMsg:
		m.logLines = m.theme.components(m.log.snapshot())
		return m.awaitLog()
	case threadsMsg:
		m.gotThreads(msg)
	case runnersMsg:
		m.gotRunners(msg)
	case liveMsg:
		return m.gotLive(msg)
	case aboutMsg:
		return m.gotAbout(msg)
	case olderMsg:
		m.gotOlder(msg)
	case doneMsg:
		if msg.err != nil {
			m.fail(msg.err)
		} else if msg.said != "" {
			m.say(msg.said)
		}
		cmds := []tea.Cmd{m.changed()}
		if msg.then != nil {
			cmds = append(cmds, msg.then())
		}
		return tea.Batch(cmds...)
	case tea.KeyPressMsg:
		return m.key(msg)
	case tea.PasteMsg:
		if m.prompt != nil {
			m.prompt.field.insert(msg.Content)
		}
	}
	return nil
}

// due asks again for what shows, if the last answer is old enough.
func (m *Model) due() tea.Cmd {
	now := m.now()
	if now.Sub(m.saidAt) > saidFor {
		m.said, m.failed = "", nil
	}
	var cmds []tea.Cmd
	if l := &m.threads; m.tab == tabThreads && m.open == nil && !l.waiting && now.Sub(l.when) >= refresh {
		cmds = append(cmds, m.loadThreads())
	}
	every := refresh
	if errors.Is(m.runners.err, core.ErrDenied) {
		every = refusedAgain
	}
	if r := &m.runners; !r.waiting && now.Sub(r.when) >= every {
		cmds = append(cmds, m.loadRunners())
	}
	if t := m.open; t != nil && (t.stepped || now.Sub(t.when) >= refresh) {
		t.changed = true
		cmds = append(cmds, m.askAbout())
	}
	return tea.Batch(cmds...)
}

// changed asks again at once, after an action.
func (m *Model) changed() tea.Cmd {
	if m.open != nil {
		m.open.changed = true
		return m.askAbout()
	}
	return m.loadThreads()
}

// chosen is the thread that an action is for.
func (m *Model) chosen() (client.ThreadSummary, bool) {
	if m.open != nil {
		return m.open.about, !errors.Is(m.open.err, core.ErrNotFound)
	}
	if m.tab == tabThreads {
		return m.threads.chosen()
	}
	return client.ThreadSummary{}, false
}

func (m *Model) key(msg tea.KeyPressMsg) tea.Cmd {
	name := msg.String()
	if name == "ctrl+c" {
		return tea.Quit
	}
	m.said, m.failed = "", nil // it was there to be read
	switch {
	case m.prompt != nil:
		return m.typed(msg, name)
	case m.confirm != nil:
		c := m.confirm
		m.confirm = nil
		if name == "y" || name == "Y" {
			return c.yes()
		}
		return nil
	case m.pick != nil:
		return m.keyInPick(name)
	case m.help:
		m.help = false
		return nil
	}
	switch name {
	case "q":
		return tea.Quit
	case "?":
		m.help = true
		return nil
	case "1", "2", "3":
		return m.show(tab(name[0] - '1'))
	case "tab":
		n := 3
		if m.log == nil {
			n = 2
		}
		return m.show((m.tab + 1) % tab(n))
	}
	if t, ok := m.chosen(); ok {
		switch name {
		case "i":
			return m.askInput(t.ID)
		case "C":
			m.confirm = &confirm{"Cancel all unfinished turns of " + short(string(t.ID)) + "? y/n", func() tea.Cmd {
				return m.act("cancelled the turns of "+short(string(t.ID)), func(ctx context.Context) error { return m.client.CancelThread(ctx, t.ID) })
			}}
			return nil
		case "d":
			m.confirm = &confirm{"Delete the thread " + short(string(t.ID)) + " with its log? y/n", func() tea.Cmd { return m.delete(t.ID, false) }}
			return nil
		}
	}
	switch {
	case m.open != nil:
		return m.keyInThread(name)
	case m.tab == tabThreads:
		return m.keyInThreads(name)
	case m.tab == tabRunners:
		lines, h := len(m.viewRunners(m.w)), m.bodyHeight()
		place := scroll{top: m.runners.top, away: true}
		if by, ok := moves(name, lines, h); ok {
			place.move(by, lines, h)
			m.runners.top = place.top
		}
	case m.tab == tabLog:
		lines, h := len(m.logLines), m.bodyHeight()
		if by, ok := moves(name, lines, h); ok {
			m.logPlace.move(by, lines, h)
		}
	}
	return nil
}

func (m *Model) show(t tab) tea.Cmd {
	if t == tabLog && m.log == nil {
		return nil
	}
	m.closeThread()
	m.tab = t
	switch t {
	case tabThreads:
		return m.loadThreads()
	case tabRunners:
		return m.loadRunners()
	}
	return nil
}

// moves is how far a key goes in a list.
func moves(name string, lines, h int) (by int, ok bool) {
	switch name {
	case "up", "k":
		return -1, true
	case "down", "j":
		return 1, true
	case "pgup", "ctrl+b":
		return -max(h-1, 1), true
	case "pgdown", "ctrl+f", "space":
		return max(h-1, 1), true
	case "home", "g":
		return -lines, true
	case "end", "G":
		return lines, true
	}
	return 0, false
}

func (m *Model) keyInThreads(name string) tea.Cmd {
	l := &m.threads
	if by, ok := moves(name, len(l.rows), m.bodyHeight()); ok {
		l.at = max(0, min(l.at+by, len(l.rows)-1))
		return nil
	}
	f := l.filter
	switch name {
	case "enter":
		if t, ok := l.chosen(); ok {
			return m.openThread(t)
		}
	case "N":
		return m.beginThread()
	case "n", "right":
		return m.turnPage(1)
	case "p", "left":
		return m.turnPage(-1)
	case "/":
		return m.askFor("Thread id, or its start", f.IDPrefix, func(text string) (tea.Cmd, bool) {
			f.IDPrefix = text
			return m.filterBy(f), true
		})
	case "s":
		return m.askFor("Scope, such as acme/eng", strings.Join(f.Under, "/"), func(text string) (tea.Cmd, bool) {
			f.Under = nil
			if text = strings.Trim(text, "/"); text != "" {
				f.Under = strings.Split(text, "/")
			}
			return m.filterBy(f), true
		})
	case "r":
		return m.askFor("Runtime", f.Runtime, func(text string) (tea.Cmd, bool) {
			f.Runtime = text
			return m.filterBy(f), true
		})
	case "t":
		f.Status = nextStatus(f.Status)
		return m.filterBy(f)
	case "x":
		return m.filterBy(client.ThreadFilter{})
	}
	return nil
}

func (m *Model) keyInThread(name string) tea.Cmd {
	t := m.open
	h := m.threadHeight()
	if by, ok := moves(name, len(m.threadLines(m.w)), h); ok {
		if t.place.move(by, len(m.threadLines(m.w)), h) {
			return m.loadOlder()
		}
		return nil
	}
	switch name {
	case "esc", "backspace", "left":
		m.closeThread()
		return m.loadThreads()
	case "e":
		t.raw, t.place, t.list.chosen = !t.raw, scroll{}, ""
	case "c":
		return m.cancelOne()
	case "n":
		if !t.raw {
			m.choose(1)
		}
	case "p":
		if !t.raw {
			m.choose(-1)
		}
	case "a":
		of, q := t.asked()
		if q == nil {
			if t.about.QuestionOpen && t.first() > 1 {
				m.say("The question is in the older events. Go up to read them.")
			} else {
				m.say("There is no open question.")
			}
			return nil
		}
		return m.askAnswer(t.id, of.id, q)
	}
	return nil
}

// ask opens a prompt.
func (m *Model) ask(label, text string, send func(string) (tea.Cmd, bool)) tea.Cmd {
	m.prompt = &prompt{label: label, field: line{before: text}, send: send}
	return nil
}

// askFor asks for a part of the filter.
func (m *Model) askFor(what, text string, send func(string) (tea.Cmd, bool)) tea.Cmd {
	return m.ask(what+". Empty for all.", text, func(text string) (tea.Cmd, bool) { return send(strings.TrimSpace(text)) })
}

func (m *Model) typed(msg tea.KeyPressMsg, name string) tea.Cmd {
	p := m.prompt
	switch name {
	case "esc":
		m.prompt = nil
		return nil
	case "enter":
		cmd, done := p.send(p.field.text())
		if done && m.prompt == p {
			m.prompt = nil
		}
		return cmd
	}
	p.field.key(name, msg.Text)
	return nil
}

// act does something, and says so.
func (m *Model) act(said string, f func(context.Context) error) tea.Cmd {
	return m.call(func(ctx context.Context) tea.Msg {
		if err := f(ctx); err != nil {
			return doneMsg{err: err}
		}
		return doneMsg{said: said}
	})
}

// askInput asks for input and submits it.
func (m *Model) askInput(th core.ThreadID) tea.Cmd { return m.askInputAgain(th, "", "") }

// newKey is the key of an input that was never sent.
func newKey() string { return "tui/" + rand.Text() }

// askInputAgain is askInput with the text of a submit that may have got through.
// The same text goes out with the same key, so it is never there twice.
func (m *Model) askInputAgain(th core.ThreadID, sent, key string) tea.Cmd {
	label := "Input for " + short(string(th))
	if key != "" {
		label = "It isn't known whether that got through to " + short(string(th)) + ". Enter sends it again, and it won't be there twice. esc drops it"
	}
	return m.ask(label, sent, func(text string) (tea.Cmd, bool) {
		if strings.TrimSpace(text) == "" {
			return nil, false
		}
		key := key
		if key == "" || text != sent {
			key = newKey()
		}
		return m.submit(th, text, key), true
	})
}

// submit sends input. If it isn't known whether that got through, the user is asked
// whether to send it again.
func (m *Model) submit(th core.ThreadID, text, key string) tea.Cmd {
	return m.call(func(ctx context.Context) tea.Msg {
		_, err := m.client.Submit(ctx, th, client.Input{Text: text, Key: key})
		switch {
		case err == nil:
			return doneMsg{said: "submitted to " + short(string(th))}
		case client.IsRetryable(err) || errors.Is(err, context.DeadlineExceeded):
			return doneMsg{err: err, then: func() tea.Cmd {
				m.unsure = append(m.unsure, unsure{th, text, key})
				return nil
			}}
		}
		return doneMsg{err: err}
	})
}

func (m *Model) askAnswer(th core.ThreadID, of core.TurnID, q *question) tea.Cmd {
	return m.ask("Answer to "+clean(q.key)+", as JSON, or else it is sent as text", "", func(text string) (tea.Cmd, bool) {
		if strings.TrimSpace(text) == "" {
			return nil, false
		}
		var answer any = text
		if json.Valid([]byte(text)) {
			answer = json.RawMessage(text)
		}
		return m.call(func(ctx context.Context) tea.Msg {
			got, err := m.client.Answer(ctx, th, of, q.key, answer)
			switch {
			case err != nil:
				return doneMsg{err: err}
			case got.Accepted:
				return doneMsg{said: "answered " + clean(q.key)}
			}
			why, ok := map[string]string{client.RefusedAnswered: "it was answered before", client.RefusedExpired: "nobody answered in time",
				client.RefusedTurnEnded: "the turn has ended"}[got.Refusal]
			if !ok {
				why = "botcore didn't say why"
			}
			return doneMsg{said: "the answer was not taken: " + why}
		}), true
	})
}

func (m *Model) delete(th core.ThreadID, tree bool) tea.Cmd {
	return m.call(func(ctx context.Context) tea.Msg {
		remove := m.client.Delete
		if tree {
			remove = m.client.DeleteTree
		}
		err := remove(ctx, th)
		switch {
		case errors.Is(err, core.ErrHasChildren) && !tree:
			return doneMsg{then: func() tea.Cmd {
				if !m.asks() {
					m.confirm = &confirm{short(string(th)) + " has children. Delete it with all threads below it? y/n", func() tea.Cmd { return m.delete(th, true) }}
				}
				return nil
			}}
		case err != nil:
			return doneMsg{err: err}
		}
		return doneMsg{said: "deleted " + short(string(th)), then: func() tea.Cmd {
			if m.open != nil && m.open.id == th {
				m.closeThread()
				return m.loadThreads()
			}
			return nil
		}}
	})
}

// View draws the screen.
func (m *Model) View() tea.View {
	v := tea.NewView(strings.Join(m.screen(), "\n"))
	v.AltScreen = true
	return v
}

// screen is every line of it: never more than there are, and none too wide.
func (m *Model) screen() []string {
	w, h := m.w, m.h
	if w < 1 || h < 1 {
		return nil
	}
	head, foot, body := m.frame()
	lines := fit(m.body(w, body), w, body)
	return fit(append(append(head, lines...), foot...), w, h)
}

func (m *Model) bodyHeight() int {
	_, _, body := m.frame()
	return body
}

// frame is what is above and below the body, and how many lines that has. What a
// small terminal has no room for is left out, and what it asks for never is.
func (m *Model) frame() (head, foot []string, body int) {
	w, h, t := m.w, m.h, m.theme
	switch {
	case m.prompt != nil:
		if foot = []string{"> " + m.prompt.field.show(w-2, t.chosen)}; h > 2 {
			foot = append([]string{t.warn.Render(m.prompt.label)}, foot...)
		}
	case m.confirm != nil:
		foot = []string{t.warn.Render(m.confirm.question)}
	default:
		if text, bad := m.status(); text != "" && h > 1 {
			how := t.good
			if bad {
				how = t.bad
			}
			lines := wrap(text, w)
			for _, l := range lines[:min(len(lines), max(1, min(3, h/5)))] {
				foot = append(foot, how.Render(l))
			}
		}
		if h > 5 {
			foot = append(foot, t.dim.Render(m.keys()))
		}
	}
	if h > len(foot)+2 {
		head = []string{m.heading()}
	}
	return head, foot, max(0, h-len(head)-len(foot))
}

// status is what went wrong or came of an action.
func (m *Model) status() (text string, bad bool) {
	err := m.failed
	switch {
	case err != nil:
	case m.said != "":
		return m.said, false
	case m.open != nil && m.open.err != nil:
		err = m.open.err
	case m.open == nil && m.threads.err != nil:
		err = m.threads.err
	case !errors.Is(m.runners.err, core.ErrDenied):
		err = m.runners.err
	}
	if err == nil {
		return "", false
	}
	return explain(err, m.url), true
}

// explain is an error with what to do about it.
func explain(err error, url string) string {
	var known *core.Error
	switch {
	case errors.As(err, &known):
		text := known.Message
		if known.Fix != "" {
			text += ". Fix: " + known.Fix
		}
		return clean(text)
	case client.IsUnreachable(err):
		return clean("botcore can't be reached at " + url + ". The view goes on when it is back. Fix: look whether it runs, and whether the URL is right")
	case errors.Is(err, context.DeadlineExceeded):
		return "botcore took too long to answer"
	}
	return clean(err.Error())
}

func (m *Model) heading() string {
	out := m.theme.bold.Render("botcore") + " "
	names := []string{"Threads", "Runners", "Log"}
	if m.log == nil {
		names = names[:2]
	}
	for i, name := range names {
		if tab(i) == m.tab {
			out += " " + m.theme.chosen.Render(fmt.Sprintf("[%d %s]", i+1, name))
		} else {
			out += fmt.Sprintf("  %d %s ", i+1, name)
		}
	}
	return out + "  " + m.theme.dim.Render(clean(m.url))
}

// keys are those that work here, the most useful first.
func (m *Model) keys() string {
	quit := "q quit"
	if m.log != nil {
		quit = "q stop botcore"
	}
	switch {
	case m.pick != nil:
		return "up down choose  enter goes on  esc back"
	case m.help:
		return "any key goes back"
	case m.open != nil:
		more := "e events"
		if m.open.raw {
			more = "e turns"
		}
		out := "esc back  i input  c cancel  a answer  n p waiting turn  d delete  " + more + "  ? help  " + quit
		if m.open.place.away {
			return "G to the end  " + out
		}
		return out
	case m.tab == tabThreads:
		return "enter open  N new  i input  d delete  / id  s scope  r runtime  t status  x clear  n p page  ? help  " + quit
	}
	return "up down scroll  tab next  ? help  " + quit
}

func (m *Model) body(w, h int) []string {
	switch {
	case m.pick != nil:
		return m.viewPick(w, h)
	case m.help:
		return m.helpLines(w)
	case m.open != nil:
		head := m.shownHead(w, h)
		return append(head, m.open.place.show(m.threadLines(w), h-len(head))...)
	case m.tab == tabRunners:
		return scroll{top: m.runners.top, away: true}.show(m.viewRunners(w), h)
	case m.tab == tabLog:
		return m.logPlace.show(m.logLines, h)
	}
	if n := m.logHeight(h); n > 0 {
		lines := append(fit(m.viewThreads(w, h-n), w, h-n), m.theme.dim.Render("Log "+strings.Repeat("─", max(0, w-4))))
		return append(lines, m.logLines[max(0, len(m.logLines)-(n-1)):]...)
	}
	return m.viewThreads(w, h)
}

// logHeight is how many lines the end of the log has under the threads.
func (m *Model) logHeight(h int) int {
	if h < 12 || len(m.logLines) == 0 {
		return 0
	}
	return min(8, h/3, len(m.logLines)+1)
}

// shownHead is as much of a thread's heading as there is room for.
func (m *Model) shownHead(w, h int) []string {
	head := m.threadHead(w)
	return head[:max(0, min(len(head), h/3))]
}

func (m *Model) threadHeight() int {
	h := m.bodyHeight()
	return h - len(m.shownHead(m.w, h))
}

func (m *Model) helpLines(w int) []string {
	lines := []string{
		"1 2 3, tab   threads, runners, and the log of botcore dev",
		"up down pgup pgdown home end   go through what shows",
		"",
		"In the list of threads:",
		"  enter  show the thread live",
		"  N  begin a thread with a runtime of the connected runners",
		"  /  find a thread by the start of its id",
		"  s  only a scope   r  only a runtime   t  the next status   x  all",
		"  n p  the next and the previous page",
		"",
		"For the thread that is chosen or open:",
		"  i  submit input   d  delete it   C  cancel all its unfinished turns",
		"",
		"For the open one:",
		"  c  cancel the turn that runs   a  answer its question",
		"  n p  choose one of the turns that wait, which c then cancels",
		"  e  its events in place of its turns   esc  back",
		"",
		"q, ctrl+c   quit" + map[bool]string{true: ", which stops botcore. Turns go on after the next start"}[m.log != nil],
	}
	var out []string
	for _, l := range lines {
		out = append(out, wrap(l, w)...)
	}
	return out
}

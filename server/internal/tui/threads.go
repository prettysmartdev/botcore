package tui

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// perPage is how many threads a page has. There can be any number of threads,
	// so the view never has more than the page it shows.
	perPage = 100
	// callsPerPage bounds how far botcore is asked to look for a page: a call can
	// find few threads or none although more follow.
	callsPerPage = 10
)

// threads is the list: one page of the threads that fit the filter.
type threads struct {
	filter client.ThreadFilter
	// pages are where the pages up to this one begin.
	pages []place
	next  place // where the next one begins, or zero if there is none
	rows  []client.ThreadSummary
	at    int // the chosen row

	asked   int // tells the answer to the last question from those before it
	waiting bool
	loaded  bool
	when    time.Time // of the last answer
	err     error
}

// place is where a page of the view begins: in the page of botcore's list that this
// token gives, after these threads. The zero value is the start.
type place struct {
	token string
	// shown are the ids that came before it in that page, each with a space behind it.
	// The last one alone isn't enough to find the place again: it can be gone.
	shown string
}

type threadsMsg struct {
	asked int
	rows  []client.ThreadSummary
	next  place
	err   error
}

// load asks for the page again. An answer that is still on its way doesn't count
// any more.
func (m *Model) loadThreads() tea.Cmd {
	l := &m.threads
	l.asked++
	l.waiting = true
	asked, filter, from := l.asked, l.filter, l.pages[len(l.pages)-1]
	return m.call(func(ctx context.Context) tea.Msg {
		out := threadsMsg{asked: asked}
		for range callsPerPage {
			// Always for a whole page: to find a few costs botcore no less than to find
			// many. What is too much is the beginning of the next page.
			p, err := m.client.ListThreads(ctx, filter, client.PageOptions{Limit: perPage, Page: from.token})
			if err != nil {
				return threadsMsg{asked: asked, err: err}
			}
			found, before := p.Threads, 0
			for i, t := range found {
				if strings.Contains(from.shown, string(t.ID)+" ") {
					before = i + 1
				}
			}
			found = found[before:]
			if room := perPage - len(out.rows); len(found) > room {
				found = found[:room]
				out.next = place{token: from.token}
				for _, t := range p.Threads[:before+room] {
					out.next.shown += string(t.ID) + " "
				}
			} else {
				out.next = place{token: p.Next}
			}
			out.rows = append(out.rows, found...)
			if from = out.next; from == (place{}) || len(out.rows) == perPage {
				break
			}
		}
		return out
	})
}

func (m *Model) gotThreads(msg threadsMsg) {
	l := &m.threads
	if msg.asked != l.asked {
		return
	}
	l.waiting, l.when, l.err = false, m.now(), msg.err
	if msg.err != nil {
		return
	}
	var chosen core.ThreadID
	if t, ok := l.chosen(); ok {
		chosen = t.ID
	}
	l.loaded, l.rows, l.next = true, msg.rows, msg.next
	// botcore's order needn't be that of the scopes.
	slices.SortStableFunc(l.rows, func(a, b client.ThreadSummary) int { return slices.Compare(a.Scope, b.Scope) })
	if i := slices.IndexFunc(l.rows, func(t client.ThreadSummary) bool { return t.ID == chosen }); i >= 0 {
		l.at = i
	}
	l.at = max(0, min(l.at, len(l.rows)-1))
	maps.DeleteFunc(m.unserved, func(id core.ThreadID, _ time.Time) bool {
		return (m.open == nil || m.open.id != id) && !slices.ContainsFunc(l.rows, func(t client.ThreadSummary) bool { return t.ID == id })
	})
	m.look(l.rows...)
}

func (l *threads) chosen() (client.ThreadSummary, bool) {
	if l.at < 0 || l.at >= len(l.rows) {
		return client.ThreadSummary{}, false
	}
	return l.rows[l.at], true
}

// filterBy goes to the first page, with another filter.
func (m *Model) filterBy(f client.ThreadFilter) tea.Cmd {
	m.threads = threads{filter: f, pages: []place{{}}, asked: m.threads.asked}
	return m.loadThreads()
}

func (m *Model) turnPage(by int) tea.Cmd {
	l := &m.threads
	switch {
	case by > 0 && l.next != (place{}) && !l.waiting:
		l.pages = append(l.pages, l.next)
	case by < 0 && len(l.pages) > 1:
		l.pages = l.pages[:len(l.pages)-1]
	default:
		return nil
	}
	l.rows, l.next, l.at, l.loaded = nil, place{}, 0, false
	return m.loadThreads()
}

// statuses is the order in which a key goes through them.
var statuses = []client.ThreadStatus{"", client.Running, client.Queued, client.Parked, client.Idle}

func nextStatus(s client.ThreadStatus) client.ThreadStatus {
	return statuses[(slices.Index(statuses, s)+1)%len(statuses)]
}

func describe(f client.ThreadFilter) string {
	var out []string
	for _, p := range [][2]string{{"scope", strings.Join(f.Under, "/")}, {"runtime", f.Runtime}, {"status", string(f.Status)}, {"id", f.IDPrefix}} {
		if p[1] != "" {
			out = append(out, p[0]+"="+clean(p[1]))
		}
	}
	return strings.Join(out, "  ")
}

func (m *Model) viewThreads(w, h int) []string {
	l, t := &m.threads, m.theme
	about := count(len(l.rows), "thread", "threads")
	if len(l.pages) > 1 || l.next != (place{}) {
		about = fmt.Sprintf("page %d, %s", len(l.pages), about)
	}
	if l.next != (place{}) {
		about += ", more follow"
	}
	if f := describe(l.filter); f != "" {
		about += "  with " + f
	}
	if !l.loaded {
		about = "asking for threads"
	}
	top := []string{t.dim.Render(cut(about, w))}
	c := columns(w)
	if len(l.rows) > 0 && h > 5 {
		top = append(top, t.bold.Render(cut(c.line("  ", "THREAD", "STATUS", "TURNS", "RUNTIME", "RUNNER", "ACTIVE", ""), w)))
	}
	var lines []string
	chosen := 0
	var scope core.Scope
	for i, one := range l.rows {
		if i == 0 || !slices.Equal(scope, one.Scope) {
			scope = one.Scope
			lines = append(lines, t.bold.Render(cut(clean(strings.Join(scope, " / ")), w)))
		}
		if i == l.at {
			chosen = len(lines)
		}
		lines = append(lines, m.row(c, one, i == l.at, w))
	}
	if l.loaded && len(l.rows) == 0 {
		switch {
		case l.next != (place{}):
			lines = append(lines, "  None so far. Press n to look further.")
		case describe(l.filter) != "":
			lines = append(lines, "  No thread fits the filter. Press x to clear it.")
		default:
			lines = append(lines, "  No threads yet. A client creates one, such as that of \"botcore init\".")
		}
	}
	h = max(h-len(top), 1)
	from := min(max(0, chosen-h/2), max(0, len(lines)-h))
	return append(top, lines[from:]...)
}

func (m *Model) row(c cols, one client.ThreadSummary, chosen bool, w int) string {
	id := string(one.ID)
	if c.id < len(id) {
		id = short(id)
	}
	mark, runner := "  ", clean(one.Runner)
	if chosen {
		mark = "> "
	}
	if runner == "" {
		runner = "-"
	}
	text := c.line(mark, clean(id), string(one.Status), fmt.Sprint(one.UnfinishedTurns), clean(one.Runtime), runner, ago(m.now().Sub(one.Active)), "")
	note, how := m.note(one)
	if chosen {
		return m.theme.chosen.Render(cell(text+note, w))
	}
	return cut(m.statusStyle(one.Status).Render(text)+how.Render(note), w)
}

// cols are the widths of the columns. One that has no room is 0.
type cols struct{ id, status, turns, runtime, runner, active int }

func columns(w int) cols {
	c := cols{id: 8, status: 7, turns: 5, runtime: 10}
	if w >= 60 {
		c.active = 6
	}
	if w >= 80 {
		c.runner, c.runtime = 14, 14
	}
	if w >= 130 {
		c.id, c.runner, c.runtime = 36, 26, 20
	}
	return c
}

func (c cols) line(mark, id, status, turns, runtime, runner, active, note string) string {
	out := mark
	for _, p := range []struct {
		text string
		w    int
	}{{id, c.id}, {status, c.status}, {turns, c.turns}, {runtime, c.runtime}, {runner, c.runner}, {active, c.active}} {
		if p.w > 0 {
			out += cell(p.text, p.w) + "  "
		}
	}
	return out + note
}

func (m *Model) statusStyle(s client.ThreadStatus) style {
	switch s {
	case client.Running:
		return m.theme.good
	case client.Queued:
		return m.theme.busy
	case client.Parked:
		return m.theme.warn
	}
	return m.theme.dim
}

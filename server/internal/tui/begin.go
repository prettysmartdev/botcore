package tui

import (
	"context"
	"errors"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// firstTenant is where a thread begins if nothing says another scope. The starter of
// "botcore new" uses the same.
const firstTenant = "demo"

// pick asks for one of a few names.
type pick struct {
	label string
	names []string
	at    int
	take  func(name string) tea.Cmd
}

func (m *Model) keyInPick(name string) tea.Cmd {
	p := m.pick
	if by, ok := moves(name, len(p.names), m.bodyHeight()); ok {
		p.at = max(0, min(p.at+by, len(p.names)-1))
		return nil
	}
	switch name {
	case "esc":
		m.pick = nil
	case "enter":
		m.pick = nil
		return p.take(p.names[p.at])
	}
	return nil
}

func (m *Model) viewPick(w, h int) []string {
	p := m.pick
	var lines []string
	for i, name := range p.names {
		if i == p.at {
			lines = append(lines, m.theme.chosen.Render(cell("> "+clean(name), w)))
		} else {
			lines = append(lines, cut("  "+clean(name), w))
		}
	}
	room := max(h-1, 1)
	from := min(max(0, p.at-room/2), max(0, len(lines)-room))
	lines = lines[from:]
	if h > 1 {
		lines = append([]string{m.theme.bold.Render(cut(p.label, w))}, lines...)
	}
	return lines
}

// beginThread asks for a runtime and a first message, and begins a thread with them.
// Nothing is created before the message is there.
func (m *Model) beginThread() tea.Cmd {
	names := m.runners.offered()
	switch {
	case errors.Is(m.runners.err, core.ErrDenied):
		m.say("The view can't tell which runtimes there are: the list of runners needs an admin token, without a grant.")
	case !m.runners.loaded:
		m.say("The list of runners isn't there yet. Try again in a moment.")
	case len(names) == 0:
		m.say("No runner is connected, so no runtime can be chosen. To start one with botcore: botcore dev --run DIR, with the directory of its project.")
	case len(names) == 1:
		return m.askFirst(names[0])
	default:
		m.pick = &pick{label: "The runtime of the new thread", names: names, take: m.askFirst}
	}
	return nil
}

// offered are the names of the runtimes that the connected runners have, each once.
func (r *runners) offered() []string {
	var names []string
	for _, one := range r.list {
		for _, rt := range one.Runtimes {
			names = append(names, rt.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// scopeFor is where a new thread of a runtime goes: into the scope that the list is
// kept to, or else to a tenant that a runner with this runtime serves.
func (m *Model) scopeFor(runtime string) core.Scope {
	if under := m.threads.filter.Under; len(under) > 0 {
		return slices.Clone(under)
	}
	tenant := ""
	for _, one := range m.runners.list {
		if !slices.ContainsFunc(one.Runtimes, func(rt client.RuntimeInfo) bool { return rt.Name == runtime }) {
			continue
		}
		if len(one.Tenants) == 0 || slices.Contains(one.Tenants, firstTenant) {
			return core.Scope{firstTenant}
		}
		if tenant == "" {
			tenant = one.Tenants[0]
		}
	}
	if tenant == "" { // the runner has gone meanwhile
		tenant = firstTenant
	}
	return core.Scope{tenant}
}

// askFirst asks for the first message of a new thread.
func (m *Model) askFirst(runtime string) tea.Cmd {
	scope := m.scopeFor(runtime)
	label := "First message of a new thread with " + clean(runtime) + " in " + clean(strings.Join(scope, "/")) + ". esc leaves"
	return m.ask(label, "", func(text string) (tea.Cmd, bool) {
		if strings.TrimSpace(text) == "" {
			return nil, false
		}
		return m.create(client.NewThread{Scope: scope, Runtime: runtime}, text), true
	})
}

// create makes a thread, opens it and sends it its first message.
func (m *Model) create(n client.NewThread, text string) tea.Cmd {
	return m.call(func(ctx context.Context) tea.Msg {
		id, err := m.client.Create(ctx, n)
		if err != nil {
			return doneMsg{err: err}
		}
		return doneMsg{then: func() tea.Cmd {
			send := m.submit(id, text, newKey())
			if m.tab != tabThreads || m.open != nil || m.asks() {
				return send // the user has gone on to something else
			}
			about := client.ThreadSummary{ID: id, Scope: n.Scope, Runtime: n.Runtime, Status: client.Idle}
			return tea.Batch(m.openThread(about), send)
		}}
	})
}

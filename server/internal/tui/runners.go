package tui

import (
	"context"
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
	// mostRunners is how many the view looks at. With more it says that there are
	// more, and doesn't say that a thread has none.
	mostRunners = 2000
	mostRunning = 500 // threads, to say what the runners run
	// unservedAfter is how long a turn has to be without a runner before the view
	// says so: one that starts again is back before that.
	unservedAfter = 3 * time.Second
	// staleAfter is how old the list may be to say anything about a thread.
	staleAfter = 10 * time.Second
)

// runners are those that are connected to any instance.
type runners struct {
	list    []client.ConnectedRunner
	running []client.ThreadSummary
	// moreRunning says that running hasn't all threads that run, and more the
	// same of the list.
	more, moreRunning bool

	waiting bool
	loaded  bool
	good    time.Time // when the last list came
	when    time.Time // when the last answer came
	err     error
	top     int
}

type runnersMsg struct {
	list        []client.ConnectedRunner
	more        bool
	asked       bool // for running too
	running     []client.ThreadSummary
	moreRunning bool
	err         error
}

// loadRunners asks for the list, and if it shows, for what they run.
func (m *Model) loadRunners() tea.Cmd {
	m.runners.waiting = true
	shows := m.tab == tabRunners
	return m.call(func(ctx context.Context) tea.Msg {
		var out runnersMsg
		for page := ""; ; {
			p, err := m.client.ListRunners(ctx, client.PageOptions{Limit: 500, Page: page})
			if err != nil {
				return runnersMsg{err: err}
			}
			out.list = append(out.list, p.Runners...)
			if page = p.Next; page == "" {
				break
			}
			if len(out.list) >= mostRunners {
				out.more = true
				break
			}
		}
		if shows {
			p, err := m.client.ListThreads(ctx, client.ThreadFilter{Status: client.Running}, client.PageOptions{Limit: mostRunning})
			if err != nil {
				return runnersMsg{err: err}
			}
			out.asked, out.running, out.moreRunning = true, p.Threads, p.Next != ""
		}
		return out
	})
}

func (m *Model) gotRunners(msg runnersMsg) {
	r := &m.runners
	r.waiting, r.when, r.err = false, m.now(), msg.err
	if msg.err != nil {
		return
	}
	r.loaded, r.good, r.list, r.more = true, r.when, msg.list, msg.more
	slices.SortStableFunc(r.list, func(a, b client.ConnectedRunner) int {
		return strings.Compare(a.Token+" "+a.ID, b.Token+" "+b.ID) // an id is one only among those of a token
	})
	if msg.asked {
		r.running, r.moreRunning = msg.running, msg.moreRunning
	}
	m.look(m.threads.rows...)
	if m.open != nil && m.open.known {
		m.look(m.open.about)
	}
}

// serves reports whether a runner may have a thread, and can run its turn.
func serves(r client.ConnectedRunner, t client.ThreadSummary) bool {
	return len(t.Scope) > 0 && (len(r.Tenants) == 0 || slices.Contains(r.Tenants, t.Scope[0])) &&
		slices.ContainsFunc(r.Runtimes, func(rt client.RuntimeInfo) bool {
			return rt.Name == t.Runtime && (t.RuntimeVersion == "" || rt.Version == t.RuntimeVersion)
		})
}

// look notes which of these threads have a turn that no connected runner can run.
func (m *Model) look(threads ...client.ThreadSummary) {
	for _, t := range threads {
		waits := (t.Status == client.Queued || t.Status == client.Running) && (t.Runner == "" || t.LeaseExpired)
		if !waits || !m.runners.loaded || m.runners.more ||
			slices.ContainsFunc(m.runners.list, func(r client.ConnectedRunner) bool { return serves(r, t) }) {
			delete(m.unserved, t.ID)
		} else if m.unserved[t.ID].IsZero() {
			m.unserved[t.ID] = m.now()
		}
	}
}

// note is what somebody should know about a thread.
func (m *Model) note(t client.ThreadSummary) (string, style) {
	since, unserved := m.unserved[t.ID]
	switch {
	case unserved && m.now().Sub(since) >= unservedAfter && m.now().Sub(m.runners.good) < staleAfter:
		what := "no runner for " + clean(t.Runtime)
		if t.RuntimeVersion != "" {
			what += " " + clean(t.RuntimeVersion)
		}
		return what, m.theme.bad
	case t.QuestionOpen:
		return "asks a question", m.theme.warn
	case t.LeaseExpired:
		return "the lease has run out", m.theme.warn
	}
	return "", m.theme.dim
}

func (m *Model) viewRunners(w int) []string {
	r, t := &m.runners, m.theme
	if errors.Is(r.err, core.ErrDenied) {
		return wrap("The list of runners needs an admin token, without a grant. The rest works with this token.", w)
	}
	if !r.loaded {
		return []string{t.dim.Render("asking for runners")}
	}
	if len(r.list) == 0 {
		return wrap("No runner is connected. Turns wait until one is.", w)
	}
	about := count(len(r.list), "runner", "runners") + " connected"
	if r.more {
		about += ", and more"
	}
	if r.moreRunning {
		about += fmt.Sprintf("; what they run is out of the first %d running threads", len(r.running))
	}
	lines := []string{t.dim.Render(about)}
	for _, one := range r.list {
		token := "token " + clean(one.Token)
		if one.Token == "" {
			token = "no stored token"
		}
		lines = append(lines, t.bold.Render(clean(one.ID))+t.dim.Render("  "+token))
		var runs []string
		for _, rt := range one.Runtimes {
			name := clean(rt.Name)
			if rt.Version != "" {
				name += " " + clean(rt.Version)
			}
			runs = append(runs, name)
		}
		tenants := "all tenants"
		if len(one.Tenants) > 0 {
			tenants = "tenants " + clean(strings.Join(one.Tenants, ", "))
		}
		lines = append(lines, fmt.Sprintf("  runs %s for %s", strings.Join(runs, ", "), tenants),
			fmt.Sprintf("  holds %d of %d threads, connected for %s to %s, seen %s ago", one.HeldThreads, one.MaxThreads,
				ago(m.now().Sub(one.Connected)), clean(one.Instance), ago(m.now().Sub(one.Seen))))
		const most = 10
		n := 0
		for _, th := range r.running {
			if th.Runner != one.ID || th.LeaseExpired || !serves(one, th) {
				continue
			}
			if n++; n <= most {
				lines = append(lines, "  "+t.good.Render("running")+fmt.Sprintf(" %s  %s  %s", clean(string(th.ID)), clean(th.Runtime), clean(strings.Join(th.Scope, "/"))))
			}
		}
		if n > most {
			lines = append(lines, fmt.Sprintf("  and %d more", n-most))
		}
	}
	return lines
}

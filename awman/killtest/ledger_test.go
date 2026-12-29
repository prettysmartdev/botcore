//go:build unix

package killtest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	shared "github.com/prettysmartdev/botcore/awman/killtest/internal/script"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// arrival is one request that the ledger got.
type arrival struct {
	id      string
	command string
	attempt string
	at      time.Time
}

// agent is one agent process. Its pid is that of its process group too.
type agent struct {
	prompt, command string
	pid             int
	at              time.Time
}

func (a agent) alive() bool { return daemontest.GroupAlive(a.pid) }

// ledger is the world outside of the sandboxes. It writes down everything that
// arrives, before it answers, and nothing in it is ever changed. It runs in the
// test's process, so no other process can touch it.
type ledger struct {
	t   *testing.T
	srv *httptest.Server
	// over is closed at the end of the test, and lets go of what is held.
	over chan struct{}

	mu      sync.Mutex
	acts    []arrival
	agents  []agent
	threads map[string]core.ThreadID // by prompt
	hooks   map[string]func()        // by kind and id
	// asked has the last conversation that the model of a prompt got.
	asked map[string]string
	// journaled says that a prompt may be started again.
	journaled bool
}

func newLedger(t *testing.T) *ledger {
	l := &ledger{t: t, over: make(chan struct{}), threads: map[string]core.ThreadID{}, hooks: map[string]func(){}, asked: map[string]string{}}
	l.srv = httptest.NewServer(l)
	return l
}

func (l *ledger) close() {
	close(l.over)
	l.srv.Close()
}

// on has fn run once, when the first request of its kind and id has been written
// down and before it is answered. So whoever sent it doesn't know yet that
// it arrived. An empty id stands for any.
func (l *ledger) on(kind, id string, fn func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.hooks[kind+" "+id] = fn
}

// hold keeps the answers to some actions back until the channel closes.
func (l *ledger) hold(until <-chan struct{}, ids ...string) {
	for _, id := range ids {
		l.on("act", id, func() {
			select {
			case <-until:
			case <-l.over:
			}
		})
	}
}

func (l *ledger) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	kind, id := r.URL.Path[1:], r.FormValue("id")
	pid, _ := strconv.Atoi(r.FormValue("pid"))
	l.mu.Lock()
	switch kind {
	case "act":
		l.acts = append(l.acts, arrival{id, r.FormValue("command"), r.FormValue("attempt"), now})
	case "start":
		// The agents of a thread come one after the other. That the last one is
		// gone has to be so when the next begins, and not a little later.
		for _, a := range l.agents {
			if l.threads[a.prompt] == l.threads[id] && a.alive() {
				l.t.Errorf("an agent of the same thread (pid %d, command %s) was alive when command %s started", a.pid, a.command, r.FormValue("command"))
			}
		}
		l.agents = append(l.agents, agent{id, r.FormValue("command"), pid, now})
	case "asked":
		l.asked[id] = r.FormValue("text")
	case "mark", "clone":
	default:
		l.t.Errorf("the ledger got %s", r.URL.Path)
	}
	var fns []func()
	for _, key := range []string{kind + " " + id, kind + " "} {
		if fn := l.hooks[key]; fn != nil {
			delete(l.hooks, key)
			fns = append(fns, fn)
		}
	}
	l.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

// expect says which thread a prompt is for, before it is submitted.
func (l *ledger) expect(prompt string, th core.ThreadID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.threads[prompt] = th
}

func (l *ledger) threadOf(prompt string) core.ThreadID {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.threads[prompt]
}

func (l *ledger) arrivals() []arrival {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.acts)
}

// started lists the agents that got a prompt, or all if it is empty.
func (l *ledger) started(prompt string) []agent {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []agent
	for _, a := range l.agents {
		if prompt == "" || a.prompt == prompt {
			out = append(out, a)
		}
	}
	return out
}

func (l *ledger) alive() []agent {
	return slices.DeleteFunc(l.started(""), func(a agent) bool { return !a.alive() })
}

// arrived reports whether an action is in the ledger.
func (l *ledger) arrived(id string) bool {
	return slices.ContainsFunc(l.arrivals(), func(a arrival) bool { return a.id == id })
}

// check looks for what may never be, whatever was killed.
func (l *ledger) check() error {
	acts := l.arrivals()
	ids := make([]string, len(acts))
	for i, a := range acts {
		ids[i] = a.id
	}
	if id, i, j, twice := shared.Twice(ids); twice {
		first, a := acts[i], acts[j]
		return fmt.Errorf("the action %q arrived twice: from command %s attempt %s at %s, and from command %s attempt %s at %s",
			id, first.command, first.attempt, first.at.Format(time.StampMilli), a.command, a.attempt, a.at.Format(time.StampMilli))
	}
	prompts := map[string]agent{}
	for _, a := range l.started("") {
		if first, twice := prompts[a.prompt]; twice && !l.journaled {
			return fmt.Errorf("a prompt was started twice, by command %s and command %s:\n%s", first.command, a.command, a.prompt)
		}
		prompts[a.prompt] = a
	}
	return nil
}

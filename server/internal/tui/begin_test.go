package tui

import (
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/client"
)

// offers waits until the view knows that runners offer these runtimes.
func (s *screen) offers(names ...string) {
	s.t.Helper()
	s.wait("the runtimes", func() bool { return s.m.runners.loaded && slices.Equal(s.m.runners.offered(), names) })
}

// none checks that there is no thread.
func (w *world) none() {
	w.t.Helper()
	p, err := w.c.ListThreads(w.t.Context(), client.ThreadFilter{}, client.PageOptions{})
	if err != nil || len(p.Threads) > 0 {
		w.t.Errorf("there are %v, %v; want no threads", p.Threads, err)
	}
}

func TestBeginThread(t *testing.T) {
	w := newWorld(t)
	w.runner("echo")
	s := show(t, w.c, Settings{})
	s.offers("echo")

	s.press("N")
	s.until("the prompt", "First message of a new thread with echo in demo")
	s.press("enter") // nothing to send
	if s.m.prompt == nil {
		t.Error("an empty message was sent")
	}
	s.typed("hello")
	s.press("esc")
	if s.m.asks() || s.m.open != nil {
		t.Error("esc doesn't leave")
	}
	w.none()

	s.press("N")
	s.typed("hello")
	s.press("enter")
	s.until("the new thread and its reply", "demo  echo", "user: hello", "You said: hello")

	// The next one goes into the scope that the list is kept to.
	s.press("esc", "s")
	s.typed("acme/eng")
	s.press("enter", "N")
	s.until("the prompt", "with echo in acme/eng")
	s.typed("again")
	s.press("enter")
	s.until("the thread in that scope", "acme/eng  echo", "You said: again")
}

func TestBeginThreadChoosesRuntime(t *testing.T) {
	w := newWorld(t)
	w.runner("echo", "other")
	w.runner("other", "third")
	s := show(t, w.c, Settings{})
	s.offers("echo", "other", "third")

	s.press("N")
	s.until("the choice", "The runtime of the new thread", "> echo", "  other", "  third")
	if got := strings.Count(s.text(), "other"); got != 1 {
		t.Errorf("a runtime of two runners is there %d times", got)
	}
	s.press("esc")
	if s.m.asks() {
		t.Error("esc doesn't leave the choice")
	}
	s.press("N", "down", "enter")
	s.until("the prompt", "with other in demo")
	s.press("esc")
	if s.m.asks() {
		t.Error("esc doesn't leave the message")
	}
	w.none()

	s.press("N", "down", "down", "down", "up", "enter")
	s.typed("hello")
	s.press("enter")
	s.until("the new thread and its reply", "demo  other", "You said: hello")
}

func TestBeginThreadWithoutRunner(t *testing.T) {
	w := newWorld(t)
	s := show(t, w.c, Settings{})
	s.offers()
	s.press("N")
	if s.m.asks() {
		t.Error("it asks although there is nothing to choose")
	}
	s.until("what to do", "No runner is connected", "botcore dev --run DIR")
	w.none()
}

// Without a filter, a thread begins where a runner can have it.
func TestScopeOfNewThread(t *testing.T) {
	runner := func(name string, tenants ...string) client.ConnectedRunner {
		return client.ConnectedRunner{Runtimes: []client.RuntimeInfo{{Name: name}}, Tenants: tenants}
	}
	for want, list := range map[string][]client.ConnectedRunner{
		"demo": {runner("echo", "acme"), runner("echo")},
		"acme": {runner("other"), runner("echo", "acme", "umbrella")},
	} {
		m := &Model{runners: runners{list: list}}
		if got := m.scopeFor("echo"); !slices.Equal(got, []string{want}) {
			t.Errorf("it goes to %v; want %s", got, want)
		}
	}
}

package client_test

import (
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

func TestListThreads(t *testing.T) {
	c, s := setup(t)
	at := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	full := wire.ThreadSummary{ID: "a", Scope: core.Scope{"acme", "eng"}, Runtime: "echo", Bot: "helper", BotVersion: 3, Status: "parked", UnfinishedTurns: 2,
		RuntimeVersion: "v1", QuestionOpen: true, Runner: "r", LeaseExpired: true, Created: at, Active: at.Add(time.Minute)}
	bare := func(id core.ThreadID, status string) wire.ThreadSummary {
		return wire.ThreadSummary{ID: id, Scope: core.Scope{"acme"}, Runtime: "echo", Status: status, Created: at, Active: at}
	}
	s.SetLists([]wire.ThreadSummary{full, bare("b", "idle"), bare("c", "new")}, nil)
	want := client.ThreadSummary{ID: "a", Scope: core.Scope{"acme", "eng"}, Runtime: "echo", Bot: "helper", BotVersion: 3, Status: client.Parked, UnfinishedTurns: 2,
		RuntimeVersion: "v1", QuestionOpen: true, Runner: "r", LeaseExpired: true, Created: at, Active: at.Add(time.Minute)}

	s.FailNext("ListThreads", wiretest.ErrUnreachable) // repeating it is safe
	f := client.ThreadFilter{Under: core.Scope{"acme"}, Runtime: "echo", Status: client.Parked, IDPrefix: "a"}
	page, err := c.ListThreads(t.Context(), f, client.PageOptions{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "the first page", page, client.ThreadPage{Threads: []client.ThreadSummary{want}, Next: "1"})
	if page, err = c.ListThreads(t.Context(), f, client.PageOptions{Page: page.Next}); err != nil || len(page.Threads) != 2 || page.Next != "" {
		t.Fatalf("the last page: %+v, %v", page, err)
	}
	if got := page.Threads[1].Status; got != "" {
		t.Errorf("a status that the SDK doesn't know is %q; want none", got)
	}
	q := wire.ThreadQuery{Under: core.Scope{"acme"}, Runtime: "echo", Status: "parked", IDPrefix: "a", Limit: 1}
	next := q
	next.Limit, next.Page = 0, "1"
	equal(t, "queries", s.Queries(), []wire.ThreadQuery{q, next})

	if _, err := c.ListThreads(t.Context(), client.ThreadFilter{Status: "done"}, client.PageOptions{}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("a status that isn't one: %v", err)
	}
	if n := len(s.Queries()); n != 2 {
		t.Errorf("%d queries; want none for the wrong status", n)
	}
	var ids string
	for th, err := range c.AllThreads(t.Context(), client.ThreadFilter{}) {
		if err != nil {
			t.Fatal(err)
		}
		ids += string(th.ID)
	}
	if ids != "abc" {
		t.Errorf("all threads are %q; want abc", ids)
	}
	if last := s.Queries()[3]; last.Under != nil || last.Page != "2" {
		t.Errorf("the last query is %+v", last)
	}
	s.FailNext("ListThreads", core.ErrDenied)
	n := 0
	for _, err := range c.AllThreads(t.Context(), client.ThreadFilter{}) {
		if n++; !errors.Is(err, core.ErrDenied) {
			t.Errorf("got %v", err)
		}
	}
	if n != 1 {
		t.Errorf("a list that failed went on %d times", n)
	}
}

func TestListRunners(t *testing.T) {
	c, s := setup(t)
	at := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	one := wire.ConnectedRunner{ID: "r", Token: "tok", Runtimes: []wire.RuntimeInfo{{Name: "echo", Version: "v1", Replay: true, Park: true}}, Tenants: []string{"acme"},
		MaxThreads: 4, HeldThreads: 1, Connected: at, Seen: at.Add(time.Second), Instance: "i", Protocol: "2"}
	s.SetLists(nil, []wire.ConnectedRunner{one, {ID: "s"}, {ID: "t"}})
	page, err := c.ListRunners(t.Context(), client.PageOptions{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "the first page", page, client.RunnerPage{Next: "1", Runners: []client.ConnectedRunner{{ID: "r", Token: "tok",
		Runtimes: []client.RuntimeInfo{{Name: "echo", Version: "v1", Replay: true, Park: true}}, Tenants: []string{"acme"},
		MaxThreads: 4, HeldThreads: 1, Connected: at, Seen: at.Add(time.Second), Instance: "i", Protocol: "2"}}})
	var ids string
	for r, err := range c.AllRunners(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		if ids += r.ID; r.ID == "s" {
			break
		}
	}
	if ids != "rs" {
		t.Errorf("the runners up to s are %q", ids)
	}
	s.FailNext("ListRunners", core.ErrDenied)
	if _, err := c.ListRunners(t.Context(), client.PageOptions{}); !errors.Is(err, core.ErrDenied) {
		t.Errorf("got %v", err)
	}
}

func TestPageThatComesAgain(t *testing.T) {
	for name, read := range map[string]func(*client.Client) error{
		"threads":  func(c *client.Client) error { return last(c.AllThreads(t.Context(), client.ThreadFilter{})) },
		"runners":  func(c *client.Client) error { return last(c.AllRunners(t.Context())) },
		"tenants":  func(c *client.Client) error { return last(c.AllTenants(t.Context(), client.TenantFilter{})) },
		"runtimes": func(c *client.Client) error { return last(c.AllRuntimes(t.Context(), client.RuntimeFilter{})) },
		"steps":    func(c *client.Client) error { return last(c.AllTurns(t.Context(), "t")) },
	} {
		calls, h := wiretest.Stuck()
		if err := read(client.New(client.Config{Handler: h})); !errors.Is(err, core.ErrInternal) || *calls != 3 {
			t.Errorf("%s: %v after %d calls", name, err, *calls)
		}
	}
}

func last[T any](all iter.Seq2[T, error]) (err error) {
	for _, err = range all {
	}
	return err
}

package client

import (
	"context"
	"iter"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// ThreadStatus is what a thread is doing.
type ThreadStatus string

const (
	// Idle means that the thread has no unfinished turn.
	Idle ThreadStatus = "idle"
	// Queued means that a turn waits for a runner, and none is running or parked.
	Queued ThreadStatus = "queued"
	// Running means that a runner has accepted a turn that has not ended.
	Running ThreadStatus = "running"
	// Parked means that a turn waits for an answer or for children, and holds no
	// runner.
	Parked ThreadStatus = "parked"
)

// ThreadFilter says which threads to list: those that fit every field that is set.
type ThreadFilter struct {
	// Under is a scope: the threads at it or below it. It must lie within the
	// grant, or the call fails with core.ErrDenied. Nil means all that the grant
	// covers.
	Under   core.Scope
	Runtime string
	Status  ThreadStatus
	// IDPrefix is the start of the thread's id, or all of it.
	IDPrefix string
}

// PageOptions say which part of a list to read. The zero value is the first page
// with botcore's default size.
type PageOptions struct {
	// Limit is the most that the page may have. Botcore gives 100 for 0, and 500
	// at most. For turns it is 20 and 100.
	Limit int
	// Page is the Next of the page before.
	Page string
}

// ThreadSummary is a thread as a list shows it.
type ThreadSummary struct {
	ID      core.ThreadID
	Scope   core.Scope
	Runtime string
	// Bot is the bot that the thread started from. Empty without one.
	Bot        string
	BotVersion int
	// Status is empty if botcore has one that this version doesn't know.
	Status ThreadStatus
	// UnfinishedTurns is how many turns are queued, running or parked.
	UnfinishedTurns int
	// RuntimeVersion is the version of the runtime that started the turn that is
	// running or parked, or the queued one that is next. Only that version can go
	// on with it. Empty if it never started.
	RuntimeVersion string
	// QuestionOpen says that an answer to a question of the turn would be accepted.
	QuestionOpen bool
	// Runner is the id of the runner that has the thread's lease, also between
	// turns. Empty if none has.
	Runner string
	// LeaseExpired says that Runner's lease has run out and nobody has taken the
	// thread since.
	LeaseExpired bool
	Created      time.Time
	// Active is when the last event was stored or the last unfinished turn was
	// submitted, whichever is later. For a thread that had neither, it is Created.
	Active time.Time
}

// ThreadPage is a part of a list of threads.
type ThreadPage struct {
	Threads []ThreadSummary
	// Next is what to read the next page with. It is empty on the last page, and
	// only there: a page can have few threads or none although more follow.
	Next string
}

// ListThreads reads a page of the threads that fit the filter. It needs the verb
// read. The order is up to botcore and stays the same from page to page: a thread
// that is there and fits all the time is listed once. AllThreads goes through all
// pages.
func (c *Client) ListThreads(ctx context.Context, f ThreadFilter, o PageOptions) (_ ThreadPage, err error) {
	ctx, span := c.call(ctx, wire.SpanListThreads, wire.Attrs{})
	defer span.EndCall(ctx, &err)
	threads, next, err := c.conn.ListThreads(ctx, wire.ThreadQuery{Under: f.Under, Runtime: f.Runtime, Status: string(f.Status),
		IDPrefix: f.IDPrefix, Limit: o.Limit, Page: o.Page})
	page := ThreadPage{Next: next}
	for _, t := range threads {
		page.Threads = append(page.Threads, ThreadSummary{ID: t.ID, Scope: t.Scope, Runtime: t.Runtime, Bot: t.Bot, BotVersion: t.BotVersion,
			Status: ThreadStatus(t.Status), UnfinishedTurns: t.UnfinishedTurns, RuntimeVersion: t.RuntimeVersion, QuestionOpen: t.QuestionOpen,
			Runner: t.Runner, LeaseExpired: t.LeaseExpired, Created: t.Created, Active: t.Active})
	}
	return page, err
}

// AllThreads goes through all threads that fit the filter, and reads a page
// whenever it needs one. It ends after the first error.
func (c *Client) AllThreads(ctx context.Context, f ThreadFilter) iter.Seq2[ThreadSummary, error] {
	return all(func(page string) ([]ThreadSummary, string, error) {
		p, err := c.ListThreads(ctx, f, PageOptions{Page: page})
		return p.Threads, p.Next, err
	})
}

// RuntimeInfo is a runtime that a runner serves.
type RuntimeInfo struct {
	Name, Version string
	// What the runtime can do; see runtime.Capabilities.
	Replay, Steer, Park bool
}

// ConnectedRunner is a runner that is connected to botcore.
type ConnectedRunner struct {
	// ID is the runner's own. It is unique only among the runners of one token.
	ID string
	// Token is the id of the token that it connected with. Empty for one without a
	// stored token, such as BOTCORE_TOKEN.
	Token    string
	Runtimes []RuntimeInfo
	// Tenants are those whose threads it may have. Empty means all.
	Tenants []string
	// MaxThreads is how many threads it holds at once at most, and HeldThreads how
	// many it holds now, idle ones included.
	MaxThreads, HeldThreads int
	// Connected is when the connection began, and Seen when its instance last wrote
	// it down.
	Connected, Seen time.Time
	// Instance is the botcore instance that it is connected to. An instance has a
	// new id after each start.
	Instance string
	// Protocol is the protocol version that it speaks.
	Protocol string
}

// RunnerPage is a part of the list of runners.
type RunnerPage struct {
	Runners []ConnectedRunner
	// Next is what to read the next page with. Empty on the last page.
	Next string
}

// ListRunners reads a page of the runners that are connected to any instance. It
// needs an admin token and no grant. A runner is in the list a moment after it
// connects and gone a moment after it leaves. If its instance died, it stays for up
// to 30 seconds. AllRunners goes through all pages.
func (c *Client) ListRunners(ctx context.Context, o PageOptions) (_ RunnerPage, err error) {
	ctx, span := c.call(ctx, wire.SpanListRunners, wire.Attrs{})
	defer span.EndCall(ctx, &err)
	runners, next, err := c.conn.ListRunners(ctx, o.Limit, o.Page)
	page := RunnerPage{Next: next}
	for _, r := range runners {
		out := ConnectedRunner{ID: r.ID, Token: r.Token, Tenants: r.Tenants, MaxThreads: r.MaxThreads, HeldThreads: r.HeldThreads,
			Connected: r.Connected, Seen: r.Seen, Instance: r.Instance, Protocol: r.Protocol}
		for _, rt := range r.Runtimes {
			out.Runtimes = append(out.Runtimes, RuntimeInfo(rt))
		}
		page.Runners = append(page.Runners, out)
	}
	return page, err
}

// AllRunners goes through all runners, and reads a page whenever it needs one. It
// ends after the first error.
func (c *Client) AllRunners(ctx context.Context) iter.Seq2[ConnectedRunner, error] {
	return all(func(page string) ([]ConnectedRunner, string, error) {
		p, err := c.ListRunners(ctx, PageOptions{Page: page})
		return p.Runners, p.Next, err
	})
}

// all goes through the pages of a list.
func all[T any](read func(page string) ([]T, string, error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var none T
		seen := seenPages{}
		for page := ""; ; {
			found, next, err := read(page)
			if err != nil {
				yield(none, err)
				return
			}
			for _, one := range found {
				if !yield(one, nil) {
					return
				}
			}
			if page = next; page == "" {
				return
			}
			if err := seen.add(page); err != nil {
				yield(none, err)
				return
			}
		}
	}
}

// seenPages are the pages that somebody has read of a list. Botcore never names one
// twice. If it did, reading on would never end.
type seenPages map[string]bool

func (s seenPages) add(page string) error {
	if s[page] {
		return &core.Error{Code: core.CodeInternal, Message: "botcore named a page of the list again that was read already"}
	}
	s[page] = true
	return nil
}

package tui

import (
	"context"
	"errors"
	"fmt"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// history is how many events are read at once, and first when a thread is
	// opened. The ones before come when somebody goes up to them.
	history = 500
	// tryAgain is how long the live view waits after a failure that can pass.
	tryAgain = 2 * time.Second
	// atOnce is how many updates come in one message, so that a runner which
	// writes fast doesn't have the screen drawn for each piece of text.
	atOnce = 256
)

// live is one thing that happened in the open thread. One of its parts is set.
type live struct {
	page   *client.Page // the end of the log, in place of all that was there
	update client.Update
	err    error
	over   bool // nothing comes after err
}

type liveMsg struct {
	id    int // of the view of a thread that it is for
	items []live
	over  bool
}

// follow has a thread's updates sent to the channel that it returns, until ctx
// ends or the thread is gone.
//
// The subscription begins before the log is read. So what is stored in between
// comes twice, which the number of an event tells, and nothing is missing.
func (m *Model) follow(ctx context.Context, th core.ThreadID) <-chan live {
	out := make(chan live, atOnce)
	send := func(l live) bool {
		select {
		case out <- l:
			return true
		case <-ctx.Done():
			return false
		}
	}
	m.streams.Go(func() {
		defer close(out)
		// Bubble Tea gives the terminal back after a panic in its own goroutines, and
		// this isn't one.
		defer func() {
			if p := recover(); p != nil {
				send(live{err: fmt.Errorf("a mistake in the view: %v. Fix: open the thread again, and report it", p), over: true})
			}
		}()
		sub := m.client.Subscribe(client.Thread(th), client.Now())
		read := false
		for {
			var err error
			for u, failed := range sub.Updates(ctx) {
				if err = failed; err != nil {
					break
				}
				if u.Reload {
					read = false
				}
				if !read {
					var p client.Page
					if p, err = lastEvents(ctx, m.client, th); err != nil {
						break
					}
					read = true
					if !send(live{page: &p}) {
						return
					}
				}
				if !send(live{update: u}) {
					return
				}
			}
			if ctx.Err() != nil {
				return
			}
			over := errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrDenied) || errors.Is(err, core.ErrInvalid) ||
				errors.Is(err, core.ErrUnsupportedVersion)
			if err != nil && !send(live{err: err, over: over}) || over {
				return
			}
			select {
			case <-time.After(tryAgain):
			case <-ctx.Done():
				return
			}
		}
	})
	return out
}

// lastEvents reads the end of a thread's log.
func lastEvents(ctx context.Context, c Client, th core.ThreadID) (client.Page, error) {
	p, err := c.Events(ctx, th, 0, 1)
	if err != nil || p.LastSeq <= int64(len(p.Events)) {
		return p, err
	}
	return c.Events(ctx, th, max(0, p.LastSeq-history), history)
}

// receive waits for the next updates of an open thread.
func receive(id int, from <-chan live) tea.Cmd {
	return func() tea.Msg {
		one, ok := <-from
		if !ok {
			return liveMsg{id: id, over: true}
		}
		out := liveMsg{id: id, items: []live{one}}
		for len(out.items) < atOnce {
			select {
			case one, ok := <-from:
				if !ok {
					out.over = true
					return out
				}
				out.items = append(out.items, one)
			default:
				return out
			}
		}
		return out
	}
}

package command

import (
	"context"
	"fmt"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	tokenform "github.com/prettysmartdev/botcore/server/token"
)

const (
	// listPage is how many threads or runners a page of a list has if the caller
	// names no limit, and listMost the most that it may ask for.
	listPage = 100
	listMost = 500
)

// ThreadList is a page of a list of threads.
type ThreadList struct {
	Threads []model.ThreadSummary // Owner is the runner's own id
	Next    string                // the token of the next page, empty on the last one
}

// RunnerList is a page of the list of runners.
type RunnerList struct {
	Runners []model.ConnectedRunner
	Next    string
}

// ListThreads lists the threads that fit the filter, as far as the caller may read
// them. A scope that is wider than the grant is refused and not cut down to it, as
// for a subscription. A nil scope means that of the grant.
func (c *Commands) ListThreads(ctx context.Context, id Identity, f model.ThreadFilter, limit int, page string) (ThreadList, *Error) {
	if e := id.can(model.VerbRead); e != nil {
		return ThreadList{}, e
	}
	if f.Under != nil {
		under, err := model.NewScope(f.Under)
		if err != nil {
			return ThreadList{}, c.fail(ctx, "list threads", err)
		}
		if !id.Allows(model.VerbRead, under) {
			return ThreadList{}, &Error{Code: CodeDenied, Message: fmt.Sprintf("the scope %q is outside of the grant, which is for %q", under, id.grant.Scope),
				Fix: "list the grant's scope or one below it"}
		}
		f.Under = under
	} else if id.kind != model.TokenAdmin {
		f.Under = id.grant.Scope
	}
	for _, text := range append([]string{f.Runtime, f.IDPrefix}, f.Under...) {
		if err := model.CheckText(text); err != nil {
			return ThreadList{}, c.fail(ctx, "list threads", err)
		}
	}
	switch f.Status {
	case "", model.ThreadIdle, model.ThreadQueued, model.ThreadRunning, model.ThreadParked:
	default:
		return ThreadList{}, invalid("%q is not a status; they are idle, queued, running and parked", f.Status)
	}
	limit, e := listLimit(limit)
	if e != nil {
		return ThreadList{}, e
	}
	of := listOf("threads", f.Under, f.Runtime, f.Status, f.IDPrefix)
	from, e := c.readPage(ctx, page, of)
	if e != nil {
		return ThreadList{}, e
	}
	if page != "" && !model.IsID(from.ID) {
		return ThreadList{}, notAPage()
	}
	found, err := c.st.ListThreads(ctx, f, store.ThreadPlace{Key: string(from.Key), ID: from.ID}, limit)
	if err != nil {
		return ThreadList{}, c.fail(ctx, "list threads", err)
	}
	out := ThreadList{Threads: found.Threads}
	for i := range out.Threads {
		if t := &out.Threads[i]; engine.Settles(t.Owner) {
			t.Owner, t.LeaseExpired = "", false
		} else {
			t.Owner = ownName(t.Owner)
		}
	}
	if n := found.Next; n != nil {
		if out.Next, e = c.pageToken(ctx, pagePlace{Of: of, Key: []byte(n.Key), ID: n.ID}); e != nil {
			return ThreadList{}, e
		}
	}
	return out, nil
}

// ListRunners lists the runners that are connected to any instance.
func (c *Commands) ListRunners(ctx context.Context, id Identity, limit int, page string) (RunnerList, *Error) {
	if e := id.admin("listing runners"); e != nil {
		return RunnerList{}, e
	}
	limit, e := listLimit(limit)
	if e != nil {
		return RunnerList{}, e
	}
	of := listOf("runners")
	from, e := c.readPage(ctx, page, of)
	if e != nil {
		return RunnerList{}, e
	}
	found, err := c.st.ConnectedRunners(ctx, string(from.Key), limit+1)
	if err != nil {
		return RunnerList{}, c.fail(ctx, "list runners", err)
	}
	out := RunnerList{Runners: found}
	if len(found) > limit {
		out.Runners = found[:limit]
		if out.Next, e = c.pageToken(ctx, pagePlace{Of: of, Key: []byte(found[limit-1].Owner)}); e != nil {
			return RunnerList{}, e
		}
	}
	return out, nil
}

func listLimit(limit int) (int, *Error) {
	if limit < 0 {
		return 0, invalid("the limit is %d, and it can't be negative", limit)
	}
	if limit == 0 {
		return listPage, nil
	}
	return min(limit, listMost), nil
}

// ownName is the id that a runner knows itself by, from the name under which it
// owns threads; see Identity.owner.
func ownName(owner string) string {
	if token, runner, ok := strings.Cut(owner, "/"); ok {
		if err := tokenform.CheckID(token); err == nil {
			return runner
		}
	}
	return owner
}

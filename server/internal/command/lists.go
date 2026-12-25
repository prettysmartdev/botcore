package command

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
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
func (c *Commands) ListThreads(ctx context.Context, id Identity, f store.ThreadFilter, limit int, page string) (ThreadList, *Error) {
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
	from, e := readPage(page, of)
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
		out.Next = pageToken{Of: of, Key: []byte(n.Key), ID: n.ID}.String()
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
	from, e := readPage(page, of)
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
		out.Next = pageToken{Of: of, Key: []byte(found[limit-1].Owner)}.String()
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
		if _, stored := tokenID(tokenPrefix + token + "_s"); stored {
			return runner
		}
	}
	return owner
}

// pageToken is where a list goes on. It is no secret and proves nothing: the
// caller's access is checked again for each page.
type pageToken struct {
	Of string `json:"of"` // the list, which must be the same for all pages
	// Key is bytes, which take the same room whatever is in them. In a string, JSON
	// writes some characters with six.
	Key []byte `json:"key,omitempty"`
	ID  string `json:"id,omitempty"`
}

func (p pageToken) String() string {
	raw, _ := json.Marshal(p) // strings and bytes only
	return base64.RawURLEncoding.EncodeToString(raw)
}

// listOf tells a list from one with other filters.
func listOf(parts ...any) string {
	raw, _ := json.Marshal(parts) // strings only
	sum := sha256.Sum256(raw)
	return base64.RawURLEncoding.EncodeToString(sum[:9])
}

func readPage(token, of string) (p pageToken, _ *Error) {
	if token == "" {
		return p, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || json.Unmarshal(raw, &p) != nil || model.CheckText(string(p.Key)) != nil {
		return pageToken{}, notAPage()
	}
	if p.Of != of {
		return pageToken{}, &Error{Code: CodeInvalid, Message: "the page token is from a list with other filters or another grant",
			Fix: "send the filters of the first page with each page, or begin again without a page token"}
	}
	return p, nil
}

func notAPage() *Error {
	return &Error{Code: CodeInvalid, Message: "that is not a page token", Fix: "send next_page_token as it was returned, or none to begin"}
}

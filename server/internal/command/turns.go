package command

import (
	"context"
	"strconv"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const (
	// turnsPage is how many turns a page of a list has if the caller names no limit,
	// and turnsMost the most that it may ask for.
	turnsPage = 20
	turnsMost = 100
	// turnSteps is the most steps that come with a turn. The rest has pages of its
	// own.
	turnSteps = 100
)

// TurnList is a page of the list of a thread's turns.
type TurnList struct {
	Turns []TurnEntry
	Next  string // the token of the next page, empty on the last one
}

// TurnEntry is a turn in a list.
type TurnEntry struct {
	model.TurnSummary
	More string // the token for the steps after these, empty if there are none
}

// ListTurns lists the turns of a thread with their steps, the newest turn first.
func (c *Commands) ListTurns(ctx context.Context, id Identity, thread string, limit int, page string) (TurnList, *Error) {
	if e := id.can(model.VerbRead); e != nil {
		return TurnList{}, e
	}
	if thread == "" {
		return TurnList{}, invalid("reading turns needs a thread")
	}
	if limit < 0 {
		return TurnList{}, invalid("the limit is %d, and it can't be negative", limit)
	}
	if limit = min(limit, turnsMost); limit == 0 {
		limit = turnsPage
	}
	if e := c.reach(ctx, id, "list turns", model.VerbRead, thread, ""); e != nil {
		return TurnList{}, e
	}
	of := listOf("turns", thread)
	token, e := c.readPage(ctx, page, of)
	if e != nil {
		return TurnList{}, e
	}
	from := store.TurnPlace{Step: string(token.Key)}
	if page != "" {
		n, err := strconv.ParseInt(token.ID, 10, 64)
		if err != nil || n < 1 {
			return TurnList{}, notAPage()
		}
		from.N = n
	}
	found, err := c.st.ListTurns(ctx, thread, from, limit, turnSteps)
	if err != nil {
		return TurnList{}, c.fail(ctx, "list turns", err)
	}
	next := func(p *store.TurnPlace) (token string) {
		if p != nil && e == nil {
			token, e = c.pageToken(ctx, pagePlace{Of: of, Key: []byte(p.Step), ID: strconv.FormatInt(p.N, 10)})
		}
		return token
	}
	out := TurnList{Next: next(found.Next)}
	for _, t := range found.Turns {
		out.Turns = append(out.Turns, TurnEntry{TurnSummary: t.TurnSummary, More: next(t.More)})
	}
	if e != nil {
		return TurnList{}, e
	}
	return out, nil
}

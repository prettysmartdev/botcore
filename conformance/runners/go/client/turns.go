package main

import (
	"context"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
)

// maybe is a time, or null for one that has not come.
func maybe(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return stamp(t)
}

func toTurn(t client.TurnSummary) object {
	steps := []object{}
	for _, s := range t.Steps {
		steps = append(steps, object{"key": s.Key, "effect": s.Effect, "status": s.Status, "attempts": s.Attempts, "began": stamp(s.Began)})
	}
	return object{"id": t.ID, "status": t.Status, "attempts": t.Attempts, "runtime_version": t.RuntimeVersion, "question_open": t.QuestionOpen,
		"created": stamp(t.Created), "started": maybe(t.Started), "ended": maybe(t.Ended), "steps": steps, "more_steps": t.MoreSteps}
}

func listTurns(ctx context.Context, cl *client.Client, c command) (any, error) {
	turns := []object{}
	if c.Op == "all_turns" {
		for t, err := range cl.AllTurns(ctx, c.Thread) {
			if err != nil {
				return nil, err
			}
			turns = append(turns, toTurn(t))
		}
		return turns, nil
	}
	got, err := cl.ListTurns(ctx, c.Thread, client.PageOptions{Limit: c.Limit, Page: c.Page})
	for _, t := range got.Turns {
		turns = append(turns, toTurn(t))
	}
	return object{"turns": turns, "next": got.Next}, err
}

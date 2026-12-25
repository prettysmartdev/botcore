package main

import (
	"context"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
)

func stamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

func toThread(t client.ThreadSummary) object {
	return object{"id": t.ID, "scope": t.Scope, "runtime": t.Runtime, "bot": t.Bot, "bot_version": t.BotVersion, "status": t.Status,
		"unfinished_turns": t.UnfinishedTurns, "runtime_version": t.RuntimeVersion, "question_open": t.QuestionOpen,
		"runner": t.Runner, "lease_expired": t.LeaseExpired, "created": stamp(t.Created), "active": stamp(t.Active)}
}

func toRunner(r client.ConnectedRunner) object {
	runtimes := []object{}
	for _, rt := range r.Runtimes {
		runtimes = append(runtimes, object{"name": rt.Name, "version": rt.Version, "replay": rt.Replay, "steer": rt.Steer, "park": rt.Park})
	}
	return object{"id": r.ID, "token": r.Token, "runtimes": runtimes, "tenants": append([]string{}, r.Tenants...),
		"max_threads": r.MaxThreads, "held_threads": r.HeldThreads, "connected": stamp(r.Connected), "seen": stamp(r.Seen),
		"instance": r.Instance, "protocol": r.Protocol}
}

func list(ctx context.Context, cl *client.Client, c command) (any, error) {
	filter := client.ThreadFilter{Under: c.Under, Runtime: c.Runtime, Status: client.ThreadStatus(c.Status), IDPrefix: c.IDPrefix}
	page := client.PageOptions{Limit: c.Limit, Page: c.Page}
	switch c.Op {
	case "list_threads":
		got, err := cl.ListThreads(ctx, filter, page)
		threads := []object{}
		for _, t := range got.Threads {
			threads = append(threads, toThread(t))
		}
		return object{"threads": threads, "next": got.Next}, err
	case "list_runners":
		got, err := cl.ListRunners(ctx, page)
		runners := []object{}
		for _, r := range got.Runners {
			runners = append(runners, toRunner(r))
		}
		return object{"runners": runners, "next": got.Next}, err
	}
	ids := []string{}
	if c.Op == "all_threads" {
		for t, err := range cl.AllThreads(ctx, filter) {
			if err != nil {
				return nil, err
			}
			ids = append(ids, string(t.ID))
		}
		return ids, nil
	}
	for r, err := range cl.AllRunners(ctx) {
		if err != nil {
			return nil, err
		}
		ids = append(ids, r.ID)
	}
	return ids, nil
}

package runner

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// Clean stops every command that still runs in a session of a botcore thread
// on this machine. A runner calls it when it starts, before it takes work: a
// runner that died left its commands running, and no thread is held by this
// one yet, so none of them has an owner here. It needs the daemon to itself,
// which package single sees to.
//
// It returns how many commands it stopped.
func Clean(ctx context.Context, api daemon.API, o Options) (int, error) {
	o = o.withDefaults()
	sessions, err := api.Sessions(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("asking awman for its sessions: %w", err)
	}
	// All are told to stop before any is waited for: awman gives an agent time
	// to stop, and one after the other that adds up to more than a start may
	// take.
	var left []daemon.Command
	for _, found := range sessions {
		if _, ok := found.Labels[LabelThread]; !ok || found.Closing {
			continue
		}
		list, err := api.Unfinished(ctx, found.ID)
		if err != nil {
			return 0, fmt.Errorf("asking awman what still runs: %w", clean(err))
		}
		for _, c := range list {
			o.Logger.Warn("stopping a command that an earlier runner left behind", "session", found.ID, "command", c.ID, "status", c.Status)
			if err := api.Cancel(ctx, c.ID); err != nil && !daemon.NotFound(err) {
				return 0, fmt.Errorf("stopping a command that an earlier runner left behind: %w", clean(err))
			}
			left = append(left, c)
		}
	}
	s := &session{rt: &Runtime{api: api, o: o, log: o.Logger}, log: o.Logger}
	for _, c := range left {
		end, err := s.ended(ctx, c.ID)
		switch {
		case daemon.NotFound(err):
			continue
		case ctx.Err() != nil:
			return 0, fmt.Errorf("%d commands that an earlier runner left behind were told to stop, and awman did not end them all in time: %w", len(left), context.Cause(ctx))
		case err != nil:
			return 0, fmt.Errorf("waiting for a command that an earlier runner left behind: %w", clean(err))
		}
		if end.Result == nil || end.Result.Sandbox != daemon.SandboxGone {
			o.Logger.Warn("the command has ended, but awman did not confirm that its sandbox is gone", "command", c.ID)
		}
	}
	if len(left) > 0 {
		o.Logger.Log(ctx, slog.LevelWarn, "stopped commands that an earlier runner left behind", "commands", len(left))
	}
	return len(left), nil
}

// ExitWait is how long a runner that ends waits at most until awman has ended what
// still runs.
const ExitWait = 30 * time.Second

// Finish is the last thing that a runner does before it exits: it cancels every
// command that still runs in a session of a botcore thread, and waits until awman
// says that each has ended, for as long as ctx lasts. Nothing may take work any more,
// and the lock of package single must still be held.
//
// A turn that is stopped cancels its own command. This is for what that missed:
// awman was away, or slower than the turn could wait. It matters where awman ends
// together with the runner, as in a pod. awman starts a command that hadn't begun, and
// one that it can't tell from that, again when it is back, and nobody would follow it.
//
// Unlike Clean it doesn't give up at the first error, because there is no later try.
// The error says what is left.
func Finish(ctx context.Context, api daemon.API, o Options) error {
	o = o.withDefaults()
	var (
		// open are the sessions in which something may still run. They are known once
		// awman has answered.
		open  []string
		known bool
		// told are the commands that awman has taken a cancel for.
		told = map[string]bool{}
		left int
		last error
	)
	for {
		last = nil
		if !known {
			sessions, err := api.Sessions(ctx, nil)
			if last = err; err == nil {
				known = true
				for _, s := range sessions {
					if _, ok := s.Labels[LabelThread]; ok && !s.Closing {
						open = append(open, s.ID)
					}
				}
			}
		}
		before := left
		left = 0
		var still []string
		for _, id := range open {
			list, err := api.Unfinished(ctx, id)
			switch {
			case daemon.NotFound(err):
				continue
			case err != nil:
				last = err
				// It may be another awman when it answers again, which knows nothing of
				// what this one was told.
				clear(told)
			case len(list) == 0:
				continue
			}
			still = append(still, id)
			left += len(list)
			for _, c := range list {
				if told[c.ID] {
					continue
				}
				o.Logger.Warn("stopping a command before the runner exits", "session", id, "command", c.ID, "status", c.Status)
				if err := api.Cancel(ctx, c.ID); err != nil && !daemon.NotFound(err) {
					last = err
					continue
				}
				told[c.ID] = true
			}
		}
		if open = still; known && len(open) == 0 {
			if len(told) > 0 {
				o.Logger.Info("nothing of the runner's runs in awman any more", "stopped", len(told))
			}
			return nil
		}
		if sleep(ctx, o.Poll) == nil {
			continue
		}
		if left == 0 { // the time ran out while awman was asked, so it has not said
			left = before
		}
		switch {
		case !known:
			return fmt.Errorf("awman did not say what still runs, so a command may go on after the runner: %w", last)
		case left > 0:
			return fmt.Errorf("awman did not end %d commands in time, so they may go on after the runner", left)
		default:
			return fmt.Errorf("awman did not say in time whether everything has ended in %d sessions: %w", len(open), last)
		}
	}
}

package runner

import (
	"context"
	"fmt"
	"log/slog"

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

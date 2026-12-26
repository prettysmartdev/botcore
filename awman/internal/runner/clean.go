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
	rt := &Runtime{api: api, o: o, log: o.Logger}
	var stopped int
	for _, found := range sessions {
		thread, ok := found.Labels[LabelThread]
		if !ok || found.Closing {
			continue
		}
		s := &session{rt: rt, id: found.ID, log: o.Logger.With("thread", thread, "session", found.ID)}
		left, err := api.Unfinished(ctx, found.ID)
		if err != nil {
			return stopped, fmt.Errorf("asking awman what still runs: %w", err)
		}
		if len(left) == 0 {
			continue
		}
		if err := s.quiet(ctx); err != nil {
			return stopped, err
		}
		stopped += len(left)
	}
	if stopped > 0 {
		o.Logger.Log(ctx, slog.LevelWarn, "stopped commands that an earlier runner left behind", "commands", stopped)
	}
	return stopped, nil
}

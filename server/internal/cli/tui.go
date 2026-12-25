package cli

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

// canView reports whether the terminal can show a view. A dumb one, such as that of
// an editor, only takes lines.
func (e Env) canView() bool { return e.Terminal && e.Getenv("TERM") != "dumb" }

// tui runs "botcore tui": the view of "botcore dev", for a botcore that runs
// elsewhere.
func tui(ctx context.Context, e Env, args []string) int {
	var v command.Viewed
	if err := parse("tui", args, map[string]any{"url": &v.URL, "token": &v.Token}); err != nil {
		return misused(e, "tui", err)
	}
	v, err := command.ResolveViewed(v, e.Getenv)
	if err != nil {
		return misused(e, "tui", err)
	}
	if e.View == nil || !e.canView() {
		return failed(e, "tui", command.ErrNoTerminal)
	}
	if err := e.View(ctx, View{URL: v.URL, Token: v.Token}); err != nil {
		return failed(e, "tui", err)
	}
	return 0
}

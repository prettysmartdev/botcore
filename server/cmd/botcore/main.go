// The botcore binary. main only assembles: it captures arguments,
// environment and signals, and gives the CLI an instance to serve with.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/mattn/go-isatty"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/instance"
)

// A release sets these with -ldflags "-X main.version=v1.2.3 -X main.commit=…".
var version, commit string

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	info, _ := debug.ReadBuildInfo()
	code := cli.Run(ctx, cli.Env{
		Args:     os.Args[1:],
		Getenv:   os.Getenv,
		Environ:  os.Environ(),
		Stdout:   os.Stdout,
		Stderr:   os.Stderr,
		Terminal: isatty.IsTerminal(os.Stdout.Fd()) && isatty.IsTerminal(os.Stdin.Fd()),
		Build:    command.BuildOf(version, commit, info),
		Open:     open,
		Probe:    instance.Probe,
	})
	stop()
	os.Exit(code)
}

func open(ctx context.Context, cfg command.Config, log *slog.Logger) (cli.Instance, error) {
	i, err := instance.Open(ctx, cfg, instance.Options{App: command.AppOptions{Logger: log}, Listen: true})
	if err != nil {
		return nil, err // not i, which would be a value in the interface
	}
	return i, nil
}

// The botcore binary. main only assembles: it captures arguments,
// environment and signals, and gives the CLI an instance to serve with.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/instance"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli.Run(ctx, cli.Env{
		Args:    os.Args[1:],
		Getenv:  os.Getenv,
		Environ: os.Environ(),
		Stdout:  os.Stdout,
		Stderr:  os.Stderr,
		Serve:   serve,
	})
	stop()
	os.Exit(code)
}

func serve(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	i, err := instance.Open(ctx, cfg, instance.Options{App: command.AppOptions{Logger: log}, Listen: true})
	if err != nil {
		return err
	}
	return i.Run(ctx)
}

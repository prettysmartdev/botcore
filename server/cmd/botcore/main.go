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
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/instance"
	"github.com/prettysmartdev/botcore/server/internal/tui"
)

// A release sets these with -ldflags "-X main.version=v1.2.3 -X main.commit=…".
var version, commit string

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var b binary
	code := cli.Run(ctx, cli.Env{
		Args:          os.Args[1:],
		Getenv:        os.Getenv,
		Environ:       os.Environ(),
		Stdin:         os.Stdin,
		Stdout:        os.Stdout,
		Stderr:        os.Stderr,
		InputTerminal: isatty.IsTerminal(os.Stdin.Fd()) || isatty.IsCygwinTerminal(os.Stdin.Fd()),
		Terminal:      isatty.IsTerminal(os.Stdout.Fd()) && isatty.IsTerminal(os.Stdin.Fd()),
		Build:         build(),
		Open:          b.open,
		Probe:         instance.Probe,
		View:          view,
	})
	stop()
	b.finish()
	os.Exit(code)
}

// binary is what main has to end itself.
type binary struct {
	left []*telemetry // of instances that didn't open
}

func build() command.Build {
	info, _ := debug.ReadBuildInfo()
	return command.BuildOf(version, commit, info)
}

func (b *binary) open(ctx context.Context, cfg config.Config, log *slog.Logger) (cli.Instance, error) {
	t, err := newTelemetry(ctx, os.Getenv, build().Version, log)
	if err != nil {
		return nil, err
	}
	i, err := instance.Open(ctx, cfg, instance.Options{App: command.AppOptions{Logger: log, TracerProvider: t.tracer, MeterProvider: t.meter},
		Listen: true, Metrics: t.metrics, Finish: t.finish})
	if err != nil {
		b.left = append(b.left, t)
		return nil, err // not i, which would be a value in the interface
	}
	return i, nil
}

// finish sends what is left of an instance that didn't open. That comes after the CLI has
// said why it didn't: a collector that doesn't answer must not hold that up.
func (b *binary) finish() {
	for _, t := range b.left {
		t.finish(context.Background())
	}
}

func view(ctx context.Context, v cli.View) error {
	return tui.Run(ctx, tui.Options{URL: v.URL, Token: v.Token, Logs: v.Logs, Input: os.Stdin, Output: os.Stdout, Environ: os.Environ()})
}

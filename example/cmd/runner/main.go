// The example runner: a process that runs the example agent's two
// runtimes against a botcore instance.
//
// For the failure tests it can kill itself: see agent.CrashHooks.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/prettysmartdev/botcore/example/orphan"

	"github.com/prettysmartdev/botcore/example/agent"
	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	orphan.Watch()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	svc := &fakes.Client{URL: os.Getenv("EXAMPLE_SERVICES_URL")}
	hooks := agent.CrashHooks(os.Getenv, log)
	maxTurns, _ := strconv.Atoi(os.Getenv("EXAMPLE_MAX_TURNS"))
	if maxTurns < 1 {
		maxTurns = 8
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := runtime.Run(ctx, runtime.Config{
		URL:        os.Getenv("BOTCORE_URL"),
		Token:      os.Getenv("BOTCORE_TOKEN"),
		Runtimes:   []runtime.Runtime{agent.Order(svc, hooks), agent.Check(svc, hooks)},
		MaxThreads: maxTurns,
		Logger:     log,
	})
	if err != nil && ctx.Err() == nil {
		log.Error("runner stopped", "err", err)
		os.Exit(1)
	}
}

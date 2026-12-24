// The example runner: a process that runs the example agent's two
// runtimes against a botcore instance.
//
// EXAMPLE_CRASH_RATE makes it kill itself at the agent's marked points
// with that probability, for the failure tests.
// EXAMPLE_CRASH_AFTER_CHARGE_RATE sets the probability for the point
// right after the charge.
package main

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/prettysmartdev/botcore/example/agent"
	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	svc := &fakes.Client{URL: os.Getenv("EXAMPLE_SERVICES_URL")}
	var hooks agent.Hooks
	rate, _ := strconv.ParseFloat(os.Getenv("EXAMPLE_CRASH_RATE"), 64)
	// The window that matters most: the charge is made and not yet stored.
	afterCharge, _ := strconv.ParseFloat(os.Getenv("EXAMPLE_CRASH_AFTER_CHARGE_RATE"), 64)
	if rate > 0 || afterCharge > 0 {
		hooks.At = func(point string) {
			r := rate
			if point == "after-charge" && afterCharge > 0 {
				r = afterCharge
			}
			if rand.Float64() < r {
				log.Warn("crashing on purpose", "at", point)
				// Die the way a killed process does: no cleanup, no commit.
				_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
				select {}
			}
		}
	}
	maxTurns, _ := strconv.Atoi(os.Getenv("EXAMPLE_MAX_TURNS"))
	if maxTurns < 1 {
		maxTurns = 8
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := runtime.Run(ctx, runtime.Config{
		URL:      os.Getenv("BOTCORE_URL"),
		Token:    os.Getenv("BOTCORE_TOKEN"),
		Runtimes: []runtime.Runtime{agent.Order(svc, hooks), agent.Check(svc, hooks)},
		MaxTurns: maxTurns,
		Logger:   log,
	})
	if err != nil && ctx.Err() == nil {
		log.Error("runner stopped", "err", err)
		os.Exit(1)
	}
}

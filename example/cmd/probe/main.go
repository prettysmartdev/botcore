// A runner with the probe runtime, for tests that stop and kill runners. It is
// configured from the environment, by the tests in example/.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/example/orphan"

	"github.com/prettysmartdev/botcore/example/probe"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	orphan.Watch()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	caps := os.Getenv("PROBE_CAPS")
	maxTurns, _ := strconv.Atoi(os.Getenv("PROBE_MAX_TURNS"))
	idle, _ := time.ParseDuration(os.Getenv("PROBE_IDLE_TIMEOUT"))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := runtime.Run(ctx, runtime.Config{
		URL:   os.Getenv("BOTCORE_URL"),
		Token: os.Getenv("BOTCORE_TOKEN"),
		Runtimes: []runtime.Runtime{&probe.Runtime{
			ID: "probe", Ver: os.Getenv("PROBE_VERSION"),
			Caps: runtime.Capabilities{
				Replay: strings.Contains(caps, "replay"),
				Steer:  strings.Contains(caps, "steer"),
				Park:   strings.Contains(caps, "park"),
			},
			Dir: os.Getenv("PROBE_DIR"), Runner: os.Getenv("PROBE_RUNNER"),
		}},
		MaxThreads:  maxTurns,
		IdleTimeout: idle,
		RunnerID:    os.Getenv("PROBE_RUNNER"),
		Logger:      log,
	})
	if err != nil {
		log.Error("runner stopped", "err", err)
		os.Exit(1)
	}
}

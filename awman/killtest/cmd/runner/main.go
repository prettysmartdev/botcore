// Command runner is botcore-awman for the kill tests. It does what serve in
// awman/cmd/botcore-awman/main.go does, in the same order. Only two things
// differ: the runtime's times come from the environment and from the package times,
// because the real program has no settings for them, and it ends when its standard
// input does.
//
// Usage: runner CONFIG, with BOTCORE_TOKEN and optionally KILLTEST_POLL,
// KILLTEST_SETTLE, KILLTEST_CANCEL_WAIT, KILLTEST_STOP_WAIT,
// KILLTEST_SNAPSHOT_WAIT and KILLTEST_DAEMON_WAIT.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/runner"
	"github.com/prettysmartdev/botcore/awman/internal/single"
	"github.com/prettysmartdev/botcore/awman/internal/space"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/lifeline"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/times"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	if err := serve(lifeline.Hold(context.Background()), os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "runner:", err)
		os.Exit(1)
	}
}

func serve(ctx context.Context, file string) error {
	cfg, err := config.Load(file)
	if err != nil {
		return err
	}
	token := os.Getenv("BOTCORE_TOKEN")
	if token == "" {
		return errors.New("BOTCORE_TOKEN is not set: it is the runner token for botcore")
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	o, err := options(log)
	if err != nil {
		return err
	}

	api, err := daemon.Dial(cfg.Socket)
	if err != nil {
		return err
	}
	asking, done := context.WithTimeout(ctx, 10*time.Second)
	status, err := api.Status(asking)
	done()
	if err != nil {
		return fmt.Errorf("the awman daemon did not answer: %w", err)
	}
	if missing := status.Missing(); len(missing) > 0 {
		return fmt.Errorf("awman lacks what the runner needs (%s)", strings.Join(missing, ", "))
	}
	host := runner.NewHost(cfg.JournalPort, log)
	defer host.Close()
	o.Journal = host
	runtimes, journaled := make([]runtime.Runtime, len(cfg.Runtimes)), false
	for i, r := range cfg.Runtimes {
		rt := runner.New(r, api, o)
		if err := rt.Fits(status); err != nil {
			return err
		}
		runtimes[i], journaled = rt, journaled || r.Journal
	}
	socket, err := api.Socket()
	if err != nil {
		return err
	}
	release, err := single.Lock(socket)
	if err != nil {
		return err
	}
	defer release()
	if journaled {
		if err := host.Listen(status.HostAddress); err != nil {
			return err
		}
	}
	cleaning, done := context.WithTimeout(ctx, time.Minute)
	_, err = runner.Clean(cleaning, api, o)
	done()
	if err != nil {
		return fmt.Errorf("stopping what an earlier runner left behind: %w", err)
	}

	guard := space.Guard{Path: cfg.DiskPath, Min: cfg.DiskMinFree, Logger: log}
	return guard.Run(ctx, func(ctx context.Context) error {
		err := runtime.Run(ctx, runtime.Config{
			URL: cfg.Botcore, Token: token, Runtimes: runtimes, MaxThreads: cfg.MaxThreads,
			FinishTimeout: cfg.FinishTimeout, PauseTimeout: 30 * time.Second, Logger: log,
		})
		leaving, done := context.WithTimeout(context.WithoutCancel(ctx), runner.ExitWait)
		defer done()
		if err := runner.Finish(leaving, api, o); err != nil {
			log.Error("the runner could not stop everything before its end", "error", err)
		}
		return err
	})
}

// options reads the runtime's times. One that isn't set keeps its default.
func options(log *slog.Logger) (runner.Options, error) {
	o := runner.Options{Logger: log, Lease: times.Rule.For}
	for name, into := range map[string]*time.Duration{
		"KILLTEST_POLL": &o.Poll, "KILLTEST_SETTLE": &o.Settle,
		"KILLTEST_CANCEL_WAIT": &o.CancelWait, "KILLTEST_STOP_WAIT": &o.StopWait,
		"KILLTEST_SNAPSHOT_WAIT": &o.SnapshotWait, "KILLTEST_DAEMON_WAIT": &o.DaemonWait,
	} {
		v := os.Getenv(name)
		if v == "" {
			continue
		}
		d, err := time.ParseDuration(v)
		if err != nil {
			return o, fmt.Errorf("%s: %w", name, err)
		}
		*into = d
	}
	if o.StopWait == 0 {
		o.StopWait = o.CancelWait
	}
	return o, nil
}

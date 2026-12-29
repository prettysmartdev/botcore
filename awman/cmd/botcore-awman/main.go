// Command botcore-awman is the runner that sits beside an awman daemon. It
// takes turns from botcore and has awman run each one as a coding agent in a
// sandbox.
//
// Usage:
//
//	botcore-awman run [-config botcore-awman.toml]
//	botcore-awman doctor [-config botcore-awman.toml]
//	botcore-awman version
//
// The runner token comes from the environment variable BOTCORE_TOKEN.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/runner"
	"github.com/prettysmartdev/botcore/awman/internal/single"
	"github.com/prettysmartdev/botcore/awman/internal/space"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// version is set when a release is built, and awmanVersion when the runner is put
// into an image together with an awman, whose version it is.
var version, awmanVersion = "dev", ""

const (
	// pauseWait is how long the threads of a runner that stops have to put
	// themselves away. The time that a platform must leave between telling the runner
	// to stop and killing it is finish_timeout, runner.Options.StopWait, this and
	// runner.ExitWait together: 80 seconds more than finish_timeout. The snapshot of a
	// stopped turn's files, which has 20 seconds, is within pauseWait.
	pauseWait = 30 * time.Second
	// startWait and doctorWait are how long awman may take to answer. A probe that
	// asks every few seconds must not wait for long.
	startWait, doctorWait = 10 * time.Second, 5 * time.Second
)

const usage = `botcore-awman runs coding agents for botcore through the awman daemon on this machine.

Usage:
  botcore-awman run [-config FILE]      take turns from botcore until stopped
  botcore-awman doctor [-config FILE]   check what run needs, also while it runs
  botcore-awman version                 print the version

The runner token is read from BOTCORE_TOKEN.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr, os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, "botcore-awman:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, errs io.Writer, env func(string) string) error {
	if len(args) == 0 {
		fmt.Fprint(errs, usage)
		return errors.New("no command given")
	}
	switch args[0] {
	case "version":
		fmt.Fprintln(out, version)
		if awmanVersion != "" {
			fmt.Fprintln(out, "awman", awmanVersion)
		}
		return nil
	case "help", "-h", "--help":
		fmt.Fprint(out, usage)
		return nil
	case "run", "doctor":
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		flags.SetOutput(errs)
		file := flags.String("config", "botcore-awman.toml", "the configuration file")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() > 0 {
			return fmt.Errorf("%s takes no arguments, and got %q", args[0], flags.Arg(0))
		}
		if args[0] == "doctor" {
			return doctor(ctx, *file, out, env)
		}
		return serve(ctx, *file, errs, env)
	}
	return fmt.Errorf("unknown command %q; there are run, doctor and version", args[0])
}

// serve checks what the runner needs and takes turns until ctx ends.
func serve(ctx context.Context, file string, errs io.Writer, env func(string) string) error {
	log := slog.New(slog.NewTextHandler(errs, nil))
	n := &needs{file: file, env: env, wait: startWait, log: log}
	defer n.close()
	for _, c := range n.checks() {
		// Too little space is no reason not to start: the runner waits until there is
		// enough, as it does later.
		if _, err := c.do(ctx); err != nil && !errors.Is(err, space.ErrTooLittle) {
			return err
		}
	}
	cfg, api, status, host := n.cfg, n.api, n.status, n.host
	log.Info("awman answers", "version", status.Version, "max_jobs", status.MaxJobs)
	socket, err := api.Socket()
	if err != nil {
		return err
	}
	release, err := single.Lock(socket)
	if err != nil {
		return err
	}
	// Until the last command is stopped: another runner would stop them too.
	defer release()
	if n.journaled {
		// Now, so that a port that is taken doesn't fail each turn.
		if err := host.Listen(status.HostAddress); err != nil {
			return err
		}
		log.Info("the journal listens", "address", host.Addr())
	}
	// Before any work is taken: what an earlier runner left running has no
	// owner, and would act beside the turns to come.
	cleaning, done := context.WithTimeout(ctx, time.Minute)
	_, err = runner.Clean(cleaning, api, runner.Options{Logger: log})
	done()
	if err != nil {
		return fmt.Errorf("stopping what an earlier runner left behind: %w", err)
	}
	if !status.Snapshots {
		log.Warn("this awman has no workspace snapshots: a thread's files that are not on its branch stay on this machine, and another machine starts from the branch")
	}
	log.Warn("this awman has no owner leases: if this runner dies during a turn, the turn's sandbox runs on until it ends or a runner on this machine has the thread again")

	return n.guard().Run(ctx, func(ctx context.Context) error {
		err := runtime.Run(ctx, runtime.Config{
			URL: cfg.Botcore, Token: n.token, Runtimes: n.runtimes, MaxThreads: cfg.MaxThreads,
			FinishTimeout: cfg.FinishTimeout, PauseTimeout: pauseWait, Logger: log,
		})
		// However it ended, also if botcore has refused the runner.
		leaving, done := context.WithTimeout(context.WithoutCancel(ctx), runner.ExitWait)
		defer done()
		if err := runner.Finish(leaving, api, runner.Options{Logger: log}); err != nil {
			log.Error("the runner could not stop everything before its end", "error", err)
		}
		return err
	})
}

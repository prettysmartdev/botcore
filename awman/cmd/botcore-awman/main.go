// Command botcore-awman is the runner that sits beside an awman daemon. It
// takes turns from botcore and has awman run each one as a coding agent in a
// sandbox.
//
// Usage:
//
//	botcore-awman run [-config botcore-awman.toml]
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
	"strings"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/runner"
	"github.com/prettysmartdev/botcore/awman/internal/single"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// version is set when a release is built.
var version = "dev"

const usage = `botcore-awman runs coding agents for botcore through the awman daemon on this machine.

Usage:
  botcore-awman run [-config FILE]   take turns from botcore until stopped
  botcore-awman version              print the version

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
		return nil
	case "help", "-h", "--help":
		fmt.Fprint(out, usage)
		return nil
	case "run":
		flags := flag.NewFlagSet("run", flag.ContinueOnError)
		flags.SetOutput(errs)
		file := flags.String("config", "botcore-awman.toml", "the configuration file")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() > 0 {
			return fmt.Errorf("run takes no arguments, and got %q", flags.Arg(0))
		}
		return serve(ctx, *file, errs, env)
	}
	return fmt.Errorf("unknown command %q; there are run and version", args[0])
}

// serve checks the daemon and takes turns until ctx ends.
func serve(ctx context.Context, file string, errs io.Writer, env func(string) string) error {
	cfg, err := config.Load(file)
	if err != nil {
		return err
	}
	token := env("BOTCORE_TOKEN")
	if token == "" {
		return errors.New("BOTCORE_TOKEN is not set: it is the runner token for botcore")
	}
	log := slog.New(slog.NewTextHandler(errs, nil))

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
	if err := fits(cfg, status); err != nil {
		return err
	}
	host := runner.NewHost(cfg.JournalPort, log)
	defer host.Close()
	runtimes, journaled := make([]runtime.Runtime, len(cfg.Runtimes)), false
	for i, r := range cfg.Runtimes {
		rt := runner.New(r, api, runner.Options{Journal: host, Logger: log})
		if err := rt.Fits(status); err != nil {
			return err
		}
		runtimes[i], journaled = rt, journaled || r.Journal
	}
	log.Info("awman answers", "version", status.Version, "max_jobs", status.MaxJobs)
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

	return runtime.Run(ctx, runtime.Config{
		URL: cfg.Botcore, Token: token, Runtimes: runtimes, MaxThreads: cfg.MaxThreads, Logger: log,
	})
}

// fits checks that the daemon can do what the configuration asks of it.
func fits(cfg *config.Config, s daemon.Status) error {
	if missing := s.Missing(); len(missing) > 0 {
		return fmt.Errorf("awman %s lacks what the runner needs (%s): install a newer awman, and turn its worker feature on",
			s.Version, strings.Join(missing, ", "))
	}
	if s.MaxJobs > 0 && cfg.MaxThreads > s.MaxJobs {
		return fmt.Errorf("max_threads is %d, and awman runs %d commands at once: lower max_threads, or raise awman's maxConcurrentJobs",
			cfg.MaxThreads, s.MaxJobs)
	}
	return nil
}

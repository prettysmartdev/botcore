package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/runner"
	"github.com/prettysmartdev/botcore/awman/internal/space"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// needs is what the runner needs before it takes work, as far as the checks have
// found it. Both run and doctor make them. They change nothing, neither in awman nor on
// this machine, so doctor can make them while a runner works.
type needs struct {
	file string
	env  func(string) string
	wait time.Duration // for awman's answer
	log  *slog.Logger

	cfg       *config.Config
	token     string
	api       *daemon.Client
	status    daemon.Status
	host      *runner.Host
	runtimes  []runtime.Runtime
	journaled bool
}

// check is one of them. found is a word on what is there.
type check struct {
	name string
	// needs is the check that must have gone well before this one, or empty.
	needs string
	do    func(ctx context.Context) (found string, err error)
}

// checks are all of them, in their order.
func (n *needs) checks() []check {
	return []check{
		{"config", "", n.config},
		{"token", "", n.runnerToken},
		{"awman", "config", n.awman},
		{"features", "awman", n.features},
		{"runtimes", "awman", n.offers},
		{"disk", "config", n.disk},
	}
}

func (n *needs) close() {
	if n.host != nil {
		n.host.Close()
	}
	if n.api != nil {
		n.api.Close()
	}
}

func (n *needs) config(context.Context) (string, error) {
	cfg, err := config.Load(n.file)
	if err != nil {
		return "", err
	}
	n.cfg = cfg
	return n.file, nil
}

func (n *needs) runnerToken(context.Context) (string, error) {
	if n.token = n.env("BOTCORE_TOKEN"); n.token == "" {
		return "", errors.New("BOTCORE_TOKEN is not set: it is the runner token for botcore")
	}
	return "BOTCORE_TOKEN is set", nil
}

func (n *needs) awman(ctx context.Context) (string, error) {
	api, err := daemon.Dial(n.cfg.Socket)
	if err != nil {
		return "", err
	}
	n.api = api
	asking, done := context.WithTimeout(ctx, n.wait)
	defer done()
	if n.status, err = api.Status(asking); err != nil {
		return "", fmt.Errorf("the awman daemon did not answer: %w", err)
	}
	return "awman " + n.status.Version + " answers", nil
}

func (n *needs) features(context.Context) (string, error) {
	if err := fits(n.cfg, n.status); err != nil {
		return "", err
	}
	return fmt.Sprintf("awman has what the runner needs, and runs %d commands at once for %d threads", n.status.MaxJobs, n.cfg.MaxThreads), nil
}

func (n *needs) offers(context.Context) (string, error) {
	n.host = runner.NewHost(n.cfg.JournalPort, n.log)
	var names []string
	for _, r := range n.cfg.Runtimes {
		rt := runner.New(r, n.api, runner.Options{Journal: n.host, Logger: n.log})
		if err := rt.Fits(n.status); err != nil {
			return "", err
		}
		n.runtimes, n.journaled = append(n.runtimes, rt), n.journaled || r.Journal
		names = append(names, r.Name)
	}
	return strings.Join(names, ", "), nil
}

func (n *needs) disk(context.Context) (string, error) {
	if n.cfg.DiskPath == "" {
		return "not watched, since disk_path is not set", nil
	}
	free, err := n.guard().Check()
	if err != nil {
		return "", err
	}
	return space.Size(free) + " free at " + n.cfg.DiskPath, nil
}

func (n *needs) guard() space.Guard {
	return space.Guard{Path: n.cfg.DiskPath, Min: n.cfg.DiskMinFree, Logger: n.log}
}

// doctor makes the checks of run and prints a line for each. It takes no lock and
// stops nothing, so it can be asked while a runner works beside the same awman.
func doctor(ctx context.Context, file string, out io.Writer, env func(string) string) error {
	n := &needs{file: file, env: env, wait: doctorWait, log: slog.New(slog.DiscardHandler)}
	defer n.close()
	failed, bad := 0, map[string]bool{}
	for _, c := range n.checks() {
		if bad[c.needs] {
			bad[c.name] = true
			fmt.Fprintf(out, "skipped  %s: it needs %s\n", c.name, c.needs)
			continue
		}
		found, err := c.do(ctx)
		if err != nil {
			failed, bad[c.name] = failed+1, true
			// Some errors have a line for each problem.
			fmt.Fprintf(out, "failed   %s: %s\n", c.name, strings.ReplaceAll(err.Error(), "\n", "; "))
			continue
		}
		fmt.Fprintf(out, "ok       %s: %s\n", c.name, found)
	}
	if failed > 0 {
		return fmt.Errorf("%d of the checks failed", failed)
	}
	return nil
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

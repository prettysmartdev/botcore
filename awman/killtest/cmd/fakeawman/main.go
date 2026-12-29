//go:build unix

// Command fakeawman is the stand-in for the awman daemon as a process of its
// own. Each command's sandbox is a process group that runs fakeagent in the
// session's directory. It ends when its standard input does, and kills every
// sandbox then.
//
// Killed for real, it forgets everything, as it keeps nothing on a disk. So it can also
// play its death: SIGUSR1 kills the daemon in it, and SIGUSR2 starts that again, with
// what awman finds on its disk then.
//
// Usage: fakeawman DIR AGENT, with KILLTEST_LEDGER, KILLTEST_STOP_TAKES for how long
// a cancelled sandbox goes on, and optionally KILLTEST_KILL_TAKES for how long one does
// whose lease has ended, and KILLTEST_JOURNAL for where an agent with a token finds the
// journal. With KILLTEST_SNAPSHOTS=off it is an awman without snapshots, for a place where
// it can be killed for real: it would call a snapshot stored that goes with it. DIR gets the
// socket api.sock and the clones, and AGENT is the path of fakeagent.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/clones"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/lifeline"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/times"
)

func main() {
	dir, agent, ledger := os.Args[1], os.Args[2], os.Getenv("KILLTEST_LEDGER")

	slow, err := time.ParseDuration(os.Getenv("KILLTEST_STOP_TAKES"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeawman: KILLTEST_STOP_TAKES:", err)
		os.Exit(1)
	}

	var kill time.Duration
	if v := os.Getenv("KILLTEST_KILL_TAKES"); v != "" {
		if kill, err = time.ParseDuration(v); err != nil {
			fmt.Fprintln(os.Stderr, "fakeawman: KILLTEST_KILL_TAKES:", err)
			os.Exit(1)
		}
	}

	d, stop := daemontest.New(dir, func(err error) { fmt.Fprintln(os.Stderr, "fakeawman:", err) }, func(d *daemontest.Daemon) {
		d.SlowCancel(slow)
		d.SlowKill(kill)
		d.ShortestLease(times.Rule.ShortestAwman)
		d.SnapshotsOff(os.Getenv("KILLTEST_SNAPSHOTS") == "off")
		// The test hears of each clone, and can hold it up.
		c := clones.New(d, dir, agent, ledger)
		if c.Journal = os.Getenv("KILLTEST_JOURNAL"); c.Journal != "" {
			d.Look(c.Look) // the journal's snapshots are of what is in the clone
		}
		d.Setup(c.Setup)
		d.Agent(c.Agent())
	})
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGUSR1, syscall.SIGUSR2)
	for over := lifeline.Hold(context.Background()).Done(); ; {
		select {
		case <-over:
			stop()
			return
		case s := <-signals:
			if s == syscall.SIGUSR1 {
				d.Kill()
			} else {
				d.Restart()
			}
		}
	}
}

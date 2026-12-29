//go:build unix

// Command fakeawman is the stand-in for the awman daemon as a process of its
// own. Each command's sandbox is a process group that runs fakeagent in the
// session's directory. It ends when its standard input does, and kills every
// sandbox then.
//
// Usage: fakeawman DIR AGENT, with KILLTEST_LEDGER, KILLTEST_STOP_TAKES for how long
// a cancelled sandbox goes on, and optionally KILLTEST_KILL_TAKES for how long one does
// whose lease has ended. DIR gets the socket api.sock and the
// clones, and AGENT is the path of fakeagent.
package main

import (
	"context"
	"fmt"
	"os"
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

	_, stop := daemontest.New(dir, func(err error) { fmt.Fprintln(os.Stderr, "fakeawman:", err) }, func(d *daemontest.Daemon) {
		d.SlowCancel(slow)
		d.SlowKill(kill)
		d.ShortestLease(times.Rule.ShortestAwman)
		// The test hears of each clone, and can hold it up.
		c := clones.New(d, dir, agent, ledger)
		d.Setup(c.Setup)
		d.Agent(c.Agent())
	})
	<-lifeline.Hold(context.Background()).Done()
	stop()
}

//go:build unix

// Command fakeawman is the stand-in for the awman daemon as a process of its
// own. Each command's sandbox is a process group that runs fakeagent in the
// session's directory. It ends when its standard input does, and kills every
// sandbox then.
//
// Usage: fakeawman DIR AGENT, with KILLTEST_LEDGER, and KILLTEST_STOP_TAKES for
// how long a cancelled sandbox goes on. DIR gets the socket api.sock and the
// clones, and AGENT is the path of fakeagent.
package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/lifeline"
)

func main() {
	dir, agent, ledger := os.Args[1], os.Args[2], os.Getenv("KILLTEST_LEDGER")
	clone := func(session string) string { return filepath.Join(dir, "clones", session) }

	slow, err := time.ParseDuration(os.Getenv("KILLTEST_STOP_TAKES"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeawman: KILLTEST_STOP_TAKES:", err)
		os.Exit(1)
	}

	_, stop := daemontest.New(dir, func(err error) { fmt.Fprintln(os.Stderr, "fakeawman:", err) }, func(d *daemontest.Daemon) {
		d.SlowCancel(slow)
		// The test hears of each clone, and can hold it up.
		d.Setup(func(ctx context.Context, s daemontest.Session) error {
			if err := os.MkdirAll(clone(s.ID), 0o700); err != nil {
				return err
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, ledger+"/clone?"+url.Values{"id": {s.ID}}.Encode(), nil)
			if err != nil {
				return err
			}
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			return res.Body.Close()
		})
		d.Agent(daemontest.Process(func(run *daemontest.Run) (*exec.Cmd, error) {
			cmd := exec.Command(agent)
			cmd.Dir = clone(run.Session)
			cmd.Env = append(os.Environ(), "KILLTEST_PROMPT="+run.Prompt,
				"KILLTEST_COMMAND="+run.Command, "KILLTEST_ATTEMPT="+strconv.Itoa(run.Attempt))
			return cmd, nil
		}))
	})
	<-lifeline.Hold(context.Background()).Done()
	stop()
}

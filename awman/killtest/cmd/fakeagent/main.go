//go:build unix

// Command fakeagent plays a coding agent. Its prompt is its script, one
// step per line:
//
//	# TEXT              nothing
//	act ID              do the outside action ID
//	par MS ID ID …      do several at once, each from a process of its own that
//	                    starts MS milliseconds after the one before it
//	write FILE TEXT     write a file of the clone, and tell awman what it holds
//	commit SHA          leave a commit, which awman pushes if the agent ends well
//	fail                end with an error
//	need FILE           fail if the clone doesn't have the file
//	say TEXT            write a line of output
//	sleep MS            wait
//	mark ID             tell the ledger that the agent has come this far
//
// With a token for the journal it plays aw instead. See journaled.go.
//
// An outside action is one request to the ledger, and is never tried again.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/clones"
)

func main() {
	var err error
	if len(os.Args) == 2 { // one of the calls of par
		err = tell("act", os.Args[1])
	} else if os.Getenv(tokenVariable) != "" {
		err = journaled(os.Getenv("KILLTEST_PROMPT"))
	} else {
		err = play(os.Getenv("KILLTEST_PROMPT"))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeagent:", err)
		os.Exit(1)
	}
}

func play(script string) error {
	if err := tell("start", script); err != nil {
		return err
	}
	dir, err := os.Getwd()
	if err != nil {
		return err
	}
	// Nothing of this may get into botcore's log.
	fmt.Fprintln(os.Stderr, "working in", dir)
	for _, line := range strings.Split(script, "\n") {
		if err := step(line); err != nil {
			return fmt.Errorf("%s: %w", line, err)
		}
	}
	return report(daemontest.Report{Message: "the script is over"})
}

func step(line string) error {
	op, rest, _ := strings.Cut(line, " ")
	switch op {
	case "", "#":
		return nil
	case "act":
		return act(rest, func() error { return tell("act", rest) })
	case "par":
		words := strings.Fields(rest)
		apart, err := strconv.Atoi(words[0])
		if err != nil {
			return err
		}
		return parallel(time.Duration(apart)*time.Millisecond, words[1:])
	case "write":
		file, text, _ := strings.Cut(rest, " ")
		if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
			return err
		}
		files, err := clones.Read(".")
		if err != nil {
			return err
		}
		return report(daemontest.Report{Files: &files})
	case "commit":
		return report(daemontest.Report{Commit: rest})
	case "fail":
		return errors.New("the agent gave up")
	case "need":
		_, err := os.Stat(rest)
		return err
	case "say":
		return report(daemontest.Report{Output: rest})
	case "sleep":
		ms, err := strconv.Atoi(rest)
		time.Sleep(time.Duration(ms) * time.Millisecond)
		return err
	case "mark":
		return tell("mark", rest)
	}
	return errors.New("no such step")
}

// parallel does several actions at once, as an agent does that calls several
// tools in one answer of its model.
func parallel(apart time.Duration, ids []string) error {
	var wg sync.WaitGroup
	errs := make([]error, len(ids))
	for i, id := range ids {
		wg.Go(func() {
			time.Sleep(time.Duration(i) * apart)
			errs[i] = act(id, func() error {
				tool := exec.Command(os.Args[0], id)
				tool.Stderr = os.Stderr
				return tool.Run()
			})
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// act reports a tool call to awman around the action.
func act(id string, do func() error) error {
	if err := report(daemontest.Report{Activity: daemon.ActivityToolUse, Summary: id}); err != nil {
		return err
	}
	if err := do(); err != nil {
		return err
	}
	return report(daemontest.Report{Activity: daemon.ActivityToolResult, Summary: id})
}

var output sync.Mutex

func report(r daemontest.Report) error {
	output.Lock()
	defer output.Unlock()
	return json.NewEncoder(os.Stdout).Encode(r)
}

// tell sends one request to the ledger. Each has a connection of its own: Go
// can repeat a request by itself on one that was used before.
func tell(what, id string) error { return say(what, id, "") }

func say(what, id, text string) error {
	c := http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	res, err := c.PostForm(os.Getenv("KILLTEST_LEDGER")+"/"+what, url.Values{
		"id": {id}, "pid": {strconv.Itoa(os.Getpid())},
		"command": {os.Getenv("KILLTEST_COMMAND")}, "attempt": {os.Getenv("KILLTEST_ATTEMPT")}, "text": {text},
	})
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("the ledger answered %s", res.Status)
	}
	return nil
}

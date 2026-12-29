//go:build unix

package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
)

// loopPrefix marks the actions of the retry loop in the ledger. The list is the
// job's, and the ledger must be able to tell who did what.
const loopPrefix = "retry:"

// retryLoop is the plain way to get a list of outside actions done: do each
// until it has worked, and write down that it has, so that a restart goes on
// where the last run stopped. That is as careful as such a loop can be, and it
// still repeats the call that was under way when it died: the action had
// arrived, and the loop never heard of it.
//
// Usage: chaosdemo retry -ledger URL -state FILE ACTION...
func retryLoop(args []string) error {
	flags := flag.NewFlagSet("retry", flag.ContinueOnError)
	ledger := flags.String("ledger", "", "the address of the ledger")
	state := flags.String("state", "", "the file that says which actions are done")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *ledger == "" || *state == "" {
		return errors.New("retry needs -ledger and -state")
	}
	b, err := os.ReadFile(*state)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	done := strings.Fields(string(b))
	f, err := os.OpenFile(*state, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	// One connection for each call, as the job's agent has it.
	c := http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	for _, id := range flags.Args() {
		if slices.Contains(done, id) {
			continue
		}
		for {
			res, err := c.PostForm(*ledger+"/act", url.Values{"id": {loopPrefix + id}})
			if err == nil {
				res.Body.Close()
				if res.StatusCode == http.StatusOK {
					break
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		if _, err := fmt.Fprintln(f, id); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
	}
	return nil
}

//go:build unix

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/journal/fakeaw"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/clones"
)

// tokenVariable is where the runner puts the journal's token.
const tokenVariable = "AW_JOURNAL_TOKEN"

// journaled plays aw with its journal hook. The prompt says what the model
// answers, one line for each answer:
//
//	# TEXT             nothing
//	ask TOOL:ID …      call these tools at once
//	commit SHA         leave a commit once the model is done
//
// The tools are act, which tells the ledger of an outside action, writes the file
// ID and is never repeated, write, which only writes the file ID, and look, which does nothing. After
// the last line, the model says that it is done. The ledger hears of each
// conversation that the model gets, and of each thing that happens to a call.
func journaled(script string) error {
	if err := tell("start", script); err != nil {
		return err
	}
	var answers [][]string
	commit := ""
	for _, line := range strings.Split(script, "\n") {
		switch op, rest, _ := strings.Cut(line, " "); op {
		case "ask":
			answers = append(answers, strings.Fields(rest))
		case "commit":
			commit = rest
		}
	}
	do := func(_ context.Context, c fakeaw.Call) (fakeaw.Result, error) {
		time.Sleep(20 * time.Millisecond)
		switch c.Name {
		case "act":
			if err := tell("act", c.ID); err != nil {
				return fakeaw.Result{}, err
			}
			if err := write(c.ID, script); err != nil {
				return fakeaw.Result{}, err
			}
		case "write":
			if err := write(c.ID, script); err != nil {
				return fakeaw.Result{}, err
			}
		}
		return fakeaw.Returns("did " + c.ID), nil
	}
	_, err := fakeaw.Run(context.Background(), fakeaw.Options{
		URL: os.Getenv("KILLTEST_JOURNAL"), Token: os.Getenv(tokenVariable), History: true, Parallel: true,
		Tools: []fakeaw.Tool{
			{Name: "act", Schema: "{}", Effect: fakeaw.Once, Run: do},
			{Name: "look", Schema: "{}", Effect: fakeaw.Pure, Run: do},
			{Name: "write", Schema: "{}", Effect: fakeaw.Idempotent, Run: do},
		},
		Params: []fakeaw.Pair{{"model", `"m"`}},
		Model: func(_ context.Context, conversation []fakeaw.Message) ([]fakeaw.Event, error) {
			if err := say("asked", script, fakeaw.String(conversation)); err != nil {
				return nil, err
			}
			time.Sleep(20 * time.Millisecond)
			n := 0
			for _, m := range conversation {
				if n++; m.Role == "user" {
					n = 0
				}
			}
			// Each answer with calls is followed by the results.
			if n /= 2; n >= len(answers) {
				return fakeaw.Answer("the script is over"), nil
			}
			var calls []fakeaw.Call
			for _, call := range answers[n] {
				tool, id, _ := strings.Cut(call, ":")
				calls = append(calls, fakeaw.Call{ID: id, Name: tool, Arguments: "{}"})
			}
			return fakeaw.Answer(fmt.Sprintf("answer %d", n+1), calls...), nil
		},
		On: func(m fakeaw.Moment) { _ = tell("mark", m.What+" "+m.Key) },
	}, script)
	if err != nil {
		return err
	}
	if commit != "" {
		return report(daemontest.Report{Commit: commit})
	}
	return nil
}

// write puts a whole file in its place, or none, and tells awman what the clone
// holds.
func write(file, script string) error {
	name, _, _ := strings.Cut(script, "\n")
	file = strings.ReplaceAll(file, "/", "-") // an id can have one, and a file's name can't
	partial := clones.Partial + file
	if err := os.WriteFile(partial, []byte(name), 0o600); err != nil {
		return err
	}
	if err := os.Rename(partial, file); err != nil {
		return err
	}
	files, err := clones.Read(".")
	if err != nil {
		return err
	}
	if !json.Valid([]byte(files)) {
		return fmt.Errorf("the files of the clone are %q", files)
	}
	return report(daemontest.Report{Files: &files})
}

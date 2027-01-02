// Claude Code, Codex and aw on botcore, with real models. README.md says what they
// need. From the root of a clone, this starts botcore and the runner here:
//
//	botcore dev --run examples/local
//
// The runner by itself, for the botcore that BOTCORE_URL and BOTCORE_TOKEN name,
// or else the one that "botcore dev" runs in this directory:
//
//	go run . runner
//	go run . check     says which agents can run and what the others miss
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	context.AfterFunc(ctx, stop) // a second Ctrl-C ends it at once
	var err error
	switch strings.Join(os.Args[1:], " ") {
	case "runner":
		err = run(ctx)
	case "check":
		_, err = offers(os.Stdout)
	default:
		err = errors.New(`say "runner" or "check"`)
	}
	if err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run gives turns to the agents that can run, and says first which those are.
func run(ctx context.Context) error {
	url, token, err := botcore()
	if err != nil {
		return err
	}
	ready, err := offers(os.Stdout)
	if err != nil {
		return err
	}
	return serve(ctx, url, token, ready)
}

// withoutBotcore is the environment for an agent and for every other program that
// is started here. It has your logins and keys, but not botcore's variables.
func withoutBotcore() []string {
	return slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "BOTCORE_") })
}

// botcore says where botcore is: in the environment, which is where
// "botcore dev --run" puts it, or else in the file that "botcore dev" writes.
func botcore() (url, token string, err error) {
	file, _ := os.ReadFile(".botcore/dev.env")
	values := map[string]string{}
	for line := range strings.Lines(string(file)) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), "=")
		values[name] = value
	}
	url = cmp.Or(os.Getenv("BOTCORE_URL"), values["BOTCORE_URL"])
	token = cmp.Or(os.Getenv("BOTCORE_TOKEN"), values["BOTCORE_TOKEN"])
	if url == "" || token == "" {
		return "", "", errors.New(`start this with "botcore dev --run", or set BOTCORE_URL and BOTCORE_TOKEN`)
	}
	return url, token, nil
}

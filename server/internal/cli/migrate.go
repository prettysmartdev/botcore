package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

// migrated is the result of "botcore migrate".
type migrated struct {
	command.SchemaState
	Version string `json:"version"`
	problem
}

func migrate(ctx context.Context, e Env, args []string) int {
	const name = "migrate"
	var check, onlyNew, asJSON bool
	var output string
	var wait time.Duration
	err := parse(name, args, map[string]any{"check": &check, "only-new": &onlyNew, "json": &asJSON, "output": &output, "wait": &wait})
	if err == nil && check && onlyNew {
		err = errors.New("--check changes nothing, so --only-new doesn't go with it")
	}
	if err == nil {
		err = checkWait(wait)
	}
	if err != nil {
		return misused(e, name, err)
	}
	cfg, _, err := config.Resolve(nil, e.Getenv)
	if err != nil {
		return misused(e, name, err)
	}
	var state command.SchemaState
	if err = awaitDatabase(ctx, e, name, cfg, wait); err != nil {
		state, err = command.SchemaAfter(err)
	} else if check {
		state, err = command.CheckSchema(ctx, cfg)
	} else {
		state, err = command.MigrateSchema(ctx, cfg, onlyNew)
	}
	exit := 0
	if err != nil {
		exit = failed(e, name, err)
		switch state.Result {
		case command.SchemaNeeded:
			exit = exitNeedsAction
		case command.SchemaNewer:
			exit = exitTooLate
		case command.SchemaUnreachable:
			exit = exitUnreachable
		case command.SchemaOldLayout:
			exit = exitOldLayout
		}
	}
	result := migrated{state, e.Build.Version, problemOf(err)}
	switch {
	case asJSON:
		err = printJSON(e.Stdout, result)
	case err != nil:
		err = nil // it is on stderr
	case check:
		_, err = fmt.Fprintf(e.Stdout, "nothing to do: the schema is at version %d\n", state.Needs)
	default:
		_, err = fmt.Fprintln(e.Stdout, state)
	}
	if err = errors.Join(err, writeResult(output, result)); err != nil && exit == 0 {
		return failed(e, name, err)
	} else if err != nil {
		fmt.Fprintf(e.Stderr, "botcore %s: %v\n", name, err)
	}
	return exit
}

package cli

import (
	"context"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

// version prints what the binary is.
func version(e Env, args []string) int {
	asJSON := false
	if err := parse("version", args, map[string]any{"json": &asJSON}); err != nil {
		return misused(e, "version", err)
	}
	b := e.Build
	if asJSON {
		if err := printJSON(e.Stdout, b); err != nil {
			return failed(e, "version", err)
		}
		return 0
	}
	commit := b.Commit
	if commit == "" {
		commit = "unknown"
	}
	fmt.Fprintf(e.Stdout, "botcore %s\ncommit    %s\nschema    %d\nprotocol  %s\n", b.Version, commit, b.Schema, b.Protocol)
	return 0
}

// newProject runs "botcore new".
func newProject(e Env, args []string) int {
	var o command.StarterOptions
	if err := parse("new", args, map[string]any{"lang": &o.Lang, "dir": &o.Dir, "force": &o.Force}); err != nil {
		return misused(e, "new", err)
	}
	s, err := command.WriteStarter(o)
	if errors.Is(err, command.ErrConfig) {
		return misused(e, "new", err)
	}
	for _, f := range s.Files {
		fmt.Fprintf(e.Stdout, "wrote %s\n", f)
	}
	if err != nil {
		return failed(e, "new", err)
	}
	for _, n := range s.Notes {
		fmt.Fprintln(e.Stdout, n)
	}
	in := "the project's directory"
	if o.Dir != "" {
		in = o.Dir
	}
	fmt.Fprintf(e.Stdout, "\nGo on in %s. The commands that keep running need a terminal each:\n", in)
	for _, n := range s.Next {
		fmt.Fprintf(e.Stdout, "  %s\n", n)
	}
	fmt.Fprint(e.Stdout, "\nThe one with --run starts botcore and the runner. To start each in a terminal of its own instead:\n")
	for _, n := range s.Apart {
		fmt.Fprintf(e.Stdout, "  %s\n", n)
	}
	return 0
}

// doctor prints what it found, and what to change under what failed.
func doctor(ctx context.Context, e Env, args []string) int {
	o, asJSON := command.DoctorOptions{Probe: e.Probe}, false
	if err := parse("doctor", args, map[string]any{"url": &o.URL, "dir": &o.Dir, "json": &asJSON}); err != nil {
		return misused(e, "doctor", err)
	}
	checks, well, err := command.Doctor(ctx, o, e.Getenv)
	if err != nil {
		return misused(e, "doctor", err)
	}
	if asJSON {
		if err := printJSON(e.Stdout, map[string]any{"ok": well, "checks": checks}); err != nil {
			return failed(e, "doctor", err)
		}
	} else {
		for _, c := range checks {
			fmt.Fprintf(e.Stdout, "%-8s %-9s %s\n", c.Status, c.Name, clean(c.Message))
			if c.Status == command.CheckFailed && c.Fix != "" {
				fmt.Fprintf(e.Stdout, "%-18s Fix: %s\n", "", c.Fix)
			}
		}
	}
	if !well {
		return 1
	}
	return 0
}

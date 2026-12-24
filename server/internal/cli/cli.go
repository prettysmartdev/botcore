// Package cli renders the botcore binary's commands from the command
// layer's catalogue. Results go to stdout, logs and errors to stderr.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

// Env is everything the CLI takes from the process.
type Env struct {
	Args   []string
	Getenv func(string) string
	// Environ is the whole environment, in the form of os.Environ. A name that
	// is spelt wrong is only found there.
	Environ  []string
	Stdout   io.Writer
	Stderr   io.Writer
	Frontend command.Frontend
}

// Run runs one command and returns the exit code.
func Run(ctx context.Context, e Env) int {
	if len(e.Args) == 0 || e.Args[0] == "help" || e.Args[0] == "-h" || e.Args[0] == "--help" {
		usage(e.Stdout)
		if len(e.Args) == 0 {
			return 2
		}
		return 0
	}
	if e.Args[0] == "token" && len(e.Args) > 1 && (e.Args[1] == "-h" || e.Args[1] == "--help") {
		usage(e.Stdout)
		return 0
	}
	name, args := find(e.Args)
	if name == "" {
		fmt.Fprintf(e.Stderr, "botcore: unknown command %q\n\n", e.Args[0])
		usage(e.Stderr)
		return 2
	}
	if err := command.CheckEnviron(e.Environ); err != nil {
		fmt.Fprintf(e.Stderr, "botcore %s: %v\n", name, err)
		return 2
	}
	if strings.HasPrefix(name, "token ") {
		return token(ctx, e, name, args)
	}
	cfg, rest, err := command.ResolveConfig(args, e.Getenv)
	if errors.Is(err, flag.ErrHelp) {
		usage(e.Stdout)
		return 0
	}
	if err == nil && len(rest) > 0 {
		err = fmt.Errorf("unexpected argument %q", rest[0])
	}
	if err != nil {
		fmt.Fprintf(e.Stderr, "botcore %s: %v\n", name, err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(e.Stderr, nil))
	switch name {
	case "serve":
		err = command.Serve(ctx, cfg, e.Frontend, log)
	case "migrate":
		err = command.Migrate(ctx, cfg, e.Stdout)
	case "generation raise":
		err = command.RaiseGeneration(ctx, cfg, e.Stdout)
	}
	if err != nil {
		return failed(e, name, err)
	}
	return 0
}

// failed reports why a command failed, and what to do if that is known.
func failed(e Env, name string, err error) int {
	fmt.Fprintf(e.Stderr, "botcore %s: %v\n", name, err)
	var ce *command.Error
	if errors.As(err, &ce) && ce.Fix != "" {
		fmt.Fprintf(e.Stderr, "Fix: %s\n", ce.Fix)
	}
	return 1
}

// synopsis is a command with what it takes.
func synopsis(name string) string {
	for _, c := range command.Catalogue() {
		if c.Name == name && c.Takes != "" {
			return name + " " + c.Takes
		}
	}
	return name
}

// find splits the arguments into a command of the catalogue, whose name can be
// several words, and the rest.
func find(args []string) (name string, rest []string) {
	for _, c := range command.Catalogue() {
		words := strings.Fields(c.Name)
		if len(args) >= len(words) && slices.Equal(args[:len(words)], words) {
			return c.Name, args[len(words):]
		}
	}
	return "", nil
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "Usage: botcore <command> [flags]")
	fmt.Fprintln(w, "\nCommands:")
	for _, c := range command.Catalogue() {
		fmt.Fprintf(w, "  %s\n        %s\n", synopsis(c.Name), c.Help)
	}
	fmt.Fprintln(w, "\nSettings (a flag wins over the environment; secrets are read from the environment only):")
	for _, s := range command.Settings() {
		flag := "--" + s.Flag
		if s.Secret {
			flag = "(secret)"
		}
		def := ""
		if s.Default != "" {
			def = " [" + s.Default + "]"
		}
		fmt.Fprintf(w, "  %-17s %-24s %s%s\n", flag, s.Env, s.Help, def)
	}
}

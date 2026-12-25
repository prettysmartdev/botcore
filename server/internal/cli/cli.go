// Package cli renders the botcore binary's commands from the command
// layer's catalogue. Results go to stdout, logs and errors to stderr.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

// Env is everything the CLI takes from the process.
type Env struct {
	Args   []string
	Getenv func(string) string
	// Environ is the whole environment, in the form of os.Environ. A name that
	// is spelt wrong is only found there.
	Environ []string
	Stdout  io.Writer
	Stderr  io.Writer
	// Serve runs an instance until ctx ends. The entry point passes it in,
	// because an instance has the RPC frontend, and no frontend knows another.
	Serve func(ctx context.Context, cfg config.Config, log *slog.Logger) error
}

// Run runs one command and returns the exit code.
//
// Help that was asked for goes to stdout, with 0. After a mistake, what to do
// goes to stderr, with 2, so that a script never takes it for a result.
func Run(ctx context.Context, e Env) int {
	if len(e.Args) == 0 {
		usage(e.Stderr)
		return 2
	}
	if e.Args[0] == "help" {
		if len(e.Args) == 1 {
			usage(e.Stdout)
			return 0
		}
		// "help token create" is "token create --help".
		e.Args = append(slices.Clone(e.Args[1:]), "--help")
	}
	if isHelp(e.Args[0]) {
		usage(e.Stdout)
		return 0
	}
	c, args, ok := find(e.Args)
	if !ok {
		fmt.Fprintf(e.Stderr, "botcore: unknown command %q\n\n", e.Args[0])
		usage(e.Stderr)
		return 2
	}
	// After "--" there are only arguments.
	flags := args
	if i := slices.Index(args, "--"); i >= 0 {
		flags = args[:i]
	}
	if slices.ContainsFunc(flags, isHelp) {
		commandUsage(e.Stdout, c)
		return 0
	}
	if c.Group {
		if len(args) > 0 {
			// Not what it is: it may be a token.
			fmt.Fprintf(e.Stderr, "botcore %s: unknown command\n\n", c.Name)
		}
		commandUsage(e.Stderr, c)
		return 2
	}
	if err := config.CheckEnviron(e.Environ); err != nil {
		return misused(e, c.Name, err)
	}
	if strings.HasPrefix(c.Name, "token ") {
		return token(ctx, e, c.Name, args)
	}
	var settings []string
	if c.Flags {
		settings = args
	} else if len(args) > 0 {
		return misused(e, c.Name, fmt.Errorf("unexpected argument %q", args[0]))
	}
	cfg, rest, err := config.Resolve(settings, e.Getenv)
	if err == nil && len(rest) > 0 {
		err = fmt.Errorf("unexpected argument %q", rest[0])
	}
	if err != nil {
		return misused(e, c.Name, err)
	}
	log := slog.New(slog.NewTextHandler(e.Stderr, nil))
	switch c.Name {
	case "serve":
		err = e.Serve(ctx, cfg, log)
	case "migrate":
		err = command.Migrate(ctx, cfg, e.Stdout)
	case "generation raise":
		err = command.RaiseGeneration(ctx, cfg, e.Stdout)
	}
	if err != nil {
		return failed(e, c.Name, err)
	}
	return 0
}

func isHelp(arg string) bool { return arg == "-h" || arg == "-help" || arg == "--help" }

// misused reports a command line or a setting that is wrong.
func misused(e Env, name string, err error) int {
	fmt.Fprintf(e.Stderr, "botcore %s: %v\nSee \"botcore %s --help\".\n", name, err, name)
	return 2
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
func synopsis(c command.CLICommand) string {
	switch {
	case c.Takes != "":
		return c.Name + " " + c.Takes
	case c.Flags:
		return c.Name + " [flags]"
	}
	return c.Name
}

// find splits the arguments into a command of the catalogue, whose name can be
// several words, and the rest. A group is found if none of its commands is.
func find(args []string) (found command.CLICommand, rest []string, ok bool) {
	for _, c := range command.Catalogue() {
		words := strings.Fields(c.Name)
		if len(args) >= len(words) && slices.Equal(args[:len(words)], words) && len(c.Name) > len(found.Name) {
			found, rest, ok = c, args[len(words):], true
		}
	}
	return found, rest, ok
}

// usage lists the commands, without those inside a group.
func usage(w io.Writer) {
	fmt.Fprintln(w, "Usage: botcore <command>")
	fmt.Fprintln(w, "\nCommands:")
	for _, c := range command.Catalogue() {
		if !strings.Contains(c.Name, " ") {
			fmt.Fprintf(w, "  %-12s %s\n", c.Name, c.Help)
		}
	}
	fmt.Fprintln(w, "\n\"botcore <command> --help\" says more about one. \"botcore serve --help\" has all settings.")
}

// commandUsage is the help of one command or group.
func commandUsage(w io.Writer, c command.CLICommand) {
	if c.Group {
		fmt.Fprintf(w, "Usage: botcore %s <command>\n\n%s\n\nCommands:\n", c.Name, sentence(c.Help))
		for _, in := range command.Catalogue() {
			if strings.HasPrefix(in.Name, c.Name+" ") {
				fmt.Fprintf(w, "  %s\n        %s\n", synopsis(in), in.Help)
			}
		}
	} else {
		fmt.Fprintf(w, "Usage: botcore %s\n\n%s\n", synopsis(c), sentence(c.Help))
	}
	if c.Flags {
		fmt.Fprintln(w, "\nSettings (a flag wins over the environment; secrets are read from the environment only):")
	} else {
		fmt.Fprintln(w, "\nEnvironment:")
	}
	for _, s := range command.Settings() {
		if !c.Flags && !s.Database {
			continue
		}
		flag := ""
		if s.Secret {
			flag = "(secret)"
		} else {
			flag = "--" + s.Flag
		}
		def := ""
		if s.Default != "" {
			def = " [" + s.Default + "]"
		}
		fmt.Fprintf(w, "  %-22s %-28s %s%s\n", flag, s.Env, s.Help, def)
	}
}

// sentence is a line of help on its own.
func sentence(help string) string { return strings.ToUpper(help[:1]) + help[1:] + "." }

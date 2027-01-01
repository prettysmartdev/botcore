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
	"time"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Env is everything the CLI takes from the process.
type Env struct {
	Args   []string
	Getenv func(string) string
	// Environ is the whole environment, in the form of os.Environ. A name that
	// is spelt wrong is only found there.
	Environ []string
	// Stdin is only read by "botcore dev --stop-with-stdin", and by the commands that ask
	// something in a terminal. InputTerminal says that it is a terminal.
	Stdin         io.Reader
	InputTerminal bool
	Stdout        io.Writer
	Stderr        io.Writer
	// Self is the path of this binary, which "botcore dev --run" starts once more for
	// each runner, as its guard. Without it the runners have none.
	Self string
	// LogTerminal says that Stderr is a terminal, which can show colours.
	LogTerminal bool
	// Terminal says that a person sits at Stdout and at the input.
	Terminal bool
	// Kubectl is the kubectl that "botcore init" calls. Empty means the one on the
	// PATH.
	Kubectl string
	// Build is what the binary is.
	Build command.Build
	// Open opens an instance that listens. The entry point passes it in, because an
	// instance has the RPC frontend, and no frontend knows another. Probe is there
	// for the same reason.
	Open  func(ctx context.Context, cfg config.Config, log *slog.Logger) (Instance, error)
	Probe command.Prober
	// View shows a botcore in the terminal until ctx ends or the user closes it. That
	// stops botcore too if it is "botcore dev". Nil if there is no such view.
	View func(ctx context.Context, v View) error
	// Send sends a message to a thread and follows the reply, for "botcore dev send". It
	// is there for the same reason as View: it is a client. ErrorTerminal says that a
	// person sees Stderr, where it asks.
	Send          func(ctx context.Context, s Send) error
	ErrorTerminal bool
}

// Instance is a botcore that has its port. Run has to be called, and works until
// ctx ends.
type Instance interface {
	Addr() string
	Run(ctx context.Context) error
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
	if e.Args[0] == guardCommand && len(e.Args) == 3 {
		return guarding(e.Stdin, e.Args[1:])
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
	if e.Args[0] == "--version" {
		e.Args = append([]string{"version"}, e.Args[1:]...)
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
	switch c.Name {
	case "version": // it works whatever the environment is
		return version(e, args)
	case "new":
		return newProject(e, args)
	case "init":
		return initialize(ctx, e, args)
	case "key create":
		return keyCreate(e, args)
	}
	if err := config.CheckEnviron(e.Environ); err != nil {
		return misused(e, c.Name, err)
	}
	switch c.Name {
	case "dev":
		return dev(ctx, e, args)
	case "dev send":
		return devSend(ctx, e, args)
	case "doctor":
		return doctor(ctx, e, args)
	case "tui":
		return tui(ctx, e, args)
	}
	if getenv := e.Getenv; c.Name != "serve" {
		// These commands take no calls. Somebody who has the variables of a runner or of
		// dev.env in the shell can use them.
		e.Getenv = func(name string) string {
			if v := getenv(name); name != "BOTCORE_TOKEN" || !config.ForClients(v) {
				return v
			}
			return ""
		}
	}
	if strings.HasPrefix(c.Name, "token ") {
		return token(ctx, e, c.Name, args)
	}
	if c.Name == "key replace" {
		return keyReplace(ctx, e, args)
	}
	if c.Name == "migrate" {
		return migrate(ctx, e, args)
	}
	if c.Name == "tenants" || c.Name == "runtimes" {
		return names(ctx, e, c.Name, args)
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
	if err == nil && c.Name == "serve" {
		err = cfg.NeedKey("botcore serve") // before it waits for the database
	}
	if err != nil {
		return misused(e, c.Name, err)
	}
	log := slog.New(telemetry.LogHandler(slog.NewTextHandler(e.Stderr, nil)))
	switch c.Name {
	case "serve":
		var i Instance
		err = command.AwaitDatabase(ctx, cfg, cfg.Wait, func(err error) {
			log.Warn("botcore can't reach the database yet, and tries again", "for", cfg.Wait, "error", err)
		})
		if err == nil {
			i, err = e.Open(ctx, cfg, log)
		}
		if err == nil {
			err = i.Run(ctx)
		} else if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			log.Info("botcore was told to stop before it served")
			return 0
		}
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
	// Somebody can type the key where it doesn't belong.
	fmt.Fprintf(e.Stderr, "botcore %s: %s\nSee \"botcore %s --help\".\n", name, instkey.Hide(err.Error()), name)
	return 2
}

// failed reports why a command failed, and what to do if that is known.
func failed(e Env, name string, err error) int {
	fmt.Fprintf(e.Stderr, "botcore %s: %v\n", name, err)
	var ce *command.Error
	if errors.As(err, &ce) && ce.Fix != "" {
		fmt.Fprintf(e.Stderr, "Fix: %s\n", ce.Fix)
	}
	if errors.Is(err, command.ErrWrongKey) {
		return ExitWrongKey
	}
	if errors.Is(err, command.ErrConfig) && !errors.Is(err, command.ErrRefused) {
		return 2 // as in misused: the URL of the database is only looked at when it is opened
	}
	return 1
}

// synopsis is a command with what it takes.
func synopsis(c command.CLICommand) string {
	switch {
	case c.Takes != "":
		return c.Name + " " + c.Takes
	case c.Flags, len(c.Options) > 0:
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

// inGroup says that the command is one of a group, which lists it.
func inGroup(c command.CLICommand) bool {
	first, _, more := strings.Cut(c.Name, " ")
	return more && slices.ContainsFunc(command.Catalogue(), func(g command.CLICommand) bool { return g.Group && g.Name == first })
}

// usage lists the commands, without those inside a group.
func usage(w io.Writer) {
	fmt.Fprintln(w, "Usage: botcore <command>")
	fmt.Fprintln(w, "\nCommands:")
	for _, c := range command.Catalogue() {
		if !inGroup(c) {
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
	if len(c.Options) > 0 {
		fmt.Fprintln(w, "\nFlags:")
		for _, o := range c.Options {
			fmt.Fprintf(w, "  %-22s %s\n", strings.TrimSpace("--"+o.Name+" "+o.Takes), o.Help)
		}
	}
	if c.NoDatabase {
		return
	}
	if c.Flags {
		fmt.Fprintln(w, "\nSettings (a flag wins over the environment; secrets are read from the environment only):")
	} else {
		fmt.Fprintln(w, "\nEnvironment:")
	}
	for _, s := range command.Settings() {
		if !c.Flags && !s.Database && !(c.Key && s.Key) {
			continue
		}
		flag := ""
		if s.Secret {
			flag = "(secret)"
		} else if c.Flags {
			flag = "--" + s.Flag
		}
		def := ""
		if s.Default != "" {
			def = " [" + s.Default + "]"
		}
		fmt.Fprintf(w, "  %-22s %-28s %s%s\n", flag, s.Env, s.Help, def)
	}
}

// parse reads the flags of a command that takes no other arguments. It binds those
// in values to its options by their names, and refuses a flag without a value, as
// that of a variable which isn't set.
func parse(c string, args []string, values map[string]any) error {
	pos, err := parseArgs(c, args, values)
	if err == nil && len(pos) > 0 {
		err = fmt.Errorf("unexpected argument %q", pos[0])
	}
	return err
}

// parseArgs is parse for a command that takes other arguments too, between the flags
// or after "--". It returns them.
func parseArgs(c string, args []string, values map[string]any) ([]string, error) {
	fs := flag.NewFlagSet(c, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	for name, v := range values {
		switch v := v.(type) {
		case *string:
			fs.StringVar(v, name, "", "")
		case *int:
			fs.IntVar(v, name, 0, "")
		case *bool:
			fs.BoolVar(v, name, false, "")
		case *time.Duration:
			fs.DurationVar(v, name, 0, "")
		case *[]string: // a flag that can be there more than once
			fs.Func(name, "", func(s string) error {
				if s == "" {
					return errors.New("it is empty")
				}
				*v = append(*v, s)
				return nil
			})
		}
	}
	pos, err := parseMixed(fs, args)
	if err != nil {
		return nil, err
	}
	fs.Visit(func(f *flag.Flag) {
		if _, many := values[f.Name].(*[]string); !many && f.Value.String() == "" {
			err = fmt.Errorf("--%s is empty", f.Name)
		}
	})
	return pos, err
}

// sentence is a line of help on its own.
func sentence(help string) string { return strings.ToUpper(help[:1]) + help[1:] + "." }

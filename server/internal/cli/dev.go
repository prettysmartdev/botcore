package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/signal"
	"slices"
	"sync"
	"syscall"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// View is what a view of a running botcore gets.
type View struct {
	// URL and Token are for a client.
	URL, Token string
	// Logs sends the lines of the log to w, one Write for each, instead of to the
	// terminal, which is the view's while it runs. Writes come from any goroutine,
	// one at a time, and hold botcore up, so w must not block. When the view returns,
	// the log goes to the terminal again. Nil if botcore runs in another process.
	Logs func(w io.Writer)
	// Components are the names that the lines of the log begin with if botcore has
	// runners beside it: its own first. Empty if every line is botcore's.
	Components []string
}

// dev runs "botcore dev": the instance that "serve" runs, prepared by
// command.Dev.
func dev(ctx context.Context, e Env, args []string) int {
	var o command.DevOptions
	asJSON, plain, tied := false, false, false
	var run []string
	if err := parse("dev", args, map[string]any{"dir": &o.Dir, "port": &o.Port, "reset": &o.Reset, "postgres": &o.Postgres,
		"json": &asJSON, "no-tui": &plain, "stop-with-stdin": &tied, "listen": &o.Listen, "unsafe-listen": &o.UnsafeListen, "run": &run}); err != nil {
		return misused(e, "dev", err)
	}
	ps, err := projects(run)
	if err != nil {
		return misused(e, "dev", err)
	}
	out := &redirect{to: e.Stderr, home: e.Stderr}
	// With runners beside it, each line says whose it is.
	var own io.Writer = out
	names := []string{"botcore"}
	for _, p := range ps {
		names = append(names, p.name)
	}
	labels := newLabels(out, e.LogTerminal && e.Getenv("NO_COLOR") == "" && e.Getenv("TERM") != "dumb", names...)
	if len(ps) > 0 {
		own = labels.of(names[0], 0)
	}
	// The lines about turns are at the debug level.
	var h slog.Handler = &devLog{out: own}
	if asJSON {
		h = telemetry.LogHandler(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	log := slog.New(h)
	d, err := command.NewDev(o, e.Getenv, log)
	if err != nil {
		return misused(e, "dev", err)
	}
	over := func(err error) error { return err }
	if tied {
		if e.InputTerminal {
			return misused(e, "dev", errors.New("--stop-with-stdin is for a program that starts botcore dev, and the standard input is a terminal; leave it out, and stop botcore with Ctrl-C"))
		}
		// When that program is killed, nobody reads the log any more either. A line of
		// it would end the process in the middle of its stop.
		signal.Ignore(syscall.SIGPIPE)
		closed := errors.New("the standard input is closed")
		var stop context.CancelCauseFunc
		ctx, stop = context.WithCancelCause(ctx)
		defer stop(nil)
		go func() {
			// Also an input that can't be read is nobody's who could still stop botcore.
			_, _ = io.Copy(io.Discard, e.Stdin)
			stop(closed)
		}()
		// over says why the start ended, if it was that and nothing else.
		over = func(err error) error {
			if !errors.Is(context.Cause(ctx), closed) || err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			return &command.Error{Code: command.CodeInvalid, Message: "the standard input was closed before botcore dev served, and --stop-with-stdin says to stop then",
				Fix: "have the program that starts botcore dev keep a pipe to its standard input open, or leave --stop-with-stdin out"}
		}
	}
	if err := d.Prepare(ctx); err != nil {
		return failed(e, "dev", over(err))
	}
	defer d.Close()
	var i Instance
	if err := d.Open(func(cfg config.Config) (err error) {
		i, err = e.Open(ctx, cfg, log)
		return err
	}); err != nil {
		return failed(e, "dev", over(err))
	}
	info, err := d.Serving(i.Addr())
	if err == nil {
		err = over(nil)
	}
	if err == nil {
		err = greet(e.Stdout, info, asJSON)
	}
	if err != nil {
		done, end := context.WithCancel(ctx)
		end()
		return failed(e, "dev", errors.Join(err, i.Run(done))) // which closes the database
	}
	if len(ps) > 0 {
		i = withRunners{i, func() *runners {
			return startRunners(ps, e.Self, e.Environ, info, log, func(p project, line string) {
				if asJSON {
					log.Info(line, "runner", p.name)
					return
				}
				_, _ = io.WriteString(labels.of(p.name, 1+slices.IndexFunc(ps, func(o project) bool { return o.dir == p.dir })), line+"\n")
			})
		}}
	}
	if e.View == nil || !e.canView() || plain || asJSON || tied {
		err = i.Run(ctx)
	} else {
		err = watch(ctx, i, func(ctx context.Context) error {
			defer out.set(e.Stderr)
			return e.View(ctx, View{URL: info.URL, Token: info.Token, Logs: out.set, Components: names[:min(len(names), len(names)*len(ps))]})
		})
	}
	if err != nil {
		return failed(e, "dev", err)
	}
	return 0
}

// watch runs an instance with a view of it. When one of the two ends, so does the
// other, and the view first: the terminal is back before the last lines come.
func watch(ctx context.Context, i Instance, view func(context.Context) error) error {
	serving, stop := context.WithCancel(ctx)
	defer stop()
	viewing, leave := context.WithCancel(ctx)
	defer leave()
	served := make(chan error, 1)
	go func() {
		defer leave()
		served <- i.Run(serving)
	}()
	err := view(viewing)
	if viewing.Err() != nil {
		err = nil // it was told to end
	}
	stop()
	return errors.Join(<-served, err)
}

// greet says what an app needs. It is the result of the command, so it goes to
// stdout, and the log doesn't.
func greet(w io.Writer, d command.DevInfo, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(w).Encode(d)
	}
	_, err := fmt.Fprintf(w, "botcore dev runs. Stop it with Ctrl-C.\n\n  URL    %s\n  Token  %s\n  Data   %s\n\nA runner and a client need these variables, which are also in %s:\n\n",
		d.URL, d.Token, d.Database, d.EnvFile)
	for _, l := range d.Env {
		if err == nil {
			_, err = fmt.Fprintf(w, "  %s\n", l)
		}
	}
	if err == nil {
		_, err = fmt.Fprintln(w)
	}
	return err
}

// redirect is a writer whose lines can be sent elsewhere.
type redirect struct {
	mu sync.Mutex
	to io.Writer
	// home is where the lines go when nobody has sent them elsewhere. Only there
	// can they have colours.
	home io.Writer
}

// write writes lines, which the caller has with colours and without. The ones
// with colours are for a terminal.
func (r *redirect) write(plain, coloured string, colours bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if colours && r.to == r.home {
		plain = coloured
	}
	_, err := io.WriteString(r.to, plain)
	return err
}

func (r *redirect) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.to.Write(p)
}

func (r *redirect) set(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.to = w
}

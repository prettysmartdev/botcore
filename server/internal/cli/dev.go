package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"github.com/prettysmartdev/botcore/server/internal/command"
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
}

// dev runs "botcore dev": the instance that "serve" runs, prepared by
// command.Dev.
func dev(ctx context.Context, e Env, args []string) int {
	var o command.DevOptions
	asJSON, plain, tied := false, false, false
	if err := parse("dev", args, map[string]any{"dir": &o.Dir, "port": &o.Port, "reset": &o.Reset, "postgres": &o.Postgres,
		"json": &asJSON, "no-tui": &plain, "stop-with-stdin": &tied, "listen": &o.Listen, "unsafe-listen": &o.UnsafeListen}); err != nil {
		return misused(e, "dev", err)
	}
	out := &redirect{to: e.Stderr}
	// The lines about turns are at the debug level.
	var h slog.Handler = &devLog{out: out}
	if asJSON {
		h = slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})
	}
	log := slog.New(h)
	d, err := command.NewDev(o, e.Getenv, log)
	if err != nil {
		return misused(e, "dev", err)
	}
	if tied {
		var stop context.CancelFunc
		ctx, stop = context.WithCancel(ctx)
		defer stop()
		go func() {
			// Also an input that can't be read is nobody's who could still stop botcore.
			_, _ = io.Copy(io.Discard, e.Stdin)
			stop()
		}()
	}
	if err := d.Prepare(ctx); err != nil {
		return failed(e, "dev", err)
	}
	defer d.Close()
	var i Instance
	if err := d.Open(func(cfg command.Config) (err error) {
		i, err = e.Open(ctx, cfg, log)
		return err
	}); err != nil {
		return failed(e, "dev", err)
	}
	info, err := d.Serving(i.Addr())
	if err == nil {
		err = greet(e.Stdout, info, asJSON)
	}
	if err != nil {
		over, end := context.WithCancel(ctx)
		end()
		return failed(e, "dev", errors.Join(err, i.Run(over))) // which closes the database
	}
	if e.View == nil || !e.canView() || plain || asJSON || tied {
		err = i.Run(ctx)
	} else {
		err = watch(ctx, i, func(ctx context.Context) error {
			defer out.set(e.Stderr)
			return e.View(ctx, View{URL: info.URL, Token: info.Token, Logs: out.set})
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

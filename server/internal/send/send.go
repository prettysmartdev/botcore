// Package send is one message to a thread and the reply to it, for a person or a script
// at a command line: "botcore dev send".
//
// It stands on the client part of the SDK alone, as the view in package tui does.
package send

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// tenant is the scope of the threads that are started here.
const tenant = "demo"

// Options say what to send, and where.
type Options struct {
	// URL and Token are for the client.
	URL, Token string
	// Thread is empty for a new one. Then Runtime is the one to start it on, or empty
	// for the only one that the connected runners offer.
	Thread, Runtime string
	// Message is empty to follow the turn that runs in Thread.
	Message string
	// Program is how the user called botcore, for a command to copy. Empty means "botcore".
	Program string
	// Again has the flags with which the same command finds this botcore again.
	Again string
	// Input is a terminal, whose person also sees Stdout and Stderr. Nil without one:
	// then no question is answered.
	Input io.Reader
	// Forget drops what was typed in the terminal and not sent yet, so that a key
	// from before a question is no part of its answer. Nil if that can't be done.
	Forget func()
	// Plain says that the terminal only takes text.
	Plain bool
	// Stdout gets the text of the reply and nothing else.
	Stdout, Stderr io.Writer
}

// Error is a failure with what to do about it.
type Error struct {
	Message, Fix string
	// Misused says that the command line has to change.
	Misused bool
}

func (e *Error) Error() string { return e.Message }

// ErrQuestionOpen says that the turn waits for an answer that nobody gave here. Stderr
// has the question.
var ErrQuestionOpen = errors.New("a question is open")

// Run sends the message and follows the turn until it ends. A turn that failed or was
// cancelled is an error, and so is an end of ctx before that. The turn goes on then.
func Run(ctx context.Context, o Options) error {
	c := client.New(client.Config{URL: o.URL, Token: o.Token})
	if err := c.Err(); err != nil {
		return o.explain(err)
	}
	return o.run(ctx, c)
}

func (o Options) run(ctx context.Context, c *client.Client) error {
	th, turn, err := o.begin(ctx, c)
	if err == nil {
		err = newFollower(o, c, th, turn).follow(ctx)
	}
	if err != nil {
		err = o.stopped(ctx, o.explain(err), th, turn)
	}
	if th != "" && !errors.Is(err, ErrQuestionOpen) { // which has said it
		fmt.Fprintf(o.Stderr, "To go on with this thread: %s \"...\"\n", o.command(th))
	}
	return err
}

// stopped is the error of a command that was told to stop, as with Ctrl-C.
func (o Options) stopped(ctx context.Context, err error, th core.ThreadID, turn core.TurnID) error {
	var own *ended
	switch {
	case ctx.Err() == nil, errors.Is(err, ErrQuestionOpen), errors.As(err, &own):
		return err
	case turn != "":
		return &Error{Message: "stopped; the turn goes on without this command", Fix: "to see the rest, run " + o.command(th)}
	case o.Message != "" && (th != "" || o.Thread != ""):
		return &Error{Message: "stopped before botcore confirmed the message, which may have arrived"}
	}
	return &Error{Message: "stopped before anything was sent"}
}

// command is the one that follows the thread.
func (o Options) command(th core.ThreadID) string {
	return cmp.Or(o.Program, "botcore") + " dev send --thread " + visible(string(th)) + o.Again
}

// begin finds or starts the thread, and the turn to follow.
func (o Options) begin(ctx context.Context, c *client.Client) (core.ThreadID, core.TurnID, error) {
	th := core.ThreadID(o.Thread)
	if th == "" {
		runtime, err := o.runtime(ctx, c)
		if err != nil {
			return "", "", err
		}
		if th, err = c.Create(ctx, client.NewThread{Scope: core.Scope{tenant}, Runtime: runtime}); err != nil {
			return "", "", err
		}
	}
	// It is there before anything can go wrong, so that nobody loses a new thread.
	if o.Thread == "" {
		fmt.Fprintf(o.Stderr, "thread %s\n", visible(string(th)))
	}
	turn, err := o.turn(ctx, c, th)
	if errors.Is(err, core.ErrNotFound) {
		err = &Error{Message: fmt.Sprintf("there is no thread %s at %s", visible(string(th)), o.at()),
			Fix: "look for its ID with \"botcore tui\", or leave --thread out to start a new one"}
	}
	if err != nil {
		if o.Thread != "" {
			th = "" // nothing was started, so there is nothing to go on with
		}
		return th, "", err
	}
	if o.Thread != "" {
		fmt.Fprintf(o.Stderr, "thread %s\n", visible(string(th)))
		o.served(ctx, c, th)
	}
	return th, turn, nil
}

// turn submits the message, or finds the turn that runs.
func (o Options) turn(ctx context.Context, c *client.Client, th core.ThreadID) (core.TurnID, error) {
	if o.Message != "" {
		// With a key, the client can try again and the message is never there twice.
		got, err := c.Submit(ctx, th, client.Input{Text: o.Message, Key: "send/" + rand.Text()})
		return got.Turn, err
	}
	var oldest core.TurnID
	for t, err := range c.AllTurns(ctx, th) {
		if err != nil {
			return "", err
		}
		over := t.Status == client.TurnDone || t.Status == client.TurnFailed || t.Status == client.TurnCancelled
		if !over {
			oldest = t.ID
		} else if !t.Started.IsZero() {
			break // turns run one after the other, so those before it have ended too
		}
	}
	if oldest == "" {
		return "", &Error{Message: "no turn runs in the thread " + visible(string(th)), Fix: "send a message: " + o.command(th) + " \"...\""}
	}
	return oldest, nil
}

// offered are the names of the runtimes that the connected runners have.
func offered(ctx context.Context, c *client.Client) ([]string, error) {
	var names []string
	for r, err := range c.AllRunners(ctx) {
		if err != nil {
			return nil, err
		}
		for _, rt := range r.Runtimes {
			names = append(names, rt.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// runtime is the one for a new thread.
func (o Options) runtime(ctx context.Context, c *client.Client) (string, error) {
	names, err := offered(ctx, c)
	if o.Runtime != "" {
		if err == nil {
			o.warn(o.Runtime, names)
		} else if client.IsUnreachable(err) {
			return "", err
		}
		return o.Runtime, nil // only an admin token may see the runners
	}
	switch {
	case errors.Is(err, core.ErrDenied):
		return "", &Error{Message: "can't see which runtimes there are: " + reply(err.Error()), Fix: "name one with --runtime", Misused: true}
	case err != nil:
		return "", err
	case len(names) == 0:
		return "", &Error{Message: "no runner is connected, so nobody could reply",
			Fix: "start a runner, for example with \"botcore dev --run DIR\", or name the runtime of one that comes later with --runtime"}
	case len(names) > 1:
		return "", &Error{Message: "the connected runners offer several runtimes: " + list(names), Fix: "choose one with --runtime", Misused: true}
	}
	return names[0], nil
}

// served warns if no connected runner can go on with the thread. It is only a hint, so
// what can't be read is left out.
func (o Options) served(ctx context.Context, c *client.Client, th core.ThreadID) {
	p, err := c.ListThreads(ctx, client.ThreadFilter{IDPrefix: string(th)}, client.PageOptions{Limit: 1})
	if err != nil || len(p.Threads) != 1 || p.Threads[0].ID != th {
		return
	}
	if names, err := offered(ctx, c); err == nil {
		o.warn(p.Threads[0].Runtime, names)
	}
}

func (o Options) warn(runtime string, names []string) {
	if slices.Contains(names, runtime) {
		return
	}
	there := "none is connected"
	if len(names) > 0 {
		there = "those that are connected offer " + list(names)
	}
	fmt.Fprintf(o.Stderr, "No connected runner offers the runtime %s, so the turn waits for one; %s.\n", visible(runtime), there)
}

func list(names []string) string {
	shown := make([]string, len(names))
	for i, n := range names {
		shown[i] = visible(n)
	}
	return strings.Join(shown, ", ")
}

// at is the URL without the password that it may have.
func (o Options) at() string {
	u, err := url.Parse(o.URL)
	if err != nil {
		return "that URL"
	}
	return visible(u.Redacted())
}

// explain gives an error what to do about it. Its text can come from an agent.
func (o Options) explain(err error) error {
	var own *Error
	var turn *ended
	var known *core.Error
	switch {
	case errors.Is(err, ErrQuestionOpen), errors.As(err, &own), errors.As(err, &turn):
		return err
	case errors.As(err, &known):
		return &Error{Message: reply(cmp.Or(known.Message, string(known.Code))), Fix: reply(known.Fix)}
	case client.IsUnreachable(err):
		return &Error{Message: "botcore can't be reached at " + o.at(), Fix: "start \"botcore dev\", or correct the URL if it runs elsewhere"}
	}
	return &Error{Message: reply(err.Error())}
}

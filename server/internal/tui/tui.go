// Package tui is the view of a botcore in a terminal: its threads, one thread
// live, the connected runners, and the log if botcore runs in the same process.
//
// It stands on the client part of the SDK alone. So it shows what any client can
// see with the token, and a botcore elsewhere looks like one in this process.
package tui

import (
	"context"
	"io"
	"net/url"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// Client is what the view needs of a *client.Client.
type Client interface {
	ListThreads(ctx context.Context, f client.ThreadFilter, o client.PageOptions) (client.ThreadPage, error)
	ListRunners(ctx context.Context, o client.PageOptions) (client.RunnerPage, error)
	Events(ctx context.Context, th core.ThreadID, after int64, limit int) (client.Page, error)
	ListTurns(ctx context.Context, th core.ThreadID, o client.PageOptions) (client.TurnPage, error)
	Subscribe(sel client.Selector, from client.From) *client.Subscription
	Create(ctx context.Context, n client.NewThread) (core.ThreadID, error)
	Submit(ctx context.Context, th core.ThreadID, in client.Input) (client.Submitted, error)
	Answer(ctx context.Context, th core.ThreadID, turn core.TurnID, key string, answer any) (client.Answered, error)
	CancelTurn(ctx context.Context, turn core.TurnID) error
	CancelThread(ctx context.Context, th core.ThreadID) error
	Delete(ctx context.Context, th core.ThreadID) error
	DeleteTree(ctx context.Context, th core.ThreadID) error
}

// Options say what to show, and where.
type Options struct {
	// URL and Token are for the client.
	URL, Token string
	// Logs has the lines of the log sent to a writer, one Write for each. Nil if
	// botcore runs elsewhere, whose log is not here.
	Logs func(w io.Writer)
	// Components are the names that the lines of the log begin with if several
	// programs write it: botcore first, then the runners of "botcore dev --run".
	// Each name gets a colour of its own.
	Components []string
	// Input and Output are the terminal.
	Input  io.Reader
	Output io.Writer
	// Environ is the environment, in the form of os.Environ. It says what the
	// terminal can do.
	Environ []string
}

// Run shows the view until the user closes it or ctx ends, which is no error.
func Run(ctx context.Context, o Options) error { return run(ctx, o) }

func run(ctx context.Context, o Options, more ...tea.ProgramOption) error {
	c := client.New(client.Config{URL: o.URL, Token: o.Token})
	if err := c.Err(); err != nil {
		return err
	}
	showing, stop := context.WithCancel(ctx)
	defer stop()
	s := Settings{URL: shown(o.URL), Plain: slices.ContainsFunc(o.Environ, func(v string) bool {
		value, ok := strings.CutPrefix(v, "NO_COLOR=")
		return ok && value != ""
	})}
	if o.Logs != nil {
		s.Log = NewLog()
		s.Components = o.Components
		o.Logs(s.Log)
	}
	m := New(showing, c, s)
	_, err := tea.NewProgram(m, append(more, tea.WithContext(showing), tea.WithInput(o.Input), tea.WithOutput(o.Output),
		tea.WithEnvironment(o.Environ), tea.WithoutSignalHandler())...).Run()
	stop()
	m.Wait()
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// shown is a URL without the password that it may have.
func shown(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Redacted()
}

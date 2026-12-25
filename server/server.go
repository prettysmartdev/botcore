// Package server is botcore as a library, for a program that embeds it. With
// SQLite that makes one binary with nothing to run beside it:
//
//	opts := server.Options{DatabaseURL: "sqlite:app.db"}
//	if err := server.Migrate(ctx, opts); err != nil { ... }
//	bc, err := server.New(ctx, opts)
//	if err != nil { ... }
//	go bc.Run(serving)
//	err = runtime.Run(ctx, runtime.Config{Handler: bc.Handler(), Runtimes: ...})
//	stopServing() // after the runner, which stores its last refs when it stops
//
// The program hands the handler to the SDK, whose runtime and client then talk
// to botcore in memory, with the same messages as over a network. Everything
// below the transport is what the botcore binary runs.
package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

// stopTimeout is how long Run waits for open calls when it ends.
const stopTimeout = 3 * time.Second

// Options configure an embedded botcore.
type Options struct {
	// DatabaseURL is a Postgres URL, or a SQLite file such as
	// "sqlite:botcore.db". It wins over BOTCORE_DATABASE_URL in Getenv.
	DatabaseURL string
	// Getenv gives the settings of "botcore serve" by the names of their
	// environment variables, such as BOTCORE_LEASE_TTL. Pass os.Getenv, or a
	// function over values of your own. Without it, or where it returns "",
	// the defaults apply. BOTCORE_LISTEN and BOTCORE_TLS_ aren't used, and
	// BOTCORE_TOKEN only as Handler says. CheckEnviron finds names that are spelt wrong.
	Getenv func(string) string
	// Queue carries the wakes instead of the built-in queue. botcore looks for
	// ready threads on its own besides, so a driver may lose a wake.
	Queue driver.Queue
	// Bridges connect the job queues of apps.
	Bridges []Bridge
	// Logger is optional. The default is slog.Default().
	Logger *slog.Logger
}

// Bridge connects job queues of an app, in both directions.
type Bridge struct {
	Driver driver.Bridge
	// Receive names the queues whose jobs become turns. The data of such a job
	// is JSON:
	//
	//	{"thread_id": "...", "input": [{"role": "user", "text": "..."}]}
	//
	// With "mode": "steer" the input goes to the turn that is running, if its
	// runtime can steer. A job that comes twice is one turn.
	Receive []string
	// Grant is what those jobs may do. A job for a thread outside of it is
	// refused, as one for a thread that isn't there. Nil means everything.
	Grant *Grant
	// Send names the queues that the jobs of runners go to, which are those of
	// Step.Send and Turn.Send in the SDK. A queue belongs to one bridge, and
	// none is in Receive and in Send.
	Send []string
}

// Grant is what a caller may do: a Scope to stay within, whose first tier is
// the tenant, and Verbs.
type Grant = command.Grant

// Verb is something a grant allows. No verb includes another.
type Verb = command.Verb

const (
	// Read allows to read threads and bots.
	Read = command.VerbRead
	// Write allows to create, submit to, cancel and delete threads.
	Write = command.VerbWrite
	// Decide allows to answer the questions of agents.
	Decide = command.VerbDecide
)

// What an error of Migrate and New is about, for errors.Is. Any other error is
// a failure that botcore has no name for.
var (
	// ErrNotMigrated: botcore's tables are not in the database, or older than
	// this version of botcore. Migrate brings them to it.
	ErrNotMigrated = command.ErrNotMigrated
	// ErrSchemaTooNew: a newer version of botcore has migrated the database.
	// Migrate doesn't help. The program needs a version that is at least as new.
	ErrSchemaTooNew = command.ErrSchemaTooNew
	// ErrUnreachable: the database could not be reached or opened, was lost
	// meanwhile, or is a standby now. The same call may work later.
	ErrUnreachable = command.ErrUnreachable
	// ErrConfig: an option or a setting is wrong, or the database knows no such
	// user, password or database name. Trying again doesn't help.
	ErrConfig = command.ErrConfig
)

// SchemaError is behind ErrNotMigrated and ErrSchemaTooNew, for errors.As. Found
// is the version of the tables, or 0 if there are none.
type SchemaError = command.SchemaError

func (o Options) config() (command.Config, error) {
	getenv := o.Getenv
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	cfg, _, err := command.ResolveConfig(nil, getenv)
	if o.DatabaseURL != "" {
		cfg.DatabaseURL = o.DatabaseURL
	}
	return cfg, err
}

// CheckEnviron refuses an environment that has a BOTCORE_ variable which is no
// setting, or a setting that is empty, as the botcore binary does when it
// starts. A program that passes os.Getenv in Options should call it first with
// os.Environ(), because New can't see a name that is spelt wrong. The error is
// an ErrConfig. Names that begin with BOTCORE_TEST_ are left alone, and so are
// BOTCORE_URL and what Kubernetes sets for a service called botcore.
func CheckEnviron(environ []string) error { return command.CheckEnviron(environ) }

// Migrate brings botcore's own tables in the database to this version. Call it
// before New. It does nothing if they are.
func Migrate(ctx context.Context, o Options) error {
	cfg, err := o.config()
	if err != nil {
		return err
	}
	return command.Migrate(ctx, cfg, io.Discard)
}

// Server is one botcore instance.
type Server struct {
	app *command.App
	rpc http.Handler
	ran atomic.Bool

	mu      sync.Mutex
	stopped bool
	calls   sync.WaitGroup
	// serving ends when Run does, and open calls with it.
	serving context.Context
	stop    context.CancelFunc
}

// New opens the database and returns an instance on it. It refuses a database
// that Migrate has not brought to this version. ErrNotMigrated and the errors
// beside it say what is wrong. The caller must call Run, which also closes the
// database.
func New(ctx context.Context, o Options) (*Server, error) {
	cfg, err := o.config()
	if err != nil {
		return nil, err
	}
	var bridges []command.BridgeOptions
	for _, b := range o.Bridges {
		bridges = append(bridges, command.BridgeOptions{Bridge: b.Driver, Receive: b.Receive, Send: b.Send, Grant: b.Grant})
	}
	app, err := command.OpenApp(ctx, cfg, command.AppOptions{Queue: o.Queue, Bridges: bridges, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	s := &Server{app: app, rpc: rpc.NewHandler(app.Commands, app.Access, rpc.Options{})}
	s.serving, s.stop = context.WithCancel(context.Background())
	return s, nil
}

// Run does botcore's work until ctx ends: it gives turns to runners, notices
// lost ones and serves the bridges. Then it ends the calls that are open,
// refuses new ones and closes the database. It can be called once.
//
// Stop the runners in this process before ctx ends. Otherwise they can't give
// their threads up or store what they pause, and those threads wait until
// their leases have run out, as after a crash.
func (s *Server) Run(ctx context.Context) error {
	if s.ran.Swap(true) {
		return errors.New("server: Run was called before")
	}
	err := s.app.Run(ctx)

	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	s.stop()
	done := make(chan struct{})
	go func() { defer close(done); s.calls.Wait() }()
	select {
	case <-done:
	case <-time.After(stopTimeout):
	}
	s.app.Close()
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// Handler returns the handler for the Handler field in the Config of the SDK's
// packages runtime and client. It works from New until Run ends.
//
// Calls that the SDK makes through that field need no token and may do
// everything, unless they carry a grant, as the SDK's client does if it is
// given one: they come from this process, which holds the database anyway. The
// SDK gets that from the handler's InMemory method. Pass the handler itself:
// one that is wrapped has no such method, and then the SDK needs a token.
//
// Nothing listens on a port. If the program itself puts the handler on one, for
// example for runners in other processes, every call from there needs a token,
// as with "botcore serve": one that "botcore token create" made, or the one in
// BOTCORE_TOKEN. No connection is trusted for what kind it is.
func (s *Server) Handler() http.Handler { return handler{s} }

// handler serves calls that need a token.
type handler struct{ s *Server }

func (h handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.s.serve(w, r) }

// InMemory returns the handler for calls from this process, which need no
// token. Only code in this process can call the method, so nothing that arrives
// over a connection gets there. Never serve it on a port, and never pass other
// people's requests to it.
func (h handler) InMemory() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.s.serve(w, r.WithContext(rpc.Local(r.Context())))
	})
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		http.Error(w, "botcore has stopped", http.StatusServiceUnavailable)
		return
	}
	s.calls.Add(1)
	s.mu.Unlock()
	defer s.calls.Done()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer context.AfterFunc(s.serving, cancel)()
	s.rpc.ServeHTTP(w, r.WithContext(ctx))
}

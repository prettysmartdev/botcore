// Package server is botcore as a library, for a program that embeds it. With
// SQLite that makes one binary with nothing to run beside it:
//
//	key, err := installation.ParseKey(os.Getenv("APP_BOTCORE_KEY")) // made once, with "botcore key create"
//	if err != nil { ... }
//	opts := server.Options{DatabaseURL: "sqlite:app.db", InstallationKey: key}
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
	"io"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/installation"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/instance"
)

// Options configure an embedded botcore.
type Options struct {
	// DatabaseURL is a Postgres URL, or a SQLite file such as
	// "sqlite:botcore.db". It wins over BOTCORE_DATABASE_URL in Getenv.
	DatabaseURL string
	// InstallationKey is the key of the installation: make one with "botcore key
	// create" or installation.NewKey, keep it outside the database, and pass the same
	// one at every start and to every instance on the database. It wins over
	// BOTCORE_INSTALLATION_KEY and BOTCORE_INSTALLATION_KEY_FILE in Getenv. New
	// needs one, from here or from there. Migrate doesn't.
	InstallationKey installation.Key
	// Getenv gives the settings of "botcore serve" by the names of their
	// environment variables, such as BOTCORE_LEASE_TTL. Pass os.Getenv, or a
	// function over values of your own. Without it, or where it returns "",
	// the defaults apply. BOTCORE_LISTEN, BOTCORE_OPS_LISTEN and
	// BOTCORE_TLS_ aren't used, and
	// BOTCORE_TOKEN only as Handler says. CheckEnviron finds names that are spelt wrong.
	Getenv func(string) string
	// Queue carries the wakes instead of the built-in queue. botcore looks for
	// ready threads on its own besides, so a driver may lose a wake.
	Queue driver.Queue
	// Bridges connect the job queues of apps.
	Bridges []Bridge
	// Logger is optional. The default is slog.Default().
	Logger *slog.Logger
	// TracerProvider and MeterProvider are those of the program, for botcore's spans
	// and metrics. Nil means that there are none. botcore reads no OTEL_ variables
	// and serves no metrics itself. The program shuts them down after Run.
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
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
	// ErrOldLayout: botcore's tables are from before its first release. Migrate
	// doesn't help. The program needs a new, empty database.
	ErrOldLayout = command.ErrOldLayout
	// ErrUnreachable: the database could not be reached or opened, was lost
	// meanwhile, or is a standby now. The same call may work later.
	ErrUnreachable = command.ErrUnreachable
	// ErrConfig: an option or a setting is wrong, or the database knows no such
	// user, password or database name. Trying again doesn't help. A missing
	// installation key is one of these.
	ErrConfig = command.ErrConfig
	// ErrWrongKey: the installation key is not the one that the database was set up
	// with. Every instance on a database needs the same key. Trying again doesn't
	// help.
	ErrWrongKey = command.ErrWrongKey
)

// SchemaError is behind ErrNotMigrated, ErrSchemaTooNew and ErrOldLayout, for
// errors.As. Found is the version of the tables, or 0 if there are none.
type SchemaError = command.SchemaError

func (o Options) config() (config.Config, error) {
	getenv := o.Getenv
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	if !o.InstallationKey.IsZero() {
		// The option wins, so the variables are not even read.
		given := getenv
		getenv = func(name string) string {
			if name == instkey.Env || name == instkey.EnvFile {
				return ""
			}
			return given(name)
		}
	}
	cfg, _, err := config.Resolve(nil, getenv)
	if o.DatabaseURL != "" {
		cfg.DatabaseURL = o.DatabaseURL
	}
	if err == nil && !o.InstallationKey.IsZero() {
		cfg.InstallationKey, err = instkey.Parse(o.InstallationKey.Reveal())
	}
	return cfg, err
}

// CheckEnviron refuses an environment that has a BOTCORE_ variable which is no
// setting, or a setting that is empty, as the botcore binary does when it
// starts. A program that passes os.Getenv in Options should call it first with
// os.Environ(), because New can't see a name that is spelt wrong. The error is
// an ErrConfig. Names that begin with BOTCORE_TEST_ are left alone, and so are
// BOTCORE_URL and what Kubernetes sets for a service called botcore.
func CheckEnviron(environ []string) error { return config.CheckEnviron(environ) }

// Migrate brings botcore's own tables in the database to this version. Call it
// before New. It does nothing if they are. Tables that it can't bring there stay
// as they are: ErrSchemaTooNew and ErrOldLayout.
func Migrate(ctx context.Context, o Options) error {
	cfg, err := o.config()
	if err != nil {
		return err
	}
	return command.Migrate(ctx, cfg, io.Discard)
}

// Server is one botcore instance.
type Server struct{ in *instance.Instance }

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
	in, err := instance.Open(ctx, cfg, instance.Options{App: command.AppOptions{Queue: o.Queue, Bridges: bridges, Logger: o.Logger,
		TracerProvider: o.TracerProvider, MeterProvider: o.MeterProvider}})
	if err != nil {
		return nil, err
	}
	return &Server{in}, nil
}

// Run does botcore's work until ctx ends: it gives turns to runners, notices
// lost ones and serves the bridges. Then it stops as "botcore serve" does: it
// goes on for BOTCORE_DRAIN_DELAY while Readyz already says no, refuses new calls,
// ends the streams, gives the other calls that are open 3 seconds to finish, waits
// for the bridges and closes the database. It can be called once.
//
// The error is nil if ctx ended and nothing failed. A bridge or a queue has to
// return when its context ends. If one doesn't, or if the database hangs, Run returns
// after BOTCORE_STOP_TIMEOUT all the same, and the database closes when they have
// ended.
//
// If a newer botcore migrates the database, this one stops working, refuses every call
// and says so at Readyz. Run goes on until ctx ends.
//
// Stop the runners in this process before ctx ends. Otherwise they can't give
// their threads up or store what they pause, and those threads wait until
// their leases have run out, as after a crash.
func (s *Server) Run(ctx context.Context) error { return s.in.Run(ctx) }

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
func (s *Server) Handler() http.Handler { return handler{s.in.Handler(), s.in} }

// Livez answers with 200 as long as the process answers. The program can put it on a
// path such as /livez, for whoever starts the process again if it hangs. It needs no
// token, and says nothing about botcore's state.
func (s *Server) Livez() http.Handler { return s.in.Livez() }

// Readyz answers with 200 if botcore can take calls, and else with 503 and the
// reason: Run has not begun or is stopping, the database doesn't answer or has
// another version of botcore's tables, or botcore is not connected to its other
// instances yet. It needs no token, and shows nothing that is secret. However often it
// is asked, it asks the database once a second at most.
func (s *Server) Readyz() http.Handler { return s.in.Readyz() }

// handler serves calls that need a token.
type handler struct {
	http.Handler
	in *instance.Instance
}

// InMemory returns the handler for calls from this process, which need no
// token. Only code in this process can call the method, so nothing that arrives
// over a connection gets there. Never serve it on a port, and never pass other
// people's requests to it.
func (h handler) InMemory() http.Handler { return h.in.LocalHandler() }

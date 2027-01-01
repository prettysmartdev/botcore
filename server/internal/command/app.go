package command

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/names"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// What is wrong when botcore can't start, for errors.Is. The values are in model,
// which the entry points don't import.
var (
	// ErrNotMigrated: botcore's tables are not there, or older than this build.
	ErrNotMigrated = model.ErrNotMigrated
	// ErrSchemaTooNew: botcore's tables are newer than this build.
	ErrSchemaTooNew = model.ErrSchemaTooNew
	// ErrOldLayout: botcore's tables are from before its first release.
	ErrOldLayout = model.ErrOldLayout
	// ErrUnreachable: the database could not be reached or opened.
	ErrUnreachable = model.ErrUnreachable
	// ErrConfig: a setting or an option is wrong.
	ErrConfig = model.ErrConfig
	// ErrRefused: the server of the database refused the connection. It is an ErrConfig too.
	ErrRefused = model.ErrRefused
)

// Invalid makes err an ErrConfig. Its text stays the same.
func Invalid(err error) error { return config.Invalid(err) }

// SchemaError has the version of the tables that ErrNotMigrated, ErrSchemaTooNew
// and ErrOldLayout are about.
type SchemaError = model.SchemaError

// App is one botcore instance without a frontend: the operations, the
// access check and the engine behind them.
type App struct {
	Commands *Commands
	Access   *Access
	eng      *engine.Engine
	bridges  *bridges
	log      *slog.Logger
	beside   *pace.Tasks        // what goes on beside the calls, but for the engine's
	db       *database.Database // nil if the caller opened the store
	metrics  *telemetry.Metrics
	unwatch  func() // stops reading db and outdated for the metrics
	outdated atomic.Bool
	wrongKey chan error // see WrongKey
}

// Bus is how this instance stands with the others on its database: whether it
// hears them, how many the database lists as alive, and how many of those it
// hears, each time with itself. The numbers are 0 for a bus that can't tell.
func (a *App) Bus() (listening bool, alive, connected int) {
	st := a.eng.BusStatus()
	return st.State == bus.Listening, st.Alive, st.Connected
}

// AppOptions adjust an App. They are for drivers and tests.
type AppOptions struct {
	// Queue carries the wakes instead of the built-in queue.
	Queue driver.Queue
	// Bridges connect the job queues of apps.
	Bridges []BridgeOptions
	// TokenTTL is how long what was read about a token is used. 0 means the
	// default.
	TokenTTL time.Duration
	Logger   *slog.Logger
	// TracerProvider and MeterProvider get the spans and the metrics. Nil means that
	// there are none, and costs nothing. Whoever made them shuts them down, after
	// Close.
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	// MetricsInterval is how often the database is asked for the metrics that come
	// from it. 0 means the default.
	MetricsInterval time.Duration
	// carrier takes the place of the NATS server of the bus "nats", in tests.
	carrier bus.Carrier
}

// NewApp checks the configuration and connects the parts on a store. The caller
// closes the App before the store.
func NewApp(st store.Store, cfg config.Config, o AppOptions) (*App, error) {
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	beside := pace.NewTasks()
	made := false
	defer func() {
		if !made {
			beside.Close()
		}
	}()
	// Also for a program that embeds botcore and brings a logger of its own.
	o.Logger = watchOutages(beside, st, slog.New(telemetry.LogHandler(o.Logger.Handler())))
	access := newAccess(st, cfg.Token, o.Logger)
	access.limits = cfg.Limits.OrDefault()
	access.beside = beside
	if o.TokenTTL > 0 {
		access.ttl = o.TokenTTL
	}
	ids, err := identities(o.Bridges)
	if err != nil {
		return nil, err
	}
	if err := cfg.NeedKey("an instance of botcore"); err != nil {
		return nil, err
	}
	install, err := newInstallation(cfg.InstallationKey)
	if err != nil {
		return nil, err
	}
	fatal := make(chan error, 1)
	named := names.New(st, o.Logger)
	metrics, tracer, err := observers(named, cfg, o)
	if err != nil {
		return nil, err
	}
	access.metrics = metrics
	st.SetLimits(cfg.MaxQueued)
	tuning := config.Tuned()
	tuning.MetricsInterval = cmp.Or(o.MetricsInterval, tuning.MetricsInterval)
	eng, err := engine.New(st, engine.Options{
		LeaseTTL: cfg.LeaseTTL, SweepInterval: cfg.SweepInterval, Workers: cfg.Workers,
		MaxAttempts: cfg.MaxAttempts, Tree: cfg.Tree, AskHoldLimit: cfg.AskHoldLimit,
		DeletionRedelivery: cfg.DeletionRedelivery, Queue: o.Queue, Outbox: outboxTargets(o.Bridges),
		OutboxRedelivery: cfg.OutboxRedelivery, Bus: cfg.Bus, Carrier: o.carrier, Key: cfg.InstallationKey,
		Verify: func(ctx context.Context) (bool, error) {
			err := install.verify(ctx, st)
			if errors.Is(err, ErrWrongKey) {
				select {
				case fatal <- err:
				default:
				}
				return false, err
			}
			return err == nil, nil
		},
		BusListen: cfg.BusListen, BusAdvertise: cfg.BusAdvertise, BusEncrypt: cfg.BusEncrypt, PollInterval: cfg.PollInterval,
		CatchUps: cfg.CatchUps, TenantCatchUps: cfg.TenantCatchUps, NoRunnerAfter: cfg.NoRunnerAfter, Tuning: tuning, Logger: o.Logger,
		Metrics: metrics, Tracer: tracer, Names: named,
	})
	if err != nil {
		return nil, err
	}
	cmds, err := newCommands(st, eng, Options{MaxQueued: cfg.MaxQueued, MaxTenant: cfg.MaxTenantTurns, PageSize: tuning.EventPage, Logger: o.Logger,
		tracer: tracer, metrics: metrics, installation: install, names: named})
	if err != nil {
		return nil, err
	}
	in := &bridges{cmds: cmds, all: o.Bridges, ids: ids, retry: tuning.BridgeRetry, log: o.Logger}
	app := &App{Commands: cmds, Access: access, eng: eng, bridges: in, log: o.Logger, beside: beside, metrics: metrics, wrongKey: fatal}
	if app.unwatch, err = metrics.ObserveSchema(app.outdated.Load); err != nil {
		return nil, err
	}
	made = true
	return app, nil
}

// WrongKey gets an ErrWrongKey if this instance finds, after it has started, that its
// installation key is not the database's any more: the key was replaced while it
// started. The instance must stop then.
func (a *App) WrongKey() <-chan error { return a.wrongKey }

// Retire says that a newer botcore has migrated the database. It only shows in the
// metrics: the caller stops what works here.
func (a *App) Retire() { a.outdated.Store(true) }

// OpenApp opens the configured database and connects an App to it. It
// refuses a schema version it doesn't know. The caller closes the App.
func OpenApp(ctx context.Context, cfg config.Config, o AppOptions) (*App, error) {
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return nil, err
	}
	app, err := NewApp(db.Store, cfg, o)
	if err != nil {
		_ = db.Close()
		return nil, config.Invalid(err) // it only checks and connects the parts
	}
	unwatch, err := app.metrics.ObservePools(func() []telemetry.Pool {
		var out []telemetry.Pool
		for _, p := range db.Pools() {
			out = append(out, telemetry.Pool(p))
		}
		return out
	})
	if err != nil {
		_ = app.Close()
		_ = db.Close()
		return nil, err
	}
	schema := app.unwatch
	app.unwatch = func() { schema(); unwatch() }
	app.db = db
	// Before it serves, joins the bus or takes work.
	if err := app.Commands.install.verify(ctx, db.Store); err != nil {
		_ = app.Close()
		return nil, err
	}
	if cfg.Token != "" && cfg.Token != config.DevToken { // that one is for a trial anyway
		app.log.Warn("BOTCORE_TOKEN is set: a token that may do everything, and that nobody can revoke; for more than a trial, use \"botcore token create\" and unset it")
	}
	return app, nil
}

func openDatabase(ctx context.Context, cfg config.Config) (*database.Database, error) {
	if err := checkDatabase(cfg); err != nil {
		return nil, err
	}
	db, err := database.Open(ctx, cfg.DatabaseURL, database.Options{IdleTimeout: cfg.DBIdleTimeout, LockTimeout: cfg.DBLockTimeout, PoolSize: cfg.DBPoolSize})
	return db, withFix(err)
}

// withFix adds what to do about it to a SchemaError, and to an error about a file
// that is locked.
func withFix(err error) error {
	if errors.Is(err, database.ErrLocked) {
		return fmt.Errorf("%w; another program has the SQLite file locked: close it, such as a database browser with a change that isn't saved", err)
	}
	var version *model.SchemaError
	if !errors.As(err, &version) {
		return err
	}
	return fmt.Errorf("%w; %s", err, versionFix(version))
}

// versionFix is what to do about tables of another version. If they are newer, or
// from before the first release, "botcore migrate" alone would only fail.
func versionFix(e *model.SchemaError) string {
	switch {
	case errors.Is(e, model.ErrSchemaTooNew):
		return "use a botcore that is at least as new as the one that migrated the database, because a schema never goes back"
	case errors.Is(e, model.ErrOldLayout):
		return "use a new, empty database or Postgres schema, or drop botcore's tables and run \"botcore migrate\""
	}
	return "run \"botcore migrate\" with this version of botcore, or server.Migrate in a program that embeds it"
}

// Close waits until nothing goes on beside the calls, and then closes the database
// that OpenApp opened. No operation may be running, and Run has to have returned
// if it was called.
func (a *App) Close() error {
	a.beside.Close()
	a.eng.Close()
	a.unwatch()
	if a.db == nil {
		return nil
	}
	return a.db.Close()
}

// Run works until ctx ends. After that, nothing goes on in the background but what
// calls that are open still have there. Close ends that too.
func (a *App) Run(ctx context.Context) error {
	defer a.beside.Close()
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { a.bridges.run(ctx) })
	return a.eng.Run(ctx)
}

// Flush tells the other instances what the last calls have done. It is for the
// time between the end of Run and Close.
func (a *App) Flush(ctx context.Context) { a.eng.Flush(ctx) }

// Ready reports whether this instance can take calls and work: the database answers
// and has the right tables, and the bus is connected or has been given up for looking
// at the database. If not, reason is one of a few texts that anybody may see, and err
// has the detail for the log, if there is more. It takes as long as ctx lets it.
func (a *App) Ready(ctx context.Context) (reason string, err error) {
	if a.db != nil {
		// It runs beside the calls. A mistake in the question is no answer.
		err := pace.Caught(a.log, "asking the database whether it is ready", func() error { return a.db.Check(ctx) })
		if errors.As(err, new(*model.SchemaError)) {
			return "the database has another version of botcore's tables", err
		} else if err != nil {
			return "the database does not answer", err
		}
	}
	if !a.eng.Connected() {
		return "botcore is not connected to its other instances yet", nil
	}
	return "", nil
}

// checkDatabase refuses a configuration that names no database.
func checkDatabase(cfg config.Config) error {
	if cfg.DatabaseURL == "" {
		return config.Invalid(errors.New("no database: set BOTCORE_DATABASE_URL to a Postgres URL, or to a SQLite file such as sqlite:botcore.db"))
	}
	return nil
}

// Migrate brings botcore's own tables to this version, and says to out what it
// did.
func Migrate(ctx context.Context, cfg config.Config, out io.Writer) error {
	s, err := MigrateSchema(ctx, cfg, false)
	if err == nil {
		fmt.Fprintln(out, s)
	}
	return err
}

// RaiseGeneration makes every cursor that readers have an old one. It works on
// the database itself, whether instances run or not.
func RaiseGeneration(ctx context.Context, cfg config.Config, out io.Writer) error {
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }() // what this did is committed
	generation, err := db.Store.RaiseGeneration(ctx)
	var fix *model.FixError
	if errors.As(err, &fix) {
		return fmt.Errorf("%w; %s", err, fix.Fix)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "the store generation is %d\n", generation)
	return nil
}

// CLICommand is one command of the botcore binary, or a group of them.
type CLICommand struct {
	// Name is several words for a command in a group, whose name comes first.
	Name string
	// Takes is the arguments and flags that the command has besides the
	// settings.
	Takes string
	Help  string
	// Flags says that the command has every setting that isn't a secret as a
	// flag. The others read what they need from the environment only.
	Flags bool
	// Options are flags of its own.
	Options []CLIOption
	// NoDatabase says that it doesn't read the database's URL.
	NoDatabase bool
	// Key says that it reads the installation key.
	Key bool
	// Group says that this is no command by itself. It is the first word of
	// those that follow it.
	Group bool
}

// CLIOption is a flag of one command.
type CLIOption struct {
	Name string
	// Takes names the value. Empty for a flag that is only there or not.
	Takes, Help string
}

// Catalogue is the single source of CLI commands and their help.
func Catalogue() []CLICommand {
	return []CLICommand{
		{Name: "serve", Flags: true, Help: "run an instance"},
		{Name: "dev", NoDatabase: true, Help: "run a botcore for the project in this directory, with everything it needs", Options: []CLIOption{
			{"dir", "DIR", "where the database and the settings for runners and clients go; by default " + config.DevDir + " in this directory"},
			{"port", "PORT", "the port to listen on; by default the one that the project had last, or else a free one from " + strconv.Itoa(firstPort) + " to " + strconv.Itoa(firstPort+portsOf-1)},
			{"reset", "", "delete the project's SQLite file first, with all its threads"},
			{"postgres", "URL", "use this Postgres database instead of the SQLite file, and bring its tables to this version"},
			{"json", "", "print where botcore serves as one line of JSON, and log in JSON"},
			{"stop-with-stdin", "", "stop when the standard input closes; for a program that starts botcore dev and may end without stopping it"},
			{"no-tui", "", "print the log also in a terminal, instead of a view of the threads"},
			{"run", "DIR", "also start the runner of the project in DIR, and stop it with botcore: it runs \"make botcore/run\" there, with BOTCORE_URL and BOTCORE_TOKEN set; more than once for several runners"},
			{"listen", "HOST", "the address to listen on, without a port; by default 127.0.0.1"},
			{"unsafe-listen", "", "allow an address that other machines can reach, although everybody knows the token; for a container"},
		}},
		{Name: "dev send", Takes: "[MESSAGE] [flags]", NoDatabase: true, Help: "send a message to an agent of a running botcore dev and print its reply; without a MESSAGE, follow the turn that runs in the thread, and answer its questions", Options: []CLIOption{
			{"thread", "ID", "go on with this thread; by default a new one is started"},
			{"runtime", "NAME", "the runtime of a new thread; by default the one that the connected runners offer, if it is only one"},
			{"dir", "DIR", "the directory of botcore dev; by default " + config.DevDir + " in this directory"},
			{"url", "URL", "the botcore to send to, with the token in BOTCORE_TOKEN; by default BOTCORE_URL, or else the botcore dev of the directory"},
		}},
		{Name: "tui", NoDatabase: true, Help: "show the threads and the runners of a running botcore in the terminal", Options: []CLIOption{
			{"url", "URL", "the botcore to show; by default BOTCORE_URL"},
			{"token", "TOKEN", "the token to connect with; by default BOTCORE_TOKEN, which is safer, because others on this machine can see a command line"},
		}},
		{Name: "new", NoDatabase: true, Help: "write a small runner and a client into a project, to start with", Options: []CLIOption{
			{"lang", "LANG", "go or ts; by default the language of the project's go.mod or package.json"},
			{"dir", "DIR", "the project's directory; by default this one"},
			{"force", "", "overwrite the files of an earlier starter"},
		}},
		{Name: "init", NoDatabase: true, Help: "set up an installation: make its key, and help to store it as a Kubernetes Secret or a file; it asks questions, so it needs a terminal"},
		{Name: "key", Group: true, Help: "the installation key, which every instance of an installation needs"},
		{Name: "key create", Takes: "[--output FILE]", NoDatabase: true,
			Help: "make an installation key and print it, once; with --output, write it to a new file that only its owner can read instead, and never over a file; for scripts, where \"botcore init\" can't ask"},
		{Name: "key replace", Key: true,
			Help: "make the key in " + instkey.EnvFile + " or " + instkey.Env + " the installation's, in place of one that was lost; it refuses while an instance runs"},
		{Name: "doctor", Key: true, Help: "check the database, the clock, the port and whether a runner and a client can connect, and say what to change", Options: []CLIOption{
			{"url", "URL", "the botcore to check, with the token in BOTCORE_TOKEN; by default BOTCORE_URL, or else the one of botcore dev"},
			{"dir", "DIR", "the directory of botcore dev; by default " + config.DevDir + " in this directory"},
			{"json", "", "print the result as JSON"},
		}},
		{Name: "version", NoDatabase: true, Help: "print the version, the commit, and the versions of the schema and of the protocol", Options: []CLIOption{
			{"json", "", "print them as JSON"},
		}},
		{Name: "migrate", Help: "bring botcore's own tables to this version", Options: []CLIOption{
			{"check", "", "change nothing, and only say whether there is something to do: exit code 0 if not, 3 if so, 4 if the database is newer than this botcore, 5 if it can't be reached"},
			{"only-new", "", "migrate only a database without botcore's tables, and refuse one with older ones, on which instances may still work, with exit code 3"},
			{"wait", "DURATION", "while the database can't be reached, try again every second for this long, such as 30s; by default not at all"},
			{"json", "", "print the result as JSON"},
			{"output", "FILE", "also write the result as one line of JSON to this file, such as the termination log of a container"},
		}},
		{Name: "token", Group: true, Help: "create, add, list and revoke service, runner and admin tokens"},
		{Name: "token create", Takes: "service --scope TENANT[/TIER...] --verbs read,write,decide | " +
			"runner --runtime NAME... --tenant NAME... [--spawn NAME...] | admin  [--name TEXT] [--json]",
			Help: "create a token and print it, once; --runtime, --tenant and --spawn can be repeated, and --spawn names other runtimes that the runner's turns may start children on"},
		{Name: "token add", Takes: "service|runner|admin --id ID --sha256 HEX [the flags of token create for its kind] [--wait DURATION] [--json] [--output FILE]",
			Help: "store a token that was made elsewhere, by its id and the SHA-256 of the whole token; a repeat changes nothing, exit code 3 says that the id has another token, and 4 that it was revoked; --wait is that of migrate; --json also has the identifiers of a runner's runtimes"},
		{Name: "token list", Takes: "[--json]", Help: "list the tokens, also the revoked ones"},
		{Name: "token revoke", Takes: "ID [--if-exists] [--wait DURATION] [--json] [--output FILE]",
			Help: "end a token; every instance refuses it within 5 seconds; with --if-exists it is no failure if there is none, and --wait is that of migrate"},
		{Name: "tenants", Takes: "[ID...] [--json]", Help: "list the tenants with their identifiers in the metrics, or those behind the given ones"},
		{Name: "runtimes", Takes: "[ID...] [--json]", Help: "list the runtimes with their identifiers in the metrics, or those behind the given ones"},
		{Name: "generation", Group: true, Help: "the store generation, which tells live readers whether their place still counts"},
		{Name: "generation raise", Help: "after a restore or a move of the database: make live readers load everything again"},
	}
}

// SettingHelp describes one setting for the CLI's help.
type SettingHelp struct {
	Flag, Env, Default, Help string
	Secret                   bool
	// Database says that it names the database, which every command needs.
	Database bool
	// Key says that it is the installation key or its file.
	Key bool
}

// Settings lists every setting for the CLI's help.
func Settings() []SettingHelp {
	var out []SettingHelp
	for _, s := range config.Settings() {
		out = append(out, SettingHelp{Flag: s.Name, Env: s.Env, Default: s.Default, Help: s.Help, Secret: s.Secret,
			Database: s.Env == config.DatabaseEnv, Key: s.Env == instkey.Env || s.Env == instkey.EnvFile})
	}
	return out
}

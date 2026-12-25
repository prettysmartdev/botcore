package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// Config is the resolved configuration.
type Config = config.Config

// ResolveConfig reads the settings from flags and the environment.
func ResolveConfig(args []string, getenv func(string) string) (Config, []string, error) {
	return config.Resolve(args, getenv)
}

// CheckEnviron refuses an environment, in the form of os.Environ, with a
// BOTCORE_ variable that is no setting, or a setting that is empty.
func CheckEnviron(environ []string) error { return config.CheckEnviron(environ) }

// What is wrong when botcore can't start, for errors.Is.
var (
	// ErrNotMigrated: botcore's tables are not there, or older than this build.
	ErrNotMigrated = schema.ErrNotMigrated
	// ErrSchemaTooNew: botcore's tables are newer than this build.
	ErrSchemaTooNew = schema.ErrNewer
	// ErrOldLayout: botcore's tables are from before its first release.
	ErrOldLayout = schema.ErrOldLayout
	// ErrUnreachable: the database could not be reached or opened.
	ErrUnreachable = database.ErrUnreachable
	// ErrConfig: a setting or an option is wrong.
	ErrConfig = config.ErrInvalid
)

// SchemaError has the version of the tables that ErrNotMigrated, ErrSchemaTooNew
// and ErrOldLayout are about.
type SchemaError = schema.VersionError

// App is one botcore instance without a frontend: the operations, the
// access check and the engine behind them.
type App struct {
	Commands *Commands
	Access   *Access
	eng      *engine.Engine
	bridges  *bridges
	log      *slog.Logger
	end      context.CancelFunc // of what goes on beside the calls
	db       *database.Database // nil if the caller opened the store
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
}

// NewApp checks the configuration and connects the parts on a store.
func NewApp(st store.Store, cfg Config, o AppOptions) (*App, error) {
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	life, end := context.WithCancel(context.Background())
	made := false
	defer func() {
		if !made {
			end()
		}
	}()
	o.Logger = watchOutages(life, st, o.Logger)
	access := NewAccess(st, cfg.Token, o.Logger)
	access.limits = cfg.Limits.OrDefault()
	access.life = life
	if o.TokenTTL > 0 {
		access.ttl = o.TokenTTL
	}
	ids, err := identities(o.Bridges)
	if err != nil {
		return nil, err
	}
	st.SetLimits(cfg.MaxQueued)
	tuning := config.Tuned()
	eng, err := engine.New(st, engine.Options{
		LeaseTTL: cfg.LeaseTTL, SweepInterval: cfg.SweepInterval, Workers: cfg.Workers,
		MaxAttempts: cfg.MaxAttempts, Tree: cfg.Tree, AskHoldLimit: cfg.AskHoldLimit,
		DeletionRedelivery: cfg.DeletionRedelivery, Queue: o.Queue, Outbox: outboxTargets(o.Bridges),
		OutboxRedelivery: cfg.OutboxRedelivery, Bus: cfg.Bus, PollInterval: cfg.PollInterval,
		CatchUps: cfg.CatchUps, TenantCatchUps: cfg.TenantCatchUps, Tuning: tuning, Logger: o.Logger,
	})
	if err != nil {
		return nil, err
	}
	cmds, err := New(st, eng, Options{MaxQueued: cfg.MaxQueued, MaxTenant: cfg.MaxTenantTurns, PageSize: tuning.EventPage, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	in := &bridges{cmds: cmds, all: o.Bridges, ids: ids, retry: tuning.BridgeRetry, log: o.Logger}
	made = true
	return &App{Commands: cmds, Access: access, eng: eng, bridges: in, log: o.Logger, end: end}, nil
}

// OpenApp opens the configured database and connects an App to it. It
// refuses a schema version it doesn't know. The caller closes the App.
func OpenApp(ctx context.Context, cfg Config, o AppOptions) (*App, error) {
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return nil, err
	}
	app, err := NewApp(db.Store, cfg, o)
	if err != nil {
		db.Close()
		return nil, config.Invalid(err) // it only checks and connects the parts
	}
	app.db = db
	if cfg.Token != "" {
		app.log.Warn("BOTCORE_TOKEN is set: a token that may do everything, and that nobody can revoke; for more than a trial, use \"botcore token create\" and unset it")
	}
	return app, nil
}

func openDatabase(ctx context.Context, cfg Config) (*database.Database, error) {
	if err := checkDatabase(cfg); err != nil {
		return nil, err
	}
	db, err := database.Open(ctx, cfg.DatabaseURL, database.Options{IdleTimeout: cfg.DBIdleTimeout, LockTimeout: cfg.DBLockTimeout})
	return db, withFix(err)
}

// withFix adds to a VersionError what to do about it.
func withFix(err error) error {
	var version *schema.VersionError
	if !errors.As(err, &version) {
		return err
	}
	return fmt.Errorf("%w; %s", err, versionFix(version))
}

// versionFix is what to do about tables of another version. If they are newer, or
// from before the first release, "botcore migrate" alone would only fail.
func versionFix(e *schema.VersionError) string {
	switch {
	case errors.Is(e, schema.ErrNewer):
		return "use a botcore that is at least as new as the one that migrated the database, because a schema never goes back"
	case errors.Is(e, schema.ErrOldLayout):
		return "use a new, empty database or Postgres schema, or drop botcore's tables and run \"botcore migrate\""
	}
	return "run \"botcore migrate\" with this version of botcore, or server.Migrate in a program that embeds it"
}

// Close closes the database that OpenApp opened. No operation may be
// running, and Run has to have returned if it was called.
func (a *App) Close() {
	a.end()
	if a.db != nil {
		a.db.Close()
	}
}

// Run works until ctx ends. After that, nothing goes on in the background.
func (a *App) Run(ctx context.Context) error {
	defer a.end()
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

// checkDatabase refuses a configuration that names no database.
func checkDatabase(cfg Config) error {
	if cfg.DatabaseURL == "" {
		return config.Invalid(errors.New("no database: set BOTCORE_DATABASE_URL to a Postgres URL, or to a SQLite file such as sqlite:botcore.db"))
	}
	return nil
}

// Migrate brings botcore's own tables to this version, and says to out what it
// did.
func Migrate(ctx context.Context, cfg Config, out io.Writer) error {
	if err := checkDatabase(cfg); err != nil {
		return err
	}
	applied, err := database.Migrate(ctx, cfg.DatabaseURL)
	if err != nil {
		return withFix(err)
	}
	switch n := len(applied); n {
	case 0:
		fmt.Fprintf(out, "nothing to do: the schema was already at version %d\n", schema.Version)
	case 1:
		fmt.Fprintf(out, "applied version %d; the schema is now at version %d\n", applied[0], schema.Version)
	default:
		fmt.Fprintf(out, "applied versions %d to %d; the schema is now at version %d\n", applied[0], applied[n-1], schema.Version)
	}
	return nil
}

// RaiseGeneration makes every cursor that readers have an old one. It works on
// the database itself, whether instances run or not.
func RaiseGeneration(ctx context.Context, cfg Config, out io.Writer) error {
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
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
	// Group says that this is no command by itself. It is the first word of
	// those that follow it.
	Group bool
}

// Catalogue is the single source of CLI commands and their help.
func Catalogue() []CLICommand {
	return []CLICommand{
		{Name: "serve", Flags: true, Help: "run an instance"},
		{Name: "migrate", Help: "bring botcore's own tables to this version"},
		{Name: "token", Group: true, Help: "create, list and revoke service, runner and admin tokens"},
		{Name: "token create", Takes: "service --scope TENANT[/TIER...] --verbs read,write,decide | " +
			"runner --runtime NAME... --tenant NAME... [--spawn NAME...] | admin  [--name TEXT] [--json]",
			Help: "create a token and print it, once; --runtime, --tenant and --spawn can be repeated, and --spawn names other runtimes that the runner's turns may start children on"},
		{Name: "token list", Takes: "[--json]", Help: "list the tokens, also the revoked ones"},
		{Name: "token revoke", Takes: "ID [--json]", Help: "end a token; every instance refuses it within 5 seconds"},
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
}

// Settings lists every setting for the CLI's help.
func Settings() []SettingHelp {
	var out []SettingHelp
	for _, s := range config.Settings() {
		out = append(out, SettingHelp{Flag: s.Name, Env: s.Env, Default: s.Default, Help: s.Help, Secret: s.Secret,
			Database: s.Env == config.DatabaseEnv})
	}
	return out
}

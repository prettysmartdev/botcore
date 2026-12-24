package command

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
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
	// ErrUnreachable: the database could not be reached or opened.
	ErrUnreachable = database.ErrUnreachable
	// ErrConfig: a setting or an option is wrong.
	ErrConfig = config.ErrInvalid
)

// SchemaError has the version of the tables that ErrNotMigrated and
// ErrSchemaTooNew are about.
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
	eng, err := engine.New(st, engine.Options{
		LeaseTTL: cfg.LeaseTTL, SweepInterval: cfg.SweepInterval, Workers: cfg.Workers,
		MaxAttempts: cfg.MaxAttempts, Tree: cfg.Tree, AskHoldLimit: cfg.AskHoldLimit,
		DeletionRedelivery: cfg.DeletionRedelivery, Queue: o.Queue, Outbox: outboxTargets(o.Bridges),
		OutboxRedelivery: cfg.OutboxRedelivery, Bus: cfg.Bus, PollInterval: cfg.PollInterval,
		CatchUps: cfg.CatchUps, TenantCatchUps: cfg.TenantCatchUps, Logger: o.Logger,
	})
	if err != nil {
		return nil, err
	}
	cmds, err := New(st, eng, Options{MaxQueued: cfg.MaxQueued, MaxTenant: cfg.MaxTenantTurns, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	in := &bridges{cmds: cmds, all: o.Bridges, ids: ids, retry: cfg.SweepInterval, log: o.Logger}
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

// versionFix is what to do about tables of another version. If they are newer,
// "botcore migrate" of this build would only fail.
func versionFix(e *schema.VersionError) string {
	if errors.Is(e, schema.ErrNewer) {
		return "use a botcore that is at least as new as the one that migrated the database, because a schema never goes back"
	}
	return "run \"botcore migrate\" with this version of botcore, or server.Migrate in a program that embeds it"
}

// Close closes the database that OpenApp opened. No operation may be
// running.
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

// Frontend builds the HTTP handler that serve listens with. The entry
// point passes it in, because a frontend sits above this layer.
type Frontend func(*Commands, *Access) http.Handler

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

// stopTimeout is how long open calls have to end when an instance stops.
const stopTimeout = 3 * time.Second

// warnWithoutToken says that nobody will get in, if that is so. Without it, all
// that shows is that every caller is refused.
func (a *App) warnWithoutToken(ctx context.Context, cfg Config) {
	if cfg.Token != "" {
		return
	}
	all, err := a.Access.st.Tokens(ctx)
	if err != nil || slices.ContainsFunc(all, func(t model.Token) bool { return t.RevokedAt.IsZero() }) {
		return
	}
	a.log.Warn("there is no token, so every call is refused; create one with \"botcore token create\"")
}

// Serve runs an instance until ctx ends.
func Serve(ctx context.Context, cfg Config, fe Frontend, log *slog.Logger) error {
	// HTTP/1.1 and HTTP/2 on one port: with TLS if there is a certificate, else
	// without, for a proxy in front that ends it.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	serve := (*http.Server).Serve
	var secure *tls.Config
	if cfg.TLSCert != "" {
		pair, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			return config.Invalid(fmt.Errorf("can't use the certificate %s with the key %s: %w", cfg.TLSCert, cfg.TLSKey, err))
		}
		secure = &tls.Config{Certificates: []tls.Certificate{pair}}
		protocols.SetHTTP2(true)
		serve = func(s *http.Server, ln net.Listener) error { return s.ServeTLS(ln, "", "") }
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	app, err := OpenApp(ctx, cfg, AppOptions{Logger: log})
	if err != nil {
		return err
	}
	defer app.Close()
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("can't listen on %s: %w", cfg.Listen, err)
	}
	srv := &http.Server{Handler: fe(app.Commands, app.Access), Protocols: protocols, TLSConfig: secure,
		// The frontend limits the body. There is no ReadTimeout, because it would
		// end the streams too.
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 3 * time.Minute, MaxHeaderBytes: app.Access.Limits().Header,
		// Notice a runner whose host vanished without closing its stream.
		HTTP2:       &http.HTTP2Config{SendPingTimeout: 15 * time.Second, PingTimeout: 15 * time.Second},
		BaseContext: func(net.Listener) context.Context { return ctx }}
	app.warnWithoutToken(ctx, cfg)
	log.Info("botcore is serving", "listen", ln.Addr().String(), "tls", secure != nil)

	errs := make(chan error, 2)
	go func() { errs <- app.Run(ctx) }()
	go func() {
		if err := serve(srv, ln); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
			return
		}
		errs <- nil
	}()
	select {
	case err = <-errs:
	case <-ctx.Done():
	}
	log.Info("botcore is stopping", "at_most", stopTimeout)
	defer func(began time.Time) {
		log.Info("botcore has stopped", "after", time.Since(began).Round(time.Millisecond))
	}(time.Now())
	// Streams end with the base context; give open calls a moment.
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), stopTimeout)
	defer cancel()
	_ = srv.Shutdown(stop)
	return err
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

package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// Config is the resolved configuration.
type Config = config.Config

// ResolveConfig reads the settings from flags and the environment.
func ResolveConfig(args []string, getenv func(string) string) (Config, []string, error) {
	return config.Resolve(args, getenv)
}

// App is one botcore instance without a frontend: the operations, the
// access check and the engine behind them.
type App struct {
	Commands *Commands
	Access   *Access
	eng      *engine.Engine
}

// AppOptions adjust an App. They are for drivers and tests.
type AppOptions struct {
	// Queue replaces the built-in queue, which it is given.
	Queue  func(builtin driver.Queue) driver.Queue
	Logger *slog.Logger
}

// NewApp checks the configuration and connects the parts on a store.
func NewApp(st store.Store, cfg Config, o AppOptions) (*App, error) {
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	access, err := NewAccess(cfg.Token)
	if err != nil {
		return nil, err
	}
	eng, err := engine.New(st, engine.Options{
		LeaseTTL: cfg.LeaseTTL, SweepInterval: cfg.SweepInterval, Workers: cfg.Workers,
		MaxAttempts: cfg.MaxAttempts, Tree: cfg.Tree, AskHoldLimit: cfg.AskHoldLimit,
		DeletionRedelivery: cfg.DeletionRedelivery, Queue: o.Queue, Logger: o.Logger,
	})
	if err != nil {
		return nil, err
	}
	cmds, err := New(st, eng, Options{MaxQueued: cfg.MaxQueued, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	return &App{Commands: cmds, Access: access, eng: eng}, nil
}

// Run works until ctx ends.
func (a *App) Run(ctx context.Context) error { return a.eng.Run(ctx) }

// Frontend builds the HTTP handler that serve listens with. The entry
// point passes it in, because a frontend sits above this layer.
type Frontend func(*Commands, *Access) http.Handler

func openPool(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("no database: set BOTCORE_DATABASE_URL to a Postgres URL")
	}
	if !strings.HasPrefix(cfg.DatabaseURL, "postgres://") && !strings.HasPrefix(cfg.DatabaseURL, "postgresql://") {
		return nil, fmt.Errorf("BOTCORE_DATABASE_URL must be a Postgres URL; this version has no other store")
	}
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("the database URL is not usable: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("can't reach the database: %w", err)
	}
	return pool, nil
}

// Migrate brings botcore's own tables to this version.
func Migrate(ctx context.Context, cfg Config, out io.Writer) error {
	pool, err := openPool(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := schema.Migrate(ctx, pool); err != nil {
		return err
	}
	fmt.Fprintf(out, "schema is at version %d\n", schema.Version)
	return nil
}

// Serve runs an instance until ctx ends. It refuses a schema version it
// doesn't know.
func Serve(ctx context.Context, cfg Config, fe Frontend, log *slog.Logger) error {
	pool, err := openPool(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := schema.Check(ctx, pool); err != nil {
		return fmt.Errorf("%w; run \"botcore migrate\" with this version of botcore", err)
	}
	app, err := NewApp(postgres.New(pool), cfg, AppOptions{Logger: log})
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("can't listen on %s: %w", cfg.Listen, err)
	}
	// HTTP/1.1 and HTTP/2 without TLS on one port. TLS ends at a proxy in
	// front, or is added here later.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{Handler: fe(app.Commands, app.Access), Protocols: protocols,
		ReadHeaderTimeout: 10 * time.Second,
		// Notice a runner whose host vanished without closing its stream.
		HTTP2:       &http.HTTP2Config{SendPingTimeout: 15 * time.Second, PingTimeout: 15 * time.Second},
		BaseContext: func(net.Listener) context.Context { return ctx }}
	log.Info("botcore is serving", "listen", ln.Addr().String())

	errs := make(chan error, 2)
	go func() { errs <- app.Run(ctx) }()
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
			return
		}
		errs <- nil
	}()
	select {
	case err = <-errs:
	case <-ctx.Done():
	}
	// Streams end with the base context; give open calls a moment.
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(stop)
	return err
}

// CLICommand is one command of the botcore binary.
type CLICommand struct {
	Name string
	Help string
}

// Catalogue is the single source of CLI commands and their help.
func Catalogue() []CLICommand {
	return []CLICommand{
		{Name: "serve", Help: "run an instance"},
		{Name: "migrate", Help: "bring botcore's own tables to this version"},
	}
}

// SettingHelp describes one setting for the CLI's help.
type SettingHelp struct {
	Flag, Env, Default, Help string
	Secret                   bool
}

// Settings lists every setting for the CLI's help.
func Settings() []SettingHelp {
	var out []SettingHelp
	for _, s := range config.Settings() {
		out = append(out, SettingHelp{Flag: s.Name, Env: s.Env, Default: s.Default, Help: s.Help, Secret: s.Secret})
	}
	return out
}

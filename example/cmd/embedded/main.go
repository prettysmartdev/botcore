// The example as one binary: botcore, its SQLite file, the runner and the app
// are one process, and talk to each other in memory. The app takes orders from
// the terminal. Kill the process in the middle of one and start it again: the
// order's turn goes on where it was, and "follow" shows it.
//
// It takes the settings of "botcore serve" from the environment. The database
// is botcore.db unless BOTCORE_DATABASE_URL names another. If BOTCORE_LISTEN is
// set, runners and clients in other processes can connect there too, with the
// token in BOTCORE_TOKEN. The model and the payment service are fakes inside the
// process, unless EXAMPLE_SERVICES_URL says where they are.
//
// Every botcore needs an installation key. If the settings name none, the first
// start makes one next to the SQLite file, as botcore.db.key.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/prettysmartdev/botcore/example/agent"
	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/installation"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, log); err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, log *slog.Logger) error {
	if err := server.CheckEnviron(os.Environ()); err != nil {
		return err
	}
	opts := server.Options{
		DatabaseURL: cmp.Or(os.Getenv("BOTCORE_DATABASE_URL"), "sqlite:botcore.db"),
		Getenv:      os.Getenv,
		Logger:      log,
	}
	if file, ok := strings.CutPrefix(opts.DatabaseURL, "sqlite:"); ok &&
		os.Getenv("BOTCORE_INSTALLATION_KEY") == "" && os.Getenv("BOTCORE_INSTALLATION_KEY_FILE") == "" {
		key, err := installationKey(file + ".key")
		if err != nil {
			return err
		}
		opts.InstallationKey = key
	}
	if err := server.Migrate(ctx, opts); err != nil {
		return err
	}
	botcore, err := server.New(ctx, opts)
	if err != nil {
		return err
	}

	// botcore runs until the runner has stopped, because the runner gives its
	// threads back when it stops. If botcore fails, the runner stops too.
	ctx, stopRunner := context.WithCancel(ctx)
	defer stopRunner()
	serving, stopServing := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- botcore.Run(serving); stopRunner() }()

	err = work(ctx, botcore.Handler(), log)
	stopServing()
	return cmp.Or(err, <-served)
}

// installationKey reads the key of this installation from a file, which it makes at the
// first start. That is enough for an example. A real program gets its key from a store
// for secrets, and keeps it out of the backups of the database.
func installationKey(file string) (installation.Key, error) {
	text, err := os.ReadFile(file)
	if err == nil {
		key, err := installation.ParseKey(string(text))
		if err != nil {
			return key, fmt.Errorf("%s: %w", file, err)
		}
		return key, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return installation.Key{}, err
	}
	// The file gets its name once the key is stored whole, in case this process is killed.
	f, err := os.CreateTemp(filepath.Dir(file), filepath.Base(file)+".*") // with mode 0600
	if err != nil {
		return installation.Key{}, err
	}
	defer os.Remove(f.Name())
	key := installation.NewKey()
	_, err = f.WriteString(key.Reveal() + "\n")
	err = cmp.Or(err, f.Sync(), f.Close())
	if err == nil {
		err = os.Rename(f.Name(), file)
	}
	return key, err
}

// work runs the runner and the app until ctx ends.
func work(ctx context.Context, botcore http.Handler, log *slog.Logger) error {
	if addr := os.Getenv("BOTCORE_LISTEN"); addr != "" {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("can't listen on %s: %w", addr, err)
		}
		defer ln.Close()
		go func() { _ = http.Serve(ln, botcore) }()
		log.Info("runners and clients can connect", "listen", ln.Addr().String())
	}
	svc := fakes.Local()
	if url := os.Getenv("EXAMPLE_SERVICES_URL"); url != "" {
		svc = &fakes.Client{URL: url}
	}
	hooks := agent.CrashHooks(os.Getenv, log)

	go takeOrders(ctx, client.New(client.Config{Handler: botcore}), os.Stdin, os.Stdout)
	return runtime.Run(ctx, runtime.Config{
		Handler:  botcore,
		Runtimes: []runtime.Runtime{agent.Order(svc, hooks), agent.Check(svc, hooks)},
		Logger:   log,
	})
}

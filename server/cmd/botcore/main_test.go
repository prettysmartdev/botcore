package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

// The binary listens where it is told to, and stops the way an instance does.
func TestServe(t *testing.T) {
	cfg, _, err := config.Resolve([]string{"--listen=127.0.0.1:0"}, func(k string) string {
		return map[string]string{"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	if err := serve(t.Context(), cfg, slog.New(slog.DiscardHandler)); !errors.Is(err, command.ErrNotMigrated) {
		t.Errorf("before migrate: %v", err)
	}
	if err := command.Migrate(t.Context(), cfg, io.Discard); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	var out bytes.Buffer
	stopping := stopAt{&out, "botcore is serving", stop}
	if err := serve(ctx, cfg, slog.New(slog.NewTextHandler(stopping, nil))); err != nil {
		t.Error(err)
	}
	for _, want := range []string{"listen=127.0.0.1:", "botcore is stopping", "botcore has stopped"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the log has no %q:\n%s", want, &out)
		}
	}
}

// TestMain is the binary itself for a test that needs it as a process.
func TestMain(m *testing.M) {
	if os.Getenv("BOTCORE_TEST_AS_BINARY") != "" {
		main()
	}
	if dir := os.Getenv("BOTCORE_TEST_AS_STARTER"); dir != "" {
		starter(dir)
		return
	}
	os.Exit(m.Run())
}

// Without a terminal, such as in a pipe, there is nothing to show a view on.
func TestTUIWithoutATerminal(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "tui", "--url", "http://127.0.0.1:1")
	cmd.Env = append(os.Environ(), "BOTCORE_TEST_AS_BINARY=1", "BOTCORE_TOKEN=some-token", "TERM=xterm")
	var out, log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &log
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || out.Len() > 0 || !strings.Contains(log.String(), "terminal") || !strings.Contains(log.String(), "Fix: ") {
		t.Errorf("%v, stdout %q, stderr %q", err, &out, &log)
	}
}

// serve is what "botcore serve" does with an instance.
func serve(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	i, err := new(binary).open(ctx, cfg, log)
	if err != nil {
		return err
	}
	return i.Run(ctx)
}

// stopAt is a log that stops the program at a line. A logger writes one line at a
// time.
type stopAt struct {
	io.Writer
	text string
	stop func()
}

func (s stopAt) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(s.text)) {
		s.stop()
	}
	return s.Writer.Write(p)
}

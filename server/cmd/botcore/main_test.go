package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

// The binary listens where it is told to, and stops the way an instance does.
func TestServe(t *testing.T) {
	cfg, _, err := command.ResolveConfig([]string{"--listen=127.0.0.1:0"}, func(k string) string {
		return map[string]string{"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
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

// serve is what "botcore serve" does with an instance.
func serve(ctx context.Context, cfg command.Config, log *slog.Logger) error {
	i, err := open(ctx, cfg, log)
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

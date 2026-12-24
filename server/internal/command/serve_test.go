package command

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

// Migrate and Serve do the same on both databases. Package database tests
// that; this is their own part.
func TestMigrateAndServe(t *testing.T) {
	cfg, _, err := ResolveConfig([]string{"--listen=127.0.0.1:0"}, func(k string) string {
		return map[string]string{"BOTCORE_TOKEN": testToken,
			"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	served := false
	serve := func() error {
		return Serve(ctx, cfg, func(*Commands, *Access) http.Handler {
			served = true
			stop()
			return http.NotFoundHandler()
		}, slog.New(slog.DiscardHandler))
	}
	if err := serve(); err == nil || served || !strings.Contains(err.Error(), "botcore migrate") {
		t.Fatalf("serve before migrate: %v; want an error that says what to run", err)
	}
	var out bytes.Buffer
	if err := Migrate(ctx, cfg, &out); err != nil || !strings.Contains(out.String(), "version") {
		t.Fatalf("migrate: %v, and it printed %q", err, out.String())
	}
	if err := serve(); err != nil || !served {
		t.Fatalf("serve: %v", err)
	}
}

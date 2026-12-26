package command

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

// output is a log that a test reads while it is written.
type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

func (o *output) log() *slog.Logger { return slog.New(slog.NewTextHandler(o, nil)) }

// await waits until the log has text, and returns all of it.
func (o *output) await(t *testing.T, text string) string {
	t.Helper()
	defer func() {
		if t.Failed() {
			t.Logf("the log is\n%s", o)
		}
	}()
	await.Until(t, fmt.Sprintf("%q in the log", text), func() bool { return strings.Contains(o.String(), text) })
	return o.String()
}

// A token in the database is enough, but not one that was revoked.
func TestClosed(t *testing.T) {
	r := newAccessRig(t)
	if r.app.Access.Closed(t.Context()) {
		t.Error("closed with a token in the environment")
	}
	a := newAccess(r.st, "", slog.New(slog.DiscardHandler))
	if !a.Closed(t.Context()) {
		t.Error("open without any token")
	}
	id, _ := r.create(NewToken{Kind: "admin"})
	if a.Closed(t.Context()) {
		t.Error("closed though there is a token")
	}
	if _, e := r.tok.Revoke(t.Context(), Local(), id); e != nil {
		t.Fatal(e)
	}
	if !a.Closed(t.Context()) {
		t.Error("open with only a revoked token")
	}
}

func TestRunnersAreLogged(t *testing.T) {
	r := newAccessRig(t)
	out := &output{}
	r.app.Commands.log = out.log()
	id, token := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	_, done := r.work(r.identify(token), "r1", 3, "agent")
	log := out.await(t, "a runner has connected")
	for _, want := range []string{"runner=r1", "token=" + id, "runtimes=[agent]", "tenants=[acme]", "max_turns=3"} {
		if !strings.Contains(log, want) {
			t.Errorf("the line doesn't have %q: %s", want, log)
		}
	}
	if _, e := r.tok.Revoke(t.Context(), Local(), id); e != nil {
		t.Fatal(e)
	}
	<-done
	log = out.await(t, "a runner has left")
	if !strings.Contains(log, `why="the token was revoked"`) || strings.Contains(log, token) {
		t.Errorf("the log is\n%s", log)
	}
}

// A raise that can't get the lock says that it did nothing and what to do.
func TestRaiseThatCannotLock(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `LOCK TABLE events IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{DatabaseURL: db.URL, DBLockTimeout: time.Second}
	err = RaiseGeneration(t.Context(), cfg, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "nothing was changed") || !strings.Contains(err.Error(), "run it again") {
		t.Errorf("%v; want it to say that nothing was changed and to run it again", err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := RaiseGeneration(t.Context(), cfg, io.Discard); err != nil {
		t.Errorf("once the lock is free: %v", err)
	}
}

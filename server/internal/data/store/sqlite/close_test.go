package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// endsAt is a context that ends when it has been asked for its end so many
// times. So a call can be ended at each point where it looks.
type endsAt struct {
	context.Context
	end  context.CancelFunc
	left atomic.Int64
}

func newEndsAt(ctx context.Context, looks int) *endsAt {
	c := &endsAt{}
	c.Context, c.end = context.WithCancel(ctx)
	c.left.Store(int64(looks))
	return c
}

func (c *endsAt) look() {
	if c.left.Add(-1) == 0 {
		c.end()
	}
}

func (c *endsAt) Done() <-chan struct{} { c.look(); return c.Context.Done() }
func (c *endsAt) Err() error            { c.look(); return c.Context.Err() }

// eachEnd runs call with contexts that end at one point after the other, until
// there is no such point left in it.
func eachEnd(t *testing.T, call func(context.Context)) {
	t.Helper()
	for looks := 1; ; looks++ {
		ctx := newEndsAt(t.Context(), looks)
		call(ctx)
		ended := ctx.Context.Err() != nil
		ctx.end()
		if !ended {
			if looks < 3 {
				t.Fatalf("the call looked %d times whether it has to end; this test needs more", looks-1)
			}
			return
		}
	}
}

// When a call has returned, it uses no connection any more, wherever its context
// ended. Else the file can't close after the last call.
func TestCallsThatEndLeaveNoConnection(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "x.db"), time.Second)
	for name, c := range map[string]struct {
		call func(context.Context) error
		db   *sql.DB
	}{
		"Ready":      {func(ctx context.Context) error { _, err := s.Ready(ctx, nil, nil, 10, 10); return err }, s.read},
		"Token":      {func(ctx context.Context) error { _, err := s.Token(ctx, "x"); return err }, s.read},
		"GoodTokens": {func(ctx context.Context) error { _, err := s.GoodTokens(ctx, []string{"x"}); return err }, s.read},
		"TextSteps": {func(ctx context.Context) error {
			_, err := s.TextSteps(ctx, []store.TextKey{{Lease: model.Lease{Thread: "t", Owner: "o"}, Turn: "u", Step: "k"}})
			return err
		}, s.read},
		"Decisions": {func(ctx context.Context) error { _, err := s.Decisions(ctx, []string{"x"}); return err }, s.read},
		"MoveInbox": {func(ctx context.Context) error { _, err := s.MoveInbox(ctx, "x", 1); return err }, s.write},
		"CreateThread": {func(ctx context.Context) error {
			_, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
			return err
		}, s.write},
		"MigrateSQLite": {func(ctx context.Context) error { _, err := schema.MigrateSQLite(ctx, s.DB()); return err }, s.write},
	} {
		t.Run(name, func(t *testing.T) {
			for range 5 {
				eachEnd(t, func(ctx context.Context) {
					err := c.call(ctx)
					if n := c.db.Stats().InUse; n > 0 {
						t.Fatalf("it returned %v and still has a connection", err)
					}
				})
			}
		})
	}
}

// SQLite removes its two other files when the last connection closes. If one can't
// close, Close says so.
func TestClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	s := openTest(t, path, time.Second)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, more := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(path + more); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("Close left %s: %v", more, err)
		}
	}

	s = openTest(t, path, time.Second)
	c, err := s.read.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err == nil || !strings.Contains(err.Error(), "still in use: 1") {
		t.Errorf("Close with a connection in use: %v; want an error that says so", err)
	}
	if err := c.Close(); err != nil {
		t.Error(err)
	}
}

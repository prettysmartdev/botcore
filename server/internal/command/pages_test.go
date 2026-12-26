package command

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func sealed(t *testing.T, c *Commands, p pagePlace) string {
	t.Helper()
	token, e := c.pageToken(t.Context(), p)
	if e != nil {
		t.Fatal(e)
	}
	return token
}

// Only what this installation has given out is a page token, and it says nothing to
// the caller.
func TestPageTokensAreSealed(t *testing.T) {
	r := newAccessRig(t)
	c := r.app.Commands
	id := r.identify(testToken, "read;acme/eng")
	thread := r.thread("agent", "acme", "eng")
	r.thread("agent", "acme", "eng")
	page, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, "")
	if e != nil || page.Next == "" {
		t.Fatal(page, e)
	}
	bad := notAPage()
	refused := func(what, token string) {
		t.Helper()
		if _, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, token); e == nil || *e != *bad {
			t.Errorf("%s: %v; want %v", what, e, bad)
		}
		if _, e := c.ListTurns(t.Context(), id, thread, 1, token); e == nil || *e != *bad {
			t.Errorf("%s, for turns: %v; want %v", what, e, bad)
		}
		if _, e := c.ListRunners(t.Context(), Local(), 1, token); e == nil || *e != *bad {
			t.Errorf("%s, for runners: %v; want %v", what, e, bad)
		}
	}
	raw, err := base.DecodeString(page.Next)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"acme", thread[:8], `"of"`} {
		if bytes.Contains(raw, []byte(s)) {
			t.Errorf("the token has the text %s", s)
		}
	}
	for i := range len(raw) * 8 {
		other := bytes.Clone(raw)
		other[i/8] ^= 1 << (i % 8)
		if _, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, base.EncodeToString(other)); e == nil || *e != *bad {
			t.Fatalf("with bit %d changed: %v", i, e)
		}
	}
	refused("a part of one", page.Next[:len(page.Next)-4])
	refused("a short text", "abcd")
	place := pagePlace{Of: listOf("threads", model.Scope{"acme", "eng"}, "", model.ThreadStatus(""), ""), Key: []byte("acme/eng/"), ID: thread}
	plain, err := json.Marshal(place)
	if err != nil {
		t.Fatal(err)
	}
	refused("one that the caller made up", base64.RawURLEncoding.EncodeToString(plain))
	refused("one of another installation", sealed(t, newAccessRig(t).app.Commands, place))
	if a, b := sealed(t, c, place), sealed(t, c, place); a == b {
		t.Error("two tokens for one place are the same")
	}

	// Any other instance on the database takes it.
	again, err := NewApp(r.db.Store, r.cfg(t), AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if next, e := again.Commands.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, page.Next); e != nil || len(next.Threads) != 1 || next.Threads[0].ID == page.Threads[0].ID {
		t.Errorf("at another instance the next page is %+v, %v", next, e)
	}
}

func (r *accessRig) cfg(t *testing.T) config.Config {
	t.Helper()
	cfg, _, err := config.Resolve(nil, func(k string) string { return map[string]string{"BOTCORE_TOKEN": testToken}[k] })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// Where a list ends says whether a thousand threads follow a place. A caller who
// could choose the place would find the ids of threads outside of the grant.
func TestNobodyChoosesThePlace(t *testing.T) {
	r := newAccessRig(t)
	c := r.app.Commands
	outside := r.thread("agent", "acme", "sales")
	numbers, column := "WITH RECURSIVE g (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g WHERE i < 1200)", "printf('%08x', i * 3571) || '-0000-4000-8000-000000000000'"
	if r.db.Pool() != nil {
		numbers, column = "WITH g (i) AS (SELECT generate_series(1, 1200))", "(lpad(to_hex(i * 3571), 8, '0') || '-0000-4000-8000-000000000000')::uuid"
	}
	r.db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, created_at)
		`+numbers+` SELECT `+column+`, `+column+`, tenant, scope, runtime, labels, created_at FROM g, threads WHERE threads.id = $1`, outside)
	r.db.Exec(t, `INSERT INTO turns (id, thread_id, tenant, root_id, n, key, input, status, created_at)
		SELECT id, id, tenant, root_id, 1, 'k', '[]', 'queued', created_at FROM threads`)
	id, f := r.identify(testToken, "read;acme/eng"), model.ThreadFilter{Status: model.ThreadQueued}
	first, e := c.ListThreads(t.Context(), id, f, 1, "")
	if e != nil || len(first.Threads) != 0 || first.Next == "" {
		t.Fatalf("%+v, %v; want an empty page and that more follow", first, e)
	}
	of := listOf("threads", model.Scope{"acme", "eng"}, "", f.Status, "")
	for _, at := range []string{"00000000-0000-0000-0000-000000000000", "00080000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff"} {
		raw, _ := json.Marshal(pagePlace{Of: of, Key: []byte("acme"), ID: at})
		got, e := c.ListThreads(t.Context(), id, f, 1, base64.RawURLEncoding.EncodeToString(raw))
		if code(t, "a place that the caller chose", e, CodeInvalid); got.Next != "" {
			t.Errorf("after %s it says that more follow", at)
		}
	}
	if last, e := c.ListThreads(t.Context(), id, f, 1, first.Next); e != nil || last.Next != "" {
		t.Errorf("the last page is %+v, %v", last, e)
	}
}

// A database at this version that has no key gets one, by a start and by a migration,
// and keeps it.
func TestPageKeyComesIntoBeing(t *testing.T) {
	for what, bring := range map[string]func(config.Config) error{
		"a start": func(cfg config.Config) error {
			app, err := OpenApp(t.Context(), cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
			if err == nil {
				app.Close()
			}
			return err
		},
		"a migration": func(cfg config.Config) error { return Migrate(t.Context(), cfg, io.Discard) },
	} {
		db := dbtest.Open(t)
		cfg := (&accessRig{}).cfg(t)
		cfg.DatabaseURL = db.URL
		db.Exec(t, `DROP TABLE installation`)
		var keys []string
		for range 2 {
			if err := bring(cfg); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			var key []byte
			db.Row(t, []any{&key}, `SELECT page_key FROM installation`)
			keys = append(keys, string(key))
		}
		if len(keys[0]) != 32 || keys[0] != keys[1] || strings.Count(keys[0], "\x00") > 16 {
			t.Errorf("%s: the keys have %d and %d bytes, and are the same: %v", what, len(keys[0]), len(keys[1]), keys[0] == keys[1])
		}
	}
}

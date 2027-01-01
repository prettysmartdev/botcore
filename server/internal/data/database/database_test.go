package database_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

func TestMigrateAndOpen(t *testing.T) {
	for name, empty := range map[string]func(testing.TB) *dbtest.DB{"SQLite": dbtest.SQLite, "Postgres": dbtest.Postgres} {
		t.Run(name, func(t *testing.T) {
			ctx, url := t.Context(), empty(t).URL
			var wrong *model.SchemaError
			if _, err := database.Open(ctx, url, database.Options{}); !errors.As(err, &wrong) || wrong.Found != 0 {
				t.Fatalf("opening an empty database: %v; want a SchemaError for version 0", err)
			}
			applied, err := database.Migrate(ctx, url, false)
			if n := len(applied); err != nil || n == 0 || applied[n-1] != schema.Version {
				t.Fatalf("migrating an empty database applied %v, %v; want all up to %d", applied, err, schema.Version)
			}
			if applied, err := database.Migrate(ctx, url, false); err != nil || len(applied) != 0 {
				t.Fatalf("migrating again applied %v, %v; want nothing", applied, err)
			}
			var thread string
			for range 2 { // what one stored, the next one finds
				db, err := database.Open(ctx, url, database.Options{})
				if err != nil {
					t.Fatal(err)
				}
				if thread == "" {
					th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
					if err != nil {
						t.Fatal(err)
					}
					thread = th.ID
				} else if _, err := db.Store.Peek(ctx, thread); err != nil {
					t.Fatal(err)
				}
				db.Close()
			}
		})
	}
}

func TestSQLiteFile(t *testing.T) {
	t.Chdir(t.TempDir())
	ctx := t.Context()
	abs := filepath.Join(t.TempDir(), "x.db")
	for url, file := range map[string]string{"sqlite:rel.db": "rel.db", "sqlite:" + abs: abs, "sqlite://" + abs + "2": abs + "2"} {
		var wrong *model.SchemaError
		if _, err := database.Open(ctx, url, database.Options{}); !errors.As(err, &wrong) || !strings.Contains(err.Error(), file) {
			t.Errorf("%s before it exists: %v; want a SchemaError that names the file", url, err)
		}
		if _, err := os.Stat(file); err == nil {
			t.Errorf("opening %s created the file", url)
		}
		if _, err := database.Migrate(ctx, url, false); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(file); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
}

// It says what is missing, and not only that the file can't be opened.
func TestMigrateWithoutTheDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "none")
	_, err := database.Migrate(t.Context(), "sqlite:"+filepath.Join(dir, "x.db"), false)
	if err == nil || !strings.Contains(err.Error(), "no directory "+dir) || !errors.Is(err, model.ErrUnreachable) {
		t.Errorf("got %v", err)
	}
}

// A role that may not make tables in the schema, as each new one from Postgres 15 on.
func TestMigrateWithoutTheRight(t *testing.T) {
	db := dbtest.Postgres(t)
	u, err := url.Parse(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	role := "role_" + strings.ToLower(rand.Text())
	db.Exec(t, `CREATE ROLE `+role+` LOGIN PASSWORD 'pw'`)
	schema := u.Query().Get("search_path")
	db.Exec(t, `GRANT USAGE ON SCHEMA `+schema+` TO `+role)
	defer func() {
		db.Exec(t, `REVOKE USAGE ON SCHEMA `+schema+` FROM `+role)
		db.Exec(t, `DROP ROLE `+role)
	}()
	u.User = url.UserPassword(role, "pw")
	if _, err := database.Migrate(t.Context(), u.String(), false); err == nil || !strings.Contains(err.Error(), "GRANT USAGE, CREATE") {
		t.Errorf("got %v", err)
	}
}

func TestBadURLs(t *testing.T) {
	for _, url := range []string{"", "botcore.db", "mysql://u:hunter2@h/db", "sqlite:", "sqlite://", "sqlite::memory:",
		"postgres://u:hunter2@h:none/db",
		// The password has an @ or a /, which isn't escaped.
		"postgres://u:p@hunter2@h/db", "postgres://u:p@hunter2:5@h/db", "postgres://u:p@h/hunter2@h/db", "postgres://u:p@x?hunter2@h/db", "postgres://u:p/@hunter2@h/db?sslmode=disable",
		"postgres://u:1/hunter2@h/db", "postgres://u:hunter2/1@h/db", "postgres://u:hunter2@x:5@h/db"} {
		_, err := database.Open(t.Context(), url, database.Options{})
		if err == nil {
			t.Errorf("%q was accepted", url)
			continue
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("the error shows the password: %v", err)
		}
		if _, err := database.Migrate(t.Context(), url, false); err == nil {
			t.Errorf("%q was migrated", url)
		}
	}
}

// An @ that doesn't end a password is fine in an option and if it is escaped, and so is each
// way to write a host. The context has ended, so that nothing is asked.
func TestGoodURLs(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, url := range []string{
		"postgres://u:p%40q%2Fr@127.0.0.1:1/a%40b",
		"postgres://u%40srv:p@127.0.0.1:1/db?sslmode=disable&application_name=a@b",
		"postgres://127.0.0.1:1/db?application_name=a@b&sslmode=disable",
		"postgres://127.0.0.1:1?Application.Name=a@b",
		"postgresql://u:p?#@127.0.0.1:1,127.0.0.2:1/db",
		"postgres://u:p@[::1]:1/db", "postgres://[::1]:1",
		"postgres:///db?host=/tmp/no@where", "postgres://u:p@/db?host=/tmp/no@where", "postgres://?host=/tmp/no@where", "postgres://u?host=/tmp/no@where",
	} {
		if _, err := database.Open(ctx, url, database.Options{}); err == nil || errors.Is(err, model.ErrConfig) {
			t.Errorf("%s: %v", url, err)
		}
	}
}

// A Postgres that is there but knows no such database or user is a wrong URL.
// Only one that doesn't answer may work later.
func TestWhyThereIsNoConnection(t *testing.T) {
	dbtest.Postgres(t) // or skip
	good, err := url.Parse(os.Getenv("BOTCORE_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	name, user, port, secure := *good, *good, *good, *good
	name.Path = "/botcore_no_such_database"
	user.User = url.User("botcore_no_such_user")
	secure.RawQuery = "sslmode=require"
	port.Host = net.JoinHostPort(good.Hostname(), "1")
	for what, tc := range map[string]struct {
		url  string
		want error
	}{
		"database":                 {name.String(), model.ErrConfig},
		"user":                     {user.String(), model.ErrConfig},
		"server, one without TLS,": {secure.String(), model.ErrConfig},
		"port":                     {port.String(), model.ErrUnreachable},
	} {
		_, err := database.Open(t.Context(), tc.url, database.Options{})
		if errors.Is(err, model.ErrConfig) != (tc.want == model.ErrConfig) || !errors.Is(err, tc.want) {
			t.Errorf("another %s: %v; want it to be %q", what, err, tc.want)
		}
	}
}

// A server whose TLS the URL can't accept stays like that. One that is only starting is
// asked again, also if it was tried with TLS first and has none.
func TestServersWithAnotherTLS(t *testing.T) {
	signed := httptest.NewTLSServer(nil) // for its certificate, which nobody trusts
	defer signed.Close()
	for name, tc := range map[string]struct {
		mode   string
		answer func(net.Conn)
		want   error
	}{
		"unknown certificate": {"verify-full", func(c net.Conn) {
			_, _ = c.Write([]byte("S"))
			_ = tls.Server(c, signed.TLS).Handshake()
		}, model.ErrConfig},
		"no TLS, which is needed": {"require", func(c net.Conn) { _, _ = c.Write([]byte("N")) }, model.ErrConfig},
		"no TLS, and it starts": {"prefer", func(c net.Conn) {
			_, _ = c.Write([]byte("N"))
		}, model.ErrUnreachable},
	} {
		t.Run(name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			go func() {
				for {
					c, err := l.Accept()
					if err != nil {
						return
					}
					go func() {
						defer c.Close()
						first := make([]byte, 1024)
						if n, _ := io.ReadAtLeast(c, first, 8); n == 8 { // it asks for TLS
							tc.answer(c)
							_, _ = c.Read(first)
							return
						}
						// "the database system is starting up"
						refusal := (&pgproto3.ErrorResponse{Severity: "FATAL", Code: "57P03", Message: "starting"})
						if b, err := refusal.Encode(nil); err == nil {
							_, _ = c.Write(b)
						}
					}()
				}
			}()
			_, err = database.Open(t.Context(), "postgres://u@"+l.Addr().String()+"/db?sslmode="+tc.mode, database.Options{})
			for _, kind := range []error{model.ErrUnreachable, model.ErrConfig} {
				if errors.Is(err, kind) != (kind == tc.want) {
					t.Errorf("%v; errors.Is %q is %v", err, kind, kind != tc.want)
				}
			}
		})
	}
}

// Another botcore can have made its tables since somebody looked, and may work on them.
func TestMigrateOnlyNew(t *testing.T) {
	for name, empty := range map[string]func(testing.TB) *dbtest.DB{"SQLite": dbtest.SQLite, "Postgres": dbtest.Postgres} {
		t.Run(name, func(t *testing.T) {
			db := empty(t)
			for _, want := range []int{schema.Version - model.FirstSchemaVersion + 1, 0} {
				if applied, err := database.Migrate(t.Context(), db.URL, true); err != nil || len(applied) != want {
					t.Fatalf("it applied %v, %v; want %d", applied, err, want)
				}
			}
			for _, column := range []string{"handbacks", "ran"} {
				db.Exec(t, `ALTER TABLE turns DROP COLUMN `+column)
			}
			db.Exec(t, `DELETE FROM botcore_schema WHERE version = $1`, schema.Version)
			var older *model.SchemaError
			if applied, err := database.Migrate(t.Context(), db.URL, true); !errors.As(err, &older) || older.Found != schema.Version-1 || len(applied) != 0 {
				t.Errorf("older tables: it applied %v, %v; want them refused", applied, err)
			}
			if version, _, err := database.Inspect(t.Context(), db.URL); err != nil || version != schema.Version-1 {
				t.Errorf("after that they are at version %d, %v", version, err)
			}
			if applied, err := database.Migrate(t.Context(), db.URL, false); err != nil || len(applied) != 1 {
				t.Errorf("without that limit it applied %v, %v", applied, err)
			}
		})
	}
}

// What the URL says of the pool is for a botcore that serves. A migration and a look at
// the tables come before that, and use one connection.
func TestMigrateUsesOneConnection(t *testing.T) {
	db := dbtest.Postgres(t)
	at, err := url.Parse(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	behind := at.Host
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var dialled atomic.Int32
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			dialled.Add(1)
			go func() {
				defer c.Close()
				to, err := net.Dial("tcp", behind)
				if err != nil {
					return
				}
				defer to.Close()
				go func() { _, _ = io.Copy(to, c); _ = to.Close() }()
				_, _ = io.Copy(c, to)
			}()
		}
	}()
	at.Host = l.Addr().String()
	q := at.Query()
	q.Set("sslmode", "disable") // or a second one is dialled for what the server refuses
	q.Set("pool_min_conns", "6")
	q.Set("pool_max_conns", "6")
	at.RawQuery = q.Encode()
	if _, err := database.Migrate(t.Context(), at.String(), false); err != nil {
		t.Fatal(err)
	}
	if n := dialled.Swap(0); n != 1 {
		t.Errorf("a migration opened %d connections; want 1", n)
	}
	if _, _, err := database.Inspect(t.Context(), at.String()); err != nil {
		t.Fatal(err)
	}
	if n := dialled.Load(); n != 1 {
		t.Errorf("a look at the tables opened %d connections; want 1", n)
	}
}

// A standby can be promoted while a program waits. A server that is too old
// stays so, however often it is asked.
func TestServersThatBotcoreRefuses(t *testing.T) {
	for why, want := range map[error]error{postgres.ErrStandby: model.ErrUnreachable, postgres.ErrOldServer: model.ErrConfig} {
		err := database.Refused(t.Context(), fmt.Errorf("connecting: %w", &model.FixError{Err: why, Fix: "do this"}))
		for _, kind := range []error{model.ErrUnreachable, model.ErrConfig} {
			if errors.Is(err, kind) != (kind == want) {
				t.Errorf("%v: errors.Is %q is %v", err, kind, kind != want)
			}
		}
		if !errors.Is(err, why) || !strings.HasSuffix(err.Error(), "; do this") {
			t.Errorf("%v; want it to be %q with what to do", err, why)
		}
	}
}

// The first read of a new database raises nothing, so nothing is logged.
func TestNewFileIsNoted(t *testing.T) {
	url := dbtest.SQLite(t).URL
	if _, err := database.Migrate(t.Context(), url, false); err != nil {
		t.Fatal(err)
	}
	db, err := database.Open(t.Context(), url, database.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Store.Tail(t.Context(), model.Position{}, 10); err != nil {
		t.Errorf("%v; want nothing to raise", err)
	}
}

// The setting for the size of the pool wins over the URL, which often comes from
// somebody who doesn't know how many instances there are.
func TestPoolSize(t *testing.T) {
	url := dbtest.Postgres(t).URL + "&pool_max_conns=20&pool_min_conns=9"
	if _, err := database.Migrate(t.Context(), url, false); err != nil {
		t.Fatal(err)
	}
	for size, want := range map[int]int64{0: 20, 3: 3, 30: 30} {
		db, err := database.Open(t.Context(), url, database.Options{PoolSize: size})
		if err != nil {
			t.Fatal(err)
		}
		if got := db.Pools()[0].Max; got != want {
			t.Errorf("with the setting %d the pool has %d connections at most; want %d", size, got, want)
		}
		db.Close()
	}
}

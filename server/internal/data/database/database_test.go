package database_test

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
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
			var wrong *schema.VersionError
			if _, err := database.Open(ctx, url, database.Options{}); !errors.As(err, &wrong) || wrong.Found != 0 {
				t.Fatalf("opening an empty database: %v; want a VersionError for version 0", err)
			}
			applied, err := database.Migrate(ctx, url)
			if n := len(applied); err != nil || n == 0 || applied[n-1] != schema.Version {
				t.Fatalf("migrating an empty database applied %v, %v; want all up to %d", applied, err, schema.Version)
			}
			if applied, err := database.Migrate(ctx, url); err != nil || len(applied) != 0 {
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
		var wrong *schema.VersionError
		if _, err := database.Open(ctx, url, database.Options{}); !errors.As(err, &wrong) || !strings.Contains(err.Error(), file) {
			t.Errorf("%s before it exists: %v; want a VersionError that names the file", url, err)
		}
		if _, err := os.Stat(file); err == nil {
			t.Errorf("opening %s created the file", url)
		}
		if _, err := database.Migrate(ctx, url); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(file); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
}

func TestBadURLs(t *testing.T) {
	for _, url := range []string{"", "botcore.db", "mysql://u:hunter2@h/db", "sqlite:", "sqlite://", "sqlite::memory:",
		"postgres://u:hunter2@h:none/db"} {
		_, err := database.Open(t.Context(), url, database.Options{})
		if err == nil {
			t.Errorf("%q was accepted", url)
			continue
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("the error shows the password: %v", err)
		}
		if _, err := database.Migrate(t.Context(), url); err == nil {
			t.Errorf("%q was migrated", url)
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
	name, user, port := *good, *good, *good
	name.Path = "/botcore_no_such_database"
	user.User = url.User("botcore_no_such_user")
	port.Host = net.JoinHostPort(good.Hostname(), "1")
	for what, tc := range map[string]struct {
		url  string
		want error
	}{
		"database": {name.String(), config.ErrInvalid},
		"user":     {user.String(), config.ErrInvalid},
		"port":     {port.String(), database.ErrUnreachable},
	} {
		_, err := database.Open(t.Context(), tc.url, database.Options{})
		if errors.Is(err, config.ErrInvalid) != (tc.want == config.ErrInvalid) || !errors.Is(err, tc.want) {
			t.Errorf("another %s: %v; want it to be %q", what, err, tc.want)
		}
	}
}

// A standby can be promoted while a program waits. A server that is too old
// stays so, however often it is asked.
func TestServersThatBotcoreRefuses(t *testing.T) {
	for why, want := range map[error]error{postgres.ErrStandby: database.ErrUnreachable, postgres.ErrOldServer: config.ErrInvalid} {
		err := database.Refused(t.Context(), fmt.Errorf("connecting: %w", &model.FixError{Err: why, Fix: "do this"}))
		for _, kind := range []error{database.ErrUnreachable, config.ErrInvalid} {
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
	if _, err := database.Migrate(t.Context(), url); err != nil {
		t.Fatal(err)
	}
	db, err := database.Open(t.Context(), url, database.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if p, err := db.Store.Tail(t.Context(), model.Position{}, 10); err != nil || p.Raised != "" {
		t.Errorf("raised %q, %v; want nothing to raise", p.Raised, err)
	}
}

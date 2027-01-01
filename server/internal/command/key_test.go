package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// Two instances on one database give each name the same identifier in the metrics and in
// the lists. A new thread's tenant is found by its identifier at once at the other one,
// also when several look at the same moment.
func TestIdentifiersAcrossInstances(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	here := func(c *config.Config, _ *AppOptions) { c.BusListen = "127.0.0.1:0" }
	a, b := newMetricsRig(t, db, here), newMetricsRig(t, db, here)
	of := func(r *metricsRig, name string) string {
		t.Helper()
		id := ""
		find := regexp.MustCompile(name + `=([^, ]+)`)
		await.Until(t, name+" in the metrics", func() bool {
			for series := range r.collect() {
				if at := find.FindStringSubmatch(series); at != nil && strings.HasPrefix(series, "botcore_turns_submitted_total") {
					id = at[1]
				}
			}
			return id != ""
		})
		return id
	}
	thread := a.thread(markRuntime, markTenant)
	a.submit(thread)
	b.submit(thread)
	tenant := of(a, "tenant_id")
	if other := of(b, "tenant_id"); tenant != dbtest.IDs.Tenant(markTenant) || other != tenant {
		t.Errorf("the tenant is %s at one instance and %s at the other", tenant, other)
	}
	for _, r := range []*metricsRig{a, b} {
		tenants, e := r.c.ListTenants(t.Context(), r.id, nil, 10, "")
		r.no(e)
		runtimes, e := r.c.ListRuntimes(t.Context(), r.id, nil, 10, "")
		r.no(e)
		if got := fmt.Sprint(tenants.Names, runtimes.Names); got != fmt.Sprintf("[{%s %s}] [{%s %s}]", tenant, markTenant, dbtest.IDs.Runtime(markRuntime), markRuntime) {
			t.Errorf("an instance lists %s", got)
		}
	}

	apps := []*metricsRig{a, b}
	for n := range 15 {
		name := fmt.Sprint("new-tenant-", n)
		apps[n%2].thread(markRuntime, name)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range 6 {
			wg.Go(func() {
				r := apps[(n+1+i)%2] // the other one first
				<-start
				found, e := r.c.ListTenants(t.Context(), r.id, []string{dbtest.IDs.Tenant(name)}, 10, "")
				if e != nil || len(found.Names) != 1 || found.Names[0].Name != name {
					t.Errorf("round %d: %s is behind its identifier as %v, %v", n, name, found.Names, e)
				}
			})
		}
		close(start)
		wg.Wait()
	}
}

// An instance with another key than the database's doesn't open, and the error is one
// that a program can tell. It says which settings to look at, and shows no key.
func TestWrongKeyDoesntOpen(t *testing.T) {
	db := dbtest.Open(t)
	cfg := (&accessRig{}).cfg(t)
	cfg.DatabaseURL = db.URL
	open := func(key instkey.Key) error {
		t.Helper()
		cfg.InstallationKey = key
		app, err := OpenApp(t.Context(), cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
		if err == nil {
			err = app.Close()
		}
		return err
	}
	first, other := instkey.New(), instkey.New()
	if err := open(first); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		err := open(other)
		if !errors.Is(err, ErrWrongKey) || errors.Is(err, ErrConfig) || errors.Is(err, ErrUnreachable) {
			t.Fatalf("with another key: %v; want an ErrWrongKey", err)
		}
		for _, want := range []string{instkey.EnvFile, instkey.Env, "botcore key replace"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the error doesn't name %s: %v", want, err)
			}
		}
		for _, key := range []instkey.Key{first, other} {
			if strings.Contains(err.Error(), key.Reveal()[6:20]) {
				t.Errorf("the error shows a key: %v", err)
			}
		}
	}
	if err := open(first); err != nil {
		t.Errorf("the right key after that: %v", err)
	}
	var rows int
	if db.Row(t, []any{&rows}, `SELECT count(*) FROM instances`); rows != 0 {
		t.Errorf("%d instances said that they are alive, and none ran", rows)
	}
}

// The check of the key says what is wrong with it, and never shows it.
func TestDoctorKey(t *testing.T) {
	db := dbtest.Open(t)
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	nobody := free.Addr().String()
	_ = free.Close()
	right, other := instkey.New(), instkey.New()
	file := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(file, []byte(right.Reveal()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	check := func(what, url string, env map[string]string, status, says string) {
		t.Helper()
		env["BOTCORE_DATABASE_URL"], env["BOTCORE_LISTEN"] = url, nobody
		checks, well, err := Doctor(t.Context(), DoctorOptions{Dir: t.TempDir()}, func(k string) string { return env[k] })
		if err != nil {
			t.Errorf("%s: %v", what, err)
			return
		}
		found := 0
		for _, c := range checks {
			for _, key := range []instkey.Key{right, other} {
				if text := c.Message + c.Fix; strings.Contains(text, key.Reveal()[6:20]) || strings.Contains(text, "horse") {
					t.Errorf("%s: the check %s shows the key: %+v", what, c.Name, c)
				}
			}
			if c.Name != "key" {
				continue
			}
			found++
			if c.Status != status || !strings.Contains(c.Message, says) || (c.Fix != "") != (status == CheckFailed) || status == CheckFailed && well {
				t.Errorf("%s: %+v, and all is well: %v; want %s with %q", what, c, well, status, says)
			}
		}
		if found != 1 {
			t.Errorf("%s: %d checks of the key in %+v", what, found, checks)
		}
	}
	rights := func() map[string]string { return map[string]string{instkey.EnvFile: file} }
	check("no value in the database yet", db.URL, rights(), CheckOK, "has none to compare with yet")
	var rows int
	if db.Row(t, []any{&rows}, `SELECT count(*) FROM installation`); rows != 0 {
		t.Error("the doctor stored a check value")
	}
	cfg := (&accessRig{}).cfg(t)
	cfg.DatabaseURL, cfg.InstallationKey = db.URL, right
	app, err := OpenApp(t.Context(), cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	_ = app.Close()

	check("the right one in a file", db.URL, rights(), CheckOK, "is the one that the database was set up with")
	check("the right one", db.URL, map[string]string{instkey.Env: right.Reveal()}, CheckOK, "is the one that the database was set up with")
	check("another one", db.URL, map[string]string{instkey.Env: other.Reveal()}, CheckFailed, "it is not the one that the database was set up with")
	check("none", db.URL, map[string]string{}, CheckFailed, "no installation key is set")
	check("one that is cut off", db.URL, map[string]string{instkey.Env: right.Reveal()[:40]}, CheckFailed, "not whole")
	check("a password", db.URL, map[string]string{instkey.Env: "correct horse battery staple"}, CheckFailed, "not an installation key")
	check("both", db.URL, map[string]string{instkey.Env: right.Reveal(), instkey.EnvFile: file}, CheckFailed, "set one of them")
	check("a file that isn't there", db.URL, map[string]string{instkey.EnvFile: file + "x"}, CheckFailed, "isn't there")
	check("the key in the place of the file", db.URL, map[string]string{instkey.EnvFile: right.Reveal()}, CheckFailed, "not the name of a file")

	// It is looked at also where there is no database to compare it with.
	nowhere := "sqlite:" + filepath.Join(t.TempDir(), "none.db")
	check("without a database", nowhere, rights(), CheckOK, "can't be told without the database")
	check("without a database and without a key", nowhere, map[string]string{}, CheckFailed, "no installation key is set")
	old := dbtest.SQLite(t) // without the tables
	check("without the tables", old.URL, rights(), CheckOK, "can't be told without the database")
}

// Replacing the key: not while an instance is alive, and an instance that began before
// it was replaced finds out and stops.
func TestReplaceKey(t *testing.T) {
	db := dbtest.Open(t)
	cfg := (&accessRig{}).cfg(t)
	cfg.DatabaseURL, cfg.BusListen = db.URL, "127.0.0.1:0"
	if _, err := ReplaceKey(t.Context(), config.Config{DatabaseURL: db.URL}); !errors.Is(err, ErrConfig) {
		t.Errorf("without a key: %v", err)
	}
	if err := Migrate(t.Context(), cfg, io.Discard); err != nil {
		t.Fatal(err)
	}
	app, err := OpenApp(t.Context(), cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeApp(t, app) }) // after it has stopped
	next := cfg
	next.InstallationKey = instkey.New()
	// It has compared its key and has not said yet that it is alive, so nobody can see it.
	if replaced, err := ReplaceKey(t.Context(), next); err != nil || !replaced {
		t.Fatalf("while no instance is alive: %v, %v", replaced, err)
	}
	r := &accessRig{T: t, app: app}
	r.run()
	if err := await.Get(t, "the instance to notice", app.WrongKey()); !errors.Is(err, ErrWrongKey) {
		t.Errorf("it noticed %v", err)
	}
	var rows int
	await.Until(t, "it to take back that it is alive", func() bool {
		db.Row(t, []any{&rows}, `SELECT count(*) FROM instances`)
		return rows == 0
	})
}

// An instance that could not say for a while that it is alive, as when it is cut off from
// the database, finds out that the key was replaced meanwhile, and stops.
func TestReplaceKeyBesideOneThatWasCutOff(t *testing.T) {
	t.Parallel()
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg := (&accessRig{}).cfg(t)
	cfg.DatabaseURL, cfg.BusListen, cfg.InstallationKey = db.URL, "127.0.0.1:0", instkey.New()
	app, err := OpenApp(t.Context(), cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeApp(t, app) })
	r := &accessRig{T: t, app: app}
	r.run()
	alive := func() (n int) {
		db.Row(t, []any{&n}, `SELECT count(*) FROM instances WHERE seen_at > clock_timestamp() - interval '10 seconds'`)
		return n
	}
	await.Until(t, "the instance to be alive", func() bool { return alive() == 1 })
	time.Sleep(time.Second) // it has compared its key by now

	// Its row is locked, so it can't say that it is alive.
	tx, err := db.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `SELECT FROM instances FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	next := cfg
	next.InstallationKey = instkey.New()
	await.Until(t, "nobody to see that it is alive, and the key to be replaced", func() bool {
		_, err := ReplaceKey(t.Context(), next)
		if e := (*Error)(nil); err != nil && !errors.As(err, &e) {
			t.Fatal(err)
		}
		return err == nil
	})
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-app.WrongKey():
		if !errors.Is(err, ErrWrongKey) {
			t.Errorf("it noticed %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Errorf("10 s later it still works with the old key, and %d instances are alive", alive())
	}
}

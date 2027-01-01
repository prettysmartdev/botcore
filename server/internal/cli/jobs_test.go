package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/token"
)

// Commands that a Job in Kubernetes runs say by their exit code and in a file what came
// of them.

// job runs a command with --json and --output, and returns what is in the file. The
// same has to be on stdout, besides the token of a revoke.
func job(t *testing.T, url string, want int, args ...string) map[string]any {
	t.Helper()
	file := filepath.Join(t.TempDir(), "termination-log")
	if err := os.WriteFile(file, []byte("what was there before, which is longer than any result can be"+strings.Repeat(".", 5000)), 0o600); err != nil {
		t.Fatal(err)
	}
	exit, out, errs := with(t, url, append(args, "--json", "--output", file)...)
	if exit != want {
		t.Fatalf("%q: exit %d, stdout %s, stderr %s; want %d", args, exit, out, errs, want)
	}
	line, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var got, printed map[string]any
	if err := json.Unmarshal(line, &got); err != nil || len(line) > 4096 || strings.Count(string(line), "\n") != 1 {
		t.Fatalf("%q wrote %d bytes, %q: %v", args, len(line), line, err)
	}
	if err := json.Unmarshal([]byte(out), &printed); err != nil {
		t.Fatalf("%q printed %q: %v", args, out, err)
	}
	for k, v := range got {
		if s, ok := v.(string); ok && printed[k] != s {
			t.Errorf("%q: %s is %q in the file and %q on stdout", args, k, s, printed[k])
		}
	}
	if (exit != 0) != (got["message"] != nil) || (exit != 0) != (errs != "") {
		t.Errorf("%q: exit %d with %s and stderr %q", args, exit, line, errs)
	}
	return got
}

// onBoth runs a test on an empty SQLite file, and on Postgres if there is one.
func onBoth(t *testing.T, test func(t *testing.T, db *dbtest.DB)) {
	t.Run("sqlite", func(t *testing.T) { test(t, dbtest.SQLite(t)) })
	t.Run("postgres", func(t *testing.T) { test(t, dbtest.Postgres(t)) })
}

func TestMigrateCheck(t *testing.T) {
	onBoth(t, func(t *testing.T, db *dbtest.DB) {
		is := func(got map[string]any, result string, has any) {
			t.Helper()
			if got["result"] != result || got["has"] != has || got["needs"] == nil {
				t.Errorf("got %v; want %s with version %v", got, result, has)
			}
		}
		is(job(t, db.URL, 3, "migrate", "--check"), "migration_needed", 0.)
		is(job(t, db.URL, 3, "migrate", "--check"), "migration_needed", 0.) // the first one made no tables
		first := job(t, db.URL, 0, "migrate", "--only-new")
		needs := first["needs"].(float64)
		is(first, "migrated", needs)
		if applied, _ := first["applied"].([]any); len(applied) == 0 || applied[len(applied)-1] != needs {
			t.Errorf("applied %v", first["applied"])
		}
		up := job(t, db.URL, 0, "migrate", "--check")
		is(up, "up_to_date", needs)
		if g, ok := up["generation"].(string); !ok || g == "" || g != first["generation"] {
			t.Errorf("the generation is %v, and it was %v after the migration", up["generation"], first["generation"])
		}
		is(job(t, db.URL, 0, "migrate"), "up_to_date", needs)
		is(job(t, db.URL, 0, "migrate", "--only-new"), "up_to_date", needs)

		// As if this build were the older one.
		db.Exec(t, `INSERT INTO botcore_schema (version, applied_at) SELECT version + 1, applied_at FROM botcore_schema ORDER BY version DESC LIMIT 1`)
		newer := job(t, db.URL, 4, "migrate", "--check")
		is(newer, "newer", needs+1)
		if newer["generation"] != up["generation"] {
			t.Errorf("the generation of newer tables is %v", newer["generation"])
		}
		is(job(t, db.URL, 4, "migrate"), "newer", needs+1)

		// As if the tables were older. They aren't, so migrating them would fail: only
		// what must not migrate runs. Before the second version there are no older ones
		// that could be migrated.
		if needs > model.FirstSchemaVersion {
			db.Exec(t, `DELETE FROM botcore_schema WHERE version >= $1`, int(needs))
			is(job(t, db.URL, 3, "migrate", "--check"), "migration_needed", needs-1)
			refused := job(t, db.URL, 3, "migrate", "--only-new")
			is(refused, "migration_needed", needs-1)
			if message, _ := refused["message"].(string); strings.Contains(message, "migrate") {
				t.Errorf("it says to migrate, although instances may still run: %q", message)
			}
			if fix, _ := refused["fix"].(string); !strings.HasPrefix(fix, "stop every instance") {
				t.Errorf("the fix is %q", fix)
			}
			is(job(t, db.URL, 3, "migrate", "--check"), "migration_needed", needs-1)
		}

		for _, layout := range []int{7, 100, 107} {
			db.Exec(t, `DELETE FROM botcore_schema`)
			db.Exec(t, fmt.Sprintf(`INSERT INTO botcore_schema (version, applied_at) VALUES (%d, %s)`, layout, now(db)))
			for _, args := range [][]string{{"migrate", "--check"}, {"migrate"}, {"migrate", "--only-new"}} {
				old := job(t, db.URL, 6, args...)
				is(old, "old_layout", float64(layout))
				if fix := fmt.Sprint(old["message"], old["fix"]); !strings.Contains(fix, "use a new, empty database") {
					t.Errorf("%v on layout %d says %q", args, layout, fix)
				}
			}
		}
	})
}

func now(db *dbtest.DB) string {
	if db.Pool() != nil {
		return "clock_timestamp()"
	}
	return "1"
}

func TestJobsWithoutDatabase(t *testing.T) {
	id, tok := token.New()
	const nobody = "postgres://botcore:hunter22@127.0.0.1:1/botcore"
	for _, args := range [][]string{{"migrate"}, {"migrate", "--check"}, {"migrate", "--only-new"},
		{"token", "add", "admin", "--id", id, "--sha256", token.Hash(tok)}, {"token", "revoke", id, "--if-exists"}} {
		got := job(t, nobody, 5, args...)
		if got["result"] != "unreachable" || strings.Contains(got["message"].(string), "hunter22") {
			t.Errorf("%q: %v", args, got)
		}
		if got := job(t, "", 2, args...); got["result"] != "failed" {
			t.Errorf("%q without a URL: %v", args, got)
		}
	}
	// A file that isn't there is not made by a check.
	file := filepath.Join(t.TempDir(), "none.db")
	if got := job(t, "sqlite:"+file, 3, "migrate", "--check"); got["has"] != 0. {
		t.Errorf("without a file: %v", got)
	}
	if _, err := os.Stat(file); err == nil {
		t.Error("the check made the file")
	}
	if exit, _, _ := with(t, "sqlite:"+file, "migrate", "--check", "--only-new"); exit != 2 {
		t.Errorf("--check with --only-new: exit %d", exit)
	}
	// A result that can't be written is a failure, and the migration is done.
	if exit, _, errs := with(t, "sqlite:"+file, "migrate", "--output", t.TempDir()); exit != 1 || !strings.Contains(errs, "--output") {
		t.Errorf("with a directory for a file: exit %d, %s", exit, errs)
	}
	job(t, "sqlite:"+file, 0, "migrate", "--check")
}

// slow is an address where connections are refused for a while, and then get through to
// the database.
func slow(t *testing.T, to string, after time.Duration) string {
	t.Helper()
	at, err := url.Parse(to)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	open, behind := time.Now().Add(after), at.Host
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			db, err := net.Dial("tcp", behind)
			if err != nil || time.Now().Before(open) {
				_ = c.Close()
				if err == nil {
					_ = db.Close()
				}
				continue
			}
			go func() { _, _ = io.Copy(db, c); _ = db.Close() }()
			go func() { _, _ = io.Copy(c, db); _ = c.Close() }()
		}
	}()
	at.Host = l.Addr().String()
	return at.String()
}

// The first connections of a new pod can be refused. --wait gets over that, and over
// nothing else.
func TestWait(t *testing.T) {
	db := dbtest.Postgres(t)
	id, tok := token.New()
	add := []string{"token", "add", "admin", "--id", id, "--sha256", token.Hash(tok)}
	// Without --wait it fails at once, as before.
	if exit, _, _ := with(t, slow(t, db.URL, time.Hour), "migrate"); exit != 5 {
		t.Errorf("without --wait: exit %d", exit)
	}
	for _, tc := range []struct {
		want int
		args []string
	}{{3, []string{"migrate", "--check"}}, {0, []string{"migrate"}}, {0, []string{"migrate", "--check"}}, {0, add}, {0, []string{"token", "revoke", id}}} {
		exit, out, errs := with(t, slow(t, db.URL, 1500*time.Millisecond), append(tc.args, "--wait", "1m")...)
		if exit != tc.want || strings.Count(errs, "trying again") != 1 {
			t.Errorf("%q: exit %d, stdout %s, stderr %s; want %d", tc.args, exit, out, errs, tc.want)
		}
	}

	// It ends with the code of a database that can't be reached: one that refuses, and
	// one that takes the connection and says nothing.
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	for _, host := range []string{"127.0.0.1:1", silent.Addr().String()} {
		for _, args := range [][]string{{"migrate"}, {"migrate", "--check"}, add, {"token", "revoke", id, "--if-exists"}} {
			began := time.Now()
			got := job(t, "postgres://botcore:hunter22@"+host+"/botcore", 5, append(args, "--wait", "2500ms")...)
			if took := time.Since(began); took < 1400*time.Millisecond || took > 6*time.Second {
				t.Errorf("%q waited %v", args, took)
			}
			if got["result"] != "unreachable" || strings.Contains(got["message"].(string), "hunter22") {
				t.Errorf("%q: %v", args, got)
			}
		}
	}

	// What the database itself says is not tried again.
	wrong, err := url.Parse(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	wrong.Path = "/botcore_no_such_database"
	db.Exec(t, `INSERT INTO botcore_schema (version, applied_at) SELECT max(version) + 1, clock_timestamp() FROM botcore_schema`)
	for _, tc := range []struct {
		want int
		url  string
		args []string
	}{{1, wrong.String(), []string{"migrate"}}, {4, db.URL, []string{"migrate"}}, {4, db.URL, []string{"migrate", "--check"}}, {2, "", []string{"migrate"}},
		{2, db.URL, []string{"migrate", "--wait", "-1s"}}, {2, db.URL, []string{"migrate", "--wait", "soon"}}, {2, db.URL, append(add, "--wait", "-1s")}} {
		began := time.Now()
		args := tc.args
		if !slices.Contains(args, "--wait") {
			args = append(args, "--wait", "1m")
		}
		if exit, _, errs := with(t, tc.url, args...); exit != tc.want || time.Since(began) > 20*time.Second || strings.Contains(errs, "trying again") {
			t.Errorf("%q: exit %d after %v, stderr %s; want %d", args, exit, time.Since(began), errs, tc.want)
		}
	}
}

func TestTokenAdd(t *testing.T) {
	onBoth(t, func(t *testing.T, db *dbtest.DB) {
		job(t, db.URL, 0, "migrate")
		id, tok := token.New()
		add := func(want int, result string, args ...string) {
			t.Helper()
			got := job(t, db.URL, want, append([]string{"token", "add"}, args...)...)
			if got["result"] != result {
				t.Errorf("add %q: %v, want %s", args, got, result)
			}
			// What the metrics call its runtimes, in the order of the flags.
			var ids []any
			for _, a := range args {
				if name, ok := strings.CutPrefix(a, "--runtime="); ok && want == 0 {
					ids = append(ids, db.NameID(t, model.NameRuntime, name))
				}
			}
			if said, _ := got["runtime_ids"].([]any); !slices.Equal(said, ids) {
				t.Errorf("add %q: the runtimes are %v, want %v", args, said, ids)
			}
		}
		runner := []string{"runner", "--id", id, "--sha256", token.Hash(tok), "--tenant", "acme"}
		with2 := func(more ...string) []string { return append(runner[:len(runner):len(runner)], more...) }
		add(0, "added", with2("--runtime=a", "--runtime=b", "--name=pool")...)
		add(0, "exists", with2("--runtime=a", "--runtime=b", "--name=pool")...)
		add(0, "exists", with2("--runtime=b", "--runtime=a", "--runtime=b", "--name=other")...)
		add(3, "conflict", with2("--runtime=a")...)
		add(3, "conflict", with2("--runtime=a", "--runtime=b", "--spawn=c")...)
		add(3, "conflict", "admin", "--id", id, "--sha256", token.Hash(tok))
		add(3, "conflict", "runner", "--id", id, "--sha256", token.Hash("x"), "--tenant=acme", "--runtime=a", "--runtime=b")
		add(1, "failed", with2()...)
		add(1, "failed", "admin", "--id", "short", "--sha256", token.Hash(tok))
		add(1, "failed", "admin", "--id", id, "--sha256", "abc")
		service, stok := token.New()
		add(0, "added", "service", "--id", service, "--sha256", token.Hash(stok), "--scope", "acme/eng", "--verbs", "read,write")
		add(0, "exists", "service", "--id", service, "--sha256", token.Hash(stok), "--scope", "acme/eng", "--verbs", "write,read")
		add(3, "conflict", "service", "--id", service, "--sha256", token.Hash(stok), "--scope", "acme", "--verbs", "read,write")

		revoke := func(want int, result string, args ...string) map[string]any {
			t.Helper()
			got := job(t, db.URL, want, append([]string{"token", "revoke"}, args...)...)
			if got["result"] != result {
				t.Errorf("revoke %q: %v, want %s", args, got, result)
			}
			return got
		}
		revoke(0, "revoked", id)
		revoke(0, "revoked", id, "--if-exists")
		add(4, "revoked", with2("--runtime=a", "--runtime=b")...)
		unknown, _ := token.New()
		revoke(1, "not_found", unknown)
		revoke(0, "not_found", unknown, "--if-exists")

		// Whoever gives the whole token by mistake doesn't find it in the result.
		for _, args := range [][]string{{"revoke", tok}, {"add", "admin", "--id", tok, "--sha256", token.Hash(tok)}} {
			file := filepath.Join(t.TempDir(), "out")
			_, out, errs := with(t, db.URL, append(append([]string{"token"}, args...), "--json", "--output", file)...)
			written, _ := os.ReadFile(file)
			if secret := tok[strings.LastIndex(tok, "_")+1:]; strings.Contains(out+errs+string(written), secret) {
				t.Errorf("token %s repeats the secret: %s%s%s", args[0], out, errs, written)
			}
		}
		if exit, _, errs := with(t, db.URL, "token", "add", "admin", "--id", id); exit != 2 || !strings.Contains(errs, "--sha256") {
			t.Errorf("without a hash: exit %d, %s", exit, errs)
		}
	})
}

type served struct{}

func (served) Addr() string              { return "" }
func (served) Run(context.Context) error { return nil }

// A new pod begins with refused connections too. "serve --wait" gets over that, opens
// the instance once, and leaves everything else to it.
func TestServeWait(t *testing.T) {
	db := dbtest.Postgres(t)
	env := map[string]string{"BOTCORE_INSTALLATION_KEY": dbtest.Key.Reveal()} // besides the database's
	serve := func(ctx context.Context, url string, args ...string) (exit int, opened []time.Duration, stderr string) {
		var errs bytes.Buffer
		began := time.Now()
		exit = cli.Run(ctx, cli.Env{Args: append([]string{"serve"}, args...), Stdout: io.Discard, Stderr: &errs,
			Getenv: func(k string) string {
				if k == "BOTCORE_DATABASE_URL" {
					return url
				}
				return env[k]
			},
			Open: func(_ context.Context, cfg config.Config, _ *slog.Logger) (cli.Instance, error) {
				opened = append(opened, time.Since(began))
				if cfg.Workers != 7 {
					t.Errorf("the other flags got lost: %d workers", cfg.Workers)
				}
				return served{}, nil
			}})
		return exit, opened, errs.String()
	}
	const nobody = "postgres://botcore:hunter22@127.0.0.1:1/botcore"

	exit, opened, errs := serve(t.Context(), slow(t, db.URL, 1500*time.Millisecond), "--wait", "1m", "--workers=7")
	if exit != 0 || len(opened) != 1 || opened[0] < 1500*time.Millisecond || strings.Count(errs, "tries again") != 1 {
		t.Errorf("exit %d, opened after %v: %s", exit, opened, errs)
	}
	// By default the instance itself finds out, at once.
	if exit, opened, errs = serve(t.Context(), nobody, "--workers=7"); exit != 0 || len(opened) != 1 || opened[0] > time.Second || errs != "" {
		t.Errorf("without --wait: exit %d, opened after %v: %s", exit, opened, errs)
	}
	exit, opened, errs = serve(t.Context(), nobody, "--workers=7", "--wait=2500ms")
	if exit != 1 || len(opened) != 0 || !strings.Contains(errs, "refused") || strings.Contains(errs, "hunter22") {
		t.Errorf("a database that never comes: exit %d, opened after %v: %s", exit, opened, errs)
	}
	// The variable does the same, and the flag wins.
	env["BOTCORE_WAIT"] = "1500ms"
	if exit, opened, errs = serve(t.Context(), nobody, "--workers=7"); exit != 1 || len(opened) != 0 || !strings.Contains(errs, "for=1.5s") {
		t.Errorf("with BOTCORE_WAIT: exit %d, opened after %v: %s", exit, opened, errs)
	}
	if exit, opened, errs = serve(t.Context(), nobody, "--workers=7", "--wait=0s"); exit != 0 || len(opened) != 1 || opened[0] > time.Second {
		t.Errorf("with BOTCORE_WAIT and --wait=0s: exit %d, opened after %v: %s", exit, opened, errs)
	}
	env["BOTCORE_WAIT"] = "soon"
	if exit, opened, errs = serve(t.Context(), nobody); exit != 2 || len(opened) != 0 || !strings.Contains(errs, "BOTCORE_WAIT") {
		t.Errorf("a bad BOTCORE_WAIT: exit %d, opened after %v: %s", exit, opened, errs)
	}
	delete(env, "BOTCORE_WAIT")
	// What the database itself says is for the instance.
	wrong, err := url.Parse(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	wrong.Path = "/botcore_no_such_database"
	if exit, opened, errs = serve(t.Context(), wrong.String(), "--workers=7", "--wait=1m"); exit != 0 || len(opened) != 1 || errs != "" {
		t.Errorf("another database: exit %d, opened after %v: %s", exit, opened, errs)
	}
	// A stop that is asked for meanwhile is no failure.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if exit, opened, errs = serve(ctx, nobody, "--workers=7", "--wait=1m"); exit != 0 || len(opened) != 0 || !strings.Contains(errs, "told to stop") {
		t.Errorf("stopped: exit %d, opened after %v: %s", exit, opened, errs)
	}
	for _, args := range [][]string{{"--wait=-1s"}, {"--wait=soon"}, {"--wait="}} {
		if exit, opened, errs = serve(t.Context(), nobody, args...); exit != 2 || len(opened) != 0 || !strings.Contains(errs, "wait") {
			t.Errorf("%q: exit %d, opened after %v: %s", args, exit, opened, errs)
		}
	}
}

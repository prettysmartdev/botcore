package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/token"
)

func run(t *testing.T, args ...string) (exit int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	exit = cli.Run(t.Context(), cli.Env{Args: args, Getenv: func(string) string { return "" }, Stdout: &out, Stderr: &errs, Open: open})
	return exit, out.String(), errs.String()
}

// open is as much of an instance as these tests need: it checks the
// configuration and opens the database.
func open(ctx context.Context, cfg config.Config, log *slog.Logger) (cli.Instance, error) {
	app, err := command.OpenApp(ctx, cfg, command.AppOptions{Logger: log})
	if err != nil {
		return nil, err
	}
	app.Close()
	return nil, errors.New("these tests have no whole instance")
}

// with is run with a database that has botcore's tables, and with the key of its
// installation.
func with(t *testing.T, url string, args ...string) (exit int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	getenv := func(k string) string {
		return map[string]string{"BOTCORE_DATABASE_URL": url, "BOTCORE_INSTALLATION_KEY": dbtest.Key.Reveal()}[k]
	}
	exit = cli.Run(t.Context(), cli.Env{Args: args, Getenv: getenv, Stdout: &out, Stderr: &errs, Open: open})
	return exit, out.String(), errs.String()
}

func TestTokens(t *testing.T) {
	url := "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
	if exit, _, errs := with(t, url, "migrate"); exit != 0 {
		t.Fatal(errs)
	}
	ok := func(args ...string) string {
		t.Helper()
		exit, out, errs := with(t, url, append([]string{"token"}, args...)...)
		if exit != 0 {
			t.Fatalf("token %q: exit %d, %s", args, exit, errs)
		}
		return out
	}
	// The token alone is on stdout, so that a script can take it.
	admin := ok("create", "admin", "--name", "ops")
	if !regexp.MustCompile(`^bct_[a-z0-9]{12}_[A-Z0-9]{26}\n$`).MatchString(admin) {
		t.Errorf("create printed %q", admin)
	}
	var service, runner map[string]any
	if err := json.Unmarshal([]byte(ok("create", "--json", "service", "--scope", "acme/eng", "--verbs=read,write")), &service); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(ok("create", "runner", "--runtime=a", "--runtime=b", "--tenant", "acme", "--spawn", "c", "--spawn=d", "--json")), &runner); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(service["kind"], service["scope"], service["verbs"]) != "service[acme eng] [read write]" ||
		fmt.Sprint(runner["kind"], runner["runtimes"], runner["tenants"], runner["spawns"]) != "runner[a b] [acme] [c d]" {
		t.Errorf("created %v and %v", service, runner)
	}

	id := service["id"].(string)
	ok("revoke", id)
	table, asJSON := ok("list"), ok("list", "--json")
	var all []map[string]any
	if err := json.Unmarshal([]byte(asJSON), &all); err != nil || len(all) != 3 {
		t.Fatalf("list --json: %v, %s", err, asJSON)
	}
	if all[0]["revoked_at"] != nil || all[1]["revoked_at"] == nil || all[1]["id"] != id {
		t.Errorf("listed %s", asJSON)
	}
	if !strings.Contains(table, "read,write on acme/eng") || !strings.Contains(table, "a,b for acme, may spawn c,d") || strings.Count(table, "\n") != 4 {
		t.Errorf("listed\n%s", table)
	}
	for _, token := range []string{strings.TrimSpace(admin), service["token"].(string), runner["token"].(string)} {
		if secret := token[strings.LastIndex(token, "_")+1:]; strings.Contains(table+asJSON, secret) {
			t.Errorf("list shows the secret of %s", token)
		}
	}

	for _, tc := range []struct {
		exit int
		want string
		args []string
	}{
		{2, "ID", []string{"revoke"}},
		{2, "too many", []string{"revoke", "a", "b"}},
		{2, "missing", []string{"create"}},
		{2, "nope", []string{"create", "admin", "--nope"}},
		{2, "unknown command", []string{"dance"}},
		{1, "scope", []string{"create", "service", "--verbs=read"}},
		{1, "verb", []string{"create", "service", "--scope=acme"}},
		{1, "verb", []string{"create", "service", "--scope=acme", "--verbs=admin"}},
		{1, "tenant", []string{"create", "runner", "--runtime=a"}},
		{1, "only a service token", []string{"create", "admin", "--scope=acme"}},
		{1, "only a runner token", []string{"create", "admin", "--spawn=a"}},
		{1, "empty", []string{"create", "runner", "--runtime=a", "--tenant=acme", "--spawn="}},
		{1, "kind", []string{"create", "root"}},
		{1, "Fix:", []string{"revoke", "nope"}},
	} {
		exit, out, errs := with(t, url, append([]string{"token"}, tc.args...)...)
		if exit != tc.exit || out != "" || !strings.Contains(errs, tc.want) {
			t.Errorf("token %q: exit %d, stdout %q, stderr %q; want %d, nothing and %q", tc.args, exit, out, errs, tc.exit, tc.want)
		}
	}
	// A token by mistake is not repeated into a terminal's log.
	secret := strings.TrimSpace(admin)
	if exit, _, errs := with(t, url, "token", "revoke", secret); exit != 1 || strings.Contains(errs, secret) {
		t.Errorf("revoke with a whole token: exit %d, %s", exit, errs)
	}
}

// The first help is short and names no setting. Each command has its own.
func TestHelp(t *testing.T) {
	for _, arg := range []string{"help", "-h", "--help"} {
		exit, out, errs := run(t, arg)
		if exit != 0 || errs != "" {
			t.Errorf("%s: exit %d, stderr %q; want 0 and nothing", arg, exit, errs)
		}
		for _, c := range command.Catalogue() {
			if first, _, _ := strings.Cut(c.Name, " "); !strings.Contains(out, "  "+first+" ") {
				t.Errorf("%s doesn't list %s", arg, first)
			}
		}
		if strings.Contains(out, "BOTCORE_") {
			t.Errorf("%s lists settings:\n%s", arg, out)
		}
	}
}

func TestHelpOfACommand(t *testing.T) {
	for _, c := range command.Catalogue() {
		words := strings.Fields(c.Name)
		for _, args := range [][]string{append(words, "--help"), append(words, "-h"), append([]string{"help"}, words...)} {
			// Help needs no working environment, and is a result: stdout and 0.
			var stdout, stderr bytes.Buffer
			exit := cli.Run(t.Context(), cli.Env{Args: args, Getenv: func(string) string { return "" },
				Environ: []string{"BOTCORE_NONSENSE=1"}, Stdout: &stdout, Stderr: &stderr})
			out := stdout.String()
			if exit != 0 || stderr.Len() > 0 || !strings.HasPrefix(out, "Usage: botcore "+c.Name) {
				t.Errorf("%q: exit %d, stdout %q, stderr %q; want 0 and its own usage", args, exit, out, stderr.String())
			}
			for _, other := range command.Catalogue() {
				inside := c.Group && strings.HasPrefix(other.Name, c.Name+" ")
				if other.Name != c.Name && strings.Contains(out, "  "+other.Name) != inside {
					t.Errorf("%q lists %q: %v", args, other.Name, !inside)
				}
			}
			// What the command does can have the name of a setting in it, so only the list counts.
			_, listed, _ := strings.Cut(out, "\nEnvironment:\n")
			if c.Flags {
				_, listed, _ = strings.Cut(out, "\nSettings (")
			}
			for _, s := range command.Settings() {
				if want := c.Flags || s.Env == "BOTCORE_DATABASE_URL" && !c.NoDatabase || s.Key && c.Key; strings.Contains(listed, " "+s.Env+" ") != want {
					t.Errorf("%q shows %s: %v", args, s.Env, !want)
				}
				if s.Flag == "wait" && strings.HasPrefix(c.Name, "token") {
					continue // some of these have one of their own
				}
				own := slices.ContainsFunc(c.Options, func(o command.CLIOption) bool { return o.Name == s.Flag })
				if strings.Contains(out, "--"+s.Flag+" ") != (c.Flags && !s.Secret || own) {
					t.Errorf("%q shows the flag of %s wrongly", args, s.Env)
				}
			}
		}
	}
}

// A group alone is a mistake, and says what is in it.
func TestGroupAlone(t *testing.T) {
	for _, tc := range []struct {
		args    []string
		unknown bool
		want    []string
	}{
		{[]string{"token"}, false, []string{"token create", "token list", "token revoke"}},
		{[]string{"generation"}, false, []string{"generation raise"}},
		{[]string{"token", "bct_secret"}, true, []string{"token create"}},
		{[]string{"generation", "lower"}, true, []string{"generation raise"}},
	} {
		exit, out, errs := run(t, tc.args...)
		if exit != 2 || out != "" || strings.Contains(errs, "unknown command") != tc.unknown || strings.Contains(errs, "bct_secret") {
			t.Errorf("%q: exit %d, stdout %q, stderr %q", tc.args, exit, out, errs)
		}
		for _, w := range tc.want {
			if !strings.Contains(errs, w) {
				t.Errorf("%q: %q doesn't name %s", tc.args, errs, w)
			}
		}
	}
}

func TestMigrateSaysWhatItDid(t *testing.T) {
	url := "sqlite:" + filepath.Join(t.TempDir(), "db")
	for _, want := range []string{"applied version", "nothing to do"} {
		exit, out, errs := with(t, url, "migrate")
		if exit != 0 || !strings.HasPrefix(out, want) || !strings.Contains(out, "at version") {
			t.Errorf("exit %d, stdout %q, stderr %q; want %q", exit, out, errs, want)
		}
	}
}

func TestUsageErrors(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string // in stderr
	}{
		{[]string{"dance"}, `unknown command "dance"`},
		{[]string{"dance"}, "Usage:"},
		{[]string{"generation", "raise", "extra"}, `"extra"`},
		{[]string{"serve", "--bus=kafka"}, "--bus"},
		{[]string{"migrate", "--nope"}, "nope"},
		{[]string{"serve", "--workers=none"}, "--workers"},
		{[]string{"serve", "--token=x"}, "token"},
		{[]string{"serve", "--nope"}, "botcore serve --help"},
		{[]string{"serve", "--nope"}, "defined: --nope"},
		{[]string{"serve", "--listen"}, "argument: --listen"},
		{[]string{"dev", "--port", "x"}, "flag --port"},
		{[]string{"dev", "--reset=x"}, "for --reset"},
		{[]string{"token", "list", "--nope"}, "defined: --nope"},
		{[]string{"key", "create", "--output"}, "argument: --output"},
		{[]string{"migrate", "--workers=3"}, "--workers"}, // it would do nothing
		{[]string{"migrate", "extra"}, `"extra"`},
		{[]string{"tenants", "t_a", "--nope"}, "nope"},
	} {
		exit, out, errs := run(t, tc.args...)
		if exit != 2 || out != "" || !strings.Contains(errs, tc.want) {
			t.Errorf("%v: exit %d, stdout %q, stderr %q; want 2, nothing and %q", tc.args, exit, out, errs, tc.want)
		}
	}
	if exit, out, errs := run(t); exit != 2 || out != "" || !strings.Contains(errs, "Usage:") {
		t.Errorf("no arguments: exit %d, stdout %q, stderr %q; want 2 and the usage on stderr", exit, out, errs)
	}
}

func TestNoDatabase(t *testing.T) {
	for _, name := range []string{"migrate", "serve", "generation raise", "token list", "token create admin", "tenants", "runtimes"} {
		exit, out, errs := with(t, "", strings.Fields(name)...)
		if exit != 2 || out != "" || !strings.Contains(errs, "BOTCORE_DATABASE_URL") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want 2 and BOTCORE_DATABASE_URL named", name, exit, out, errs)
		}
		// A value that can't be one is a mistake in a setting too. The operator doesn't try that again.
		if exit, _, errs := with(t, "botcore.db", strings.Fields(name)...); exit != 2 || !strings.Contains(errs, "sqlite:") {
			t.Errorf("%s with a file and no prefix: exit %d, stderr %q; want 2 and the prefix named", name, exit, errs)
		}
	}
}

func TestNames(t *testing.T) {
	url := "sqlite:" + filepath.Join(t.TempDir(), "db")
	if exit, _, errs := with(t, url, "tenants"); exit != 1 || !strings.Contains(errs, "botcore migrate") {
		t.Errorf("before migrate: exit %d, stderr %q; want 1 and what to do", exit, errs)
	}
	if exit, _, errs := with(t, url, "migrate"); exit != 0 {
		t.Fatal(errs)
	}
	if exit, out, _ := with(t, url, "tenants", "--json"); exit != 0 || out != "[]\n" {
		t.Errorf("without tenants: exit %d, %q", exit, out)
	}
	cfg, _, err := config.Resolve(nil, func(k string) string { return map[string]string{"BOTCORE_DATABASE_URL": url}[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	app, err := command.OpenApp(t.Context(), cfg, command.AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	for tenant, runtime := range map[string]string{"acme": "echo", "other": "a\x1b[2Jb"} {
		if _, e := app.Commands.CreateThread(t.Context(), command.Local(), []string{tenant}, nil, runtime, ""); e != nil {
			t.Fatal(e)
		}
	}
	type name struct{ ID, Name string }
	list := func(args ...string) (out []name) {
		t.Helper()
		exit, text, errs := with(t, url, args...)
		if err := json.Unmarshal([]byte(text), &out); exit != 0 || err != nil {
			t.Fatalf("%q: exit %d, %q, %s", args, exit, text, errs)
		}
		return out
	}
	tenants, runtimes := list("tenants", "--json"), list("runtimes", "--json")
	if len(tenants) != 2 || tenants[0].Name != "acme" || tenants[1].Name != "other" || !strings.HasPrefix(tenants[0].ID, "t_") ||
		len(runtimes) != 2 || runtimes[1].Name != "echo" || !strings.HasPrefix(runtimes[1].ID, "r_") {
		t.Fatalf("the tenants are %q and the runtimes %q", tenants, runtimes)
	}
	if got := list("tenants", tenants[1].ID, "--json", "t_nobody", runtimes[0].ID); !slices.Equal(got, tenants[1:]) {
		t.Errorf("the tenants with some identifiers are %q", got)
	}
	// A name can't do anything to the terminal.
	exit, table, _ := with(t, url, "runtimes")
	if want := fmt.Sprintf("ID                  NAME\n%s  \"a\\x1b[2Jb\"\n%s  \"echo\"\n", runtimes[0].ID, runtimes[1].ID); exit != 0 || table != want {
		t.Errorf("exit %d, and it printed\n%s\nwant\n%s", exit, table, want)
	}
}

func TestGenerationRaise(t *testing.T) {
	url := "sqlite:" + filepath.Join(t.TempDir(), "db")
	with := func(args ...string) (int, string, string) {
		var out, errs bytes.Buffer
		exit := cli.Run(t.Context(), cli.Env{Args: args, Stdout: &out, Stderr: &errs, Getenv: func(k string) string {
			if k == "BOTCORE_DATABASE_URL" {
				return url
			}
			return ""
		}})
		return exit, out.String(), errs.String()
	}
	if exit, _, errs := with("generation", "raise"); exit != 1 || !strings.Contains(errs, "botcore migrate") {
		t.Errorf("before migrate: exit %d, stderr %q; want 1 and what to do", exit, errs)
	}
	if exit, _, errs := with("migrate"); exit != 0 {
		t.Fatal(errs)
	}
	last := 0
	for range 2 {
		exit, out, errs := with("generation", "raise")
		var now int
		if _, err := fmt.Sscanf(out, "the store generation is %d", &now); exit != 0 || err != nil || now <= last {
			t.Fatalf("exit %d, stdout %q, stderr %q; want a number above %d", exit, out, errs, last)
		}
		last = now
	}
}

// A setting that is spelt wrong or empty doesn't start with the default.
func TestEnvironment(t *testing.T) {
	url := "sqlite:" + filepath.Join(t.TempDir(), "db")
	in := func(environ []string, args ...string) (int, string, string) {
		var out, errs bytes.Buffer
		exit := cli.Run(t.Context(), cli.Env{Args: args, Stdout: &out, Stderr: &errs,
			Environ: append(environ, "BOTCORE_DATABASE_URL="+url), Getenv: func(k string) string {
				return map[string]string{"BOTCORE_DATABASE_URL": url}[k]
			}})
		return exit, out.String(), errs.String()
	}
	for _, name := range []string{"serve", "migrate", "generation raise", "token list", "tenants"} {
		exit, out, errs := in([]string{"BOTCORE_LEASE_TLL=5s", "BOTCORE_BUS="}, strings.Fields(name)...)
		if exit != 2 || out != "" || !strings.Contains(errs, "BOTCORE_LEASE_TTL?") || !strings.Contains(errs, "BOTCORE_BUS is empty") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want 2 and both names", name, exit, out, errs)
		}
	}
	if exit, _, errs := in([]string{"BOTCORE_TEST_X=1", "BOTCORE_TOKEN="}, "migrate"); exit != 0 {
		t.Errorf("a clean environment: exit %d, stderr %q", exit, errs)
	}
}

// A runner and serve read the same variable. What serve finds there is an admin token, so a
// token that allows less must not become one.
func TestServeRefusesAStoredToken(t *testing.T) {
	_, runner := token.New()
	env := map[string]string{"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db"),
		"BOTCORE_INSTALLATION_KEY": dbtest.Key.Reveal(), "BOTCORE_TOKEN": runner}
	for _, args := range [][]string{{"migrate"}, {"token", "list"}} {
		if exit, _, errs := under(t, env, nil, args...); exit != 0 {
			t.Errorf("%q: exit %d, %s", args, exit, errs)
		}
	}
	exit, _, errs := under(t, env, nil, "serve")
	if exit != 2 || !strings.Contains(errs, "BOTCORE_TOKEN") || !strings.Contains(errs, "an admin token") || strings.Contains(errs, runner) {
		t.Errorf("serve: exit %d, %s", exit, errs)
	}
}

func TestTUI(t *testing.T) {
	const at = "http://127.0.0.1:8080"
	broke := errors.New("the view broke")
	for name, tc := range map[string]struct {
		args  []string
		env   map[string]string
		pipe  bool // no terminal
		ends  error
		exit  int
		says  string
		shows cli.View
	}{
		"flags":           {args: []string{"--url", at, "--token", "a"}, shows: cli.View{URL: at, Token: "a"}},
		"variables":       {env: map[string]string{"BOTCORE_URL": at, "BOTCORE_TOKEN": "b"}, shows: cli.View{URL: at, Token: "b"}},
		"both":            {args: []string{"--url=" + at}, env: map[string]string{"BOTCORE_URL": "http://other", "BOTCORE_TOKEN": "b"}, shows: cli.View{URL: at, Token: "b"}},
		"no URL":          {args: []string{"--token=a"}, exit: 2, says: "BOTCORE_URL"},
		"no token":        {args: []string{"--url", at}, exit: 2, says: "BOTCORE_TOKEN"},
		"empty":           {args: []string{"--url="}, exit: 2, says: "--url is empty"},
		"a bad URL":       {args: []string{"--url=x:secret@here", "--token=a"}, exit: 2, says: "http://"},
		"an argument":     {args: []string{"what"}, exit: 2, says: "unexpected"},
		"a pipe":          {args: []string{"--url", at, "--token=a"}, pipe: true, exit: 1, says: "Fix: run it in a terminal"},
		"a dumb terminal": {args: []string{"--url", at, "--token=a"}, env: map[string]string{"TERM": "dumb"}, exit: 1, says: "Fix: run it in a terminal"},
		"a broken view":   {args: []string{"--url", at, "--token=a"}, ends: broke, exit: 1, says: "the view broke", shows: cli.View{URL: at, Token: "a"}},
	} {
		var out, errs bytes.Buffer
		var shown cli.View
		exit := cli.Run(t.Context(), cli.Env{Args: append([]string{"tui"}, tc.args...), Getenv: func(k string) string { return tc.env[k] },
			Stdout: &out, Stderr: &errs, Terminal: !tc.pipe, View: func(_ context.Context, v cli.View) error { shown = v; return tc.ends }})
		if exit != tc.exit || !strings.Contains(errs.String(), tc.says) || strings.Contains(errs.String(), "secret") || out.Len() > 0 ||
			shown.URL != tc.shows.URL || shown.Token != tc.shows.Token || shown.Logs != nil {
			t.Errorf("%s: exit %d, %q, shown %+v", name, exit, errs.String(), shown)
		}
	}
}

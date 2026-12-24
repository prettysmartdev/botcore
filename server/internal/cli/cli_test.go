package cli_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
)

func run(t *testing.T, args ...string) (exit int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	exit = cli.Run(t.Context(), cli.Env{Args: args, Getenv: func(string) string { return "" }, Stdout: &out, Stderr: &errs})
	return exit, out.String(), errs.String()
}

// with is run with a database that has botcore's tables.
func with(t *testing.T, url string, args ...string) (exit int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	getenv := func(k string) string { return map[string]string{"BOTCORE_DATABASE_URL": url}[k] }
	exit = cli.Run(t.Context(), cli.Env{Args: args, Getenv: getenv, Stdout: &out, Stderr: &errs})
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
	if err := json.Unmarshal([]byte(ok("create", "runner", "--runtime=a", "--runtime=b", "--tenant", "acme", "--json")), &runner); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(service["kind"], service["scope"], service["verbs"]) != "service[acme eng] [read write]" ||
		fmt.Sprint(runner["kind"], runner["runtimes"], runner["tenants"]) != "runner[a b] [acme]" {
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
	if !strings.Contains(table, "read,write on acme/eng") || !strings.Contains(table, "a,b for acme") || strings.Count(table, "\n") != 4 {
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
		{2, "unknown command", nil},
		{1, "scope", []string{"create", "service", "--verbs=read"}},
		{1, "verb", []string{"create", "service", "--scope=acme"}},
		{1, "verb", []string{"create", "service", "--scope=acme", "--verbs=admin"}},
		{1, "tenant", []string{"create", "runner", "--runtime=a"}},
		{1, "only a service token", []string{"create", "admin", "--scope=acme"}},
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

func TestHelp(t *testing.T) {
	for _, arg := range []string{"help", "-h", "--help"} {
		exit, out, errs := run(t, arg)
		if exit != 0 || errs != "" {
			t.Errorf("%s: exit %d, stderr %q; want 0 and nothing", arg, exit, errs)
		}
		for _, c := range command.Catalogue() {
			if !strings.Contains(out, c.Name) {
				t.Errorf("%s doesn't list the command %s", arg, c.Name)
			}
		}
		for _, s := range command.Settings() {
			if !strings.Contains(out, s.Env) || strings.Contains(out, "--"+s.Flag+" ") == s.Secret {
				t.Errorf("%s shows setting %s wrongly:\n%s", arg, s.Flag, out)
			}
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
		{[]string{"generation"}, `unknown command "generation"`},
		{[]string{"generation", "raise", "extra"}, `"extra"`},
		{[]string{"serve", "--bus=kafka"}, "--bus"},
		{[]string{"migrate", "--nope"}, "nope"},
		{[]string{"serve", "--workers=none"}, "--workers"},
		{[]string{"serve", "--token=x"}, "token"},
		{[]string{"migrate", "extra"}, `"extra"`},
	} {
		exit, out, errs := run(t, tc.args...)
		if exit != 2 || out != "" || !strings.Contains(errs, tc.want) {
			t.Errorf("%v: exit %d, stdout %q, stderr %q; want 2, nothing and %q", tc.args, exit, out, errs, tc.want)
		}
	}
	if exit, out, _ := run(t); exit != 2 || !strings.Contains(out, "Usage:") {
		t.Errorf("no arguments: exit %d, stdout %q; want 2 and the usage", exit, out)
	}
}

func TestNoDatabase(t *testing.T) {
	for _, name := range []string{"migrate", "serve", "generation raise", "token list", "token create admin"} {
		exit, out, errs := run(t, strings.Fields(name)...)
		if exit != 1 || out != "" || !strings.Contains(errs, "BOTCORE_DATABASE_URL") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want 1 and BOTCORE_DATABASE_URL named", name, exit, out, errs)
		}
	}
}

func TestHelpAfterACommand(t *testing.T) {
	if exit, out, errs := run(t, "serve", "--help"); exit != 0 || !strings.Contains(out, "Usage:") {
		t.Errorf("exit %d, stdout %q, stderr %q; want 0 and the usage", exit, out, errs)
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
	for _, name := range []string{"serve", "migrate", "generation raise", "token list"} {
		exit, out, errs := in([]string{"BOTCORE_LEASE_TLL=5s", "BOTCORE_BUS="}, strings.Fields(name)...)
		if exit != 2 || out != "" || !strings.Contains(errs, "BOTCORE_LEASE_TTL?") || !strings.Contains(errs, "BOTCORE_BUS is empty") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want 2 and both names", name, exit, out, errs)
		}
	}
	if exit, _, errs := in([]string{"BOTCORE_TEST_X=1", "BOTCORE_TOKEN="}, "migrate"); exit != 0 {
		t.Errorf("a clean environment: exit %d, stderr %q", exit, errs)
	}
}

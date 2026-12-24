package cli_test

import (
	"bytes"
	"fmt"
	"path/filepath"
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
	for _, name := range []string{"migrate", "serve", "generation raise"} {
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

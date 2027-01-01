package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/token"
)

// shows reports whether a text has the key in it, or a piece that is long enough to help
// somebody to guess it.
func shows(text string, key instkey.Key) bool {
	k := key.Reveal()[len("bck_1_"):]
	for i := range len(k) - 12 {
		if strings.Contains(text, k[i:i+12]) {
			return true
		}
	}
	return false
}

// under runs a command with an environment.
func under(t *testing.T, env map[string]string, change func(*cli.Env), args ...string) (exit int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	e := cli.Env{Args: args, Getenv: func(k string) string { return env[k] }, Stdout: &out, Stderr: &errs, Open: open}
	for k, v := range env {
		e.Environ = append(e.Environ, k+"="+v)
	}
	if change != nil {
		change(&e)
	}
	exit = cli.Run(t.Context(), e)
	return exit, out.String(), errs.String()
}

// An instance refuses each wrong form of the key with its own message, before it opens
// anything or waits for the database. No message has the key in it.
func TestServeRefusesWrongKeys(t *testing.T) {
	key := instkey.New()
	text := key.Reveal()
	dir := t.TempDir()
	file := func(name, text string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	wrong := []byte(text)
	if wrong[12]++; wrong[12] > 'Z' || wrong[12] == '8' {
		wrong[12] = 'A'
	}
	const password = "correct horse battery staple"
	said := map[string]string{}
	for _, tc := range []struct {
		name, form, want string
		text, file       string
	}{
		{name: "cut off", want: "is not whole", text: text[:40]},
		{name: "cut off, in a file", form: "cut off", want: "is not whole", file: file("cut", text[:40]+"\n")},
		{name: "one wrong character", want: "wrong character", text: string(wrong)},
		{name: "one wrong character, in a file", form: "one wrong character", want: "wrong character", file: file("wrong", string(wrong))},
		{name: "another version", want: "its version is not 1", text: strings.Replace(text, "bck_1_", "bck_2_", 1)},
		{name: "a password", want: "is not an installation key", text: password},
		{name: "a password, in a file", form: "a password", want: "is not an installation key", file: file("password", password)},
		{name: "an empty file", want: "is empty", file: file("empty", "")},
		{name: "a file with only a line end", form: "an empty file", want: "is empty", file: file("line", "\n")},
		{name: "both settings", want: "set one of the two", text: text, file: file("good", text)},
		{name: "no such file", want: "read the file", file: filepath.Join(dir, "none")},
		{name: "the key in the place of the file", want: "not the name of a file", file: text},
		{name: "no setting", want: "botcore init"},
	} {
		env := map[string]string{"BOTCORE_DATABASE_URL": "postgres://botcore@127.0.0.1:1/botcore", "BOTCORE_WAIT": "1m"}
		if tc.text != "" {
			env["BOTCORE_INSTALLATION_KEY"] = tc.text
		}
		if tc.file != "" {
			env["BOTCORE_INSTALLATION_KEY_FILE"] = tc.file
		}
		began := time.Now()
		exit, out, errs := under(t, env, func(e *cli.Env) {
			e.Open = func(context.Context, config.Config, *slog.Logger) (cli.Instance, error) {
				t.Errorf("%s: an instance was opened", tc.name)
				return served{}, nil
			}
		}, "serve")
		if exit != 2 || out != "" || !strings.Contains(errs, tc.want) || !strings.Contains(errs, "BOTCORE_INSTALLATION_KEY") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want 2, nothing and %q", tc.name, exit, out, errs, tc.want)
		}
		if took := time.Since(began); took > 10*time.Second {
			t.Errorf("%s: it said so after %v", tc.name, took)
		}
		if shows(errs, key) || strings.Contains(errs, "horse") {
			t.Errorf("%s: stderr shows the key: %s", tc.name, errs)
		}
		// Each form has a message of its own.
		form := tc.form
		if form == "" {
			form = tc.name
		}
		if other, ok := said[tc.want]; ok && other != form {
			t.Errorf("%s and %s say the same: %q", form, other, tc.want)
		}
		said[tc.want] = form
	}
}

// "botcore key create" needs nothing but a place to write to: also a wrong environment
// doesn't matter.
func TestKeyCreate(t *testing.T) {
	env := map[string]string{"BOTCORE_NONSENSE": "1", "BOTCORE_INSTALLATION_KEY": "wrong"}
	create := func(args ...string) (int, string, string) {
		t.Helper()
		return under(t, env, nil, append([]string{"key", "create"}, args...)...)
	}
	seen := map[string]bool{}
	for range 2 {
		exit, out, errs := create()
		key, err := instkey.Parse(out)
		if exit != 0 || err != nil || out != key.Reveal()+"\n" || seen[out] {
			t.Fatalf("exit %d, stdout has %d characters, %v; want one new key and nothing else", exit, len(out), err)
		}
		if seen[out] = true; shows(errs, key) || !strings.Contains(errs, "password manager") {
			t.Errorf("stderr is %q", errs)
		}
	}

	dir := t.TempDir()
	file := filepath.Join(dir, "the-key")
	exit, out, errs := create("--output", file)
	written, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	key, err := instkey.Parse(string(written))
	if exit != 0 || err != nil || string(written) != key.Reveal()+"\n" {
		t.Fatalf("exit %d, the file has %d characters, %v", exit, len(written), err)
	}
	if out != "" || shows(errs, key) || !strings.Contains(errs, "BOTCORE_INSTALLATION_KEY_FILE="+file) {
		t.Errorf("stdout %q, stderr %q; want nothing, and the setting without the key", out, errs)
	}
	if info, err := os.Stat(file); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("the file: %v, %v; want the mode 0600", info.Mode(), err)
	}

	// It never writes over a file, also not through a link, and not where one leads to
	// nothing yet.
	kept := string(written)
	link, dangling := filepath.Join(dir, "link"), filepath.Join(dir, "dangling")
	places := []string{file}
	if runtime.GOOS != "windows" {
		for name, to := range map[string]string{link: file, dangling: filepath.Join(dir, "nowhere")} {
			if err := os.Symlink(to, name); err != nil {
				t.Fatal(err)
			}
			places = append(places, name)
		}
	}
	for _, at := range places {
		if exit, out, errs := create("--output=" + at); exit != 1 || out != "" || !strings.Contains(errs, "never written over") {
			t.Errorf("over %s: exit %d, stdout %q, stderr %q", filepath.Base(at), exit, out, errs)
		}
	}
	if now, err := os.ReadFile(file); err != nil || string(now) != kept {
		t.Errorf("the file was changed, %v", err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != len(places) {
		t.Errorf("the directory has %v, %v", left, err)
	}
	if exit, _, errs := create("--output", filepath.Join(dir, "no", "key")); exit != 1 || !strings.Contains(errs, "no") {
		t.Errorf("in a directory that isn't there: exit %d, %q", exit, errs)
	}
	for _, args := range [][]string{{"more"}, {"--nope"}} {
		if exit, out, errs := create(args...); exit != 2 || out != "" || !strings.Contains(errs, "key create --help") {
			t.Errorf("%q: exit %d, stdout %q, stderr %q", args, exit, out, errs)
		}
	}
}

// Only what needs the key asks for it. The Jobs of the operator migrate and store tokens,
// and never get it.
func TestWithoutTheKey(t *testing.T) {
	env := map[string]string{"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}
	id, tok := token.New()
	for _, args := range [][]string{
		{"migrate"}, {"migrate", "--check"}, {"generation", "raise"}, {"token", "create", "admin"}, {"token", "list"},
		{"token", "add", "runner", "--id", id, "--sha256", token.Hash(tok), "--tenant=acme", "--runtime=a", "--json"}, {"token", "revoke", id},
	} {
		exit, out, errs := under(t, env, nil, args...)
		if exit != 0 {
			t.Errorf("%q without the key: exit %d, %s", args, exit, errs)
		}
		if args[0] == "token" && args[1] == "add" {
			var got map[string]any
			if err := json.Unmarshal([]byte(out), &got); err != nil || got["result"] != "added" || got["runtime_ids"] != nil {
				t.Errorf("a runner token without the key: %s, %v; want no identifiers", out, err)
			}
		}
	}
	for _, args := range [][]string{{"tenants"}, {"runtimes", "--json"}, {"key", "replace"}, {"serve"}} {
		exit, out, errs := under(t, env, nil, args...)
		if exit == 0 || out != "" || !strings.Contains(errs, "needs the installation key") || !strings.Contains(errs, "BOTCORE_INSTALLATION_KEY_FILE") {
			t.Errorf("%q without the key: exit %d, stdout %q, stderr %q; want it to say what it needs", args, exit, out, errs)
		}
	}
	// A command that makes identifiers refuses a key that isn't the database's, because it
	// would make others than the instances do.
	env["BOTCORE_INSTALLATION_KEY"] = dbtest.Key.Reveal()
	if exit, out, errs := under(t, env, nil, "tenants", "--json"); exit != 0 || out != "[]\n" {
		t.Errorf("before the first start: exit %d, %q, %q", exit, out, errs)
	}
	if exit, _, errs := under(t, env, nil, "serve"); exit != 1 || !strings.Contains(errs, "no whole instance") { // which has compared the key
		t.Fatalf("serve: exit %d, %q", exit, errs)
	}
	other := instkey.New()
	env["BOTCORE_INSTALLATION_KEY"] = other.Reveal()
	id, tok = token.New()
	for _, args := range [][]string{{"tenants"}, {"runtimes"},
		{"token", "add", "runner", "--id", id, "--sha256", token.Hash(tok), "--tenant=acme", "--runtime=a", "--json"}} {
		exit, out, errs := under(t, env, nil, args...)
		// With --json, "token add" says there too how it went.
		quiet := out == "" || args[0] == "token" && strings.Contains(out, `"result": "failed"`)
		if exit != cli.ExitWrongKey || !quiet || !strings.Contains(errs, "BOTCORE_INSTALLATION_KEY_FILE") || shows(out+errs, other) || shows(out+errs, dbtest.Key) {
			t.Errorf("%q with another key: exit %d, stdout %q, stderr %q", args, exit, out, errs)
		}
	}
	if _, out, _ := under(t, env, nil, "token", "list"); strings.Contains(out, id) {
		t.Errorf("a token was stored with another key: %s", out)
	}
}

// fileMode is the mode of a file for a comparison.
func fileMode(t *testing.T, path string) fs.FileMode {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode()
}

// A key that somebody types as an argument is refused, and isn't in the message.
func TestKeyAsAnArgument(t *testing.T) {
	key := instkey.New().Reveal()
	for _, args := range [][]string{{"serve", key}, {"key", "replace", key}, {"key", "create", key}, {"init", key}, {"migrate", key}, {"doctor", key}} {
		exit, out, errs := run(t, args...)
		if exit != 2 || !strings.Contains(errs, "[installation key]") || strings.Contains(out+errs, key[6:20]) {
			t.Errorf("%q: exit %d, and the message shows the key or says nothing of it", args[:len(args)-1], exit)
		}
	}
}

package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// standin is a program in the place of kubectl. It notes its arguments and what it reads,
// and answers as the files in its directory say.
type standin struct {
	t    *testing.T
	dir  string
	path string
}

// The calls are numbered, so that what each one read stays with its arguments. A Secret
// is a file whose name has its namespace, and "create" doesn't replace one either.
const standinScript = `#!/bin/sh
cd "$(dirname "$0")" || exit 9
n=$(ls calls | wc -l | tr -d ' ')
for a in "$@"; do printf '%s\n' "$a"; done > "calls/$n"
case "$1 $2" in
"config current-context") cat context 2>/dev/null || { echo "error: current-context is not set" >&2; exit 1; } ;;
"config view") case "$5$4" in *clusters*) echo the-cluster ;; *namespace*) cat namespace 2>/dev/null ;; esac ;;
"auth can-i") if [ -e switched ]; then cp switched context; fi; if [ -e "may/$6" ]; then echo yes; else echo no; exit 1; fi ;;
"create --namespace")
	cat > "stdin/$n"
	name=$(sed -n 's/.*"name":"\([^"]*\)".*/\1/p' "stdin/$n")
	if [ -e broken ]; then echo "error: the server is on fire" >&2; exit 1; fi
	if [ -e "secrets/$3.$name" ]; then echo "Error from server (AlreadyExists): error when creating \"STDIN\": secrets \"$name\" already exists" >&2; exit 1; fi
	cp "stdin/$n" "secrets/$3.$name"
	in=$(cat context); while [ $# -gt 0 ]; do if [ "$1" = --context ]; then in=$2; fi; shift; done
	echo "$in" > "made-in"
	echo "secret/$name created" ;;
*) echo "unexpected: $*" >&2; exit 9 ;;
esac
`

func newStandin(t *testing.T, may ...string) *standin {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the stand-in for kubectl is a shell script")
	}
	k := &standin{t: t, dir: t.TempDir()}
	k.path = filepath.Join(k.dir, "kubectl")
	for _, sub := range []string{"calls", "stdin", "secrets", "may"} {
		if err := os.Mkdir(filepath.Join(k.dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	k.write("context", "the-context\n")
	k.write("namespace", "bots\n")
	for _, namespace := range may {
		k.write(filepath.Join("may", namespace), "")
	}
	if err := os.WriteFile(k.path, []byte(standinScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return k
}

func (k *standin) write(name, text string) {
	k.t.Helper()
	if err := os.WriteFile(filepath.Join(k.dir, name), []byte(text), 0o644); err != nil {
		k.t.Fatal(err)
	}
}

func (k *standin) all(sub string) map[string]string {
	k.t.Helper()
	files, err := os.ReadDir(filepath.Join(k.dir, sub))
	if err != nil {
		k.t.Fatal(err)
	}
	out := map[string]string{}
	for _, f := range files {
		b, err := os.ReadFile(filepath.Join(k.dir, sub, f.Name()))
		if err != nil {
			k.t.Fatal(err)
		}
		out[f.Name()] = string(b)
	}
	return out
}

// creates is how many Secrets it was told to make.
func (k *standin) creates() int { return len(k.all("stdin")) }

var keyText = regexp.MustCompile(`bck_1_[A-Z2-7]{52}_[A-Z2-7]{8}`)

// answers runs "botcore init" for somebody who types these lines, and returns the key
// that it showed. Whatever happens, the key is on stdout once, and neither on stderr nor
// in an argument of kubectl. The working directory is new.
func (k *standin) answers(lines ...string) (exit int, out, errs string, key instkey.Key) {
	k.t.Helper()
	exit, out, errs = under(k.t, map[string]string{"BOTCORE_NONSENSE": "1"}, func(e *cli.Env) {
		e.Kubectl, e.Terminal, e.InputTerminal = k.path, true, true
		e.Stdin = strings.NewReader(strings.Join(append(lines, ""), "\n"))
	}, "init")
	shown := keyText.FindAllString(out, -1)
	if len(shown) != 1 {
		k.t.Fatalf("exit %d, the key is on stdout %d times:\n%s%s", exit, len(shown), out, errs)
	}
	key, err := instkey.Parse(shown[0])
	if err != nil {
		k.t.Fatal(err)
	}
	if rest := strings.Replace(out, key.Reveal(), "", 1); shows(errs, key) || shows(rest, key) {
		k.t.Errorf("more than one place shows the key:\n%s%s", rest, errs)
	}
	for n, args := range k.all("calls") {
		if shows(args, key) {
			k.t.Errorf("call %s of kubectl has the key in its arguments: %q", n, args)
		}
	}
	return exit, out, errs, key
}

// inSecret checks that the Secret has the key.
func (k *standin) inSecret(namespace, name string, key instkey.Key) {
	k.t.Helper()
	var got struct {
		APIVersion, Kind, Type string
		Metadata               struct{ Name, Namespace string }
		StringData             map[string]string
	}
	manifest := k.all("secrets")[namespace+"."+name]
	if err := json.Unmarshal([]byte(manifest), &got); err != nil {
		k.t.Fatalf("the Secret %s in %s: %v, %q", name, namespace, err, k.all("secrets"))
	}
	if got.APIVersion != "v1" || got.Kind != "Secret" || got.Type != "Opaque" || got.Metadata.Name != name || got.Metadata.Namespace != namespace ||
		len(got.StringData) != 1 || got.StringData["key"] != key.Reveal() {
		k.t.Errorf("the Secret %s in %s isn't one with the key under \"key\"", name, namespace)
	}
}

func says(t *testing.T, what, text string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(text, want) {
			t.Errorf("%s: it doesn't say %q:\n%s", what, want, text)
		}
	}
}

// ends are the settings that it ends with, for a Secret and a file.
func ends(secret, file string) []string {
	return []string{"installationKey.existingSecret.name=" + secret, "spec.installationKeySecret: {name: " + secret + ", key: key}", "BOTCORE_INSTALLATION_KEY_FILE=" + file}
}

func empty(t *testing.T) {
	t.Helper()
	if left, err := os.ReadDir("."); err != nil || len(left) > 0 {
		t.Errorf("it wrote %v, %v", left, err)
	}
}

func TestInitMakesTheSecret(t *testing.T) {
	t.Chdir(t.TempDir())
	k := newStandin(t, "bots")
	exit, out, errs, key := k.answers("y", "y")
	if exit != 0 || errs != "" {
		t.Errorf("exit %d, %q", exit, errs)
	}
	k.inSecret("bots", "botcore-installation-key", key)
	// What it is about to do is there before the question.
	before, _, _ := strings.Cut(out, "Create this Secret?")
	says(t, "before the question", before, "the-context", "the-cluster", "bots", "botcore-installation-key", "password manager", "If the key is lost", "Is the key saved?")
	says(t, "at the end", out, ends("botcore-installation-key", "FILE")...)
	empty(t)
}

// Somebody can put it elsewhere, and is asked again with the new place.
func TestInitChangesThePlace(t *testing.T) {
	t.Chdir(t.TempDir())
	k := newStandin(t, "bots", "prod")
	exit, out, _, key := k.answers("yes", "c", "prod", "their-key", "YES")
	if exit != 0 || k.creates() != 1 {
		t.Errorf("exit %d, %d Secrets", exit, k.creates())
	}
	k.inSecret("prod", "their-key", key)
	says(t, "the end", out, ends("their-key", "FILE")...)

	// Not where this person may make none. Nothing changes then, and an empty answer keeps
	// what was there.
	k = newStandin(t, "bots")
	exit, out, _, key = k.answers("y", "c", "prod", "their-key", "c", "", "mine", "y")
	if exit != 0 || k.creates() != 1 {
		t.Errorf("exit %d, %d Secrets", exit, k.creates())
	}
	says(t, "without access to the other namespace", out, "may not create Secrets in the namespace prod")
	k.inSecret("bots", "mine", key)
	empty(t)
}

// The Secret goes to the cluster that the person has seen, also if somebody changes the
// current context of kubectl meanwhile.
func TestInitKeepsToTheContextThatItShowed(t *testing.T) {
	k := newStandin(t, "bots")
	k.write("switched", "production\n") // in another terminal, right after botcore has asked
	exit, out, errs, key := k.answers("y", "y")
	if exit != 0 || !strings.Contains(out, "context:   the-context\n") {
		t.Fatalf("exit %d, stdout %q, stderr %q", exit, out, errs)
	}
	k.inSecret("bots", "botcore-installation-key", key)
	in, err := os.ReadFile(filepath.Join(k.dir, "made-in"))
	if err != nil || string(in) != "the-context\n" {
		t.Errorf("the Secret was made in the context %q, %v", in, err)
	}
}

// An existing Secret stays as it is, however often somebody says yes.
func TestInitReplacesNoSecret(t *testing.T) {
	t.Chdir(t.TempDir())
	k := newStandin(t, "bots")
	const theirs = "the key of an installation that runs"
	k.write(filepath.Join("secrets", "bots.botcore-installation-key"), theirs)
	exit, out, _, key := k.answers("y", "y", "y", "c", "", "another-key", "y")
	if exit != 0 || k.creates() != 3 {
		t.Errorf("exit %d after %d tries", exit, k.creates())
	}
	if got := k.all("secrets")["bots.botcore-installation-key"]; got != theirs {
		t.Errorf("the Secret that was there is now %d characters long", len(got))
	}
	says(t, "with a Secret that is there", out, "has a Secret botcore-installation-key already", "never replaced")
	k.inSecret("bots", "another-key", key)
	says(t, "the end", out, ends("another-key", "FILE")...)
	for _, args := range k.all("calls") {
		if verb, _, _ := strings.Cut(args, "\n"); !slices.Contains([]string{"config", "auth", "create"}, verb) {
			t.Errorf("it called kubectl %q", args)
		}
	}
}

// Without a Secret it offers a file: after a no, without the right, without a cluster and
// without kubectl.
func TestInitWritesTheFile(t *testing.T) {
	for name, tc := range map[string]struct {
		change  func(*standin)
		answers []string // before the questions about the file
		says    string
		creates int
	}{
		"a no":                 {nil, []string{"n"}, "No Secret was made", 0},
		"something else":       {nil, []string{"maybe"}, "No Secret was made", 0},
		"no access":            {func(k *standin) { _ = os.Remove(filepath.Join(k.dir, "may", "bots")) }, nil, "may not create Secrets in the namespace bots", 0},
		"no context":           {func(k *standin) { _ = os.Remove(filepath.Join(k.dir, "context")) }, nil, "no current context", 0},
		"no kubectl":           {func(k *standin) { k.path = "" }, nil, "There is no kubectl", 0},
		"a cluster that fails": {func(k *standin) { k.write("broken", "") }, []string{"y"}, "the server is on fire", 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			k := newStandin(t, "bots")
			t.Setenv("PATH", t.TempDir()+string(filepath.ListSeparator)+os.Getenv("PATH"))
			if tc.change != nil {
				tc.change(k)
			}
			if k.path == "" {
				t.Setenv("PATH", t.TempDir())
			}
			exit, out, errs, key := k.answers(append(append([]string{"y"}, tc.answers...), "y", "")...)
			if exit != 0 || errs != "" || k.creates() != tc.creates || len(k.all("secrets")) != 0 {
				t.Errorf("exit %d, %d Secrets, stderr %q", exit, k.creates(), errs)
			}
			const file = "botcore-installation-key"
			says(t, "the output", out, append(ends("botcore-installation-key", file), tc.says,
				"kubectl create secret generic botcore-installation-key --from-file=key="+file)...)
			if b, err := os.ReadFile(file); err != nil || string(b) != key.Reveal()+"\n" {
				t.Errorf("the file has %d characters, %v; want the key", len(b), err)
			}
			if mode := fileMode(t, file); mode != 0o600 {
				t.Errorf("the file has the mode %v", mode)
			}

			// It isn't written over by the next one, who can name another.
			_, out, _, next := k.answers(append(append([]string{"y"}, tc.answers...), "y", "", "y", "second")...)
			says(t, "with a file that is there", out, "never written over", "BOTCORE_INSTALLATION_KEY_FILE=second")
			if b, err := os.ReadFile(file); err != nil || string(b) != key.Reveal()+"\n" {
				t.Errorf("the first file has %d characters, %v", len(b), err)
			}
			if b, err := os.ReadFile("second"); err != nil || string(b) != next.Reveal()+"\n" {
				t.Errorf("the second file has %d characters, %v", len(b), err)
			}

			// And whoever wants no file either has the key where they saved it.
			_ = os.Remove(file)
			_ = os.Remove("second")
			exit, out, _, _ = k.answers(append(append([]string{"y"}, tc.answers...), "n")...)
			if exit != 0 {
				t.Errorf("without a file: exit %d", exit)
			}
			says(t, "without a file", out, append(ends("botcore-installation-key", "FILE"), "stored nowhere but where you saved it")...)
			empty(t)
		})
	}
}

// Nothing is stored before the person says that the key is saved.
func TestInitWaitsUntilTheKeyIsSaved(t *testing.T) {
	t.Chdir(t.TempDir())
	k := newStandin(t, "bots")
	exit, out, _, key := k.answers("n", "", "what?", "y", "y")
	if exit != 0 || strings.Count(out, "Is the key saved?") != 4 || strings.Count(out, "Save it first") != 3 {
		t.Errorf("exit %d:\n%s", exit, out)
	}
	k.inSecret("bots", "botcore-installation-key", key)

	k = newStandin(t, "bots")
	exit, _, errs, _ := k.answers("n", "no")
	if exit != 1 || !strings.Contains(errs, "nothing was stored") || !strings.Contains(errs, "botcore init") {
		t.Errorf("an input that ends: exit %d, %q", exit, errs)
	}
	if calls := k.all("calls"); len(calls) != 0 {
		t.Errorf("kubectl was called before the key was saved: %q", calls)
	}
	empty(t)

	// An input that ends at a later question makes nothing either.
	for i, lines := range [][]string{{"y"}, {"y", "c"}, {"y", "c", "bots"}, {"y", "n"}, {"y", "n", "y"}} {
		k := newStandin(t, "bots")
		exit, _, errs, _ := k.answers(lines...)
		if exit != 1 || !strings.Contains(errs, "input ended") || k.creates() != 0 {
			t.Errorf("%d: an input that ends after %q: exit %d, %q, %d Secrets", i, lines, exit, errs, k.creates())
		}
		empty(t)
	}
}

// Ctrl-C ends it at each question, although the terminal goes on waiting for a line, and
// nothing is stored.
func TestInitStops(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, typed := range []string{"", "y\n", "y\nc\n", "y\nn\n", "y\nn\ny\n"} {
		k := newStandin(t, "bots")
		ctx, stop := context.WithCancel(t.Context())
		in, keyboard := io.Pipe()
		defer keyboard.Close()
		go func() {
			_, _ = io.WriteString(keyboard, typed)
			_, _ = keyboard.Write(nil) // returns once somebody reads the line that never comes
			stop()
		}()
		var out, errs bytes.Buffer
		ended := make(chan int, 1)
		go func() {
			ended <- cli.Run(ctx, cli.Env{Args: []string{"init"}, Kubectl: k.path, Terminal: true, InputTerminal: true,
				Stdin: in, Stdout: &out, Stderr: &errs})
		}()
		select {
		case exit := <-ended:
			if exit != 1 || !strings.Contains(errs.String(), "it was stopped") || k.creates() != 0 {
				t.Errorf("after %q: exit %d, %q, %d Secrets", typed, exit, errs.String(), k.creates())
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("after %q: it goes on", typed)
		}
		empty(t)
	}
}

// Without a terminal there is nobody to ask, and no key is made.
func TestInitWithoutATerminal(t *testing.T) {
	t.Chdir(t.TempDir())
	k := newStandin(t, "bots")
	for _, tc := range []struct{ out, in bool }{{false, false}, {true, false}, {false, true}} {
		exit, out, errs := under(t, nil, func(e *cli.Env) {
			e.Kubectl, e.Terminal, e.InputTerminal, e.Stdin = k.path, tc.out, tc.in, strings.NewReader("y\ny\n")
		}, "init")
		if exit != 1 || out != "" || !strings.Contains(errs, "botcore key create") || keyText.MatchString(errs) {
			t.Errorf("%+v: exit %d, stdout %q, stderr %q", tc, exit, out, errs)
		}
	}
	if calls := k.all("calls"); len(calls) != 0 {
		t.Errorf("kubectl was called: %q", calls)
	}
	if exit, _, errs := run(t, "init", "now"); exit != 2 || !strings.Contains(errs, `"now"`) {
		t.Errorf("an argument: exit %d, %q", exit, errs)
	}
	empty(t)
}

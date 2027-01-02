package command

import (
	"encoding/json"
	"errors"
	"go/format"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func project(t *testing.T, files map[string]string) (dir string, read func(string) string) {
	t.Helper()
	dir = t.TempDir()
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir, func(name string) string {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Error(err)
		}
		return string(b)
	}
}

func TestStarterLanguage(t *testing.T) {
	const mod, pkg = "module x\n", "{}"
	for name, tc := range map[string]struct {
		files map[string]string
		lang  string
		want  string // a file, or what the error says
	}{
		"go":            {map[string]string{"go.mod": mod}, "", "starter/main.go"},
		"node":          {map[string]string{"package.json": pkg}, "", "starter/runner.mts"},
		"both":          {map[string]string{"go.mod": mod, "package.json": pkg}, "", "--lang"},
		"both, told":    {map[string]string{"go.mod": mod, "package.json": pkg}, "go", "starter/main.go"},
		"neither":       {nil, "", "--lang"},
		"neither, told": {nil, "ts", "package.json"},
		"another":       {nil, "rust", "rust"},
	} {
		dir, _ := project(t, tc.files)
		s, err := WriteStarter(StarterOptions{Lang: tc.lang, Dir: dir})
		if !strings.Contains(tc.want, ".") {
			if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err != nil || !strings.Contains(strings.Join(s.Files, " "), tc.want) {
			t.Errorf("%s: wrote %q, %v", name, s.Files, err)
		}
	}
}

// Nothing of the project is lost, and either all files are written or none.
func TestStarterOverwritesNothing(t *testing.T) {
	const mod = "module mine\n\ngo 1.26.0\n"
	dir, read := project(t, map[string]string{"go.mod": mod})
	o := StarterOptions{Dir: dir}
	if _, err := WriteStarter(o); err != nil {
		t.Fatal(err)
	}
	if read("go.mod") != mod {
		t.Errorf("go.mod is now %q", read("go.mod"))
	}
	for _, name := range []string{"main.go", "runner.go", "client.go"} {
		text := read("starter/" + name)
		if formatted, err := format.Source([]byte(text)); err != nil || string(formatted) != text {
			t.Errorf("%s isn't formatted: %v", name, err)
		}
	}
	if err := errors.Join(os.WriteFile(filepath.Join(dir, "starter/runner.go"), []byte("mine"), 0o644), os.Remove(filepath.Join(dir, "starter/client.go"))); err != nil {
		t.Fatal(err)
	}
	var e *Error
	if _, err := WriteStarter(o); !errors.As(err, &e) || !strings.Contains(e.Message, "starter/main.go, starter/runner.go already") || !strings.Contains(e.Fix, "--force") {
		t.Errorf("a second time: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "starter/client.go")); err == nil || read("starter/runner.go") != "mine" {
		t.Error("it wrote although a file was there")
	}
	o.Force = true
	if _, err := WriteStarter(o); err != nil || read("starter/runner.go") == "mine" {
		t.Errorf("with --force: %v", err)
	}
}

// What the project has already need not be installed again.
func TestStarterNamesWhatIsMissing(t *testing.T) {
	for pkg, want := range map[string]string{
		"{}": "npm install @botcore/sdk|npm install --save-dev @botcore/cli|npx botcore dev --run .",
		`{"dependencies": {"@botcore/sdk": "1"}}`:                                           "npm install --save-dev @botcore/cli|npx botcore dev --run .",
		`{"dependencies": {"@botcore/sdk": "1"}, "devDependencies": {"@botcore/cli": "1"}}`: "npx botcore dev --run .",
	} {
		dir, _ := project(t, map[string]string{"package.json": pkg})
		s, err := WriteStarter(StarterOptions{Dir: dir})
		if got := strings.Join(s.Next, "|"); err != nil || !strings.HasPrefix(got, want+"|npm run starter:client") {
			t.Errorf("%s: go on with %q, %v", pkg, got, err)
		}
	}
}

func TestModuleName(t *testing.T) {
	for dir, want := range map[string]string{"My App": "my-app", "x_1": "x_1", "été": "t", "…": "app", "go": "app", "Go": "app", "toolchain": "app"} {
		if got := moduleName(dir); got != want {
			t.Errorf("%q: %q, want %q", dir, got, want)
		}
	}
}

func TestAddScripts(t *testing.T) {
	for name, tc := range map[string]struct {
		old   string
		taken []string
	}{
		"empty":             {"{}", nil},
		"one line":          {`{"name":"x"}`, nil},
		"empty scripts":     {"{\n  \"scripts\": {}\n}\n", nil},
		"scripts":           {"{\n  \"scripts\": {\n    \"test\": \"a\"\n  },\n  \"b\": 1\n}\n", nil},
		"scripts elsewhere": {`{"x":{"scripts":{"no":1}},"y":["scripts",{}],"scripts":{"test":"a"}}`, nil},
		"taken":             {`{"scripts":{"botcore":"mine"}}`, []string{"botcore"}},
	} {
		next, taken, err := addScripts([]byte(tc.old))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var was, is map[string]any
		if err := errors.Join(json.Unmarshal([]byte(tc.old), &was), json.Unmarshal(next, &is)); err != nil {
			t.Fatal(err)
		}
		got, _ := is["scripts"].(map[string]any)
		want, _ := was["scripts"].(map[string]any)
		if want == nil {
			want = map[string]any{}
		}
		for _, s := range scripts {
			if _, ok := want[s.name]; !ok {
				want[s.name] = s.command
			}
		}
		delete(was, "scripts")
		delete(is, "scripts")
		if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(was, is) || !reflect.DeepEqual(taken, tc.taken) {
			t.Errorf("%s: %s, taken %q", name, next, taken)
		}
		if again, _, err := addScripts(next); err != nil || string(again) != string(next) {
			t.Errorf("%s, a second time: %s, %v", name, again, err)
		}
	}
	for _, bad := range []string{"", "[]", "{", "{} // and a comment", `{"scripts":[]}`, `{"scripts":null}`} {
		if next, _, err := addScripts([]byte(bad)); err == nil {
			t.Errorf("%q became %q", bad, next)
		}
	}
}

// If one file can't be written, the project is as it was, and new can be run again.
func TestStarterTakesBack(t *testing.T) {
	const pkg = "{\n  \"name\": \"x\"\n}\n"
	dir, read := project(t, map[string]string{"package.json": pkg})
	w := &writing{}
	w.add(dir, "starter/deep/runner.mts", []byte("new"))
	w.add(dir, "package.json", []byte("{}"))
	w.add(dir, "package.json/below", nil) // no such thing can be
	if err := w.run(); err == nil || !strings.Contains(err.Error(), "nothing was changed") {
		t.Errorf("run says %v", err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 1 || read("package.json") != pkg {
		t.Errorf("the project has %v, %v, and package.json is %q", left, err, read("package.json"))
	}

	// package.json keeps its mode, and nothing is left beside it.
	if err := os.Chmod(filepath.Join(dir, "package.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteStarter(StarterOptions{Dir: dir}); err != nil {
		t.Fatal(err)
	}
	if i, err := os.Stat(filepath.Join(dir, "package.json")); err != nil || i.Mode().Perm()&0o077 != 0 && filepath.Separator == '/' {
		t.Errorf("package.json now has %v, %v", i.Mode(), err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 3 || !strings.Contains(read("package.json"), "starter:runner") {
		t.Errorf("the project has %v, %v", left, err)
	}
}

// A new that fails at package.json leaves no files that the next one would trip
// over.
func TestStarterFailsAtTheEnd(t *testing.T) {
	dir, _ := project(t, nil)
	if err := os.Mkdir(filepath.Join(dir, "package.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	if s, err := WriteStarter(StarterOptions{Lang: "ts", Dir: dir}); err == nil {
		t.Errorf("wrote %v", s.Files)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 1 {
		t.Errorf("it left %v, %v", left, err)
	}
}

func TestStarterFollowsNoLinks(t *testing.T) {
	away, read := project(t, map[string]string{"precious": "mine", "package.json": "{}"})
	link := func(dir, name, to string) {
		t.Helper()
		if err := os.Symlink(filepath.Join(away, to), filepath.Join(dir, name)); err != nil {
			t.Skip("no symbolic links here:", err)
		}
	}
	dir, _ := project(t, map[string]string{"package.json": "{}"})
	link(dir, "starter", "")
	if _, err := WriteStarter(StarterOptions{Dir: dir, Force: true}); err == nil {
		t.Error("it wrote through a link in the place of the directory")
	}
	dir, _ = project(t, map[string]string{"package.json": "{}"})
	if err := os.Mkdir(filepath.Join(dir, "starter"), 0o755); err != nil {
		t.Fatal(err)
	}
	link(dir, "starter/runner.mts", "precious")
	if _, err := WriteStarter(StarterOptions{Dir: dir, Force: true}); err == nil {
		t.Error("it wrote through a link in the place of a file")
	}
	dir, _ = project(t, nil)
	link(dir, "package.json", "package.json")
	if s, err := WriteStarter(StarterOptions{Dir: dir}); err != nil || !strings.Contains(strings.Join(s.Notes, " "), "starter:runner") {
		t.Errorf("package.json is a link: %+v, %v", s, err)
	}
	if left, err := os.ReadDir(away); err != nil || len(left) != 2 || read("precious") != "mine" || read("package.json") != "{}" {
		t.Errorf("behind the links there is %v, %v", left, err)
	}
}

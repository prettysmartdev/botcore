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

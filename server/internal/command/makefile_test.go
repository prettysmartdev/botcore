package command

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The Makefile has the target that "botcore dev --run" makes, and make can read it.
func TestStarterMakefile(t *testing.T) {
	for lang, want := range map[string]string{"go": "exec go run ./starter runner", "ts": "exec npm run --silent starter:runner"} {
		dir, read := project(t, nil)
		s, err := WriteStarter(StarterOptions{Lang: lang, Dir: dir})
		if err != nil || !slices.Contains(s.Files, "Makefile") || len(s.Notes) > 0 {
			t.Errorf("%s: %+v, %v", lang, s, err)
		}
		if text := read("Makefile"); !strings.HasSuffix(text, "\n.PHONY: botcore/run\nbotcore/run:\n\t"+want+"\n") || !hasTarget(text, runTarget) {
			t.Errorf("%s: the Makefile is\n%s", lang, text)
		}
		if _, err := exec.LookPath("make"); err != nil {
			continue
		}
		cmd := exec.Command("make", "-n", runTarget)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MAKELEVEL=") // those of a make that runs the tests
		if out, err := cmd.CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != want {
			t.Errorf("%s: make says %q, %v", lang, out, err)
		}
	}
}

// A Makefile of the project's own stays as it is, also with --force.
func TestStarterKeepsMakefile(t *testing.T) {
	const without, with = "all:\n\ttrue\n", "all botcore/run: deps\n\ttrue\n"
	added := starterMakefile(starterGo) + "\nmine:\n\ttrue\n"
	for name, tc := range map[string]struct {
		file, text string
		noted      bool
	}{
		"without the target":      {"Makefile", without, true},
		"with the target":         {"Makefile", with, false},
		"makefile":                {"makefile", without, true},
		"GNUmakefile":             {"GNUmakefile", with, false},
		"a starter's, with more":  {"Makefile", added, false},
		"a starter's, as it was":  {"Makefile", starterMakefile(starterGo), false},
		"nothing but the comment": {"Makefile", "# botcore/run: later\n", true},
	} {
		for _, force := range []bool{false, true} {
			dir, read := project(t, map[string]string{"go.mod": "module x\n", tc.file: tc.text})
			s, err := WriteStarter(StarterOptions{Dir: dir, Force: force})
			if err != nil || read(tc.file) != tc.text {
				t.Errorf("%s, force %t: %v, and the file is %q", name, force, err, read(tc.file))
			}
			notes := strings.Join(s.Notes, "\n")
			if tc.noted != (notes != "") || tc.noted && (!strings.Contains(notes, tc.file) || !strings.HasSuffix(notes, strings.Join(runLines(starterGo), "\n"))) {
				t.Errorf("%s, force %t: it notes %q", name, force, notes)
			}
			if left, err := os.ReadDir(dir); err != nil || len(left) != 3 { // no second one beside it
				t.Errorf("%s, force %t: the project has %v, %v", name, force, left, err)
			}
		}
	}
}

// Only --force overwrites the Makefile of a starter in the other language.
func TestStarterOverwritesItsMakefile(t *testing.T) {
	dir, read := project(t, map[string]string{"Makefile": starterMakefile(starterGo)})
	o := StarterOptions{Lang: "ts", Dir: dir}
	if _, err := WriteStarter(o); err != nil || read("Makefile") != starterMakefile(starterGo) {
		t.Errorf("without --force: %v\n%s", err, read("Makefile"))
	}
	o.Force = true
	if _, err := WriteStarter(o); err != nil || read("Makefile") != starterMakefile(starterTS) {
		t.Errorf("with --force: %v\n%s", err, read("Makefile"))
	}
}

func TestStarterMakefileIsLink(t *testing.T) {
	away, read := project(t, map[string]string{"theirs": starterMakefile(starterTS)})
	dir, _ := project(t, map[string]string{"go.mod": "module x\n"})
	if err := os.Symlink(filepath.Join(away, "theirs"), filepath.Join(dir, "Makefile")); err != nil {
		t.Skip("no symbolic links here:", err)
	}
	if s, err := WriteStarter(StarterOptions{Dir: dir, Force: true}); err != nil || slices.Contains(s.Files, "Makefile") || read("theirs") != starterMakefile(starterTS) {
		t.Errorf("%+v, %v", s, err)
	}
}

func TestHasTarget(t *testing.T) {
	for text, want := range map[string]bool{
		"botcore/run:\n": true, "botcore/run :: a\n": true, "a botcore/run: b": true,
		"":                            false,
		".PHONY: botcore/run\n":       false,
		"all: botcore/run\n":          false,
		"botcore/run := 1\n":          false,
		"botcore/run/all:\n":          false,
		"# botcore/run: a\n":          false,
		"all:\n\techo botcore/run: a": false,
	} {
		if got := hasTarget(text, runTarget); got != want {
			t.Errorf("%q: %t, want %t", text, got, want)
		}
	}
}

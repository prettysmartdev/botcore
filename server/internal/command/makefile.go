package command

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// runTarget is what "botcore dev --run" makes in a project to start its runner.
const runTarget = "botcore/run"

// makefileNames are those that make looks for, in its order. It reads the first one
// alone.
var makefileNames = []string{"GNUmakefile", "makefile", "Makefile"}

// runLines are the target as it stands in the Makefile of a starter.
func runLines(lang string) []string {
	command := "go run ./starter runner"
	if lang == starterTS {
		command = "npm run --silent starter:runner"
	}
	return []string{".PHONY: " + runTarget, runTarget + ":", "\texec " + command}
}

// starterMakefile is the Makefile for a project that has none. make 3.81, which macOS
// has, must be able to read it.
func starterMakefile(lang string) string {
	return `# Starts the runner. "` + devRun(lang) + `" starts botcore and this runner together.
# "make ` + runTarget + `" starts the runner alone, beside a "botcore dev" that runs already:
# the starter finds that through .botcore/dev.env.
` + strings.Join(runLines(lang), "\n") + "\n"
}

// devRun is the command that starts botcore and the runner of the project.
func devRun(lang string) string {
	if lang == starterTS {
		return "npx botcore dev --run ."
	}
	return "botcore dev --run ."
}

// makefile adds a Makefile if the project has none. One that is there stays, unless it
// is as a starter wrote it and is to be overwritten.
func (s *Starter) makefile(o StarterOptions, lang string, w *writing) error {
	name, err := findMakefile(o.Dir)
	if err != nil {
		return err
	}
	if name == "" {
		w.add(o.Dir, "Makefile", []byte(starterMakefile(lang)))
		return nil
	}
	file := filepath.Join(o.Dir, name)
	old, err := os.ReadFile(file)
	text := string(old)
	if i, lerr := os.Lstat(file); o.Force && lerr == nil && i.Mode().IsRegular() &&
		(text == starterMakefile(starterGo) || text == starterMakefile(starterTS)) {
		w.add(o.Dir, name, []byte(starterMakefile(lang)))
		return nil
	}
	if err == nil && hasTarget(text, runTarget) {
		return nil
	}
	s.Notes = append(s.Notes, name+` was left as it is. For "`+devRun(lang)+`", add these lines to it:`)
	s.Notes = append(s.Notes, runLines(lang)...)
	return nil
}

// findMakefile is the name of the file that make reads in a directory, or empty. It
// goes by the names in the directory, because on some systems a file is found under
// another name too, such as makefile for Makefile.
func findMakefile(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	for _, name := range makefileNames {
		if slices.ContainsFunc(entries, func(e fs.DirEntry) bool { return e.Name() == name }) {
			return name, nil
		}
	}
	return "", nil
}

// hasTarget reports whether a Makefile has a rule for a target. It doesn't look into
// the files that it includes.
func hasTarget(text, target string) bool {
	for line := range strings.Lines(text) {
		if strings.HasPrefix(line, "\t") { // a command
			continue
		}
		line, _, _ = strings.Cut(line, "#")
		targets, rest, ok := strings.Cut(line, ":")
		variable := strings.HasPrefix(strings.TrimLeft(rest, ":"), "=")
		if ok && !variable && slices.Contains(strings.Fields(targets), target) {
			return true
		}
	}
	return false
}

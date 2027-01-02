package command

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

//go:embed starter
var starters embed.FS

// starterDir is where the starter goes in a project.
const starterDir = "starter"

// The languages of the starter.
const (
	starterGo = "go"
	starterTS = "ts"
)

// StarterOptions are what "botcore new" is told.
type StarterOptions struct {
	// Lang is "go" or "ts". Empty means that of the project.
	Lang string
	// Dir is the project's directory. Empty means the working directory.
	Dir string
	// Force overwrites the files of an earlier starter.
	Force bool
}

// Starter is what was written.
type Starter struct {
	// Files are relative to the project's directory.
	Files []string `json:"files"`
	// Next are the commands to go on with, in the project's directory.
	Next []string `json:"next"`
	// Apart are the commands that start botcore and the runner in a terminal each. Next
	// has one command for both.
	Apart []string `json:"apart"`
	// Notes say what has to be done by hand.
	Notes []string `json:"notes,omitempty"`
}

// scripts are what the starter adds to package.json. Node reads the TypeScript as
// it is. A variable that is set wins over the file.
var scripts = []struct{ name, command string }{
	{"botcore", "botcore dev"},
	{"starter:runner", "node --env-file-if-exists=.botcore/dev.env starter/runner.mts"},
	{"starter:client", "node --env-file-if-exists=.botcore/dev.env starter/client.mts"},
}

// WriteStarter writes an example runner and client into a project. If a file is
// there already, it writes nothing, unless it is told to overwrite.
func WriteStarter(o StarterOptions) (Starter, error) {
	var s Starter
	if o.Dir == "" {
		o.Dir = "."
	}
	lang, err := o.lang()
	if err != nil {
		return s, err
	}
	files, err := starterFiles(lang)
	if err != nil {
		return s, err
	}
	w := &writing{}
	// A link would lead the files out of the project.
	if i, err := os.Lstat(filepath.Join(o.Dir, starterDir)); err == nil && !i.IsDir() {
		return s, &Error{Code: CodeInvalid, Message: "the project has something with the name " + starterDir + " that is no directory, so nothing was written", Fix: "remove or rename it"}
	}
	var there []string
	for _, name := range slices.Sorted(maps.Keys(files)) {
		file := path.Join(starterDir, name)
		i, err := os.Lstat(filepath.Join(o.Dir, file))
		if err == nil && o.Force && !i.Mode().IsRegular() {
			return s, &Error{Code: CodeInvalid, Message: file + " is no plain file, so nothing was written", Fix: "remove it"}
		}
		if err == nil {
			there = append(there, file)
		}
		w.add(o.Dir, file, files[name])
	}
	if len(there) > 0 && !o.Force {
		return s, &Error{Code: CodeInvalid, Message: "the project has " + strings.Join(there, ", ") + " already, so nothing was written",
			Fix: "use --force to overwrite, or remove the directory " + starterDir}
	}
	if err := s.makefile(o, lang, w); err != nil {
		return Starter{}, err
	}
	if lang == starterGo {
		err = s.goModule(o.Dir, w)
	} else {
		err = s.nodePackage(o.Dir, w)
	}
	if err != nil {
		return Starter{}, err
	}
	if err := w.run(); err != nil {
		return Starter{}, err
	}
	for _, f := range w.files {
		s.Files = append(s.Files, f.name)
	}
	return s, nil
}

// lang is the language of the project unless one is given.
func (o StarterOptions) lang() (string, error) {
	switch o.Lang {
	case starterGo, starterTS:
		return o.Lang, nil
	case "":
	default:
		return "", config.Invalid(fmt.Errorf("--lang is %q; it can be go or ts", o.Lang))
	}
	goes, node := exists(o.Dir, "go.mod"), exists(o.Dir, "package.json")
	switch {
	case goes && !node:
		return starterGo, nil
	case node && !goes:
		return starterTS, nil
	case goes:
		return "", config.Invalid(errors.New("the project has a go.mod and a package.json; say which one the starter is for with --lang go or --lang ts"))
	}
	return "", config.Invalid(errors.New("the directory has no go.mod and no package.json; say what the starter is to be written in with --lang go or --lang ts"))
}

func exists(dir, name string) bool {
	_, err := os.Stat(filepath.Join(dir, name))
	return err == nil
}

func starterFiles(lang string) (map[string][]byte, error) {
	dir := path.Join("starter", lang)
	entries, err := fs.ReadDir(starters, dir)
	if err != nil {
		return nil, err
	}
	out := map[string][]byte{}
	for _, e := range entries {
		b, err := fs.ReadFile(starters, path.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		out[strings.TrimSuffix(e.Name(), ".tmpl")] = b
	}
	return out, nil
}

// goModule makes a go.mod if the project has none.
func (s *Starter) goModule(dir string, w *writing) error {
	// go.mod can be further up. Then this directory is a part of that module.
	above, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	name := moduleName(filepath.Base(above))
	for !exists(above, "go.mod") {
		up := filepath.Dir(above)
		if up == above {
			w.add(dir, "go.mod", []byte("module "+name+"\n\ngo 1.26.0\n"))
			break
		}
		above = up
	}
	s.Next = []string{"go mod tidy", devRun(starterGo), `go run ./starter client "Hello"`}
	s.Apart = []string{"botcore dev", "go run ./starter runner"}
	return nil
}

// moduleName makes the name of a module out of that of a directory.
func moduleName(dir string) string {
	name := strings.Trim(strings.Map(func(r rune) rune {
		if r < unicode.MaxASCII && (unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '_') {
			return unicode.ToLower(r)
		}
		return '-'
	}, dir), "-")
	if name == "" || name == "go" || name == "toolchain" { // Go keeps these for itself
		return "app"
	}
	return name
}

// nodePackage adds the scripts to package.json, or makes one.
func (s *Starter) nodePackage(dir string, w *writing) error {
	file := filepath.Join(dir, "package.json")
	old, err := os.ReadFile(file)
	if errors.Is(err, fs.ErrNotExist) {
		old, err = []byte("{\n  \"private\": true\n}\n"), nil
	}
	if err != nil {
		return err
	}
	var has struct{ Dependencies, DevDependencies map[string]json.RawMessage }
	_ = json.Unmarshal(old, &has) // addScripts says what is wrong with it
	for _, p := range []struct{ name, install string }{{"@botcore/sdk", "npm install "}, {"@botcore/cli", "npm install --save-dev "}} {
		if has.Dependencies[p.name] == nil && has.DevDependencies[p.name] == nil {
			s.Next = append(s.Next, p.install+p.name)
		}
	}
	s.Next = append(s.Next, devRun(starterTS), `npm run starter:client -- "Hello"`)
	s.Apart = []string{"npm run botcore", "npm run starter:runner"}
	next, taken, err := addScripts(old)
	if i, lerr := os.Lstat(file); lerr == nil && !i.Mode().IsRegular() {
		err = errors.New("it is a link")
	}
	if err != nil {
		s.Notes = append(s.Notes, fmt.Sprintf("package.json was left as it is: %v. The scripts to add are:", err))
		for _, sc := range scripts {
			s.Notes = append(s.Notes, fmt.Sprintf("  %q: %q", sc.name, sc.command))
		}
		return nil
	}
	for _, name := range taken {
		s.Notes = append(s.Notes, fmt.Sprintf("package.json has a script %q already, which was left as it is.", name))
	}
	if bytes.Equal(old, next) {
		return nil
	}
	w.add(dir, "package.json", next)
	return nil
}

// addScripts adds the scripts that aren't there to a package.json and leaves every
// other byte as it is. taken are those whose name has another command.
func addScripts(old []byte) (next []byte, taken []string, err error) {
	var before struct {
		Scripts map[string]string `json:"scripts"`
	}
	if err := json.Unmarshal(old, &before); err != nil {
		return nil, nil, err
	}
	var add []string
	for _, sc := range scripts {
		if has, ok := before.Scripts[sc.name]; !ok {
			add = append(add, fmt.Sprintf("%s: %s", quote(sc.name), quote(sc.command)))
		} else if has != sc.command {
			taken = append(taken, sc.name)
		}
	}
	if len(add) == 0 {
		return old, taken, nil
	}
	at, empty, err := objectAt(old, "scripts")
	if err != nil {
		return nil, nil, err
	}
	var text string
	if at >= 0 {
		text = "\n    " + strings.Join(add, ",\n    ")
		if empty {
			text += "\n  "
		}
	} else {
		if at, empty, err = objectAt(old, ""); err != nil {
			return nil, nil, err
		}
		text = "\n  \"scripts\": {\n    " + strings.Join(add, ",\n    ") + "\n  }"
		if empty {
			text += "\n"
		}
	}
	if !empty {
		text += ","
	}
	next = append(append(append([]byte{}, old[:at]...), text...), old[at:]...)
	if !json.Valid(next) {
		return nil, nil, errors.New("the scripts can't be added")
	}
	return next, taken, nil
}

func quote(s string) string { b, _ := json.Marshal(s); return string(b) }

// objectAt finds the place right after the brace that opens the object under a key
// of the outermost one, or with an empty key, that one itself. It is -1 if the key
// isn't there.
func objectAt(text []byte, key string) (at int, empty bool, err error) {
	d := json.NewDecoder(bytes.NewReader(text))
	open := func() (int, bool, error) {
		t, err := d.Token()
		if err != nil {
			return 0, false, err
		}
		if t != json.Delim('{') {
			return 0, false, errors.New("it is no object")
		}
		at := int(d.InputOffset())
		return at, !d.More(), nil
	}
	if at, empty, err = open(); err != nil || key == "" {
		return at, empty, err
	}
	for d.More() {
		name, err := d.Token()
		if err != nil {
			return 0, false, err
		}
		if name == key {
			return open()
		}
		var skip json.RawMessage
		if err := d.Decode(&skip); err != nil {
			return 0, false, err
		}
	}
	return -1, false, nil
}

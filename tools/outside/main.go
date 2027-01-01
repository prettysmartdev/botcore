// Command outside checks that the modules which other people use would work
// outside of this repository, in a release of this copy. In here go.work joins the
// modules, so a build says nothing about that.
//
// It does what a release will do, on this machine: it packs proto, sdk and
// server as they are in the working tree, gives all three one version, and has
// sdk and server require the others at that version. Then it installs the botcore
// binary and builds a program on the public packages from nothing but these
// packed modules and the ones that they need from elsewhere.
//
// So the versions that the committed go.mod files name are replaced before
// anything is built, and it says which. It has to do that, because a change to
// proto and to what uses it is one commit, and no go.mod can name that commit
// before it is on main. Whether the committed versions work is what
// "make committed" checks, on main.
//
// Usage: outside -root <repository>
package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const base = "github.com/prettysmartdev/botcore/"

// published are the modules with a version of their own. proto is first,
// because the others need it.
var published = []string{"proto", "sdk", "server"}

// public are packages that a program outside may import.
var public = []string{"sdk/acp", "sdk/bff", "sdk/client", "sdk/core", "sdk/openresponses", "sdk/runtime", "sdk/runtime/runtimetest",
	"server", "server/botcoretest", "server/driver", "server/driver/bridgetest", "server/driver/queuetest", "server/installation", "server/submit"}

func main() {
	root := flag.String("root", ".", "the repository's root directory")
	flag.Parse()
	if err := run(*root); err != nil {
		fmt.Fprintln(os.Stderr, "outside:", err)
		os.Exit(1)
	}
	fmt.Println("outside: the binary installs and a program builds from the packed modules, as in a release of this copy")
}

func run(root string) error {
	tmp, err := os.MkdirTemp("", "botcore-outside-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	packed := map[string][]file{}
	sum := sha256.New()
	for _, m := range published {
		mod, err := os.ReadFile(filepath.Join(root, m, "go.mod"))
		if err != nil {
			return err
		}
		named, err := checkMod(tmp, m, mod)
		if err != nil {
			return err
		}
		for _, other := range named {
			fmt.Printf("outside: %s/go.mod names %s. That one isn't checked here: the one of this copy takes its place\n", m, other)
		}
		files, err := pack(root, m)
		if err != nil {
			return err
		}
		packed[m] = files
		for _, f := range files {
			fmt.Fprintf(sum, "%s/%s %d\n", m, f.name, len(f.data))
			sum.Write(f.data)
		}
	}
	// Go keeps what it downloads by version, so another content is another one.
	version := fmt.Sprintf("v0.0.0-outside.%x", sum.Sum(nil)[:8])
	proxy := filepath.Join(tmp, "proxy")
	for _, m := range published {
		if err := publish(tmp, proxy, m, version, packed[m]); err != nil {
			return fmt.Errorf("pack %s: %w", m, err)
		}
	}

	bin := filepath.Join(tmp, "bin")
	outside := filepath.Join(tmp, "program")
	if err := os.Mkdir(outside, 0o755); err != nil {
		return err
	}
	next, err := output(tmp, nil, "go", "env", "GOPROXY")
	if err != nil {
		return err
	}
	env := []string{"GOWORK=off", "GOFLAGS=-mod=mod", "GOBIN=" + bin, "GONOSUMDB=" + base + "*",
		"GOPROXY=file://" + filepath.ToSlash(proxy) + "," + strings.TrimSpace(next)}
	if _, err := output(outside, env, "go", "install", base+"server/cmd/botcore@"+version); err != nil {
		return err
	}
	if _, err := output(outside, nil, filepath.Join(bin, "botcore"), "help"); err != nil {
		return err
	}

	var program strings.Builder
	program.WriteString("package main\n\nimport (\n")
	for _, p := range public {
		fmt.Fprintf(&program, "\t_ %q\n", base+p)
	}
	program.WriteString(")\n\nfunc main() {}\n")
	mod := fmt.Sprintf("module example.com/outside\n\ngo 1.26.0\n\nrequire (\n\t%ssdk %s\n\t%sserver %s\n)\n", base, version, base, version)
	if err := errors.Join(os.WriteFile(filepath.Join(outside, "go.mod"), []byte(mod), 0o644),
		os.WriteFile(filepath.Join(outside, "main.go"), []byte(program.String()), 0o644)); err != nil {
		return err
	}
	_, err = output(outside, env, "go", "build", "-o", os.DevNull, ".")
	return err
}

// checkMod refuses what works only in here: a replaced module, or a version of
// one of ours that nobody can get. It returns which of ours the module names.
func checkMod(tmp, module string, mod []byte) ([]string, error) {
	path := filepath.Join(tmp, "check.mod")
	if err := os.WriteFile(path, mod, 0o644); err != nil {
		return nil, err
	}
	out, err := output(tmp, nil, "go", "mod", "edit", "-json", path)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Replace []struct{ Old struct{ Path string } }
		Require []struct{ Path, Version string }
	}
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		return nil, err
	}
	for _, r := range parsed.Replace {
		return nil, fmt.Errorf("%s/go.mod replaces %s; that counts only in here, and \"go install\" refuses it. go.work joins the modules", module, r.Old.Path)
	}
	var named []string
	for _, r := range parsed.Require {
		ours, ok := strings.CutPrefix(r.Path, base)
		if !ok {
			continue
		}
		named = append(named, ours+" "+r.Version)
		if r.Version == "v0.0.0" || strings.HasPrefix(r.Version, "v0.0.0-00010101000000-") {
			return nil, fmt.Errorf("%s/go.mod requires %s at %s, which doesn't exist; name a tag or a commit on main", module, r.Path, r.Version)
		}
	}
	return named, nil
}

type file struct {
	name string // in the module, with slashes
	data []byte
}

// pack reads the files that a version of a module would have. git knows them,
// also those that are not committed yet.
func pack(root, module string) ([]file, error) {
	list, err := output(root, nil, "git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", module)
	if err != nil {
		return nil, err
	}
	var out []file
	add := func(name, path string) error {
		data, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil // deleted, and that isn't committed yet
		}
		out = append(out, file{name, data})
		return err
	}
	for name := range strings.SplitSeq(strings.TrimRight(list, "\x00"), "\x00") {
		if err := add(strings.TrimPrefix(name, module+"/"), filepath.Join(root, name)); err != nil {
			return nil, err
		}
	}
	// Go adds the repository's licence to a module that has none.
	return out, add("LICENSE", filepath.Join(root, "LICENSE"))
}

// publish puts a version of a module into a directory that Go can use as a
// proxy.
func publish(tmp, proxy, module, version string, files []file) error {
	dir := filepath.Join(proxy, filepath.FromSlash(base+module), "@v")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var packed bytes.Buffer
	var mod []byte
	z := zip.NewWriter(&packed)
	for _, f := range files {
		if f.name == "go.mod" {
			var err error
			if f.data, err = released(tmp, f.data, version); err != nil {
				return err
			}
			mod = f.data
		}
		w, err := z.Create(base + module + "@" + version + "/" + f.name)
		if err != nil {
			return err
		}
		if _, err := w.Write(f.data); err != nil {
			return err
		}
	}
	if err := z.Close(); err != nil {
		return err
	}
	info, err := json.Marshal(map[string]any{"Version": version, "Time": time.Unix(0, 0).UTC()})
	if err != nil {
		return err
	}
	for name, data := range map[string][]byte{"list": []byte(version + "\n"), version + ".info": info, version + ".mod": mod, version + ".zip": packed.Bytes()} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// released is a go.mod as the release makes it: with this version of the other
// modules.
func released(tmp string, mod []byte, version string) ([]byte, error) {
	path := filepath.Join(tmp, "released.mod")
	if err := os.WriteFile(path, mod, 0o644); err != nil {
		return nil, err
	}
	for _, m := range published {
		if bytes.Contains(mod, []byte(base+m+" v")) {
			if _, err := output(tmp, nil, "go", "mod", "edit", "-require="+base+m+"@"+version, path); err != nil {
				return nil, err
			}
		}
	}
	return os.ReadFile(path)
}

// output runs a command and returns what it printed. env comes on top of this
// process's own.
func output(dir string, env []string, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	var errs bytes.Buffer
	cmd.Stderr = &errs
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s %s: %w\n%s", filepath.Base(name), strings.Join(args, " "), err, errs.String())
	}
	return string(out), nil
}

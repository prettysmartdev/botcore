// Command layers checks that every package imports only what its layer allows,
// as set out in aspec/architecture/grand-architecture.md. The rules are in
// rules.go.
//
// Usage: layers -root <repository> <module directory>...
//
// It also checks what a package shows to those that import it, where its rule says
// so: a layer that hands on a type of a lower one is as good as an import of that.
//
// It reads the files and imports `go list` reports, so files that a build
// constraint excludes on this platform are not checked.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

func main() {
	repo := flag.String("root", ".", "the repository's root directory")
	flag.Parse()
	if flag.NArg() == 0 {
		fmt.Fprintln(os.Stderr, "layers: name at least one module directory")
		os.Exit(2)
	}

	packages, problems, err := run(*repo, flag.Args())
	if err != nil {
		fmt.Fprintln(os.Stderr, "layers:", err)
		os.Exit(2)
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, "layers:", p)
	}
	if len(problems) > 0 {
		os.Exit(1)
	}
	fmt.Printf("layers: %d packages follow the rules\n", packages)
}

// run checks the modules, which are directories in repo. It returns how many
// packages they have, and what breaks the rules.
func run(repo string, modules []string) (packages int, problems []string, err error) {
	for _, module := range modules {
		dir := filepath.Join(repo, module)
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); errors.Is(err, os.ErrNotExist) {
			fmt.Printf("layers: %s is not there, skipped\n", module)
			continue
		}
		pkgs, unreadable, err := list(dir)
		if err != nil {
			return 0, nil, fmt.Errorf("%s: %w", module, err)
		}
		packages += len(pkgs)
		names := map[string]string{}
		for _, p := range pkgs {
			if p.name != "" {
				names[p.path] = p.name
			}
		}
		for _, p := range pkgs {
			problems = append(problems, check(p)...)
			shows, err := checkShows(p, names)
			if err != nil {
				return 0, nil, fmt.Errorf("%s: %w", module, err)
			}
			problems = append(problems, shows...)
		}
		problems = append(problems, unreadable...)
	}
	return packages, problems, nil
}

// listed is the part of `go list -json` output that matters here.
type listed struct {
	ImportPath string
	Dir        string
	Name       string
	GoFiles    []string // without the test files
	ForTest    string   // set on the variants -test adds
	Imports    []string
	Error      *struct{ Err string }
}

// list returns the packages of the module in dir with their imports, and a
// message for each package whose imports could not be read in full.
func list(dir string) ([]pkg, []string, error) {
	// -e reports a broken package instead of stopping at it, so an import that
	// breaks both Go's rules and ours is still named by ours.
	cmd := exec.Command("go", "list", "-e", "-test", "-json=ImportPath,Dir,Name,GoFiles,ForTest,Imports,Error", "./...")
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, nil, fmt.Errorf("go list: %w", err)
	}
	return parse(strings.NewReader(string(out)))
}

// parse reads the output of `go list -test -json`. With -test a package appears
// as itself, and once more for each way its tests build it: "p [p.test]" holds
// its own files and its internal tests, "p_test [p.test]" its external tests,
// and "p.test" the generated main. The imports a variant adds are the tests'.
func parse(r io.Reader) ([]pkg, []string, error) {
	var order []string
	byPath := map[string]*pkg{}
	var variants []listed
	var unreadable []string

	dec := json.NewDecoder(r)
	for {
		var l listed
		if err := dec.Decode(&l); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, nil, fmt.Errorf("read go list output: %w", err)
		}
		if l.Error != nil {
			unreadable = append(unreadable, fmt.Sprintf("%s: %s", l.ImportPath, l.Error.Err))
		}
		switch {
		case l.ForTest != "":
			variants = append(variants, l)
		case strings.HasSuffix(l.ImportPath, ".test"):
			// The generated main imports only the package and its tests.
		default:
			order = append(order, l.ImportPath)
			byPath[l.ImportPath] = &pkg{path: l.ImportPath, dir: l.Dir, name: l.Name, files: l.GoFiles, imports: l.Imports}
		}
	}

	for _, v := range variants {
		name, _, _ := strings.Cut(v.ImportPath, " [")
		// Another package rebuilt against the one under test adds nothing new.
		if name != v.ForTest && name != v.ForTest+"_test" {
			continue
		}
		p := byPath[v.ForTest]
		if p == nil {
			return nil, nil, fmt.Errorf("go list gave %s without %s", v.ImportPath, v.ForTest)
		}
		for _, imp := range v.Imports {
			// An import of a rebuilt package is written "q [p.test]".
			imp, _, _ = strings.Cut(imp, " [")
			if !slices.Contains(p.imports, imp) && !slices.Contains(p.testImports, imp) {
				p.testImports = append(p.testImports, imp)
			}
		}
	}

	pkgs := make([]pkg, len(order))
	for i, path := range order {
		pkgs[i] = *byPath[path]
	}
	return pkgs, unreadable, nil
}

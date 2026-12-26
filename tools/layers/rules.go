package main

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// root is the import path every botcore module sits under. The rules below use
// paths relative to it.
const root = "github.com/prettysmartdev/botcore"

// A rule says what the packages matching pkgs may import from botcore. Imports
// from outside botcore are never checked, and a package may always be imported
// by its own external tests.
//
// A pattern is a path relative to root. One ending in "/..." matches that path
// and everything under it.
type rule struct {
	layer string   // the name used in messages
	pkgs  []string // the packages the rule is for
	may   []string // what any of their files may import
	tests []string // what only their test files may import, as well as may
}

// The layers of the server, named once so the rules read like the tables in
// aspec/architecture/grand-architecture.md.
const (
	driver = "server/driver"
	model  = "server/internal/data/model"
	l0     = "server/internal/data/..."
	// dbtest gives the tests of every layer a real database.
	dbtest    = "server/internal/data/dbtest"
	storetest = "server/internal/data/store/storetest"
	// The suites for drivers. They are public, so that a module outside can run
	// them, and stand on the layers that they test a driver with.
	queuetest  = "server/driver/queuetest"
	bridgetest = "server/driver/bridgetest"
	l1         = "server/internal/engine/..."
	l2         = "server/internal/command"
	rpc        = "server/internal/rpc/..."
	cli        = "server/internal/cli/..."
	tui        = "server/internal/tui"
	instance   = "server/internal/instance"
	embedded   = "server"
	// botcoretest is for the tests of programs outside.
	botcoretest = "server/botcoretest"
	schemas     = "proto/..."
	core        = "sdk/core"
	wire        = "sdk/internal/wire"
	runtime     = "sdk/runtime"
	// runtimetest is the public helper for testing a runtime. It builds on
	// wiretest, so that a runtime's author needs neither.
	runtimetest = "sdk/runtime/runtimetest"
)

// rules covers every package in the repository. The first rule that matches a
// package applies. A package that none matches is an error, so a new one has to
// be given a layer.
var rules = []rule{
	{layer: "contract", pkgs: []string{driver}},
	// The store suite sets up the databases it runs on.
	{layer: "L0 store suite", pkgs: []string{storetest}, may: []string{driver, l0, dbtest}},
	{
		// It counts through a function that it is given, and asks no database.
		layer: "L0 tenants",
		pkgs:  []string{"server/internal/data/tenants"},
		may:   []string{model, "server/internal/data/store"},
	},
	{layer: "L0 data", pkgs: []string{l0}, may: []string{driver, l0}},
	// The queue suite runs a queue on a real store.
	{layer: "L1 queue suite", pkgs: []string{queuetest}, may: []string{driver, l0, l1, dbtest}},
	// The bridge suite runs a bridge on whole instances.
	{layer: "L2 bridge suite", pkgs: []string{bridgetest}, may: []string{driver, l0, l1, l2, dbtest}},
	{layer: "L1 engine", pkgs: []string{l1}, may: []string{driver, l0, l1}, tests: []string{queuetest}},
	{layer: "L2 command", pkgs: []string{l2}, may: []string{driver, l0, l1, l2}},
	{
		layer: "L3 rpc",
		pkgs:  []string{rpc},
		may:   []string{driver, model, l2, rpc, schemas},
		// End-to-end tests build a real server on the layers below.
		tests: []string{l0, l1, queuetest},
	},
	{
		layer: "L3 submit",
		pkgs:  []string{"server/submit"},
		may:   []string{driver, model, l2},
		tests: []string{l0},
	},
	{layer: "L3 cli", pkgs: []string{cli}, may: []string{driver, model, l2, cli}},
	{
		// The view in a terminal is a client like any other. Its tests give it a
		// botcore and a runner.
		layer: "L3 tui",
		pkgs:  []string{tui},
		may:   []string{core, "sdk/client"},
		tests: []string{embedded, botcoretest, runtime},
	},
	{
		// The life of one botcore. Its tests make calls to it.
		layer: "L4 instance",
		pkgs:  []string{instance},
		may:   []string{driver, model, l2, rpc},
		tests: []string{dbtest, schemas},
	},
	// The entry points don't get the RPC frontend, so neither can put an instance
	// together in a way of its own.
	{
		layer: "L4 entry",
		pkgs:  []string{"server/cmd/botcore"},
		may:   []string{driver, l2, cli, tui, instance},
	},
	{
		// The library that a program embeds. Its tests make calls to it.
		layer: "L4 entry",
		pkgs:  []string{embedded},
		may:   []string{driver, l2, instance},
		tests: []string{schemas},
	},
	// The helper for tests of programs, on what a program that embeds botcore has.
	{layer: "L4 test helper", pkgs: []string{botcoretest}, may: []string{embedded}, tests: []string{driver}},

	{layer: "S0 core", pkgs: []string{core}},
	{layer: "S1 wire", pkgs: []string{wire + "/..."}, may: []string{core, wire + "/...", schemas}},
	{layer: "S2 runtimetest", pkgs: []string{runtimetest}, may: []string{core, wire, wire + "/wiretest", runtime}},
	{
		layer: "S2 runtime",
		pkgs:  []string{"sdk/runtime/..."},
		may:   []string{core, wire, "sdk/runtime/..."},
		tests: []string{wire + "/wiretest"},
	},
	{
		layer: "S2 client",
		pkgs:  []string{"sdk/client/..."},
		may:   []string{core, wire, "sdk/client/..."},
		tests: []string{wire + "/wiretest"},
	},
	// The adapters use only what a user's own runtime can use.
	// Stand-ins for what an adapter talks to. They speak only the other side's
	// protocol, so an example can use them as well as the adapter's tests.
	{layer: "S3 stand-in", pkgs: []string{"sdk/openresponses/openresponsestest", "sdk/acp/testagent"}},
	{
		layer: "S3 openresponses",
		pkgs:  []string{"sdk/openresponses/..."},
		may:   []string{core, runtime, "sdk/openresponses/..."},
		tests: []string{runtimetest},
	},
	{
		layer: "S3 acp",
		pkgs:  []string{"sdk/acp/..."},
		may:   []string{core, runtime, "sdk/acp/..."},
		tests: []string{runtimetest},
	},
	{
		// Its tests script a botcore for the client.
		layer: "S3 bff",
		pkgs:  []string{"sdk/bff/..."},
		may:   []string{core, "sdk/client", "sdk/bff/..."},
		tests: []string{schemas},
	},

	// Its kill tests are a client too: they submit turns and read the log.
	{
		layer: "awman kill tests",
		pkgs:  []string{"awman/killtest/..."},
		may:   []string{core, runtime, "awman/..."},
		tests: []string{"sdk/client"},
	},
	// The awman runner is a runtime on the public API, like a user's own.
	{
		layer: "awman runner",
		pkgs:  []string{"awman/..."},
		may:   []string{core, runtime, "awman/..."},
		tests: []string{runtimetest},
	},

	{layer: "schema", pkgs: []string{schemas}, may: []string{schemas}},
	// Go itself keeps the example out of sdk/internal and server/internal. It
	// embeds botcore, and its tests run the drivers' suites as another module
	// would.
	{
		layer: "example",
		pkgs:  []string{"example/..."},
		may:   []string{"sdk/...", "example/...", embedded, driver},
		tests: []string{queuetest, bridgetest, botcoretest},
	},
	// A conformance runner is a program on an SDK's public packages.
	{
		layer: "conformance runner",
		pkgs:  []string{"conformance/runners/go/..."},
		may:   []string{core, runtime, "sdk/client", "sdk/openresponses", "sdk/acp", "sdk/bff", "conformance/runners/go/..."},
	},
	// The suite imports neither side of what it tests.
	{layer: "conformance", pkgs: []string{"conformance"}, may: []string{schemas}},
	{layer: "tools", pkgs: []string{"tools/layers", "tools/outside"}},
}

// suites names the shared test suites and helpers, by the last element of their
// path. Only test files may import one, unless a rule names it in full in may.
var suites = []string{"storetest", "dbtest", "queuetest", "bridgetest", "wiretest", "runtimetest", "botcoretest"}

// A pkg is what the rules need to know about one package. All paths are full
// import paths.
type pkg struct {
	path        string
	imports     []string // from its ordinary files
	testImports []string // from its test files, in the package or beside it
}

// check returns one message for each import of p that breaks a rule.
func check(p pkg) []string {
	from, ok := relative(p.path)
	if !ok {
		return []string{fmt.Sprintf("%s is not under %s", p.path, root)}
	}
	i := slices.IndexFunc(rules, func(r rule) bool { return matchAny(r.pkgs, from) })
	if i < 0 {
		return []string{fmt.Sprintf("%s has no layer; add it to tools/layers/rules.go", from)}
	}
	r := rules[i]

	var broken []string
	report := func(imp, file, why string) {
		broken = append(broken, fmt.Sprintf("%s (%s) imports %s%s: %s", from, r.layer, imp, file, why))
	}
	for _, full := range p.imports {
		imp, ok := relative(full)
		switch {
		case !ok:
		case isSuite(imp) && !slices.Contains(r.may, imp):
			report(imp, "", "only test files may import a shared suite")
		case !matchAny(r.may, imp):
			report(imp, "", allowed(r.may))
		}
	}
	mayInTests := slices.Concat(r.may, r.tests)
	for _, full := range p.testImports {
		imp, ok := relative(full)
		if ok && imp != from && !matchAny(mayInTests, imp) {
			report(imp, " in a test", allowed(mayInTests))
		}
	}
	return broken
}

// relative strips root from an import path. It reports false for a path that
// isn't botcore's.
func relative(importPath string) (string, bool) {
	if importPath == root {
		return ".", true
	}
	return strings.CutPrefix(importPath, root+"/")
}

func matchAny(patterns []string, rel string) bool {
	return slices.ContainsFunc(patterns, func(p string) bool { return match(p, rel) })
}

func match(pattern, rel string) bool {
	if dir, ok := strings.CutSuffix(pattern, "/..."); ok {
		return rel == dir || strings.HasPrefix(rel, dir+"/")
	}
	return rel == pattern
}

func isSuite(rel string) bool { return slices.Contains(suites, path.Base(rel)) }

func allowed(patterns []string) string {
	if len(patterns) == 0 {
		return "it may import nothing of botcore's"
	}
	return "it may import only " + strings.Join(patterns, ", ")
}

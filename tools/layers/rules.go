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

// A rule says what the packages matching pkgs may import from botcore. Of
// imports from outside botcore only those in weak are refused, and a package may always be imported
// by its own external tests.
//
// A pattern is a path relative to root. One ending in "/..." matches that path
// and everything under it.
type rule struct {
	layer string   // the name used in messages
	pkgs  []string // the packages the rule is for
	may   []string // what any of their files may import
	tests []string // what only their test files may import, as well as may
	// shows is whose names their exported declarations may have. Nil means all that
	// they may import, which the check of the imports sees to. shows.go has more.
	shows []string
	// except are the exported names that shows doesn't hold for.
	except []string
}

// The layers of the server, named once so the rules read like the tables in
// aspec/architecture/grand-architecture.md.
const (
	driver = "server/driver"
	// tokens is the form of a token, for programs outside that make some.
	tokens = "server/token"
	model  = "server/internal/data/model"
	config = "server/internal/data/config"
	l0     = "server/internal/data/..."
	// telemetry names the metrics and the spans. It knows no other package, so every
	// layer above the data may record.
	telemetry = "server/internal/telemetry"
	// dbtest gives the tests of every layer a real database.
	dbtest    = "server/internal/data/dbtest"
	storetest = "server/internal/data/store/storetest"
	// await is how the server's tests wait for something.
	await = "server/internal/await"
	// The suites for drivers. They are public, so that a module outside can run
	// them, and stand on the layers that they test a driver with.
	queuetest  = "server/driver/queuetest"
	bridgetest = "server/driver/bridgetest"
	l1         = "server/internal/engine/..."
	l2         = "server/internal/command"
	rpc        = "server/internal/rpc/..."
	cli        = "server/internal/cli/..."
	tui        = "server/internal/tui"
	send       = "server/internal/send"
	instance   = "server/internal/instance"
	embedded   = "server"
	// instkey makes every other key from the installation key. The rest of L0 is where it
	// comes in, and installation is how programs outside name it.
	instkey      = "server/internal/data/instkey"
	installation = "server/installation"
	// botcoretest is for the tests of programs outside.
	botcoretest = "server/botcoretest"
	schemas     = "proto/..."
	core        = "sdk/core"
	wire        = "sdk/internal/wire"
	runtime     = "sdk/runtime"
	// runtimetest is the public helper for testing a runtime. It builds on
	// wiretest, so that a runtime's author needs neither.
	runtimetest = "sdk/runtime/runtimetest"
	// testkit is for tests that run whole processes.
	testkit = "testkit"
)

// rules covers every package in the repository. The first rule that matches a
// package applies. A package that none matches is an error, so a new one has to
// be given a layer.
var rules = []rule{
	{layer: "contract", pkgs: []string{driver, tokens}},
	{layer: "test helper", pkgs: []string{await}},
	// The store suite sets up the databases it runs on.
	{layer: "L0 store suite", pkgs: []string{storetest}, may: []string{driver, l0, dbtest, await}},
	{
		// It counts through a function that it is given, and asks no database.
		layer: "L0 tenants",
		pkgs:  []string{"server/internal/data/tenants"},
		may:   []string{model, "server/internal/data/store"},
		tests: []string{await},
	},
	// Pure rules, which the stores and the engine ask.
	{layer: "L0 tree", pkgs: []string{"server/internal/data/tree"}, may: []string{model}},
	{
		// What a transaction does, once for both stores. It has to work for either, so
		// it can't use one. Go itself keeps it from everyone but the stores.
		layer: "L0 store operations",
		pkgs:  []string{"server/internal/data/store/internal/ops"},
		may:   []string{model, "server/internal/data/store", "server/internal/data/tree"},
	},
	// The key goes to every layer, so what makes keys from it stands on nothing.
	{layer: "L0 installation key", pkgs: []string{instkey}},
	{layer: "L0 data", pkgs: []string{l0}, may: []string{driver, l0}, tests: []string{await}},
	// The queue suite runs a queue on a real store.
	{layer: "L1 queue suite", pkgs: []string{queuetest}, may: []string{driver, l0, l1, dbtest, await}},
	// The bridge suite runs a bridge on whole instances.
	{layer: "L2 bridge suite", pkgs: []string{bridgetest}, may: []string{driver, l0, l1, l2, dbtest, await}},
	{layer: "L0 telemetry", pkgs: []string{telemetry}},
	// Only tests, which run turns with telemetry and without.
	{layer: "L2 telemetry cost", pkgs: []string{telemetry + "/cost"}, tests: []string{l0, l1, l2, dbtest, telemetry, await}},
	{layer: "L1 engine", pkgs: []string{l1}, may: []string{driver, l0, l1, telemetry}, tests: []string{queuetest, await}},
	{
		// The layers above import it and not the ones below, so it shows them no
		// type of those but plain values and the settings.
		layer: "L2 command",
		pkgs:  []string{l2},
		may:   []string{driver, tokens, l0, l1, l2, telemetry},
		tests: []string{await},
		shows: []string{driver, model, config},
		// NewApp takes a store that is open. The bridge suite and the tests of the
		// frontends open one themselves, and no other package can: it needs an import
		// that its rule doesn't have.
		except: []string{"NewApp"},
	},
	{
		layer: "L3 rpc",
		pkgs:  []string{rpc},
		may:   []string{driver, model, config, l2, rpc, schemas, telemetry},
		// End-to-end tests build a real server on the layers below.
		tests: []string{l0, l1, queuetest, await},
	},
	{
		layer: "L3 submit",
		pkgs:  []string{"server/submit"},
		may:   []string{driver, model, l2},
		tests: []string{l0, await},
	},
	{layer: "L3 cli", pkgs: []string{cli}, may: []string{driver, tokens, model, config, instkey, l2, cli, telemetry}, tests: []string{dbtest, await}},
	{
		// The view in a terminal is a client like any other. Its tests give it a
		// botcore and a runner.
		layer: "L3 tui",
		pkgs:  []string{tui},
		may:   []string{core, "sdk/client"},
		tests: []string{embedded, botcoretest, runtime, await},
	},
	{
		// The same for one message at a command line.
		layer: "L3 send",
		pkgs:  []string{send},
		may:   []string{core, "sdk/client"},
		tests: []string{embedded, botcoretest, runtime, await},
	},
	{
		// The life of one botcore. Its tests make calls to it.
		layer: "L4 instance",
		pkgs:  []string{instance},
		may:   []string{driver, model, config, l2, rpc},
		tests: []string{dbtest, schemas, await},
	},
	// The entry points don't get the RPC frontend, so neither can put an instance
	// together in a way of its own.
	{
		layer: "L4 entry",
		pkgs:  []string{"server/cmd/botcore"},
		may:   []string{driver, config, l2, cli, tui, send, instance},
		// Its tests run the whole program. Those of the installation key look for
		// every key that is made from it, in the database and in what is sent there.
		tests: []string{schemas, dbtest, instkey, await},
	},
	{
		// The library that a program embeds. Its tests make calls to it.
		layer: "L4 entry",
		pkgs:  []string{embedded},
		may:   []string{driver, config, instkey, installation, l2, instance},
		tests: []string{schemas, await},
	},
	{
		// The key as programs outside have it. They see its text and no type of L0.
		layer: "L4 installation",
		pkgs:  []string{installation},
		may:   []string{instkey},
		shows: []string{installation},
	},
	// The helper for tests of programs, on what a program that embeds botcore has.
	{layer: "L4 test helper", pkgs: []string{botcoretest}, may: []string{embedded, installation}, tests: []string{driver}},

	// Every package of the SDK but those of wire is public, so what one shows is API,
	// and Go keeps nobody from showing a type of an internal package.
	{layer: "S0 core", pkgs: []string{core}},
	{
		layer: "S1 wire",
		pkgs:  []string{wire + "/..."},
		may:   []string{core, wire + "/...", schemas},
		shows: []string{core, wire + "/..."},
	},
	{
		layer: "S2 runtimetest",
		pkgs:  []string{runtimetest},
		may:   []string{core, wire, wire + "/wiretest", runtime},
		shows: []string{core, runtime},
	},
	{
		layer: "S2 runtime",
		pkgs:  []string{"sdk/runtime/..."},
		may:   []string{core, wire, "sdk/runtime/..."},
		tests: []string{wire + "/wiretest"},
		shows: []string{core, "sdk/runtime/..."},
		// They are of the type Effect, which is the runtime's own. Only their values
		// come from wire, so that the two can't differ.
		except: []string{"Pure", "Idempotent", "Once"},
	},
	{
		layer: "S2 client",
		pkgs:  []string{"sdk/client/..."},
		may:   []string{core, wire, "sdk/client/..."},
		tests: []string{wire + "/wiretest"},
		shows: []string{core, "sdk/client/..."},
	},
	// Stand-ins for what an adapter talks to. They speak only the other side's
	// protocol, so an example can use them as well as the adapter's tests.
	{layer: "S3 stand-in", pkgs: []string{"sdk/openresponses/openresponsestest", "sdk/acp/testagent"}},
	// The adapters use only what a user's own runtime can use, and may show all of it.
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
		// Its tests script a botcore for the client. It needs wire only for the trace
		// of a request, because only that calls what a program has of OpenTelemetry.
		layer: "S3 bff",
		pkgs:  []string{"sdk/bff/..."},
		may:   []string{core, wire, "sdk/client", "sdk/bff/..."},
		tests: []string{schemas},
		shows: []string{core, "sdk/client", "sdk/bff/..."},
	},

	// The chaos demo is the kill tests as a program to watch, so it is a client
	// outside of tests as well. Nothing that is released imports it.
	{
		layer: "awman chaos demo",
		pkgs:  []string{"awman/killtest/cmd/chaosdemo"},
		may:   []string{core, "sdk/client", "awman/internal/daemon/...", "awman/killtest/internal/script"},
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
		may:   []string{"sdk/...", "example/...", embedded, installation, driver},
		tests: []string{queuetest, bridgetest, testkit, botcoretest},
	},
	// Programs for people to start from, on the SDK's public packages as a module
	// outside would have them. None embeds botcore: they talk to one that runs.
	{
		layer: "examples",
		pkgs:  []string{"examples/..."},
		may:   []string{core, runtime, "sdk/client", "sdk/acp", "examples/..."},
		tests: []string{runtimetest},
	},
	// A conformance runner is a program on an SDK's public packages.
	{
		layer: "conformance runner",
		pkgs:  []string{"conformance/runners/go/..."},
		may:   []string{core, runtime, "sdk/client", "sdk/openresponses", "sdk/acp", "sdk/bff", "conformance/runners/go/..."},
	},
	// The suite imports neither side of what it tests.
	{layer: "conformance", pkgs: []string{"conformance"}, may: []string{schemas}, tests: []string{testkit}},
	// testkit runs the programs of both sides, and imports neither.
	{layer: "test kit", pkgs: []string{testkit}},
	{
		// The operator for Kubernetes reads botcore's metrics. What it wants from the
		// database, the botcore binary does in a Job. It reads the installation
		// key to see whether that changes.
		layer: "operator",
		pkgs:  []string{"operator/..."},
		may:   []string{"server/token", "server/installation", "operator/..."},
	},
	// The suite for Kubernetes knows botcore only from outside.
	{layer: "e2e", pkgs: []string{"e2e/..."}, may: []string{core, "sdk/client", runtime, "e2e/..."}},
	{layer: "tools", pkgs: []string{"tools/layers", "tools/outside"}},
}

// suites names the shared test suites and helpers, by the last element of their
// path. Only test files may import one, unless a rule names it in full in may.
var suites = []string{"storetest", "dbtest", "queuetest", "bridgetest", "wiretest", "runtimetest", "await", "testkit", "botcoretest", "clustertest"}

// A pkg is what the rules need to know about one package. All paths are full
// import paths.
type pkg struct {
	path        string
	dir, name   string
	files       []string // its ordinary files, in dir
	imports     []string // from its ordinary files
	testImports []string // from its test files, in the package or beside it
}

// weak are packages for algorithms that NIST has deprecated or disallows, or that it never
// approved: csrc.nist.gov/projects/crypto-transitions/timelines. Only tests may import one,
// for example to make a certificate such as a caller can have. What is hidden in a choice
// of crypto/tls is in the tests of the two configurations that botcore makes.
var weak = []string{"crypto/des", "crypto/dsa", "crypto/ecdh", "crypto/ecdsa", "crypto/ed25519", "crypto/elliptic", "crypto/md5", "crypto/rc4", "crypto/rsa", "crypto/sha1"}

// isWeak reports whether an import is one of these. All of golang.org/x/crypto counts:
// what NIST approves is in the standard library.
func isWeak(full string) bool {
	return slices.Contains(weak, full) || strings.HasPrefix(full, "golang.org/x/crypto/")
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
		case isWeak(full):
			report(full, "", "NIST has deprecated what is in it, or never approved it")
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

package main

import (
	"reflect"
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	tests := []struct {
		name string
		from string
		imp  string
		// Whether ordinary files and test files may have the import.
		code, test bool
	}{
		{"outside botcore", "server/driver", "!github.com/jackc/pgx/v5", true, true},
		{"similar prefix is outside botcore", "server/driver", "!github.com/prettysmartdev/botcorex", true, true},

		{"no curve of NIST's old ones", "server/internal/data/instkey", "!crypto/ed25519", false, true},
		{"no MD5", "sdk/runtime", "!crypto/md5", false, true},
		{"nothing beside the standard library", "server/internal/engine/bus", "!golang.org/x/crypto/chacha20poly1305", false, true},
		{"what NIST recommends", "server/internal/data/instkey", "!crypto/mldsa", true, true},

		{"driver imports nothing", "server/driver", "server/internal/data/model", false, false},
		{"token imports nothing", "server/token", "server/internal/data/model", false, false},
		{"command uses token", "server/internal/command", "server/token", true, true},
		{"cli uses token", "server/internal/cli", "server/token", true, true},
		{"engine not token", "server/internal/engine", "server/token", false, false},
		{"engine records", "server/internal/engine", "server/internal/telemetry", true, true},
		{"frontend records", "server/internal/rpc", "server/internal/telemetry", true, true},
		{"data doesn't record", "server/internal/data/store/postgres", "server/internal/telemetry", false, false},
		{"telemetry imports nothing", "server/internal/telemetry", "server/internal/data/model", false, false},
		{"data uses driver", "server/internal/data/store", "server/driver", true, true},
		{"data uses data", "server/internal/data/store/postgres", "server/internal/data/schema", true, true},
		{"data not engine", "server/internal/data/store", "server/internal/engine", false, false},
		{"engine uses data", "server/internal/engine/turn", "server/internal/data/store", true, true},
		{"engine uses engine", "server/internal/engine", "server/internal/engine/turn", true, true},
		{"engine not command", "server/internal/engine", "server/internal/command", false, false},
		{"engine not proto", "server/internal/engine/dispatch", "proto/gen/botcore/v1", false, false},
		{"command uses engine", "server/internal/command", "server/internal/engine", true, true},
		{"command not rpc", "server/internal/command", "server/internal/rpc", false, false},

		{"rpc uses command", "server/internal/rpc", "server/internal/command", true, true},
		{"rpc uses model", "server/internal/rpc", "server/internal/data/model", true, true},
		{"rpc uses config", "server/internal/rpc", "server/internal/data/config", true, true},
		{"cli uses config", "server/internal/cli", "server/internal/data/config", true, true},
		{"instance uses config", "server/internal/instance", "server/internal/data/config", true, true},
		{"main uses config", "server/cmd/botcore", "server/internal/data/config", true, true},
		{"library uses config", "server", "server/internal/data/config", true, true},
		{"library not model", "server", "server/internal/data/model", false, false},
		{"submit not config", "server/submit", "server/internal/data/config", false, true},
		{"rpc uses proto", "server/internal/rpc", "proto/gen/botcore/v1", true, true},
		{"rpc uses store in tests", "server/internal/rpc", "server/internal/data/store/postgres", false, true},
		{"rpc uses engine in tests", "server/internal/rpc", "server/internal/engine", false, true},
		{"rpc not cli", "server/internal/rpc", "server/internal/cli", false, false},
		{"cli not rpc", "server/internal/cli", "server/internal/rpc", false, false},
		{"cli not proto", "server/internal/cli", "proto/gen/botcore/v1", false, false},
		{"cli not store", "server/internal/cli", "server/internal/data/store", false, false},

		{"tui uses the client", "server/internal/tui", "sdk/client", true, true},
		{"tui uses a runner in tests", "server/internal/tui", "sdk/runtime", false, true},
		{"tui uses botcoretest in tests", "server/internal/tui", "server/botcoretest", false, true},
		{"tui not wire", "server/internal/tui", "sdk/internal/wire", false, false},
		{"tui not command", "server/internal/tui", "server/internal/command", false, false},
		{"cli not tui", "server/internal/cli", "server/internal/tui", false, false},
		{"cli not client", "server/internal/cli", "sdk/client", false, false},
		{"send uses the client", "server/internal/send", "sdk/client", true, true},
		{"send not command", "server/internal/send", "server/internal/command", false, false},
		{"send not acp", "server/internal/send", "sdk/acp", false, false},
		{"cli not send", "server/internal/cli", "server/internal/send", false, false},
		{"main uses send", "server/cmd/botcore", "server/internal/send", true, true},
		{"main uses tui", "server/cmd/botcore", "server/internal/tui", true, true},

		{"submit uses command", "server/submit", "server/internal/command", true, true},
		{"submit not database", "server/submit", "server/internal/data/database", false, true},
		{"submit not rpc", "server/submit", "server/internal/rpc", false, false},

		{"instance uses rpc", "server/internal/instance", "server/internal/rpc", true, true},
		{"instance uses command", "server/internal/instance", "server/internal/command", true, true},
		{"instance not engine", "server/internal/instance", "server/internal/engine", false, false},
		{"instance not cli", "server/internal/instance", "server/internal/cli", false, false},
		{"instance uses proto in tests", "server/internal/instance", "proto/gen/botcore/v1", false, true},
		{"command not instance", "server/internal/command", "server/internal/instance", false, false},
		{"cli not instance", "server/internal/cli", "server/internal/instance", false, false},

		{"main uses instance", "server/cmd/botcore", "server/internal/instance", true, true},
		{"main not rpc", "server/cmd/botcore", "server/internal/rpc", false, false},
		{"main not postgres", "server/cmd/botcore", "server/internal/data/store/postgres", false, false},
		{"main not engine", "server/cmd/botcore", "server/internal/engine", false, false},
		{"main not model", "server/cmd/botcore", "server/internal/data/model", false, false},
		{"main not proto", "server/cmd/botcore", "proto/gen/botcore/v1", false, true},

		{"library uses instance", "server", "server/internal/instance", true, true},
		{"library not rpc", "server", "server/internal/rpc", false, false},
		{"library uses command", "server", "server/internal/command", true, true},
		{"library uses proto in tests", "server", "proto/gen/botcore/v1", false, true},
		{"library not database", "server", "server/internal/data/database", false, false},
		{"library not sdk", "server", "sdk/client", false, false},

		{"keys import nothing", "server/internal/data/instkey", "server/internal/data/model", false, false},
		{"settings use the installation key", "server/internal/data/config", "server/internal/data/instkey", true, true},
		{"engine uses the installation key", "server/internal/engine/bus", "server/internal/data/instkey", true, true},
		{"command uses the installation key", "server/internal/command", "server/internal/data/instkey", true, true},
		{"cli uses the installation key", "server/internal/cli", "server/internal/data/instkey", true, true},
		{"rpc not the installation key", "server/internal/rpc", "server/internal/data/instkey", false, true},
		{"main not the installation key", "server/cmd/botcore", "server/internal/data/instkey", false, true},
		{"library uses the public key", "server", "server/installation", true, true},
		{"library uses the installation key", "server", "server/internal/data/instkey", true, true},
		{"public key uses the installation key", "server/installation", "server/internal/data/instkey", true, true},
		{"public key not model", "server/installation", "server/internal/data/model", false, false},
		{"public key not config", "server/installation", "server/internal/data/config", false, false},
		{"public key not the library", "server/installation", "server", false, false},
		{"test helper uses the public key", "server/botcoretest", "server/installation", true, true},
		{"test helper not the key below it", "server/botcoretest", "server/internal/data/instkey", false, false},
		{"example uses the public key", "example/cmd/embedded", "server/installation", true, true},
		{"sdk not the public key", "sdk/client", "server/installation", false, false},

		{"test helper uses the library", "server/botcoretest", "server", true, true},
		{"test helper not instance", "server/botcoretest", "server/internal/instance", false, false},
		{"test helper only in tests", "example", "server/botcoretest", false, true},

		{"suite only in tests", "server/internal/data/store/postgres", "server/internal/data/store/storetest", false, true},
		{"suite uses dbtest", "server/internal/data/store/storetest", "server/internal/data/dbtest", true, true},
		{"queue suite uses dbtest", "server/driver/queuetest", "server/internal/data/dbtest", true, true},
		{"queue suite uses queue", "server/driver/queuetest", "server/internal/engine/queue", true, true},
		{"queue suite only in tests", "server/internal/engine", "server/driver/queuetest", false, true},
		{"bridge suite uses command", "server/driver/bridgetest", "server/internal/command", true, true},
		{"bridge suite not rpc", "server/driver/bridgetest", "server/internal/rpc", false, false},
		{"bridge suite only in tests", "server/internal/command", "server/driver/bridgetest", false, false},
		{"driver not its suites", "server/driver", "server/driver/queuetest", false, false},
		{"example runs the suites", "example", "server/driver/bridgetest", false, true},
		{"dbtest only in tests", "server/internal/engine", "server/internal/data/dbtest", false, true},
		{"rpc uses dbtest in tests", "server/internal/rpc", "server/internal/data/dbtest", false, true},
		{"await imports nothing", "server/internal/await", "server/internal/data/model", false, false},
		{"suites wait with await", "server/internal/data/store/storetest", "server/internal/await", true, true},
		{"queue suite waits with await", "server/driver/queuetest", "server/internal/await", true, true},
		{"bridge suite waits with await", "server/driver/bridgetest", "server/internal/await", true, true},
		{"data uses await in tests", "server/internal/data/store/sqlite", "server/internal/await", false, true},
		{"tenants uses await in tests", "server/internal/data/tenants", "server/internal/await", false, true},
		{"tree uses model", "server/internal/data/tree", "server/internal/data/model", true, true},
		{"tree not store", "server/internal/data/tree", "server/internal/data/store", false, false},
		{"store uses tree", "server/internal/data/store/sqlite", "server/internal/data/tree", true, true},
		{"operations use store", "server/internal/data/store/internal/ops", "server/internal/data/store", true, true},
		{"operations use tree", "server/internal/data/store/internal/ops", "server/internal/data/tree", true, true},
		{"operations not a database", "server/internal/data/store/internal/ops", "server/internal/data/store/postgres", false, false},
		{"operations not schema", "server/internal/data/store/internal/ops", "server/internal/data/schema", false, false},
		{"stores use operations", "server/internal/data/store/sqlite", "server/internal/data/store/internal/ops", true, true},
		{"engine uses tree", "server/internal/engine/turn", "server/internal/data/tree", true, true},
		{"engine uses await in tests", "server/internal/engine/feed", "server/internal/await", false, true},
		{"command uses await in tests", "server/internal/command", "server/internal/await", false, true},
		{"rpc uses await in tests", "server/internal/rpc", "server/internal/await", false, true},
		{"submit uses await in tests", "server/submit", "server/internal/await", false, true},
		{"cli uses await in tests", "server/internal/cli", "server/internal/await", false, true},
		{"instance uses await in tests", "server/internal/instance", "server/internal/await", false, true},
		{"library uses await in tests", "server", "server/internal/await", false, true},
		{"sdk not await", "sdk/runtime", "server/internal/await", false, false},
		{"suite still follows layers", "server/internal/data/store", "server/driver/queuetest", false, false},

		{"server not sdk", "server/internal/rpc", "sdk/client", false, false},
		{"sdk not server", "sdk/internal/wire", "server/driver", false, false},
		{"sdk not library", "sdk/client", "server", false, false},

		{"core imports nothing", "sdk/core", "sdk/internal/wire", false, false},
		{"wire uses core", "sdk/internal/wire", "sdk/core", true, true},
		{"wire uses proto", "sdk/internal/wire", "proto/gen/botcore/v1/botcorev1connect", true, true},
		{"wiretest uses proto", "sdk/internal/wire/wiretest", "proto/gen/botcore/v1", true, true},
		{"runtime uses wire", "sdk/runtime", "sdk/internal/wire", true, true},
		{"runtime uses wiretest in tests", "sdk/runtime", "sdk/internal/wire/wiretest", false, true},
		{"runtime not client", "sdk/runtime", "sdk/client", false, false},
		{"client not runtime", "sdk/client", "sdk/runtime", false, false},
		{"client not proto", "sdk/client", "proto/gen/botcore/v1", false, false},

		{"runtimetest uses wiretest", "sdk/runtime/runtimetest", "sdk/internal/wire/wiretest", true, true},
		{"runtimetest uses runtime", "sdk/runtime/runtimetest", "sdk/runtime", true, true},
		{"runtimetest not proto", "sdk/runtime/runtimetest", "proto/gen/botcore/v1", false, false},
		{"runtime uses runtimetest in tests", "sdk/runtime", "sdk/runtime/runtimetest", false, true},

		{"openresponses uses runtime", "sdk/openresponses", "sdk/runtime", true, true},
		{"openresponses uses core", "sdk/openresponses/internal/api", "sdk/core", true, true},
		{"openresponses uses its own", "sdk/openresponses", "sdk/openresponses/internal/api", true, true},
		{"openresponses uses runtimetest in tests", "sdk/openresponses", "sdk/runtime/runtimetest", false, true},
		{"openresponses not wire", "sdk/openresponses", "sdk/internal/wire", false, false},
		{"openresponses not client", "sdk/openresponses", "sdk/client", false, false},
		{"openresponses not acp", "sdk/openresponses", "sdk/acp", false, false},
		{"openresponses uses its stand-in", "sdk/openresponses", "sdk/openresponses/openresponsestest", true, true},
		{"openresponsestest imports nothing", "sdk/openresponses/openresponsestest", "sdk/core", false, false},
		{"example uses openresponsestest", "example/fakes", "sdk/openresponses/openresponsestest", true, true},
		{"example uses testkit in tests", "example", "testkit", false, true},
		{"conformance uses testkit in tests", "conformance", "testkit", false, true},
		{"a conformance runner not testkit", "conformance/runners/go", "testkit", false, false},
		{"server not testkit", "server/internal/instance", "testkit", false, false},
		{"sdk not testkit", "sdk/runtime", "testkit", false, false},
		{"testkit imports nothing", "testkit", "sdk/core", false, false},
		{"example uses runtimetest in tests", "example", "sdk/runtime/runtimetest", false, true},
		{"acp uses runtime", "sdk/acp", "sdk/runtime", true, true},
		{"acp uses runtimetest in tests", "sdk/acp", "sdk/runtime/runtimetest", false, true},
		{"acp not wiretest", "sdk/acp", "sdk/internal/wire/wiretest", false, false},
		{"acp not openresponses", "sdk/acp", "sdk/openresponses", false, false},
		{"runtime not acp", "sdk/runtime", "sdk/acp", false, false},

		{"operator uses token", "operator/internal/controller", "server/token", true, true},
		{"operator uses the installation key", "operator/internal/controller", "server/installation", true, true},
		{"operator not the keys below it", "operator/internal/controller", "server/internal/data/instkey", false, false},
		{"operator not server", "operator/internal/controller", "server", false, false},

		{"example uses sdk", "example/runner", "sdk/runtime", true, true},
		{"example embeds the server", "example/cmd/embedded", "server", true, true},
		{"example uses driver", "example", "server/driver", true, true},
		{"example not proto", "example", "proto/gen/botcore/v1", false, false},
		{"proto uses proto", "proto/gen/botcore/v1/botcorev1connect", "proto/gen/botcore/v1", true, true},
		{"proto not sdk", "proto/gen/botcore/v1", "sdk/core", false, false},

		{"external test uses its package", "sdk/core", "sdk/core", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			imp, outside := strings.CutPrefix(tt.imp, "!")
			if !outside {
				imp = root + "/" + imp
			}
			from := root + "/" + tt.from
			for _, c := range []struct {
				files string
				p     pkg
				ok    bool
			}{
				{"ordinary", pkg{path: from, imports: []string{imp}}, tt.code},
				{"test", pkg{path: from, testImports: []string{imp}}, tt.test},
			} {
				got := check(c.p)
				if ok := len(got) == 0; ok != c.ok {
					t.Errorf("%s files: allowed = %v, want %v (%v)", c.files, ok, c.ok, got)
				}
				// A message is only useful if it names both ends.
				for _, m := range got {
					if !strings.Contains(m, tt.from) || !strings.Contains(m, strings.TrimPrefix(tt.imp, "!")) {
						t.Errorf("message doesn't name the package and the import: %s", m)
					}
				}
			}
		})
	}
}

func TestCheckPackageWithoutLayer(t *testing.T) {
	for _, path := range []string{root + "/server/internal/extra", root + "/server/internal/database", root} {
		if got := check(pkg{path: path}); len(got) != 1 {
			t.Errorf("check(%s) = %v, want one problem", path, got)
		}
	}
}

func TestParse(t *testing.T) {
	const in = `
{"ImportPath": "x/p", "Dir": "/x/p", "Name": "p", "GoFiles": ["a.go"], "Imports": ["fmt", "x/q"]}
{"ImportPath": "x/p.test", "Imports": ["os", "x/p [x/p.test]", "x/p_test [x/p.test]"]}
{"ImportPath": "x/p [x/p.test]", "ForTest": "x/p", "Imports": ["fmt", "x/q", "testing"]}
{"ImportPath": "x/p_test [x/p.test]", "ForTest": "x/p", "Imports": ["testing", "x/p [x/p.test]", "x/r [x/p.test]"]}
{"ImportPath": "x/r [x/p.test]", "ForTest": "x/p", "Imports": ["x/hidden", "x/p [x/p.test]"]}
{"ImportPath": "x/q", "Error": {"Err": "no Go files"}}
`
	got, unreadable, err := parse(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	want := []pkg{
		{path: "x/p", dir: "/x/p", name: "p", files: []string{"a.go"}, imports: []string{"fmt", "x/q"}, testImports: []string{"testing", "x/p", "x/r"}},
		{path: "x/q"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("packages = %+v\nwant %+v", got, want)
	}
	if len(unreadable) != 1 || !strings.Contains(unreadable[0], "x/q") {
		t.Errorf("unreadable = %v, want one message about x/q", unreadable)
	}
}

package main

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The imports that the files of the tests below have.
const header = `package command

import (
	"context"
	"errors"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
	sch "github.com/prettysmartdev/botcore/server/internal/data/schema"
)

`

// TestShows has what a package may and may not show. shows is what is reported, as
// "name of the lower layer in declaration".
func TestShows(t *testing.T) {
	const (
		offer = "server/internal/engine/turn.Offer in "
		store = "server/internal/data/store.Store in "
	)
	for _, tt := range []struct {
		name, code string
		shows      []string
	}{
		{"alias", `type A = turn.Offer`, []string{offer + "A"}},
		{"alias in a group", "type (\n\tA = model.Lease\n\tB = turn.Offer\n)", []string{offer + "B"}},
		{"type made of one", `type A turn.Offer`, []string{offer + "A"}},
		{"constant", `const A = sch.Version`, []string{"server/internal/data/schema.Version in A"}},
		{"variable", `var A = sch.ErrNewer`, []string{"server/internal/data/schema.ErrNewer in A"}},
		{"constant that repeats the one above", "const (\n\ta sch.V = iota\n\tB\n\t_\n\tC\n)", []string{"server/internal/data/schema.V in B", "server/internal/data/schema.V in C"}},
		{"type of a variable", `var A *turn.Offer`, []string{offer + "A"}},
		{"only the variable that has it", `var A, B = 1, turn.Offer{}`, []string{offer + "B"}},
		{"field", `type A struct{ O []turn.Offer }`, []string{offer + "A"}},
		{"field of a nested struct", `type A struct{ In struct{ O map[string]*turn.Offer } }`, []string{offer + "A"}},
		{"embedded type", `type A struct{ turn.Offer }`, []string{offer + "A"}},
		{"embedded pointer", `type A struct{ *turn.Offer }`, []string{offer + "A"}},
		{"method of an interface", `type A interface{ Send(turn.Offer) error }`, []string{offer + "A"}},
		{"embedded interface", `type A interface{ store.Store }`, []string{store + "A"}},
		{"parameter", `func A(ctx context.Context, st store.Store) {}`, []string{store + "A"}},
		{"parameter that is a function", `func A(fn func(*turn.Offer)) {}`, []string{offer + "A"}},
		{"result", `func A() (chan turn.Offer, error) { return nil, nil }`, []string{offer + "A"}},
		{"type parameter", `func A[T turn.Offer](t T) {}`, []string{offer + "A"}},
		{"type argument", `type A = list[turn.Offer]; type list[T any] []T`, []string{offer + "A"}},
		{"method", "type A struct{}\nfunc (a *A) Next() turn.Offer { return turn.Offer{} }", []string{offer + "A.Next"}},
		{"each once", `type A struct{ O, P turn.Offer; Q *turn.Offer; S store.Store }`, []string{store + "A", offer + "A"}},

		// By way of something that isn't exported.
		{"alias of an alias", "type a = turn.Offer\ntype A = a", []string{offer + "A"}},
		{"result of a local type", "type a struct{ O turn.Offer }\nfunc A() a { return a{} }", []string{offer + "A"}},
		{"method of a local type", "type a struct{}\nfunc (a) Next() (o turn.Offer) { return }\nfunc A() *a { return nil }", []string{offer + "A"}},
		{"embedded local type", "type a struct{ O turn.Offer }\ntype A struct{ a }", []string{offer + "A"}},
		{"variable of a variable", "var a = turn.Offer{}\nvar A = a", []string{offer + "A"}},
		{"result of a local function", "func a() turn.Offer { return turn.Offer{} }\nvar A = a()", []string{offer + "A"}},
		{"types that name each other", "type a struct{ B *b }\ntype b struct{ A *a; O turn.Offer }\ntype A = a", []string{offer + "A"}},

		{"plain values", "type A = model.Lease\nvar ErrA = model.ErrBusy\nfunc B(l model.Lease, q driver.Queue, c config.Config) {}", nil},
		{"its own", "type A struct{ Turn string }\nfunc B(turn string) (store A) { return A{Turn: turn} }", nil},
		{"outside botcore", "var ErrA = errors.New(\"a\")\nfunc A(ctx context.Context) {}", nil},
		{"field that isn't exported", `type A struct{ st store.Store }`, nil},
		{"method of an interface that isn't exported", `type A interface{ next() turn.Offer }`, nil},
		{"nothing exported", "type a = turn.Offer\nvar b = sch.ErrNewer\nfunc c(st store.Store) {}", nil},
		{"method that isn't exported", "type A struct{}\nfunc (A) next() (o turn.Offer) { return }", nil},
		{"body", `func A() { var o turn.Offer; _ = o }`, nil},
		{"body of a function that is a value", `var A = func() error { var o turn.Offer; _ = o; return nil }`, nil},
		{"where it is allowed", `func NewApp(st store.Store) {}`, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := problemsIn(t, header+tt.code)
			got = slices.DeleteFunc(got, func(m string) bool { return strings.Contains(m, "exception for NewApp") })
			var want []string
			for _, s := range tt.shows {
				want = append(want, "server/internal/command (L2 command) shows "+s+": it may show only "+
					"server/driver, server/internal/data/model, server/internal/data/config")
			}
			if !slices.Equal(got, want) {
				t.Errorf("got  %q\nwant %q", got, want)
			}
		})
	}

	t.Run("dot import", func(t *testing.T) {
		got := problemsIn(t, "package command\nimport . \""+root+"/server/internal/engine/turn\"\ntype A = Offer")
		if len(got) == 0 || !strings.Contains(got[0], "imports server/internal/engine/turn in a.go: give it a name") {
			t.Errorf("got %q", got)
		}
	})
	t.Run("exception that nothing needs", func(t *testing.T) {
		got := problemsIn(t, "package command\nfunc NewApp() {}")
		if len(got) != 1 || !strings.Contains(got[0], "has an exception for NewApp, which needs none") {
			t.Errorf("got %q", got)
		}
	})
}

func problemsIn(t *testing.T, code string) []string {
	t.Helper()
	return problemsOf(t, "server/internal/command", code)
}

// problemsOf returns what checkShows says of a package that has one file.
func problemsOf(t *testing.T, path, code string) []string {
	t.Helper()
	dir := t.TempDir()
	write(t, dir, map[string]string{"a.go": code})
	got, err := checkShows(pkg{path: root + "/" + path, dir: dir, files: []string{"a.go"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestTree runs all of it on a small repository, in which every import is allowed.
func TestTree(t *testing.T) {
	const at = "github.com/prettysmartdev/botcore/server"
	clean := map[string]string{
		"server/go.mod":                          "module " + at + "\n\ngo 1.26\n",
		"server/internal/data/model/model.go":    "package model\n\ntype Lease struct{}\n",
		"server/internal/data/store/store.go":    "package store\n\ntype Store struct{}\n",
		"server/internal/data/schema/schema.go":  "package schema\n\nimport \"errors\"\n\nvar ErrNewer = errors.New(\"newer\")\n",
		"server/internal/engine/turn/turn.go":    "package turn\n\ntype Offer struct{}\n",
		"server/internal/rpc/rpc.go":             "package rpc\n\nimport \"" + at + "/internal/command\"\n\nvar _ = command.Version\n",
		"server/internal/command/command.go":     "package command\n\nimport (\n\t\"" + at + "/internal/data/model\"\n\t\"" + at + "/internal/data/store\"\n)\n\nconst Version = 1\n\nfunc NewApp(store.Store) {}\n\nfunc Extend(model.Lease) {}\n",
		"server/internal/command/export_test.go": "package command\n\nimport \"" + at + "/internal/engine/turn\"\n\ntype Offer = turn.Offer\n",
	}
	alias := "package command\n\nimport \"" + at + "/internal/engine/turn\"\n\ntype Offer = turn.Offer\n"
	reexport := "package command\n\nimport \"" + at + "/internal/data/schema\"\n\nvar ErrNewer = schema.ErrNewer\n"
	for _, tt := range []struct {
		name  string
		extra map[string]string
		want  string // empty for none
	}{
		{"clean", nil, ""},
		{"alias", map[string]string{"server/internal/command/types.go": alias}, "shows server/internal/engine/turn.Offer in Offer"},
		{"re-export", map[string]string{"server/internal/command/errors.go": reexport}, "shows server/internal/data/schema.ErrNewer in ErrNewer"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("GOWORK", "off")
			repo := t.TempDir()
			files := maps.Clone(clean)
			if tt.extra != nil {
				// It has the alias too, where that is allowed.
				delete(files, "server/internal/command/export_test.go")
				maps.Copy(files, tt.extra)
			}
			write(t, repo, files)
			packages, problems, err := run(repo, []string{"server"})
			if err != nil {
				t.Fatal(err)
			}
			if packages != 6 {
				t.Errorf("%d packages were checked, want 6", packages)
			}
			if tt.want == "" && len(problems) > 0 || tt.want != "" && (len(problems) != 1 || !strings.Contains(problems[0], tt.want)) {
				t.Errorf("problems = %q, want %q", problems, tt.want)
			}
		})
	}
}

func write(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, code := range files {
		file := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(code), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// TestShowsSDK has the same for the layers of the SDK. Their packages are public but
// for wire, so whatever one shows is the API of the SDK.
func TestShowsSDK(t *testing.T) {
	const (
		conn = "sdk/internal/wire.Conn in "
		only = ": it may show only "
	)
	for _, tt := range []struct {
		name, pkg, code string
		want            string // empty for none
	}{
		{"wire in the client", "sdk/client", `type Conn = wire.Conn`, conn + "Conn" + only + "sdk/core, sdk/client/..."},
		{"wire in a field of the client", "sdk/client", `type Config struct{ Conn *wire.Conn }`, conn + "Config" + only + "sdk/core, sdk/client/..."},
		{"wire in a result of the runtime", "sdk/runtime", `func Dial() *wire.Conn { return nil }`, conn + "Dial" + only + "sdk/core, sdk/runtime/..."},
		{"wire in runtimetest", "sdk/runtime/runtimetest", `type Conn = wire.Conn`, conn + "Conn" + only + "sdk/core, sdk/runtime"},
		{"the schema in wiretest", "sdk/internal/wire/wiretest", `type Event = botcorev1.Event`, "proto/botcore/v1.Event in Event" + only + "sdk/core, sdk/internal/wire/..."},
		{"the schema in wire", "sdk/internal/wire", `type Event = botcorev1.Event`, "proto/botcore/v1.Event in Event" + only + "sdk/core, sdk/internal/wire/..."},

		{"core", "sdk/client", `type Event = core.Event`, ""},
		{"wire where nobody sees it", "sdk/client", `type Client struct{ conn *wire.Conn }`, ""},
		{"wire in the body", "sdk/client", `func IsRetryable(err error) bool { return wire.IsRetryable(err) }`, ""},
		{"core in wire", "sdk/internal/wire", `type Offer struct{ Thread core.ThreadID }`, ""},
		{"the runtime in an adapter", "sdk/acp", `func New() runtime.Runtime { return nil }`, ""},
		{"the client in the bff", "sdk/bff", `type Config struct{ Client *client.Client }`, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			name := tt.pkg[strings.LastIndex(tt.pkg, "/")+1:]
			code := "package " + name + "\n\nimport (\n"
			for _, imp := range []string{"sdk/core", "sdk/client", "sdk/runtime", "sdk/internal/wire"} {
				code += "\t\"" + root + "/" + imp + "\"\n"
			}
			code += "\tbotcorev1 \"" + root + "/proto/botcore/v1\"\n)\n\n" + tt.code
			got := problemsOf(t, tt.pkg, code)
			got = slices.DeleteFunc(got, func(m string) bool { return strings.Contains(m, "has an exception for") })
			if tt.want == "" && len(got) > 0 || tt.want != "" && (len(got) != 1 || !strings.Contains(got[0], tt.want)) {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

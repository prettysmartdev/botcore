package command

import (
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// operations returns the exported methods that a frontend can call, from the
// types themselves, so that a new one is here without anybody listing it.
func (r *accessRig) operations() map[string]reflect.Value {
	out := map[string]reflect.Value{}
	for _, on := range []any{r.app.Commands, r.tok} {
		v := reflect.ValueOf(on)
		for i := range v.NumMethod() {
			out[v.Type().Elem().Name()+"."+v.Type().Method(i).Name] = v.Method(i)
		}
	}
	delete(out, "Tokens.Close") // it asks botcore for nothing
	return out
}

// Go lets a method take an Identity and ignore it, or take none. So every
// operation is called for callers that may do nothing at all.
func TestEveryOperationChecksItsIdentity(t *testing.T) {
	r := newAccessRig(t)
	identity, failure := reflect.TypeFor[Identity](), reflect.TypeFor[*Error]()
	ops := r.operations()
	if len(ops) < 20 {
		t.Fatalf("found only %d operations", len(ops))
	}
	for name, op := range ops {
		typ := op.Type()
		if typ.NumIn() < 2 || typ.In(1) != identity || typ.Out(typ.NumOut()-1) != failure {
			t.Errorf("%s is %s; an operation takes the caller's Identity after the context, and returns an *Error last", name, typ)
			continue
		}
		for who, id := range map[string]Identity{"nobody": {}, "a service without a verb": {kind: model.TokenService}} {
			t.Run(name+" by "+who, func(t *testing.T) {
				defer func() {
					if p := recover(); p != nil {
						t.Errorf("it went on without a check, and panicked: %v", p)
					}
				}()
				args := []reflect.Value{reflect.ValueOf(t.Context()), reflect.ValueOf(id)}
				for i := 2; i < typ.NumIn(); i++ {
					args = append(args, reflect.Zero(typ.In(i)))
				}
				out := op.Call(args)
				code(t, name, out[len(out)-1].Interface().(*Error), CodeDenied)
			})
		}
	}
}

// accessCases says for every operation where a test tries it with a
// token or a grant that is good for something, but not for this: another scope,
// another runtime, another runner's lease. What that means differs from one to
// the next, so each needs a case of its own. A new operation without one fails.
var accessCases = map[string]string{
	"Commands.CreateThread":  "TestCreateWithinTheGrant",
	"Commands.PutBot":        "TestBotAccess",
	"Commands.GetBot":        "TestBotAccess",
	"Commands.Submit":        "clientOps",
	"Commands.ListEvents":    "clientOps",
	"Commands.Subscribe":     "begins", // in subscribe_test.go, which clientOps calls
	"Commands.Answer":        "clientOps",
	"Commands.Cancel":        "clientOps",
	"Commands.Delete":        "clientOps",
	"Commands.Work":          "work", // which the tests of runner tokens call
	"Commands.AcceptTurn":    "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.WithdrawOffer": "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.BeginStep":     "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.CommitStep":    "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.StreamText":    "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.EndTurn":       "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.NextTurn":      "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.SaveRefs":      "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.GiveUp":        "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.Heartbeat":     "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.DeletionDone":  "TestRunnerTokenGetsOnlyItsOwn",
	"Commands.SubmitIn":      "clientOps",
	"Commands.ListThreads":   "TestListThreadsWithinTheGrant",
	"Commands.ListRunners":   "TestListRunnersNeedsAnAdmin",
	"Commands.ListTurns":     "clientOps",
	"Commands.ListTenants":   "TestListNamesWithinTheGrant",
	"Commands.ListRuntimes":  "TestListNamesWithinTheGrant",
	"Tokens.Create":          "TestTokenOperationsNeedAnAdmin",
	"Tokens.Add":             "TestTokenOperationsNeedAnAdmin",
	"Tokens.RuntimeIDs":      "TestTokenOperationsNeedAnAdmin",
	"Tokens.List":            "TestTokenOperationsNeedAnAdmin",
	"Tokens.Revoke":          "TestTokenOperationsNeedAnAdmin",
}

func TestEveryOperationHasAnAccessCase(t *testing.T) {
	calls := callsIn(t, "access_test.go", "subscribe_test.go")
	ops := newAccessRig(t).operations()
	for name := range ops {
		if accessCases[name] == "" {
			t.Errorf("%s has no case; try it in access_test.go with a grant and a token that don't allow it, and name the test here", name)
		}
	}
	for name, where := range accessCases {
		if _, ok := ops[name]; !ok {
			t.Errorf("%s has a case and is no operation", name)
		}
		_, method, _ := strings.Cut(name, ".")
		if method == "SubmitIn" {
			method = "Submit" // which is SubmitIn without a transaction
		}
		if !calls[where][method] {
			t.Errorf("%s doesn't call %s", where, name)
		}
	}
}

// callsIn returns the names of the methods that each function and variable of
// the files calls.
func callsIn(t *testing.T, files ...string) map[string]map[string]bool {
	t.Helper()
	out := map[string]map[string]bool{}
	in := func(name string, n ast.Node) {
		out[name] = map[string]bool{}
		ast.Inspect(n, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
					out[name][sel.Sel.Name] = true
				}
			}
			return true
		})
	}
	for _, file := range files {
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				in(d.Name.Name, d)
			case *ast.GenDecl:
				for _, s := range d.Specs {
					if v, ok := s.(*ast.ValueSpec); ok {
						in(v.Names[0].Name, v)
					}
				}
			}
		}
	}
	return out
}

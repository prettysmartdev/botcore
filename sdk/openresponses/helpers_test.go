package openresponses

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// normal writes JSON with the fields in order and without spaces, to compare.
func normal(raw json.RawMessage) string {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return "not JSON: " + string(raw)
	}
	return string(mustMarshal(v))
}

// ofType returns the data of a thread's events of one type.
func ofType(th *runtimetest.Thread, typ string) []string {
	var out []string
	for _, e := range th.Events() {
		if e.Type == typ {
			out = append(out, normal(e.Data))
		}
	}
	return out
}

// own returns the events the runtime wrote, without the steps they came from.
func own(th *runtimetest.Thread) []string {
	var out []string
	for _, e := range th.Events() {
		if !strings.HasPrefix(e.Type, "turn.") && !strings.HasPrefix(e.Type, "step.") {
			out = append(out, fmt.Sprintf("%s %s %s %s", e.Turn, e.Type, e.ID, normal(e.Data)))
		}
	}
	return out
}

// serve starts a scripted endpoint and builds a runtime for it.
func serve(t *testing.T, script openresponsestest.Script, change func(*Config)) (*openresponsestest.Server, *Runtime) {
	t.Helper()
	srv := openresponsestest.New(script)
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	cfg := Config{Name: "agent", BaseURL: hs.URL, Model: "scripted", HTTPClient: hs.Client()}
	if change != nil {
		change(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return srv, r
}

func start(t *testing.T, rt runtime.Runtime) *runtimetest.Thread {
	t.Helper()
	return runtimetest.Start(t, rt, runtimetest.Config{})
}

// run runs one turn and checks how it ends.
func run(t *testing.T, th *runtimetest.Thread, text, want string) (core.TurnID, runtimetest.End) {
	t.Helper()
	turn := th.Submit(text)
	end := th.Wait(turn)
	if end.Status != want {
		t.Fatalf("the turn %q ended as %s (%s), want %s", text, end.Status, end.Error, want)
	}
	return turn, end
}

func noProblems(t *testing.T, srv *openresponsestest.Server) {
	t.Helper()
	for _, p := range srv.Problems() {
		t.Error("the endpoint refused a request:", p)
	}
}

package example_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/testkit"
)

// The runner in docs/runners.md is the program that this test compiles and runs.
func TestDocsRunner(t *testing.T) {
	page := must(os.ReadFile("../docs/runners.md"))(t)
	source := must(os.ReadFile("cmd/minimal/main.go"))(t)
	_, program, _ := strings.Cut(string(source), "\npackage main\n")
	if !strings.Contains(string(page), "```go\npackage main\n"+program+"```\n") {
		t.Error("the Go runner in docs/runners.md is not example/cmd/minimal/main.go")
	}

	e := newEnv(t, envOptions{})
	bin := filepath.Join(e.dir, "minimal")
	if err := testkit.Build(testkit.Program{Out: bin, Pkg: "./cmd/minimal"}); err != nil {
		t.Fatal(err)
	}
	p := &proc{name: "minimal", path: bin, log: filepath.Join(e.dir, "minimal.log"), env: []string{"BOTCORE_URL=" + e.urls[0], "BOTCORE_TOKEN=" + e.token}}
	p.run(t)
	e.runners = append(e.runners, p)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	c := e.client(0)
	th := must(c.Create(ctx, client.NewThread{Scope: []string{"demo"}, Runtime: "echo"}))(t)
	sent := must(c.Submit(ctx, th, client.Input{Text: "hello"}))(t)
	evs := must(waitEnd(ctx, c, th, sent.Turn, nil))(t)
	if status, _, _ := turnEnd(evs, sent.Turn); status != "done" {
		t.Errorf("the turn is %q", status)
	}
	texts := ofType(evs, "step.text")
	if len(texts) != 1 || !strings.Contains(string(texts[0].Data), `"You said: hello"`) {
		t.Errorf("the reply is %+v", texts)
	}
}

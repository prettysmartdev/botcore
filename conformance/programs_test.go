package conformance

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// An sdk is one language under test: an entry of sdks.json.
type sdk struct {
	name string
	// Dir is where Build and Run are run, relative to this directory.
	Dir string `json:"dir"`
	// Build and Run are command lines, in which {bin} stands for a file in a
	// temporary directory. Build is optional.
	Build []string `json:"build"`
	Run   []string `json:"run"`
	// Client is the command line of the program with the client and BFF parts,
	// if the SDK has them.
	Client []string `json:"client"`
	// Telemetry is the name that the SDK gives the instrumentation scope of its spans
	// and metrics: its own, as each language names it.
	Telemetry string `json:"telemetry"`
}

// programs are the things the suite starts. They are built once per test run.
type programs struct {
	botcore, agent string
	sdks           []sdk
}

var built struct {
	sync.Once
	dir string
	programs
	err error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if built.dir != "" {
		_ = os.RemoveAll(built.dir)
	}
	os.Exit(code)
}

func build(t *testing.T) programs {
	t.Helper()
	built.Do(func() {
		if built.dir, built.err = os.MkdirTemp("", "botcore-conformance-"); built.err == nil {
			built.programs, built.err = buildAll(built.dir)
		}
	})
	if built.err != nil {
		t.Fatal(built.err)
	}
	return built.programs
}

func buildAll(dir string) (programs, error) {
	p := programs{botcore: filepath.Join(dir, "botcore"), agent: filepath.Join(dir, "testagent")}
	if err := command("../server", "go", "build", "-o", p.botcore, "./cmd/botcore"); err != nil {
		return p, err
	}
	// The agent is a program that speaks ACP, so every language can be tested
	// with this one.
	if err := command("../sdk", "go", "build", "-o", p.agent, "./acp/testagent"); err != nil {
		return p, err
	}
	raw, err := os.ReadFile("sdks.json")
	if err != nil {
		return p, err
	}
	table := map[string]sdk{}
	if err := json.Unmarshal(raw, &table); err != nil {
		return p, fmt.Errorf("sdks.json: %w", err)
	}
	var names []string
	if v := os.Getenv("CONFORMANCE_SDKS"); v != "" {
		names = strings.Split(v, ",")
	} else {
		for name := range table {
			names = append(names, name)
		}
		slices.Sort(names)
	}
	for _, name := range names {
		s, ok := table[name]
		if !ok {
			return p, fmt.Errorf("sdks.json has no SDK %q", name)
		}
		s.name = name
		if s.Dir, err = filepath.Abs(s.Dir); err != nil {
			return p, err
		}
		bin := filepath.Join(dir, "runner-"+name)
		for _, args := range [][]string{s.Build, s.Run, s.Client} {
			for i := range args {
				args[i] = strings.ReplaceAll(args[i], "{bin}", bin)
			}
		}
		if len(s.Build) > 0 {
			if err := command(s.Dir, s.Build...); err != nil {
				return p, err
			}
		}
		p.sdks = append(p.sdks, s)
	}
	return p, nil
}

func command(dir string, args ...string) error {
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("in %s: %s: %v\n%s", dir, strings.Join(args, " "), err, out)
	}
	return nil
}

// eachSDK runs a scenario once per language.
func eachSDK(t *testing.T, fn func(t *testing.T, s sdk)) {
	for _, s := range build(t).sdks {
		t.Run(s.name, func(t *testing.T) { fn(t, s) })
	}
}

// eachClient runs a scenario once per language that has the client part.
func eachClient(t *testing.T, fn func(t *testing.T, s sdk)) {
	eachSDK(t, func(t *testing.T, s sdk) {
		if len(s.Client) == 0 {
			t.Skip("this SDK has no client part")
		}
		fn(t, s)
	})
}

// eachPair runs a scenario with every pair of languages, in both orders. With
// one language, that is the language with itself.
func eachPair(t *testing.T, fn func(t *testing.T, a, b sdk)) {
	all := build(t).sdks
	for _, a := range all {
		for _, b := range all {
			if a.name != b.name || len(all) == 1 {
				t.Run(a.name+"-"+b.name, func(t *testing.T) { fn(t, a, b) })
			}
		}
	}
}

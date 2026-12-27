package runner

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// The manifest is a file on awman's machine, that the runner can't read. One that
// doesn't have the agent use the journal, or not for all it does, must not look
// as if all were well: a turn that is cut off runs again, and does again what is
// not recorded.
func TestManifestWithoutTheJournal(t *testing.T) {
	const (
		called = `{"role":"assistant","parts":[{"type":"tool-call","id":"c","name":"act","arguments":"{}"}]}`
		result = `{"role":"tool","parts":[{"type":"tool-result","call-id":"c","content":[{"type":"text","text":"acted"}],"is-error":false,"status":null,"ext":[]}]}`
	)
	for name, tc := range map[string]struct {
		agent func(x *hosted, run *daemontest.Run)
		want  string
	}{
		"no journal": {func(*hosted, *daemontest.Run) {}, "the agent finished without asking the journal"},
		"no history": {func(x *hosted, run *daemontest.Run) {
			if _, status, answer := x.askOnly(run, "model/0", userHi); status == http.StatusOK {
				x.t.Errorf("the first model call got %d, %s", status, answer)
			}
		}, "needs history = true"},
		"no tool calls": {func(x *hosted, run *daemontest.Run) {
			x.model(run, "model/0", oneCall, userHi)
			if _, status, answer := x.ask(run, "model/1", userHi, called, result); status == http.StatusOK {
				x.t.Errorf("the second model call got %d, %s", status, answer)
			}
		}, "the agent ran the tool call c without asking the journal"},
	} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{})
			x.d.Agent(func(_ context.Context, run *daemontest.Run) error { tc.agent(x, run); return nil })
			turn := x.fails("one", tc.want)
			x.wantStarts("one", 1)
			if text := x.Wait(turn).Error; !strings.Contains(text, "aw's manifest") {
				t.Errorf("the error does not name the manifest: %s", text)
			}
			// It is put right, and the thread goes on.
			x.d.Agent(x.aw)
			x.says("two", "act:a:first")
			x.must("two")
			x.want(t, "first")
		})
	}
}

// aw doesn't ask the journal for a call that it refuses itself.
func TestACallThatAwRefuses(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "unknown:a:x", "act:b:first")
	x.must("one")
	x.want(t, "first")
}

// awman's own words for an agent whose sandbox was killed, without its automation
// mode.
func TestExitCodeOfAKilledSandbox(t *testing.T) {
	for exit, starts := range map[string]int{"exited with status 137": 2, "exited with status 1": 1} {
		x := startHosted(t, setup{})
		n := 0
		x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
			if n++; n == 1 {
				return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent " + exit}
			}
			return x.aw(ctx, run)
		})
		end := x.Wait(x.Submit("one"))
		if done := end.Status == runtimetest.Done; done != (starts == 2) {
			t.Errorf("%s: %s, %s", exit, end.Status, end.Error)
		}
		x.wantStarts("one", starts)
		if args := x.d.Commands()[0].Args; slices.ContainsFunc(args, func(a string) bool { return strings.HasPrefix(a, "--automation") }) {
			t.Errorf("aw was submitted with %q, which awman refuses", args)
		}
	}
}

// awman refuses a snapshot that would miss files, so no tool call of the thread
// can be recorded until one has put that right. Its readers are told where.
func TestSnapshotsThatWouldMissFiles(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "edit:a:cloned")
	x.d.MissFiles("vendor/lib", "nested_repository")
	x.fails("one", `"vendor/lib" is a Git repository inside the thread's clone`)
	x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		x.d.MissFiles("", "") // as if a tool call had removed it
		return x.aw(ctx, run)
	})
	x.says("two", "edit:b:removed")
	x.must("two")
}

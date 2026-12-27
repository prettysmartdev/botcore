//go:build unix

package daemontest

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// shell starts a stand-in, as a program does, whose agents are shells that run
// their prompt.
func shell(t *testing.T) (daemon.API, string) {
	t.Helper()
	d, dir := shellDaemon(t)
	return d.Client(), dir
}

func shellDaemon(t *testing.T) (*Daemon, string) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "aw")
	if err != nil {
		t.Fatal(err)
	}
	d, stop := New(dir, func(err error) { t.Error(err) }, func(d *Daemon) {
		d.Agent(Process(func(run *Run) (*exec.Cmd, error) {
			cmd := exec.Command("/bin/sh", "-c", run.Prompt)
			cmd.Dir = dir
			return cmd, nil
		}))
	})
	t.Cleanup(func() {
		stop()
		_ = os.RemoveAll(dir)
	})
	return d, dir
}

func TestProcessReports(t *testing.T) {
	c, _ := shell(t)
	id := submit(t, c, newSession(t, c), "p", `echo '{"output":"a line"}'; echo plain; echo '{"commit":"c0ffee"}'; echo '{"message":"bye"}'`)
	cmd := ended(t, c, id)
	if cmd.Status != daemon.Done || cmd.Result.Message != "bye" || cmd.Result.Commit != "c0ffee" || !cmd.Result.Pushed {
		t.Errorf("the command is %+v with %+v", cmd, cmd.Result)
	}
	var said []string
	for ev, err := range c.Events(t.Context(), id, "") {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == daemon.EventOutput {
			said = append(said, ev.Text)
		}
	}
	if got := strings.Join(said, ","); got != "a line,plain,bye" {
		t.Errorf("the agent said %q", got)
	}
}

// A process changes what its session's clone holds, and the next clone of the
// branch has what it pushed.
func TestProcessWritesFiles(t *testing.T) {
	d, _ := shellDaemon(t)
	c := d.Client()
	clone := func() string {
		s, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{Repo: repo, Branch: "b", Push: true})
		if err != nil {
			t.Fatal(err)
		}
		return s.ID
	}
	first := clone()
	write := `echo '{"files":"v1"}'`
	if cmd := ended(t, c, submit(t, c, first, "p", write+`; exit 1`)); cmd.Status != daemon.Failed || d.Files(first) != "v1" {
		t.Errorf("the command is %s, and the files are %q", cmd.Status, d.Files(first))
	}
	if got := d.Files(clone()); got != "" || d.Branch(repo, "b") != "" {
		t.Errorf("a new clone has the files %q, which nobody pushed", got)
	}
	ended(t, c, submit(t, c, first, "p", write+`; echo '{"commit":"c0ffee"}'`))
	if got := d.Files(clone()); got != "v1" || d.Branch(repo, "b") != "v1" {
		t.Errorf("a new clone has the files %q, want those of the branch", got)
	}
	ended(t, c, submit(t, c, first, "p", `echo '{"files":""}'`))
	if d.Files(first) != "" {
		t.Errorf("the files are %q, want none", d.Files(first))
	}
}

// Both ways to end a sandbox take what the agent has started with it.
func TestProcessGroupEnds(t *testing.T) {
	for name, end := range map[string]func(t *testing.T, c daemon.API, id string, group int){
		"cancelled": func(t *testing.T, c daemon.API, id string, _ int) {
			if err := c.Cancel(t.Context(), id); err != nil {
				t.Fatal(err)
			}
		},
		"killed": func(_ *testing.T, _ daemon.API, _ string, group int) { KillGroup(group) },
	} {
		t.Run(name, func(t *testing.T) {
			c, dir := shell(t)
			id := submit(t, c, newSession(t, c), "p", `sleep 60 & echo $$ > pid.new; mv pid.new pid; wait`)
			var group int
			wait(t, "the agent to start", func() bool {
				data, err := os.ReadFile(filepath.Join(dir, "pid"))
				group, _ = strconv.Atoi(strings.TrimSpace(string(data)))
				return err == nil
			})
			if !GroupAlive(group) {
				t.Fatal("the agent is not alive")
			}
			end(t, c, id, group)
			cmd := ended(t, c, id)
			if GroupAlive(group) {
				t.Error("a process of the sandbox outlived the command")
			}
			want := map[string]string{"cancelled": daemon.Cancelled, "killed": daemon.Failed}[name]
			if cmd.Status != want || cmd.Result.Sandbox != daemon.SandboxGone {
				t.Errorf("the command is %s with %+v", cmd.Status, cmd.Result)
			}
		})
	}
}

// Two clones of a branch: the second can't push once the first has, and a
// clone that starts from a snapshot of older files gets the branch merged in.
func TestPushToABranchThatMovedOn(t *testing.T) {
	d, _ := shellDaemon(t)
	c := d.Client()
	clone := func(from string) string {
		s, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{
			Repo: repo, Branch: "b", Push: true, SnapshotKey: "k", SnapshotFrom: from,
		})
		if err != nil {
			t.Fatal(err)
		}
		return s.ID
	}
	push := func(session, files string) daemon.Command {
		return ended(t, c, submit(t, c, session, "p", `echo '{"files":"`+files+`"}'; echo '{"commit":"c0ffee"}'`))
	}
	first, second := clone(""), clone("")
	if cmd := push(first, `{\"a\":1}`); cmd.Status != daemon.Done {
		t.Fatalf("the first push: %s", cmd.Status)
	}
	if cmd := push(second, `{\"b\":2}`); cmd.Status != daemon.Failed || d.Branch(repo, "b") != `{"a":1}` {
		t.Errorf("the push of an older clone: %s, and the branch has %q", cmd.Status, d.Branch(repo, "b"))
	}
	snap, err := c.TakeSnapshot(t.Context(), second, daemon.TakeSnapshot{Wait: true})
	if err != nil || snap.State != daemon.SnapshotStored {
		t.Fatalf("the snapshot: %+v, %v", snap, err)
	}
	third := clone(snap.ID)
	if got := d.Files(third); got != `{"a":1,"b":2}` {
		t.Errorf("the clone from the snapshot has %q, want the branch merged in", got)
	}
	if cmd := push(third, `{\"a\":1,\"b\":3}`); cmd.Status != daemon.Done || d.Branch(repo, "b") != `{"a":1,"b":3}` {
		t.Errorf("the push after the merge: %s, and the branch has %q", cmd.Status, d.Branch(repo, "b"))
	}
}

// A session's push comes after its snapshots, so the branch has all that an
// older snapshot of it has, and the newest state wins: a clone from that
// snapshot starts from the branch, with nothing merged.
func TestCloneFromASnapshotThatTheBranchHolds(t *testing.T) {
	d, _ := shellDaemon(t)
	c := d.Client()
	clone := func(from string) string {
		s, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{
			Repo: repo, Branch: "b", Push: true, SnapshotKey: "k", SnapshotFrom: from,
		})
		if err != nil {
			t.Fatal(err)
		}
		return s.ID
	}
	first := clone("")
	ended(t, c, submit(t, c, first, "p", `echo '{"files":"{\"same\":\"failed\",\"gone\":1}"}'; exit 1`))
	snap, err := c.TakeSnapshot(t.Context(), first, daemon.TakeSnapshot{Wait: true})
	if err != nil || snap.State != daemon.SnapshotStored {
		t.Fatalf("the snapshot: %+v, %v", snap, err)
	}
	// The next turn changes the same file, deletes the other, and pushes.
	pushed := `{"same":"pushed"}`
	if cmd := ended(t, c, submit(t, c, first, "p", `echo '{"files":"{\"same\":\"pushed\"}"}'; echo '{"commit":"c0ffee"}'`)); cmd.Status != daemon.Done {
		t.Fatalf("the push: %s", cmd.Status)
	}
	next := clone(snap.ID)
	if got := d.Files(next); got != pushed {
		t.Errorf("the clone from the snapshot has %q, want the branch as it is: %q", got, pushed)
	}
	if cmd := ended(t, c, submit(t, c, next, "p", `echo '{"commit":"c0ffee2"}'`)); cmd.Status != daemon.Done {
		t.Errorf("the push of the new clone: %s", cmd.Status)
	}
}

// What awman knows about a branch and a session's snapshots, as awman has it.
func TestBranchComesAfterSnapshots(t *testing.T) {
	d, _ := shellDaemon(t)
	c := d.Client()
	clone := func(from string) string {
		s, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{
			Repo: repo, Branch: "b", Push: true, SnapshotKey: "k", SnapshotFrom: from,
		})
		if err != nil {
			t.Fatal(err)
		}
		return s.ID
	}
	run := func(session, script string) {
		t.Helper()
		if cmd := ended(t, c, submit(t, c, session, "p", script)); cmd.Status != daemon.Done {
			t.Fatalf("the command is %s", cmd.Status)
		}
	}
	snap := func(session string) daemon.Snapshot {
		t.Helper()
		s, err := c.TakeSnapshot(t.Context(), session, daemon.TakeSnapshot{Wait: true})
		if err != nil || s.State != daemon.SnapshotStored {
			t.Fatalf("the snapshot: %+v, %v", s, err)
		}
		return s
	}
	const pushed, undone = `{\"a\":1}`, `{\"a\":1,\"b\":2}`
	first := clone("")
	run(first, `echo '{"files":"`+pushed+`"}'; echo '{"commit":"c0ffee"}'`)
	// A failed turn adds a file, and the next one undoes it and has nothing
	// new to push.
	ended(t, c, submit(t, c, first, "p", `echo '{"files":"`+undone+`"}'; exit 1`))
	failed := snap(first)
	run(first, `echo '{"files":"`+pushed+`"}'`)
	if got := d.Files(clone(failed.ID)); got != `{"a":1}` {
		t.Errorf("after a turn with nothing new to push, a clone from the older snapshot has %q, want the branch", got)
	}
	// The same files again after that push: a new snapshot, not the old one.
	ended(t, c, submit(t, c, first, "p", `echo '{"files":"`+undone+`"}'; exit 1`))
	again := snap(first)
	if !again.Changed || again.ID == failed.ID {
		t.Errorf("the snapshot after a push is %+v, want a new one", again)
	}
	if got := d.Files(clone(again.ID)); got != `{"a":1,"b":2}` {
		t.Errorf("a clone from it has %q, want the files of the last turn", got)
	}
	// Somebody else pushes on top. The branch still comes after the first
	// snapshot, so a clone from it has the branch as it is.
	other := clone("")
	run(other, `echo '{"files":"{\"a\":1,\"c\":3}"}'; echo '{"commit":"c0ffee3"}'`)
	if got := d.Files(clone(failed.ID)); got != `{"a":1,"c":3}` {
		t.Errorf("with somebody else's push on top, a clone from the older snapshot has %q, want the branch as it is", got)
	}
}

// awman gives the exit code of a killed container, and a runner knows by it that
// the agent has not failed by itself.
func TestKilledProcess(t *testing.T) {
	c, dir := shell(t)
	for script, want := range map[string]string{
		"kill -9 $$": "exited with status 137",
		"exit 137":   "ended: exit status 137",
		"kill $$":    "ended: signal: terminated",
	} {
		cmd := ended(t, c, submit(t, c, newSession(t, c), "p", script))
		if cmd.Status != daemon.Failed || cmd.Result.FailureCode != "agent_turn_failed" || !strings.HasSuffix(cmd.Result.FailureMessage, "the agent in "+dir+" "+want) {
			t.Errorf("%s: %+v", script, cmd.Result)
		}
	}
}

// With Look, a snapshot has the files that are there, and not those that the
// agent spoke of.
func TestSnapshotLooks(t *testing.T) {
	d, dir := shellDaemon(t)
	c := d.Client()
	s := newSnapshots(t, c, "")
	d.Look(func(session string) (string, bool) {
		b, err := os.ReadFile(filepath.Join(dir, "f"))
		return session[:3] + string(b), err == nil
	})
	d.SetFiles(s, "spoken of")
	for _, want := range []string{"spoken of", "ses1", "ses2"} {
		if want != "spoken of" {
			if err := os.WriteFile(filepath.Join(dir, "f"), []byte(want[3:]), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		n, err := c.TakeSnapshot(t.Context(), s, daemon.TakeSnapshot{Epoch: 1, Wait: true})
		if err != nil {
			t.Fatal(err)
		}
		if got := d.Files(s); got != want || n.State != daemon.SnapshotStored || !n.Changed {
			t.Errorf("the snapshot %+v has %q, want %q", n, got, want)
		}
	}
}

package runner

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/journal/fakeaw"
	"github.com/prettysmartdev/botcore/sdk/core"
	sdk "github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// moments keeps what happened to the calls.
type moments struct {
	mu   sync.Mutex
	seen []string
}

func (m *moments) see(now fakeaw.Moment, _ func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seen = append(m.seen, now.What+" "+now.Key)
}

func (m *moments) has(what string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Contains(m.seen, what)
}

// state is that of a step, or empty.
func (x *hosted) state(turn core.TurnID, key string) string {
	for _, s := range x.Steps(turn) {
		if s.Key == key {
			return s.State
		}
	}
	return ""
}

// While a snapshot isn't stored, aw goes on, and nothing that builds on the call
// gets out.
func TestNothingPassesAPendingSnapshot(t *testing.T) {
	t.Run("model", func(t *testing.T) {
		x := startHosted(t, setup{})
		x.says("one", "act:a:first")
		var m moments
		x.watch(m.see)
		x.d.HoldSnapshots(true)
		turn := x.Submit("one")
		// The answer to the result is made meanwhile.
		x.until("the second answer", func() bool { return m.has("stored model/2") || waits("(*openCall).storeAnswer", "(*record).settled") })
		if !m.has("stored a") {
			t.Error("the agent waits for the snapshot")
		}
		if m.has("stored model/2") || x.state(turn, "model/2") == "done" || x.state(turn, "a") != "begun" {
			t.Errorf("model/2 is %s and a is %s before the snapshot is stored", x.state(turn, "model/2"), x.state(turn, "a"))
		}
		if _, ok := x.Refs()[RefSnapshot]; ok {
			t.Error("the ref has a snapshot that is pending")
		}
		x.d.HoldSnapshots(false)
		x.end(turn, runtimetest.Done)
	})
	t.Run("tool", func(t *testing.T) {
		x := startHosted(t, setup{})
		x.oneByOne = true
		x.says("one", "act:a:first look:b:x act:c:second")
		var m moments
		x.watch(m.see)
		x.d.HoldSnapshots(true)
		turn := x.Submit("one")
		// A call that only reads needn't wait.
		x.until("the second call to be done", func() bool { return m.has("stored b") })
		x.until("the third call", func() bool { return m.has("began c") || waits("(*record).Asked", "(*record).settled") })
		if m.has("began c") || x.count("second") > 0 {
			t.Error("an outside action began before the files of the one before it were safe")
		}
		if got := x.keys(turn, "awman/asked/c"); len(got) > 0 {
			t.Error("the call is recorded before those that it waits for")
		}
		x.d.HoldSnapshots(false)
		x.end(turn, runtimetest.Done)
		x.want(t, "first", "second")
	})
	t.Run("turn", func(t *testing.T) {
		x := startHosted(t, setup{})
		x.says("one", "act:a:first")
		x.d.HoldSnapshots(true)
		// The agent ends after the call, and without another answer.
		x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
			ctx, stop := context.WithCancel(ctx)
			defer stop()
			x.watch(func(m fakeaw.Moment, _ func()) {
				if m.What == fakeaw.Stored && m.Key == "a" {
					stop()
				}
			})
			_ = x.aw(ctx, run)
			return nil
		})
		turn := x.Submit("one")
		x.until("the command to end", func() bool {
			all := x.d.Commands()
			return len(all) == 1 && all[0].Status == daemon.Done
		})
		x.until("the end of the turn", func() bool {
			return x.state(turn, "awman/end") != "" || waits("(*record).end", "(*keeper).rest")
		})
		if x.state(turn, "awman/end") != "" {
			t.Error("the turn ended before the call was stored")
		}
		x.d.HoldSnapshots(false)
		x.end(turn, runtimetest.Done)
		if x.state(turn, "a") != "done" {
			t.Errorf("the call is %s", x.state(turn, "a"))
		}
	})
}

// inOrder has the model ask for edits at once, and each of them end after the one
// before it. It returns the turn once all of them are taken, with the ids of their
// snapshots, which are pending. The call "last" has changed its files by then,
// and ends when the channel is closed.
func (x *hosted) inOrder(t *testing.T, keys ...string) (turn core.TurnID, snapshots []string, last chan struct{}) {
	t.Helper()
	last = make(chan struct{})
	taken := map[string]chan struct{}{}
	var all sync.WaitGroup
	var asked []string
	for _, key := range append(keys, "last") {
		taken[key] = make(chan struct{})
		asked = append(asked, "edit:"+key+":"+key)
	}
	all.Add(len(asked))
	x.says("one", strings.Join(asked, " "))
	x.watch(func(m fakeaw.Moment, _ func()) {
		if !m.Tool {
			return
		}
		at := slices.Index(keys, m.Key)
		switch m.What {
		case fakeaw.Began:
			all.Done()
			all.Wait()
			if at < 0 {
				at = len(keys)
			}
			if at > 0 {
				<-taken[keys[at-1]]
			}
		case fakeaw.Ran:
			if at < 0 {
				close(taken["last"])
				<-last
			}
		case fakeaw.Stored:
			if at >= 0 {
				close(taken[m.Key])
			}
		}
	})
	x.d.HoldSnapshots(true)
	turn = x.Submit("one")
	x.untilClosed("the calls", taken["last"])
	for _, n := range x.d.Snapshots(testRepo, string(x.ID())) {
		snapshots = append(snapshots, n.ID)
	}
	if len(snapshots) != len(keys) {
		t.Fatalf("there are %d snapshots of %d calls", len(snapshots), len(keys))
	}
	return turn, snapshots, last
}

// results are the calls with a stored output, in the order in which they were
// stored.
func (x *hosted) results() (stored []string) {
	for _, e := range x.Events() {
		if e.Type == EventJournalResult {
			stored = append(stored, e.StepKey)
		}
	}
	return stored
}

// Each stored call goes with the snapshot that has its files, in the order in
// which aw was told that they are taken, whichever snapshot is stored first.
func TestCallsAreStoredInTheirOrder(t *testing.T) {
	x := startHosted(t, setup{o: Options{SnapshotWait: 10 * time.Second}})
	turn, snapshots, last := x.inOrder(t, "a", "b", "c", "d")
	want := func(ref string, calls ...string) {
		t.Helper()
		x.until("the calls to be stored", func() bool { return len(x.results()) >= len(calls) })
		// The ref is stored with the last of them, and no other call is ready.
		if got := x.results(); !slices.Equal(got, calls) {
			t.Errorf("the calls %q are stored, want %q", got, calls)
		}
		if got := x.Refs()[RefSnapshot].Value; got != ref {
			t.Errorf("after the calls %q, the ref is the snapshot %d, want %d", calls, slices.Index(snapshots, got), slices.Index(snapshots, ref))
		}
	}
	x.d.EndSnapshot(snapshots[1], "")
	x.d.EndSnapshot(snapshots[0], "")
	want(snapshots[1], "a", "b")
	x.d.EndSnapshot(snapshots[3], "")
	x.d.EndSnapshot(snapshots[2], "")
	want(snapshots[3], "a", "b", "c", "d")
	x.d.HoldSnapshots(false)
	close(last)
	x.end(turn, runtimetest.Done)
	if got := x.results(); !slices.Equal(got, []string{"a", "b", "c", "d", "last"}) {
		t.Errorf("the results are of %q", got)
	}
	if left := x.d.Snapshots(testRepo, string(x.ID())); len(left) > 1 {
		t.Errorf("%d snapshots are left", len(left))
	}
}

// If a snapshot is lost, the one that is taken in its place has the files of all
// calls in line. No later call may bring an older snapshot back into the ref.
func TestARetakenSnapshotIsForAllInLine(t *testing.T) {
	x := startHosted(t, setup{o: Options{SnapshotWait: 10 * time.Second}})
	turn, snapshots, last := x.inOrder(t, "a", "b", "c")
	x.d.EndSnapshot(snapshots[1], "")
	x.d.EndSnapshot(snapshots[2], "")
	x.d.EndSnapshot(snapshots[0], "daemon_restarted")
	var again string
	x.until("another snapshot", func() bool {
		all := x.d.Snapshots(testRepo, string(x.ID()))
		again = all[len(all)-1].ID
		return !slices.Contains(snapshots, again)
	})
	x.d.EndSnapshot(again, "")
	x.until("the calls to be stored", func() bool { return len(x.results()) >= 3 })
	if got := x.Refs()[RefSnapshot].Value; got != again {
		t.Errorf("the ref is the snapshot %d of those before, and the newest one is another", slices.Index(snapshots, got))
	}
	x.d.HoldSnapshots(false)
	close(last)
	x.end(turn, runtimetest.Done)
}

// waits reports whether a goroutine is in all of these functions, and blocked in
// the last one. So a test can know of a call that it is held up, without waiting
// for a while.
func waits(in ...string) bool {
	all := make([]byte, 4<<20)
	all = all[:runtime.Stack(all, true)]
	return slices.ContainsFunc(strings.Split(string(all), "\n\n"), func(g string) bool {
		return !slices.ContainsFunc(in, func(f string) bool { return !strings.Contains(g, f+"(") })
	})
}

// While a call has its snapshot taken, no other one does. Or the later of two
// snapshots could be stored first.
func TestSnapshotsAreTakenOneAfterTheOther(t *testing.T) {
	var x *hosted
	n := make(chan struct{}, 10)
	x = startHosted(t, setup{o: Options{SnapshotWait: 10 * time.Second}, api: func(_ *fixture, p *process) {
		p.take = func() {
			if n <- struct{}{}; len(n) > 1 {
				return
			}
			x.until("the other call", func() bool { return len(n) > 1 || waits("(*keeper).take", "sync.(*Mutex).Lock") })
			if len(n) > 1 {
				t.Error("two snapshots are taken at once")
			}
		}
	}})
	x.says("one", "look:a:x look:b:x")
	x.must("one")
}

// If one call has failed the turn, no other one is taken.
func TestNothingIsTakenAfterAFailure(t *testing.T) {
	var x *hosted
	n := 0
	x = startHosted(t, setup{api: func(_ *fixture, p *process) {
		p.take = func() {
			if n++; n == 1 {
				x.until("the other call", func() bool { return waits("(*keeper).take", "sync.(*Mutex).Lock") })
				return
			}
			x.d.MissFiles("", "")
			if waits("(*keeper).take", "(*process).TakeSnapshot") {
				t.Error("a snapshot is taken for a call of a turn that has failed")
			}
		}
	}})
	x.d.MissFiles("big", "too large")
	x.says("one", "look:a:x look:b:x")
	var m moments
	x.watch(m.see)
	x.fails("one", "(snapshot_incomplete)")
	if m.has("stored a") || m.has("stored b") {
		t.Error("the agent was told that a call is taken")
	}
}

// slowTurn is a turn whose step for a call is on its way to botcore until the
// channel is closed.
type slowTurn struct {
	sdk.Turn
	key     string
	sent    chan struct{}
	arrives chan struct{}
}

func (s *slowTurn) Step(ctx context.Context, key string, e sdk.Effect, fn sdk.StepFunc) (json.RawMessage, error) {
	if key != s.key {
		return s.Turn.Step(ctx, key, e, fn)
	}
	return s.Turn.Step(ctx, key, e, func(ctx context.Context, st *sdk.Step) (any, error) {
		v, err := fn(ctx, st)
		close(s.sent)
		<-s.arrives
		return v, err
	})
}

// If the runner stops while a step is on its way to botcore, nobody knows which
// snapshot the ref has. awman has the step's one stored, and it is the newest that
// is safe if no other can be had.
func TestTheRunnerStopsWithAStepOnItsWay(t *testing.T) {
	slow := &slowTurn{key: "a", sent: make(chan struct{}), arrives: make(chan struct{})}
	x := startHosted(t, setup{o: Options{Journal: &whenItFails{do: func(string) {}, turn: func(t sdk.Turn) sdk.Turn {
		slow.Turn = t
		return slow
	}}}})
	x.says("one", "edit:a:files", "look:b:x")
	turn := x.Submit("one")
	x.untilClosed("the step", slow.sent)
	var id string
	for _, n := range x.d.Snapshots(testRepo, string(x.ID())) {
		id = n.ID
	}
	x.d.FailSnapshots("push_failed")
	// What the runner takes for the rest can't be stored.
	x.d.SetFiles(x.d.Sessions()[0].ID, "more files")
	go func() {
		x.until("the runner to let go", func() bool { return !waits("(*record).end", "(*keeper).rest") && len(x.d.Alive()) == 0 })
		close(slow.arrives)
	}()
	x.Cancel(turn)
	x.end(turn, runtimetest.Cancelled)
	x.Stop()
	if got := x.Refs()[RefSnapshot].Value; id == "" || got != id {
		t.Errorf("the ref is %q, want %q", got, id)
	}
}

// If a snapshot can't be stored, the turn fails with the reason, and the call
// counts as cut off, not as failed.
func TestSnapshotOfACallFails(t *testing.T) {
	for name, tc := range map[string]struct {
		break_ func(*hosted)
		want   string
	}{
		"refused": {func(x *hosted) { x.d.FailSnapshots("push_failed") }, "awman could not store a snapshot of the thread's files (push_failed)"},
		"missing": {func(x *hosted) { x.d.MissFiles("big", "too large") }, "(snapshot_incomplete)"},
		"slow":    {func(x *hosted) { x.d.HoldSnapshots(true) }, "in time"},
	} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{o: Options{SnapshotWait: 300 * time.Millisecond}})
			x.says("one", "act:a:first", "act:b:second")
			tc.break_(x)
			turn := x.fails("one", tc.want)
			x.want(t, "first")
			x.wantNothingAlive()
			x.wantStarts("one", 1)
			for _, s := range x.Steps(turn) {
				if s.Key == "a" && s.State != "begun" && s.State != "unknown" {
					t.Errorf("the call's step is %s: %s", s.State, s.Error)
				}
			}
			x.d.FailSnapshots("")
			x.d.MissFiles("", "")
			x.d.HoldSnapshots(false)
			x.must("two")
			if !strings.Contains(x.lastAsked(), cutOff) {
				t.Errorf("the next turn is told %s", x.lastAsked())
			}
		})
	}
}

// whenItFails is a Host that calls do just before a failure of the journal reaches
// the turn.
type whenItFails struct {
	*Host
	do func(token string)
	// turn changes the turn that the journal gets, or is nil.
	turn func(sdk.Turn) sdk.Turn
}

func (w *whenItFails) Begin(ctx context.Context, token string, a Attempt) (func() string, error) {
	if w.turn != nil {
		a.Turn = w.turn(a.Turn)
	}
	fail := a.Fail
	a.Fail = func(err error) {
		w.do(token)
		fail(err)
	}
	return w.Host.Begin(ctx, token, a)
}

// The token is refused before the turn hears of the failure, and thus while the
// agent is still alive.
func TestTokenAfterAFailure(t *testing.T) {
	var x *hosted
	asked := 0
	w := &whenItFails{do: func(token string) {
		asked++
		run := &daemontest.Run{Env: map[string]string{TokenSecret: token}}
		if status, _ := x.begin(run, "later", "pure", "x"); status != http.StatusUnauthorized {
			t.Errorf("a call after the failure got %d", status)
		}
	}}
	x = startHosted(t, setup{o: Options{Journal: w}})
	x.says("one", "act:a:first")
	x.d.FailSnapshots("push_failed")
	x.fails("one", "push_failed")
	if asked == 0 {
		t.Error("the journal did not fail")
	}
}

// A snapshot that is lost with the daemon is taken again, and the call is
// stored with the new one.
func TestSnapshotIsLostWithTheDaemon(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "edit:a:files", "act:b:second")
	x.d.HoldSnapshots(true)
	var once sync.Once
	taken := make(chan struct{})
	restarted := make(chan struct{})
	// Keep the first agent at the output whose pending snapshot is lost. A
	// surviving profile sandbox may otherwise start b before the runner sees
	// the restart; that call correctly counts as cut off (covered below).
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.What == fakeaw.Stored && m.Key == "a" {
			once.Do(func() {
				close(taken)
				select {
				case <-restarted:
				case <-t.Context().Done():
				}
				die()
			})
		}
	})
	turn := x.Submit("one")
	x.untilClosed("the first call", taken)
	x.d.Restart()
	close(restarted)
	x.d.HoldSnapshots(false)
	x.end(turn, runtimetest.Done)
	x.want(t, "second")
	if x.d.Starts("one") != 2 || x.state(turn, "a") != "done" {
		t.Errorf("%d starts, and a is %s", x.d.Starts("one"), x.state(turn, "a"))
	}
	if strings.Contains(x.lastAsked(), cutOff) {
		t.Error("a call that was stored counts as cut off")
	}
}

// A profile sandbox can outlive the daemon. Let it cross the next tool
// boundary before the runner observes the restart: its lost result must remain
// unknown, while the earlier result is stored with the retaken snapshot.
func TestDaemonRestartCanCutOffALaterCall(t *testing.T) {
	second := make(chan struct{})
	x := startHosted(t, setup{api: func(_ *fixture, p *process) {
		p.command = func(ctx context.Context, _ string, next func() (daemon.Command, error)) (daemon.Command, error) {
			c, err := next()
			if err == nil && c.Attempt > 1 {
				select {
				case <-second:
				case <-ctx.Done():
				}
			}
			return c, err
		}
		p.events = func(e daemon.Event) {
			if e.Attempt > 1 {
				select {
				case <-second:
				case <-t.Context().Done():
				}
			}
		}
	}})
	x.says("one", "edit:a:files", "act:b:second")
	x.d.HoldSnapshots(true)
	var once sync.Once
	taken := make(chan struct{})
	var later sync.Once
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.What == fakeaw.Ran && m.Key == "b" {
			die()
			later.Do(func() { close(second) })
		}
		if m.What == fakeaw.Stored && m.Key == "a" {
			once.Do(func() { close(taken) })
		}
	})
	turn := x.Submit("one")
	x.untilClosed("the first call", taken)
	x.d.Restart()
	x.d.HoldSnapshots(false)
	x.end(turn, runtimetest.Done)
	x.want(t, "second")
	if x.d.Starts("one") != 2 || x.state(turn, "a") != "done" {
		t.Errorf("%d starts, and a is %s", x.d.Starts("one"), x.state(turn, "a"))
	}
	// a's output is durable; only the later Once call whose result was lost
	// is unknown. Its outside effect must still have happened exactly once.
	if got := x.lastAsked(); !strings.Contains(got, "wrote files") || strings.Count(got, cutOff) != 1 {
		t.Errorf("the model was told %s", got)
	}
	if got := x.state(turn, "b"); got == "done" || got == "" {
		t.Errorf("the interrupted call is %s", got)
	}
}

// If only the sandbox dies, the runner stores what aw was told is taken.
func TestSandboxDiesWithAPendingSnapshot(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "act:a:first")
	x.d.HoldSnapshots(true)
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.What == fakeaw.Stored && m.Key == "a" {
			die()
			time.AfterFunc(50*time.Millisecond, func() { x.d.HoldSnapshots(false) })
		}
	})
	turn := x.must("one")
	x.want(t, "first")
	if strings.Contains(x.lastAsked(), cutOff) || x.state(turn, "a") != "done" {
		t.Errorf("a is %s, and the model was told %s", x.state(turn, "a"), x.lastAsked())
	}
	x.wantStarts("one", 2)
}

// With snapshot = "turn", an output is stored and then taken, without a
// snapshot.
func TestCallsWithoutSnapshots(t *testing.T) {
	x := startHosted(t, setup{cfg: func(c *config.Runtime) { c.Snapshot, c.AllowOlderFiles = config.SnapshotTurn, true }})
	x.says("one", "act:a:first")
	x.d.FailSnapshots("push_failed")
	var turn core.TurnID
	early := false
	x.watch(func(m fakeaw.Moment, _ func()) {
		if m.What == fakeaw.Stored && m.Key == "a" {
			early = x.state(x.Events()[0].Turn, "a") != "done"
		}
	})
	turn = x.must("one")
	if early || x.state(turn, "a") != "done" {
		t.Error("the output was taken before it was stored")
	}
	if left := x.d.Snapshots(testRepo, string(x.ID())); len(left) > 0 {
		t.Errorf("there are snapshots: %+v", left)
	}
}

// What another call has stored counts, also if this run of the turn has not
// asked for it yet. Writing a whole file again would undo a later edit.
func TestCutOffWriteAfterALaterEdit(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "edit:a:old edit:b:new")
	later := make(chan struct{})
	var once sync.Once
	first := true
	x.watch(func(m fakeaw.Moment, die func()) {
		x.mu.Lock()
		now := first
		x.mu.Unlock()
		if !now {
			return
		}
		switch {
		case m.What == fakeaw.Began && m.Key == "a":
			// It is cut off before it writes, and the other one is stored.
			<-later
			x.mu.Lock()
			first, x.oneByOne = false, true
			x.mu.Unlock()
			die()
		case m.What == fakeaw.Began && m.Key == "b":
			x.until("the first call to be recorded", func() bool { return x.state("turn-1", "awman/asked/a") == "done" })
		case m.What == fakeaw.Stored && m.Key == "b":
			once.Do(func() {
				x.until("the other call to be stored", func() bool { return x.state("turn-1", "b") == "done" })
				close(later)
			})
		}
	})
	x.must("one")
	if got := x.d.Files(x.d.Sessions()[0].ID); got != "new" {
		t.Errorf("the files are %q: the cut-off write was made again after the later one", got)
	}
	if !strings.Contains(x.lastAsked(), cutOff) {
		t.Errorf("the model was told %s", x.lastAsked())
	}
}

// What the operator says of a tool counts, and not what the tool declares.
func TestConfiguredEffects(t *testing.T) {
	x := startHosted(t, setup{cfg: func(c *config.Runtime) { c.Effects = map[string]string{"look": config.Once, "act": config.Pure} }})
	x.says("one", "look:a:x", "act:b:second")
	cut := map[string]bool{}
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.What == fakeaw.Ran && m.Tool && !cut[m.Key] {
			cut[m.Key] = true
			die()
		}
	})
	x.must("one")
	if n := strings.Count(x.lastAsked(), cutOff); n != 1 || x.count("second") != 2 {
		t.Errorf("%d calls were cut off, and the action was done %d times", n, x.count("second"))
	}
}

// A tool that has become stricter is not run again on the word of its earlier
// self.
func TestEffectBecomesStricter(t *testing.T) {
	x := startHosted(t, setup{o: Options{CancelWait: 30 * time.Millisecond}, cfg: func(c *config.Runtime) { c.Effects = map[string]string{"act": config.Pure} }})
	x.o.CancelWait = 5 * time.Second
	x.says("one", "act:a:first")
	ran := make(chan struct{})
	var once sync.Once
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.What == fakeaw.Ran && m.Key == "a" {
			once.Do(func() { close(ran); time.Sleep(200 * time.Millisecond); die() })
		}
	})
	turn := x.Submit("one")
	x.untilClosed("the call", ran)
	x.crash(x.p)
	x.cfg.Effects = nil // the tool declares "once"
	x.fresh()
	x.end(turn, runtimetest.Done)
	x.want(t, "first")
	if !strings.Contains(x.lastAsked(), cutOff) {
		t.Errorf("the model was told %s", x.lastAsked())
	}
}

// begin asks the journal by hand whether a call of the tool act may run.
func (x *hosted) begin(run *daemontest.Run, key, effect, text string) (status int, answer string) {
	input := fmt.Sprintf(`{"id":%q,"name":"act","arguments":{"text":%q}}`, key, text)
	body := fmt.Sprintf(`{"kind":"tool","key":%q,"name":"act","effect":%q,"input":%s,"input_sha256":"%x"}`, key, effect, input, sha256.Sum256([]byte(input)))
	req, err := http.NewRequest("POST", "http://"+x.h.Addr().String()+"/v1/calls/begin", strings.NewReader(body))
	if err != nil {
		x.t.Error(err)
		return 0, ""
	}
	req.Header.Set("Authorization", "Bearer "+run.Env[TokenSecret])
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		x.t.Error(err)
		return 0, ""
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

// A call that was unknown once stays so, whatever its effect is said to be
// later.
func TestUnknownStays(t *testing.T) {
	const runs, unknown = `{"action":"run"}`, `{"action":"unknown"}`
	type step struct{ effect, want string }
	for name, attempts := range map[string][][]step{
		"stricter in the same run": {{{"pure", runs}, {"once", unknown}}, {{"pure", unknown}}, {{"pure", unknown}}},
		"stricter in the next one": {{{"pure", runs}}, {{"once", unknown}}, {{"pure", unknown}}},
		"once":                     {{{"once", runs}}, {{"once", unknown}}, {{"pure", unknown}}},
	} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{})
			n := 0
			x.d.Agent(func(_ context.Context, run *daemontest.Run) error {
				n++
				for i, s := range attempts[n-1] {
					if status, got := x.begin(run, "c", s.effect, "x"); status != http.StatusOK || got != s.want {
						t.Errorf("run %d, request %d: %d %s, want %s", n, i+1, status, got, s.want)
					}
				}
				if n < len(attempts) {
					return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 137"}
				}
				return nil
			})
			x.must("one")
			if n != len(attempts) {
				t.Errorf("there were %d runs", n)
			}
		})
	}
}

// An agent that asks for something else than before can't be given what is
// stored.
func TestRunAsksForSomethingElse(t *testing.T) {
	for what, again := range map[string]func(*hosted, context.Context, *daemontest.Run){
		"tool call a differs": func(x *hosted, _ context.Context, run *daemontest.Run) {
			if status, _ := x.begin(run, "a", "once", "other"); status != http.StatusConflict && status != http.StatusUnauthorized {
				t.Errorf("the call got %d", status)
			}
		},
		"the conversation of call model/1 differs": func(x *hosted, ctx context.Context, run *daemontest.Run) {
			run.Prompt = "other"
			_ = x.aw(ctx, run)
		},
	} {
		t.Run(what, func(t *testing.T) {
			x := startHosted(t, setup{})
			x.says("one", "act:a:first")
			x.dies(fakeaw.Stored, "model/2")
			start := 0
			x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
				if start++; start == 1 {
					return x.aw(ctx, run)
				}
				again(x, ctx, run)
				<-ctx.Done()
				return ctx.Err()
			})
			x.fails("one", "the agent asks for something else than when the turn ran before: "+what)
			x.want(t, "first")
		})
	}
}

// Another command is as good as the one that was interrupted. But if a snapshot
// has failed, what the turn did is not safe, and it has to stop.
func TestAFailureOutlastsTheCommand(t *testing.T) {
	for name, answered := range map[string]bool{"no answer to the submission": false, "a second attempt": true} {
		t.Run(name, func(t *testing.T) {
			var x *hosted
			submitted := 0
			taken := make(chan struct{})
			x = startHosted(t, setup{o: Options{StopWait: time.Second}, api: func(_ *fixture, p *process) {
				p.submit = func(ctx context.Context, _ daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
					submitted++
					c, err := next(ctx)
					if answered || submitted > 1 || err != nil {
						return c, err
					}
					<-taken
					return daemon.Command{}, errors.New("the connection broke")
				}
				p.again = func(ev daemon.Event) bool { return answered && ev.Text == "again" }
			}})
			x.says("one", "act:a:first")
			x.d.HoldSnapshots(true)
			x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
				var once sync.Once
				x.watch(func(m fakeaw.Moment, _ func()) {
					if m.What == fakeaw.Stored && m.Key == "a" {
						once.Do(func() { close(taken); run.Output("again") })
					}
				})
				return x.aw(ctx, run)
			})
			turn := x.Submit("one")
			x.untilClosed("the call", taken)
			// The snapshot is still on its way when the runner has stopped the agent.
			x.until("the agent to be stopped", func() bool {
				all := x.d.Commands()
				return len(all) > 0 && (daemon.Command{Status: all[0].Status}).Ended()
			})
			x.d.FailSnapshots("push_failed")
			x.d.HoldSnapshots(false)
			x.failed(turn, "awman could not store a snapshot of the thread's files (push_failed)")
			if submitted != 1 || x.state(turn, "a") == "done" {
				t.Errorf("%d commands were submitted, and a is %s", submitted, x.state(turn, "a"))
			}
			x.want(t, "first")
			x.d.FailSnapshots("")
			x.must("two")
			if !strings.Contains(x.lastAsked(), cutOff) {
				t.Errorf("the next turn was told %s", x.lastAsked())
			}
		})
	}
}

// A clean-up can take longer than a call may wait for its snapshot. So it is over
// before the agent starts.
func TestAgentStartsAfterTheCleanup(t *testing.T) {
	const wait = 300 * time.Millisecond
	removed := make(chan struct{})
	x := startHosted(t, setup{o: Options{SnapshotWait: wait}, api: func(_ *fixture, p *process) {
		p.release = func(context.Context, string) { <-removed }
		p.submit = func(ctx context.Context, c daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			select {
			case <-removed:
			default:
				t.Error("the agent started while awman removed snapshots")
			}
			return next(ctx)
		}
	}})
	// There is a clean-up when the thread is opened, and after each turn.
	x.says("one", "act:a:first")
	time.AfterFunc(2*wait, func() { close(removed) })
	x.must("one")
	x.want(t, "first")
}

// A clean-up that doesn't end fails the turn before anything is done.
func TestTheCleanupDoesNotEnd(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	x := startHosted(t, setup{o: Options{SnapshotWait: 100 * time.Millisecond, ReleaseWait: 200 * time.Millisecond}, api: func(_ *fixture, p *process) {
		p.release = func(context.Context, string) { <-done }
	}})
	x.says("one", "act:a:first")
	x.fails("one", "awman is still removing the thread's older snapshots, so the agent was not started")
	x.want(t)
	x.wantStarts("one", 0)
}

// Calls that end together wait for each other. The time that a call may take to end
// counts from when it is there, not from when it is its turn.
func TestCallsThatEndTogetherShareTheTime(t *testing.T) {
	const wait = time.Second
	x := startHosted(t, setup{o: Options{SnapshotWait: wait}, api: func(_ *fixture, p *process) {
		p.take = func() { time.Sleep(wait * 2 / 3) }
	}})
	x.says("one", "look:a:x look:b:x look:c:x")
	turn := x.fails("one", errLate.Error())
	stored := 0
	for _, key := range []string{"a", "b", "c"} {
		if x.state(turn, key) == "done" {
			stored++
		}
	}
	if stored > 1 {
		t.Errorf("%d calls had the time of one", stored)
	}
}

// If aw does something that fails the turn, the calls that it was told are taken
// are stored all the same. They are done.
func TestWhatIsTakenIsStoredBeforeTheTurnFails(t *testing.T) {
	const result = `{"kind":"tool","key":%q,"output":{"call-id":%[1]q,"content":[{"type":"text","text":%q}],"is-error":false,"status":null}}`
	for name, tc := range map[string]struct {
		do   func(x *hosted, run *daemontest.Run)
		want string
	}{
		"the token in a call": {func(x *hosted, run *daemontest.Run) { x.begin(run, "d", "pure", run.Env[TokenSecret]) }, "the input of call d has the token"},
		"the token in an output": {func(x *hosted, run *daemontest.Run) {
			x.begin(run, "d", "pure", "x")
			x.raw(run, "POST", "/v1/calls/end", fmt.Sprintf(result, "d", run.Env[TokenSecret]))
		}, "the output of call d has the token"},
		"the token in an answer": {func(x *hosted, run *daemontest.Run) {
			x.model(run, "model/2", `[{"type":"text-delta","text":"`+run.Env[TokenSecret]+`"},{"type":"stop","reason":"end-turn"}]`, userHi)
		}, "the output of call model/2 has the token"},
		"a large answer": {func(x *hosted, run *daemontest.Run) {
			x.model(run, "model/2", `[{"type":"text-delta","text":"`+strings.Repeat("x", 4<<20)+`"},{"type":"stop","reason":"end-turn"}]`, userHi)
		}, "the output of call model/2 is larger than the 4 MiB"},
		"another call":         {func(x *hosted, run *daemontest.Run) { x.begin(run, "before", "pure", "y") }, "tool call before differs"},
		"another conversation": {func(x *hosted, run *daemontest.Run) { x.ask(run, "model/0", userHi, userHi) }, "the conversation of call model/0 differs"},
	} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{})
			runs := 0
			refused := make(chan struct{})
			x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
				switch runs++; runs {
				case 1:
					x.model(run, "model/0", oneCall, userHi)
					x.begin(run, "before", "pure", "x")
					return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 137"}
				case 2:
					x.d.HoldSnapshots(true)
					x.model(run, "model/1", oneCall, userHi)
					x.begin(run, "c", "once", "first")
					if status, answer := x.raw(run, "POST", "/v1/calls/end", fmt.Sprintf(result, "c", "acted")); status != http.StatusNoContent {
						t.Errorf("the output got %d, %s", status, answer)
					}
					tc.do(x, run)
					if status, _ := x.begin(run, "e", "pure", "x"); status != http.StatusUnauthorized {
						t.Errorf("a call after that got %d", status)
					}
					close(refused)
					<-ctx.Done()
					return ctx.Err()
				}
				return x.aw(ctx, run)
			})
			turn := x.Submit("one")
			x.untilClosed("the refusal", refused)
			if got := x.state(turn, "c"); got != "begun" {
				t.Errorf("the call is %s with its snapshot pending", got)
			}
			x.d.HoldSnapshots(false)
			x.failed(turn, tc.want)
			if got := x.state(turn, "c"); got != "done" {
				t.Errorf("the call is %s", got)
			}
			x.must("two")
			if got := x.lastAsked(); !strings.Contains(got, "acted") || strings.Contains(got, cutOff) {
				t.Errorf("the next turn was told %s", got)
			}
		})
	}
}

// A tool can say that it only reads, and not have said so when the call first
// began. Then it still waits for the calls before it.
func TestTheRecordedEffectWaits(t *testing.T) {
	x := startHosted(t, setup{})
	runs, early := 0, false
	answered := make(chan struct{})
	x.d.Agent(func(_ context.Context, run *daemontest.Run) error {
		if runs++; runs == 1 {
			x.begin(run, "c", "idempotent", "x")
			return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 137"}
		}
		x.d.HoldSnapshots(true)
		x.begin(run, "a", "once", "first")
		if status, answer := x.raw(run, "POST", "/v1/calls/end", `{"kind":"tool","key":"a","output":{"call-id":"a","content":[],"is-error":false,"status":null}}`); status != http.StatusNoContent {
			t.Errorf("the output got %d, %s", status, answer)
		}
		go func() {
			defer close(answered)
			x.begin(run, "c", "pure", "x")
		}()
		x.until("the call", func() bool {
			select {
			case <-answered:
				early = true
			default:
			}
			return early || waits("(*record).Open", "(*record).settled")
		})
		x.d.HoldSnapshots(false)
		<-answered
		return nil
	})
	x.must("one")
	if early {
		t.Error("the call began before the files of the one before it were safe")
	}
}

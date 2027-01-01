package example_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/example/probe"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/testkit"
)

// The second turn of a thread runs on the instance that ran the first, also when
// it was submitted to another botcore instance than the runner's. The lease is
// so long that no heartbeat falls into the test: the wake has to come through
// the stream.
func TestWarmHoldAcrossInstances(t *testing.T) {
	e := newEnv(t, envOptions{instances: 2, leaseTTL: 3 * time.Minute})
	ctx := testContext(t)
	c := e.client(0)
	e.probeRunner("a", probeOptions{caps: allCaps, instance: 1})
	th, turns := newThread(ctx, t, c, "probe", "say one")
	wantEnd(ctx, t, c, th, turns[0], "done")
	e.awaitIdle(ctx, th, "a")

	second := submit(ctx, t, c, th, "say two")
	wantEnd(ctx, t, c, th, second, "done")
	e.awaitIdle(ctx, th, "a")
	calls := e.calls(th)
	if o, r := len(callsOf(calls, "open")), len(callsOf(calls, "run")); o != 1 || r != 2 || len(calls) != 3 {
		t.Errorf("%d opens and %d turns, want 1 and 2: %+v", o, r, calls)
	}
	var epoch int64
	e.scan(ctx, `SELECT epoch FROM threads WHERE id = $1`, []any{string(th)}, &epoch)
	if epoch != 1 {
		t.Errorf("the thread is at epoch %d, want 1: it was claimed again", epoch)
	}
}

// An idle instance is paused and its thread given up. The refs from Pause are
// stored at the end of the log, and another runner opens the thread from them.
func TestIdlePauseAndRestoreElsewhere(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Minute})
	ctx := testContext(t)
	c := e.client(0)
	a := e.probeRunner("a", probeOptions{caps: allCaps, idle: 50 * time.Millisecond})
	th, turns := newThread(ctx, t, c, "probe", "ref box b1; say one")
	wantEnd(ctx, t, c, th, turns[0], "done")
	e.awaitReleased(ctx, th)
	a.terminate(t)

	evs := must(readLog(ctx, c, th))(t)
	stored := e.storedRefs(ctx, th)
	wantValues(t, "stored", stored, map[string]string{"box": "b1", "snap": "a after 1"})
	if got, want := stored["snap"].Seq, int64(len(evs)); got != want {
		t.Errorf("the ref from Pause is at %d, want the end of the log, %d", got, want)
	}
	if got := stored["box"].Seq; got != 1 { // after turn.started, before the rest
		t.Errorf("the ref from the step is at %d, want 1", got)
	}

	e.probeRunner("b", probeOptions{caps: allCaps})
	wantEnd(ctx, t, c, th, submit(ctx, t, c, th, "say two"), "done")
	opened := e.awaitCall(ctx, th, "open", 2)
	if opened.Runner != "b" || fmt.Sprint(opened.Refs) != fmt.Sprint(stored) {
		t.Errorf("%s opened the thread from %v, want b from %v", opened.Runner, opened.Refs, stored)
	}
}

// A runner that dies with an idle instance doesn't pause it. The refs of the last
// commit stand, and the next turn runs elsewhere once the lease is over.
func TestFailureCrashWhileIdle(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second})
	ctx := testContext(t)
	c := e.client(0)
	a := e.probeRunner("a", probeOptions{caps: allCaps})
	th, turns := newThread(ctx, t, c, "probe", "ref box b1")
	wantEnd(ctx, t, c, th, turns[0], "done")
	e.awaitIdle(ctx, th, "a")
	a.stop()

	e.probeRunner("b", probeOptions{caps: allCaps})
	wantEnd(ctx, t, c, th, submit(ctx, t, c, th, "say two"), "done")
	opened := e.awaitCall(ctx, th, "open", 2)
	wantValues(t, "opened by "+opened.Runner, opened.Refs, map[string]string{"box": "b1"})
	if n := len(callsOf(e.calls(th), "pause")); n != 0 {
		t.Errorf("Pause was called %d times", n)
	}
}

// A runner that is asked to stop pauses its instances and gives its threads up,
// so others carry on at once: the lease is far longer than the test.
func TestFailureShutdownHandsThreadsOver(t *testing.T) {
	for _, tc := range []struct{ name, caps string }{{"replay", allCaps}, {"no replay", ""}} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, envOptions{leaseTTL: 3 * time.Minute})
			ctx := testContext(t)
			c := e.client(0)
			a := e.probeRunner("a", probeOptions{caps: tc.caps})
			idle, turns := newThread(ctx, t, c, "probe", "say one")
			wantEnd(ctx, t, c, idle, turns[0], "done")
			e.awaitIdle(ctx, idle, "a")
			// The first turn ends well while the runner stops, and the second one is
			// then handed to a runner that won't run it any more.
			busy, queue := newThread(ctx, t, c, "probe", "drain", "say two")
			e.awaitCall(ctx, busy, "hold", 1)
			cut, cutTurns := newThread(ctx, t, c, "probe", "say one; hold g")
			e.awaitCall(ctx, cut, "hold", 1)

			a.terminate(t)
			for _, th := range []core.ThreadID{idle, busy, cut} {
				if owner, _ := e.holding(ctx, th); owner != "" {
					t.Errorf("thread %s is still held by %q", th, owner)
				}
				wantValues(t, "after the shutdown", e.storedRefs(ctx, th), map[string]string{"snap": "a after 1"})
				calls := e.calls(th)
				if last := calls[len(calls)-2:]; last[0].What != "pause" || last[1].What != "close" {
					t.Errorf("the last calls are %+v, want a pause and a close", last)
				}
			}

			e.open("g")
			e.probeRunner("b", probeOptions{caps: tc.caps})
			wantEnd(ctx, t, c, busy, queue[0], "done")
			evs, _ := wantEnd(ctx, t, c, busy, queue[1], "done")
			for _, r := range callsOf(e.calls(busy), "run") {
				if r.Turn == queue[1] && r.Runner != "b" {
					t.Errorf("the queued turn ran on %s", r.Runner)
				}
			}
			for _, ev := range ofType(evs, "turn.started") {
				if ev.Turn == queue[1] && !strings.Contains(string(ev.Data), `"attempt": 1`) && !strings.Contains(string(ev.Data), `"attempt":1`) {
					t.Errorf("the turn that never began has %s, want attempt 1", ev.Data)
				}
			}
			wantEnd(ctx, t, c, idle, submit(ctx, t, c, idle, "say two"), "done")
			// The turn that had begun is another matter.
			if tc.caps == allCaps {
				wantEnd(ctx, t, c, cut, cutTurns[0], "done")
			} else if _, data := wantEnd(ctx, t, c, cut, cutTurns[0], "failed"); !strings.Contains(string(data["error"]), "can't replay") {
				t.Errorf("the turn that was cut off failed with %s", data["error"])
			}
		})
	}
}

// A runner with one slot never stays warm, so many threads share it.
func TestOneSlotManyThreads(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Minute})
	ctx := testContext(t)
	c := e.client(0)
	e.probeRunner("a", probeOptions{caps: allCaps, maxTurns: 1})
	var threads []core.ThreadID
	var last []core.TurnID
	for range 15 {
		th, turns := newThread(ctx, t, c, "probe", "say one", "say two")
		threads, last = append(threads, th), append(last, turns[1])
	}
	for i, th := range threads {
		evs, _ := wantEnd(ctx, t, c, th, last[i], "done")
		if n := len(ofType(evs, "said")); n != 2 {
			t.Errorf("thread %s: %d events, want 2", th, n)
		}
	}
}

// A hundred children on a runner with one slot have to finish: the parent gives
// its slot up while it waits, and each child does when it has ended.
func TestHundredChildrenOnOneSlot(t *testing.T) {
	const children = 100
	e := newEnv(t, envOptions{leaseTTL: time.Minute, env: []string{fmt.Sprintf("BOTCORE_TREE_CHILDREN=%d", children)}})
	ctx := testContext(t)
	c := e.client(0)
	e.probeRunner("a", probeOptions{caps: allCaps, maxTurns: 1})
	var script []string
	for i := range children {
		script = append(script, fmt.Sprintf("spawn c%d probe say hi", i))
	}
	th, turns := newThread(ctx, t, c, "probe", strings.Join(append(script, "join"), ";"))
	evs, data := wantEnd(ctx, t, c, th, turns[0], "done")
	if string(data["result"]) != fmt.Sprint(children) {
		t.Errorf("%s children ended well, want %d", data["result"], children)
	}
	if n := len(ofType(evs, "child.spawned")); n != children {
		t.Errorf("%d children were spawned", n)
	}
}

// netRunner runs the probe in this process, on a network that the test controls.
func (e *env) netRunner(id string, net http.RoundTripper, caps runtime.Capabilities) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx, runtime.Config{
			URL: e.urls[0], Token: e.token, RunnerID: id, HTTPClient: &http.Client{Transport: net},
			Runtimes: []runtime.Runtime{&probe.Runtime{ID: "probe", Caps: caps, Dir: e.dir, Runner: id}},
		})
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			e.t.Errorf("runner %s: %v", id, err)
		}
	})
	e.t.Cleanup(stop)
	return stop
}

// A runner that lost its thread without noticing can't change its refs, with a
// step or with a pause.
func TestFailureStaleRunnerCannotSaveRefs(t *testing.T) {
	for _, tc := range []struct {
		name, script, call string
		firstEnds          bool
	}{
		{"with a step", "lateref box stale late", "/CommitStep", false},
		{"with a pause", "say one", "/SaveRefs", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, envOptions{leaseTTL: time.Second})
			ctx := testContext(t)
			c := e.client(0)
			net := newStall(true)
			watch := &tap{next: net, suffix: tc.call}
			stop := e.netRunner("a", watch, runtime.Capabilities{Replay: true})
			th, turns := newThread(ctx, t, c, "probe", tc.script)
			if tc.firstEnds {
				wantEnd(ctx, t, c, th, turns[0], "done")
				e.awaitIdle(ctx, th, "a")
			} else {
				e.awaitCall(ctx, th, "hold", 1)
			}
			recv(ctx, t, "a heartbeat", net.beat)
			net.begin()

			b := e.probeRunner("b", probeOptions{caps: "replay"})
			second := submit(ctx, t, c, th, "ref box fresh")
			if tc.firstEnds {
				wantEnd(ctx, t, c, th, second, "done")
			} else {
				e.awaitCall(ctx, th, "hold", 2) // b runs the same turn now
				e.open("late")
				wantEnd(ctx, t, c, th, second, "done")
			}
			stop()
			if ok, refused := watch.counts(); refused != 1 || (tc.firstEnds && ok != 0) {
				t.Errorf("botcore took %d and refused %d of a's %s calls, want one refused", ok, refused, tc.call)
			}
			b.terminate(t)
			wantValues(t, "in the end", e.storedRefs(ctx, th), map[string]string{"box": "fresh", "snap": map[bool]string{true: "b after 1", false: "b after 2"}[tc.firstEnds]})
		})
	}
}

// A runtime that can't restore from a ref fails the turn with its reason. The
// thread is not stuck: it is given up, and the next turn tries again.
func TestOpenCannotRestore(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Minute})
	ctx := testContext(t)
	c := e.client(0)
	e.probeRunner("a", probeOptions{caps: allCaps, idle: -1})
	th, turns := newThread(ctx, t, c, "probe", "ref broken x; hold queued")
	e.awaitCall(ctx, th, "hold", 1)
	second := submit(ctx, t, c, th, "say two")
	// Queue the second turn before the first ends: a negative idle timeout
	// otherwise permits release between the two Submit calls.
	e.open("queued")
	wantEnd(ctx, t, c, th, turns[0], "done")
	wantEnd(ctx, t, c, th, second, "done")
	e.awaitReleased(ctx, th)
	for range 2 {
		_, data := wantEnd(ctx, t, c, th, submit(ctx, t, c, th, "say three"), "failed")
		if want := `"opening the instance: can't restore from ref broken=x"`; string(data["error"]) != want {
			t.Errorf("the turn failed with %s, want %s", data["error"], want)
		}
		e.awaitReleased(ctx, th)
	}
}

// Bots are versioned, a thread keeps the version it started with, and its own
// refs win over the bot's.
func TestBots(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Minute})
	ctx := testContext(t)
	c := e.client(0)
	e.probeRunner("a", probeOptions{caps: allCaps, idle: -1})
	put := func(refs map[string]string, version int, created bool) {
		t.Helper()
		b, isNew, err := c.PutBot(ctx, client.NewBot{Name: "helper", Runtime: "probe", Refs: refs})
		if err != nil || b.Version != version || isNew != created {
			t.Fatalf("got version %d, created %v, %v; want %d, %v", b.Version, isNew, err, version, created)
		}
	}
	create := func() core.ThreadID {
		t.Helper()
		return must(c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Bot: "helper"}))(t)
	}
	run := func(th core.ThreadID, text string) {
		t.Helper()
		wantEnd(ctx, t, c, th, submit(ctx, t, c, th, text), "done")
		e.awaitReleased(ctx, th)
	}
	v1 := map[string]string{"box": "b1", "prompt": "p1"}
	v2 := map[string]string{"box": "b2", "prompt": "p2"}
	put(v1, 1, true)
	put(v1, 1, false)
	old := create()
	put(v2, 2, true)
	put(v1, 3, true) // only the newest counts as the same
	put(v2, 4, true)

	run(old, "ref box mine")
	wantValues(t, "first open", e.awaitCall(ctx, old, "open", 1).Refs, v1)
	run(old, "say hi")
	wantValues(t, "after a ref of its own", e.awaitCall(ctx, old, "open", 2).Refs,
		map[string]string{"box": "mine", "prompt": "p1", "snap": "a after 1"})
	young := create()
	run(young, "say hi")
	wantValues(t, "a thread made later", e.awaitCall(ctx, young, "open", 1).Refs, v2)

	parent, turns := newThread(ctx, t, c, "probe", "spawn c bot=helper say hi; join")
	_, data := wantEnd(ctx, t, c, parent, turns[0], "done")
	if string(data["result"]) != "1" {
		t.Errorf("the child didn't end well: %s", data["result"])
	}
	var child string
	var version int
	e.scan(ctx, `SELECT CAST(id AS text), bot_version FROM threads WHERE parent_id = $1`, []any{string(parent)}, &child, &version)
	if version != 4 {
		t.Errorf("the child has version %d of the bot, want 4", version)
	}
	wantValues(t, "the child", e.awaitCall(ctx, core.ThreadID(child), "open", 1).Refs, v2)

	if b, err := c.GetBot(ctx, "helper", 1); err != nil || fmt.Sprint(b.Refs) != fmt.Sprint(v1) {
		t.Errorf("version 1: %+v, %v", b, err)
	}
	if _, err := c.GetBot(ctx, "nobody", 0); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("an unknown bot: %v", err)
	}
	if _, err := c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Bot: "nobody"}); err == nil {
		t.Error("a thread was made with an unknown bot")
	}
	if _, _, err := c.PutBot(ctx, client.NewBot{Name: "big", Runtime: "probe", Refs: map[string]string{"x": strings.Repeat("x", 4097)}}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("a ref over 4 KB: %v", err)
	}
}

// lossy is a network on which the answers to one method can get lost, and which
// can send old requests again.
type lossy struct {
	work severable // for the work stream alone

	mu     sync.Mutex
	losing string // the method
	lost   int
	last   map[string]*http.Request // by method, with GetBody set
}

func newLossy() *lossy {
	n := &lossy{work: severable{next: http.DefaultTransport}, last: map[string]*http.Request{}}
	n.work.gone, n.work.cut = context.WithCancel(context.Background())
	return n
}

func (n *lossy) RoundTrip(req *http.Request) (*http.Response, error) {
	method := path.Base(req.URL.Path)
	switch method {
	case "Work":
		return n.work.RoundTrip(req)
	case "NextTurn", "AcceptTurn":
	default:
		return http.DefaultTransport.RoundTrip(req)
	}
	body, err := io.ReadAll(req.Body)
	req.Body.Close()
	if err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	req.Body, _ = req.GetBody()
	n.mu.Lock()
	n.last[method] = req
	n.mu.Unlock()
	res, err := http.DefaultTransport.RoundTrip(req)
	n.mu.Lock()
	defer n.mu.Unlock()
	if err == nil && n.losing == method {
		n.lost++
		res.Body.Close()
		return nil, errors.New("the answer got lost")
	}
	return res, err
}

// lose loses the answers to a method from now on, or to none.
func (n *lossy) lose(method string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.losing = method
}

func (n *lossy) losses() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lost
}

// again sends the last request of a method once more. Nobody reads the answer.
func (n *lossy) again(ctx context.Context, method string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.last[method] == nil {
		return fmt.Errorf("there was no %s", method)
	}
	req := n.last[method].Clone(ctx)
	req.Body, _ = req.GetBody()
	res, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("botcore answered %s", res.Status)
	}
	return nil
}

func wantOneRun(t *testing.T, e *env, evs []core.Event, th core.ThreadID, turn core.TurnID) {
	t.Helper()
	runs := slices.DeleteFunc(callsOf(e.calls(th), "run"), func(c probe.Call) bool { return c.Turn != turn })
	if starts := countStarts(evs, turn); starts != 1 || len(runs) != 1 {
		t.Errorf("the turn started %d times and ran %d times, want once", starts, len(runs))
	}
}

// The answers to NextTurn or AcceptTurn get lost for longer than a lease lasts.
// The turn runs all the same, once, on the runner that has the thread: its runtime
// can't replay, so any other way out would fail it.
func TestAnswersGetLost(t *testing.T) {
	for _, method := range []string{"NextTurn", "AcceptTurn"} {
		t.Run(method, func(t *testing.T) {
			const ttl = time.Second
			e := newEnv(t, envOptions{leaseTTL: ttl})
			ctx := testContext(t)
			c := e.client(0)
			net := newLossy()
			e.netRunner("a", net, runtime.Capabilities{})
			th, turns := newThread(ctx, t, c, "probe", "say one")
			wantEnd(ctx, t, c, th, turns[0], "done")
			e.awaitIdle(ctx, th, "a")

			net.lose(method)
			second := submit(ctx, t, c, th, "say two")
			time.Sleep(ttl * 3 / 2)
			testkit.Until(ctx, t, "several answers to get lost", func() bool { return net.losses() >= 2 })
			net.lose("")
			evs, _ := wantEnd(ctx, t, c, th, second, "done")
			wantOneRun(t, e, evs, th, second)
		})
	}
}

// Requests that were delayed on the way arrive when the runner is idle again and
// another turn waits. They start nothing, for nobody reads the answers. The
// runner hears of the turn with its next heartbeat, and runs it. No wake can tell
// it: its work stream is cut.
func TestLateRequestsStartNothing(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: 3 * time.Second})
	ctx := testContext(t)
	c := e.client(0)
	net := newLossy()
	e.netRunner("a", net, runtime.Capabilities{})
	th, turns := newThread(ctx, t, c, "probe", "say one")
	wantEnd(ctx, t, c, th, turns[0], "done")
	e.awaitIdle(ctx, th, "a")
	second := submit(ctx, t, c, th, "say two") // the runner asks for this one
	wantEnd(ctx, t, c, th, second, "done")
	e.awaitIdle(ctx, th, "a")

	net.work.cut()
	third := submit(ctx, t, c, th, "say three")
	for _, method := range []string{"AcceptTurn", "NextTurn"} {
		if err := net.again(ctx, method); err != nil {
			t.Fatal(err)
		}
	}
	evs, _ := wantEnd(ctx, t, c, th, third, "done")
	for _, turn := range []core.TurnID{second, third} {
		wantOneRun(t, e, evs, th, turn)
	}
}

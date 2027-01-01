package example_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The tests in this file each stage one failure on purpose. The botcore
// instances are real processes. The runners are in the test's own process,
// so that a test can stop one at an exact point and see what it saw.

// scripted is a runtime whose turns are a function that also gets the
// thread it runs on.
type scripted struct {
	name   string
	run    func(ctx context.Context, th runtime.Thread, t runtime.Turn) error
	closed func(th runtime.Thread) // optional; called by Session.Close
}

func (s scripted) Name() string { return s.name }
func (s scripted) Capabilities() runtime.Capabilities {
	return runtime.Capabilities{Replay: true, Park: true}
}
func (s scripted) Open(_ context.Context, th runtime.Thread) (runtime.Session, error) {
	return scriptedSession{s, th}, nil
}

type scriptedSession struct {
	s  scripted
	th runtime.Thread
}

func (s scriptedSession) RunTurn(ctx context.Context, t runtime.Turn) error {
	return s.s.run(ctx, s.th, t)
}

func (s scriptedSession) Close() error {
	if s.s.closed != nil {
		s.s.closed(s.th)
	}
	return nil
}

// localRunner is a runner in this process.
type localRunner struct {
	cancel context.CancelFunc
	done   chan struct{}
	net    *severable
}

// lose makes the runner go away with its turns unfinished. Its network is cut
// first, so it can't renew its leases or give them up. It doesn't wait, because
// a step may still block.
func (r *localRunner) lose() {
	r.net.cut()
	r.cancel()
}

// severable is a network that can be cut for good.
type severable struct {
	next http.RoundTripper
	gone context.Context
	cut  context.CancelFunc
}

func (s *severable) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := s.gone.Err(); err != nil {
		return nil, err // what is cancelled only below can still arrive
	}
	ctx, cancel := context.WithCancel(req.Context())
	context.AfterFunc(s.gone, cancel) // also ends the open stream
	return s.next.RoundTrip(req.WithContext(ctx))
}

// stop also waits until the runner has returned.
func (r *localRunner) stop() {
	r.cancel()
	<-r.done
}

// local starts a runner. It is stopped when the test ends, so a test whose
// steps ignore their context must release them in a defer.
func (e *env) local(instance int, id string, hc *http.Client, maxTurns int, rts ...runtime.Runtime) *localRunner {
	e.t.Helper()
	f, err := os.Create(filepath.Join(e.dir, "local-"+id+".log"))
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	net := &severable{}
	net.gone, net.cut = context.WithCancel(context.Background())
	if hc != nil {
		net.next = hc.Transport
	} else {
		transport := localTransport()
		net.next = transport
		e.t.Cleanup(transport.CloseIdleConnections)
	}
	r := &localRunner{cancel: cancel, done: make(chan struct{}), net: net}
	go func() {
		defer close(r.done)
		defer f.Close()
		if err := runtime.Run(ctx, runtime.Config{
			URL: e.urls[instance%len(e.urls)], Token: e.token, RunnerID: id, Runtimes: rts,
			MaxThreads: maxTurns, HTTPClient: &http.Client{Transport: net}, Logger: slog.New(slog.NewTextHandler(f, nil)),
		}); err != nil {
			e.t.Errorf("runner %s: %v", id, err)
		}
	}()
	e.t.Cleanup(r.stop)
	return r
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func must[T any](v T, err error) func(t *testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

// recv waits for something a runner reports.
func recv[T any](ctx context.Context, t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// newThread makes a thread and submits one turn per text.
func newThread(ctx context.Context, t *testing.T, c *client.Client, rt string, texts ...string) (core.ThreadID, []core.TurnID) {
	t.Helper()
	th := must(c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: rt}))(t)
	var turns []core.TurnID
	for _, text := range texts {
		turns = append(turns, must(c.Submit(ctx, th, client.Input{Text: text}))(t).Turn)
	}
	return th, turns
}

// waitType polls a thread's log until it holds an event of the type.
func waitType(ctx context.Context, t *testing.T, c *client.Client, th core.ThreadID, typ string) []core.Event {
	t.Helper()
	for {
		evs := must(readLog(ctx, c, th))(t)
		if len(ofType(evs, typ)) > 0 {
			return evs
		}
		select {
		case <-ctx.Done():
			t.Fatalf("thread %s has no %s event", th, typ)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// wantEnd waits for a turn's end, and checks that it ended once and how. It
// returns the log and the end's data.
func wantEnd(ctx context.Context, t *testing.T, c *client.Client, th core.ThreadID, turn core.TurnID, want string) ([]core.Event, map[string]json.RawMessage) {
	t.Helper()
	evs := must(waitEnd(ctx, c, th, turn, nil))(t)
	status, data, n := turnEnd(evs, turn)
	if n != 1 || status != want {
		t.Fatalf("turn %s ended %d times, as %q (%s), want once as %q", turn, n, status, data["error"], want)
	}
	return evs, data
}

func countStarts(evs []core.Event, turn core.TurnID) (n int) {
	for _, ev := range ofType(evs, "turn.started") {
		if ev.Turn == turn {
			n++
		}
	}
	return n
}

// untilStopped is a step that runs until its turn has to stop.
func untilStopped(ctx context.Context, _ *runtime.Step) (any, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// Eight runners on two botcore instances work through 60 threads of five
// turns. A thread has one owner at a time, its turns run in the order they
// were submitted and don't mix in the log, and each ends exactly once.
func TestFailureManyWorkersManyThreads(t *testing.T) {
	// Nobody is killed here, so on a slow machine too nobody may lose a lease.
	e := newEnv(t, envOptions{instances: 2, leaseTTL: 10 * time.Second})
	ctx := testContext(t)
	const threads, turns = 60, 5

	var mu sync.Mutex
	inside := map[core.ThreadID]string{} // who runs a turn of the thread now
	worked := map[string]int{}
	for i := range 8 {
		id := fmt.Sprintf("worker-%d", i)
		e.local(i, id, nil, 4, scripted{name: "count", run: func(ctx context.Context, th runtime.Thread, tn runtime.Turn) error {
			mu.Lock()
			if other, busy := inside[th.ID]; busy {
				t.Errorf("thread %s: %s started a turn while %s ran one", th.ID, id, other)
			}
			inside[th.ID] = id
			worked[id]++
			mu.Unlock()
			defer func() {
				mu.Lock()
				delete(inside, th.ID)
				mu.Unlock()
			}()
			for _, key := range []string{"a", "b"} {
				if _, err := tn.Step(ctx, key, runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
					s.Emit("said", "", tn.Input()[0].Text)
					return nil, nil
				}); err != nil {
					return err
				}
			}
			return nil
		}})
	}

	var wg sync.WaitGroup
	for i := range threads {
		wg.Go(func() {
			if err := func() error {
				c := e.client(i)
				th, err := c.Create(ctx, client.NewThread{Scope: core.Scope{fmt.Sprintf("tenant-%d", i%6)}, Runtime: "count"})
				if err != nil {
					return err
				}
				var ids []core.TurnID
				for n := range turns {
					sub, err := c.Submit(ctx, th, client.Input{Text: fmt.Sprint(n), Key: fmt.Sprint("turn-", n)})
					if err != nil {
						return err
					}
					ids = append(ids, sub.Turn)
				}
				evs, err := waitEnd(ctx, c, th, ids[turns-1], nil)
				if err != nil {
					return err
				}
				var order []core.TurnID
				for _, ev := range evs {
					if len(order) == 0 || order[len(order)-1] != ev.Turn {
						order = append(order, ev.Turn)
					}
				}
				if !slices.Equal(order, ids) {
					return fmt.Errorf("thread %s: turns are in the log as %v, submitted as %v", th, order, ids)
				}
				for _, id := range ids {
					if status, data, n := turnEnd(evs, id); n != 1 || status != "done" {
						return fmt.Errorf("thread %s: turn %s ended %d times, as %q (%s)", th, id, n, status, data["error"])
					}
				}
				if n := len(ofType(evs, "said")); n != 2*turns {
					return fmt.Errorf("thread %s: %d events from steps, want %d", th, n, 2*turns)
				}
				return nil
			}(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if len(worked) < 2 {
		t.Errorf("the work was not spread: %v", worked)
	}
}

// stall is the network of a runner that botcore stops hearing from. After
// stalled is set, heartbeats and the work stream no longer reach botcore.
// Everything else does, so a late commit is really sent.
type stall struct {
	// fake makes the runner believe that its heartbeats still work: it gets
	// the last real answer again.
	fake    bool
	stalled atomic.Bool
	cut     chan struct{} // closed with stalled, to break the open stream
	beat    chan struct{} // gets a value when a real heartbeat was answered

	mu     sync.Mutex
	answer *http.Response
	body   []byte
	// refused counts commits that reached botcore after the stall and were
	// answered with an error.
	refused int
}

func newStall(fake bool) *stall {
	return &stall{fake: fake, cut: make(chan struct{}), beat: make(chan struct{}, 1)}
}

func (s *stall) begin() {
	s.stalled.Store(true)
	close(s.cut)
}

func (s *stall) RoundTrip(req *http.Request) (*http.Response, error) {
	broken := errors.New("the network is stalled")
	switch {
	case strings.HasSuffix(req.URL.Path, "/Work"):
		if s.stalled.Load() {
			return nil, broken
		}
		ctx, cancel := context.WithCancel(req.Context())
		go func() {
			select {
			case <-s.cut:
			case <-ctx.Done():
			}
			cancel()
		}()
		return http.DefaultTransport.RoundTrip(req.WithContext(ctx))

	case strings.HasSuffix(req.URL.Path, "/Heartbeat"):
		if s.stalled.Load() {
			if !s.fake {
				return nil, broken
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			res := *s.answer
			res.Header, res.Request = s.answer.Header.Clone(), req
			res.Body = io.NopCloser(bytes.NewReader(s.body))
			return &res, nil
		}
		res, err := http.DefaultTransport.RoundTrip(req)
		if err != nil || res.StatusCode != http.StatusOK {
			return res, err
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil {
			return nil, err
		}
		res.Body = io.NopCloser(bytes.NewReader(body))
		kept := *res
		s.mu.Lock()
		s.answer, s.body = &kept, body
		s.mu.Unlock()
		select {
		case s.beat <- struct{}{}:
		default:
		}
		return res, nil
	}
	res, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && s.stalled.Load() && strings.HasSuffix(req.URL.Path, "/CommitStep") && res.StatusCode != http.StatusOK {
		s.mu.Lock()
		s.refused++
		s.mu.Unlock()
	}
	return res, err
}

// A runner stalls in the middle of a step and another one takes the thread
// over and finishes the turn. When the first comes back and tries to commit,
// it is refused, closes its instance and leaves nothing in the log. In the
// first case the runner itself knows that its lease is over. In the second
// it still believes in the lease, so it is botcore that has to refuse.
func TestFailureStalledRunnerIsFencedOff(t *testing.T) {
	for _, tc := range []struct {
		name string
		fake bool
	}{{"the runner stops itself", false}, {"botcore refuses", true}} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, envOptions{leaseTTL: 1500 * time.Millisecond})
			ctx := testContext(t)
			c := e.client(0)
			release := make(chan struct{})
			releaseOnce := sync.OnceFunc(func() { close(release) })
			defer releaseOnce()
			started := make(chan struct{}, 1)
			stepErr := make(chan error, 1)
			closed := make(chan core.ThreadID, 1)

			// The step of a runner that says who it is, in its result and in
			// an event.
			turn := func(name string, work func()) func(context.Context, runtime.Thread, runtime.Turn) error {
				return func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
					out, err := tn.Step(ctx, "work", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
						work()
						s.Emit("worked", "", name)
						return name, nil
					})
					if name == "a" {
						stepErr <- err
					}
					if err != nil {
						return err
					}
					tn.SetResult(out)
					return nil
				}
			}
			net := newStall(tc.fake)
			e.local(0, "a", &http.Client{Transport: net}, 1, scripted{name: "work",
				run: turn("a", func() {
					started <- struct{}{}
					<-release // whatever the context says
				}),
				closed: func(th runtime.Thread) { closed <- th.ID },
			})
			th, turns := newThread(ctx, t, c, "work", "go")
			recv(ctx, t, "runner a's step", started)
			recv(ctx, t, "a heartbeat", net.beat)
			net.begin()

			e.local(0, "b", nil, 1, scripted{name: "work", run: turn("b", func() {})})
			before, data := wantEnd(ctx, t, c, th, turns[0], "done")
			if string(data["result"]) != `"b"` {
				t.Errorf("the turn's result is %s, want b's", data["result"])
			}

			releaseOnce()
			if err := recv(ctx, t, "runner a's step to return", stepErr); !errors.Is(err, core.ErrLeaseLost) {
				t.Errorf("a's late step returned %v, want ErrLeaseLost", err)
			}
			if id := recv(ctx, t, "runner a to close its instance", closed); id != th {
				t.Errorf("a closed the instance of %s, want %s", id, th)
			}
			net.mu.Lock()
			refused := net.refused
			net.mu.Unlock()
			if tc.fake && refused != 1 {
				t.Errorf("botcore refused %d commits of the stale runner, want 1", refused)
			}

			after := must(readLog(ctx, c, th))(t)
			if len(after) != len(before) {
				t.Errorf("the log went from %d to %d events after the late commit", len(before), len(after))
			}
			worked := ofType(after, "worked")
			if len(worked) != 1 || string(worked[0].Data) != `"b"` {
				t.Errorf("the log holds %d commits, want only b's: %+v", len(worked), worked)
			}
		})
	}
}

// A runner is lost while it does the work of a Once step. Nobody knows if
// the work was done, so every later run of the turn gets "outcome unknown"
// and none repeats the work.
func TestFailureOnceStepOutcomeUnknown(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second})
	ctx := testContext(t)
	c := e.client(0)
	never := make(chan struct{})
	defer close(never)
	charging := make(chan struct{}, 1)
	var calls atomic.Int32
	held := make(chan error, 1)
	finish := make(chan struct{})

	rt := func() runtime.Runtime {
		return scripted{name: "pay", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "charge", runtime.Once, func(context.Context, *runtime.Step) (any, error) {
				calls.Add(1)
				charging <- struct{}{}
				<-never
				return "charged", nil
			})
			if !errors.Is(err, core.ErrOutcomeUnknown) {
				return fmt.Errorf("the once step returned %w", err)
			}
			// The second run stops here and is lost too. The third gets past.
			if _, err := tn.Step(ctx, "hold", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
				held <- err
				select {
				case <-finish:
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}); err != nil {
				return err
			}
			tn.SetResult("unknown")
			return nil
		}}
	}
	a := e.local(0, "a", nil, 1, rt())
	th, turns := newThread(ctx, t, c, "pay", "go")
	recv(ctx, t, "the once step to begin", charging)
	a.lose()

	b := e.local(0, "b", nil, 1, rt())
	recv(ctx, t, "the second run to get past the once step", held)
	b.stop()
	if n := len(ofType(must(readLog(ctx, c, th))(t), "step.unknown")); n != 1 {
		t.Errorf("%d step.unknown events after the second run, want 1", n)
	}

	close(finish)
	e.local(0, "c", nil, 1, rt())
	recv(ctx, t, "the third run to get past the once step", held)
	evs, data := wantEnd(ctx, t, c, th, turns[0], "done")
	if string(data["result"]) != `"unknown"` {
		t.Errorf("result %s", data["result"])
	}
	unknown := ofType(evs, "step.unknown")
	if len(unknown) != 1 || unknown[0].StepKey != "charge" {
		t.Errorf("step.unknown events: %+v, want one, for the charge", unknown)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("the once step's work ran %d times", n)
	}
}

// A parent spawns two children and loses its runner. The rerun spawns with
// the same keys and gets the same two children, not two more.
func TestFailureReplayedParentFindsItsChildren(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second})
	ctx := testContext(t)
	c := e.client(0)
	runs := make(chan []core.ThreadID, 10)
	holding := make(chan struct{}, 10)

	rts := func(last bool) []runtime.Runtime {
		return []runtime.Runtime{
			scripted{name: "parent", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
				var kids []core.ThreadID
				for _, key := range []string{"left", "right"} {
					id, err := tn.Spawn(ctx, key, runtime.Child{Runtime: "child", Input: key})
					if err != nil {
						return err
					}
					kids = append(kids, id)
				}
				runs <- kids
				if !last {
					holding <- struct{}{}
					_, err := tn.Step(ctx, "hold", runtime.Pure, untilStopped)
					return err
				}
				results, err := tn.Join(ctx, kids...)
				if err != nil {
					return err
				}
				var out []json.RawMessage
				for _, r := range results {
					out = append(out, r.Result)
				}
				tn.SetResult(out)
				return nil
			}},
			scripted{name: "child", run: func(_ context.Context, _ runtime.Thread, tn runtime.Turn) error {
				tn.SetResult(tn.Input()[0].Text)
				return nil
			}},
		}
	}
	a := e.local(0, "a", nil, 5, rts(false)...)
	th, turns := newThread(ctx, t, c, "parent", "go")
	recv(ctx, t, "the parent to spawn", holding)
	a.stop()
	first := recv(ctx, t, "the first run", runs)

	e.local(0, "b", nil, 5, rts(true)...)
	evs, data := wantEnd(ctx, t, c, th, turns[0], "done")
	if again := recv(ctx, t, "the rerun", runs); !slices.Equal(first, again) {
		t.Errorf("the rerun got children %v, the first run %v", again, first)
	}
	if first[0] == first[1] {
		t.Errorf("both keys gave the same child %s", first[0])
	}
	if n := len(ofType(evs, "child.spawned")); n != 2 {
		t.Errorf("%d child.spawned events, want 2", n)
	}
	var results []string
	if err := json.Unmarshal(data["result"], &results); err != nil || !slices.Equal(results, []string{"left", "right"}) {
		t.Errorf("the parent joined %s", data["result"])
	}
}

// One child succeeds and one fails. Join gives the parent a result and an
// error, and the parent decides that this is good enough.
func TestFailureOfAChildIsTheParentsDecision(t *testing.T) {
	e := newEnv(t, envOptions{})
	ctx := testContext(t)
	c := e.client(0)
	joined := make(chan []runtime.ChildResult, 10)
	e.local(0, "a", nil, 5,
		scripted{name: "parent", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
			var kids []core.ThreadID
			for _, in := range []string{"good", "bad"} {
				id, err := tn.Spawn(ctx, in, runtime.Child{Runtime: "child", Input: in})
				if err != nil {
					return err
				}
				kids = append(kids, id)
			}
			results, err := tn.Join(ctx, kids...)
			if err != nil {
				return err
			}
			joined <- results
			tn.SetResult("carried on")
			return nil
		}},
		scripted{name: "child", run: func(_ context.Context, _ runtime.Thread, tn runtime.Turn) error {
			if tn.Input()[0].Text == "bad" {
				return errors.New("out of luck")
			}
			tn.SetResult(map[string]int{"answer": 42})
			return nil
		}},
	)
	th, turns := newThread(ctx, t, c, "parent", "go")
	evs, data := wantEnd(ctx, t, c, th, turns[0], "done")
	if string(data["result"]) != `"carried on"` {
		t.Errorf("result %s", data["result"])
	}
	if n := len(ofType(evs, "child.joined")); n != 1 {
		t.Errorf("%d child.joined events, want 1", n)
	}
	results := recv(ctx, t, "the join", joined)
	if len(results) != 2 {
		t.Fatalf("%d results, want 2", len(results))
	}
	var got struct{ Answer int }
	if err := json.Unmarshal(results[0].Result, &got); results[0].Err != nil || err != nil || got.Answer != 42 {
		t.Errorf("the good child gave %s and error %v", results[0].Result, results[0].Err)
	}
	if err := results[1].Err; err == nil || !strings.Contains(err.Error(), "out of luck") || errors.Is(err, core.ErrCancelled) {
		t.Errorf("the bad child gave error %v, want its own", err)
	}
	wantEnd(ctx, t, c, results[1].Thread, must(readLog(ctx, c, results[1].Thread))(t)[0].Turn, "failed")
}

// A parent ends without joining its child, which still runs, on another
// runner and another instance. The child is cancelled.
func TestFailureParentEndsEarlyCancelsChildren(t *testing.T) {
	e := newEnv(t, envOptions{instances: 2, leaseTTL: 1500 * time.Millisecond})
	ctx := testContext(t)
	c := e.client(0)
	childRuns := make(chan struct{})
	childRunsOnce := sync.OnceFunc(func() { close(childRuns) })
	cause := make(chan error, 10)
	e.local(1, "child", nil, 1, scripted{name: "child", run: func(ctx context.Context, _ runtime.Thread, _ runtime.Turn) error {
		childRunsOnce()
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	}})
	kid := make(chan core.ThreadID, 10)
	e.local(0, "parent", nil, 1, scripted{name: "parent", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		id, err := tn.Spawn(ctx, "kid", runtime.Child{Runtime: "child", Input: "go"})
		if err != nil {
			return err
		}
		kid <- id
		select {
		case <-childRuns:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	th, turns := newThread(ctx, t, c, "parent", "go")
	wantEnd(ctx, t, c, th, turns[0], "done")
	if err := recv(ctx, t, "the child to stop", cause); !errors.Is(err, core.ErrCancelled) {
		t.Errorf("the child's context ended with %v, want ErrCancelled", err)
	}
	child := recv(ctx, t, "the child's id", kid)
	wantEnd(ctx, t, c, child, must(readLog(ctx, c, child))(t)[0].Turn, "cancelled")
}

// A turn that loses its runner every time is given up after the attempt
// limit, and the thread goes on with its next turn.
func TestFailureAttemptLimit(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second, attempts: 2})
	ctx := testContext(t)
	c := e.client(0)
	bad := make(chan struct{}, 10)
	good := make(chan struct{}, 10)
	rt := scripted{name: "deadly", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		if tn.Input()[0].Text == "good" {
			good <- struct{}{}
			return nil
		}
		bad <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}}
	th, turns := newThread(ctx, t, c, "deadly", "bad", "good")
	for n, over := 0, false; !over; n++ {
		r := e.local(0, fmt.Sprintf("victim-%d", n), nil, 1, rt)
		select {
		case <-bad:
			r.lose() // one that is told to stop says so, and that doesn't count
		case <-good:
			over = true
		case <-ctx.Done():
			t.Fatal("the thread never got to its second turn")
		}
	}
	wantEnd(ctx, t, c, th, turns[1], "done")
	evs, data := wantEnd(ctx, t, c, th, turns[0], "failed")
	if n := countStarts(evs, turns[0]); n != 2 {
		t.Errorf("the turn was started %d times, want 2", n)
	}
	if !strings.Contains(string(data["error"]), "lost its runner 2 times") {
		t.Errorf("the turn failed with %s", data["error"])
	}
}

// asker is a runtime whose turn returns the answer to its one question.
func asker() runtime.Runtime {
	return scripted{name: "ask", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		a, err := tn.Ask(ctx, "q", runtime.Question{Text: "Which?"})
		if err != nil {
			return err
		}
		tn.SetResult(a.Data)
		return nil
	}}
}

// Cancelling a running turn ends its context, and the turn, but not the
// thread: the next turn runs.
func TestFailureCancelRunningTurn(t *testing.T) {
	e := newEnv(t, envOptions{instances: 2})
	ctx := testContext(t)
	started := make(chan struct{}, 1)
	cause := make(chan error, 10)
	e.local(0, "a", nil, 1, scripted{name: "slow", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		if tn.Input()[0].Text == "next" {
			return nil
		}
		_, err := tn.Step(ctx, "wait", runtime.Pure, func(ctx context.Context, _ *runtime.Step) (any, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		})
		cause <- context.Cause(ctx)
		return err
	}})
	// Once through the runner's own instance, which tells it directly, and
	// once through the other one, so that it hears of it in a heartbeat.
	for i := range 2 {
		c := e.client(i)
		th, turns := newThread(ctx, t, c, "slow", "wait", "next")
		recv(ctx, t, "the turn to start", started)
		if err := c.CancelTurn(ctx, turns[0]); err != nil {
			t.Fatal(err)
		}
		if err := recv(ctx, t, "the turn to stop", cause); !errors.Is(err, core.ErrCancelled) {
			t.Errorf("the turn's context ended with %v, want ErrCancelled", err)
		}
		wantEnd(ctx, t, c, th, turns[0], "cancelled")
		wantEnd(ctx, t, c, th, turns[1], "done")
	}
}

// Cancelling a parked turn needs no runner: botcore ends it by itself. The
// same goes for the turns queued behind it when the thread is cancelled.
func TestFailureCancelParkedTurn(t *testing.T) {
	e := newEnv(t, envOptions{})
	ctx := testContext(t)
	c := e.client(0)
	r := e.local(0, "a", nil, 5, asker())
	one, oneTurns := newThread(ctx, t, c, "ask", "go")
	all, allTurns := newThread(ctx, t, c, "ask", "go", "queued", "queued")
	waitType(ctx, t, c, one, "turn.parked")
	waitType(ctx, t, c, all, "turn.parked")
	r.stop()

	if err := c.CancelTurn(ctx, oneTurns[0]); err != nil {
		t.Fatal(err)
	}
	wantEnd(ctx, t, c, one, oneTurns[0], "cancelled")
	if err := c.CancelThread(ctx, all); err != nil {
		t.Fatal(err)
	}
	for _, turn := range allTurns {
		wantEnd(ctx, t, c, all, turn, "cancelled")
	}
}

// Cancelling a tree reaches every level: a root and a child that are parked
// at a join, and a grandchild that runs.
func TestFailureCancelTree(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: 1500 * time.Millisecond})
	ctx := testContext(t)
	c := e.client(0)
	leaf := make(chan struct{}, 1)
	cause := make(chan error, 10)
	level := func(name, below string) runtime.Runtime {
		return scripted{name: name, run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
			id, err := tn.Spawn(ctx, "kid", runtime.Child{Runtime: below, Input: "go"})
			if err != nil {
				return err
			}
			_, err = tn.Join(ctx, id)
			return err
		}}
	}
	e.local(0, "a", nil, 5, level("root", "middle"), level("middle", "leaf"),
		scripted{name: "leaf", run: func(ctx context.Context, _ runtime.Thread, _ runtime.Turn) error {
			leaf <- struct{}{}
			<-ctx.Done()
			cause <- context.Cause(ctx)
			return ctx.Err()
		}})

	tree := []core.ThreadID{must(c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: "root"}))(t)}
	turns := []core.TurnID{must(c.Submit(ctx, tree[0], client.Input{Text: "go"}))(t).Turn}
	recv(ctx, t, "the leaf to run", leaf)
	for i := range 2 {
		var d struct {
			ThreadID core.ThreadID `json:"thread_id"`
		}
		evs := waitType(ctx, t, c, tree[i], "turn.parked")
		if err := json.Unmarshal(ofType(evs, "child.spawned")[0].Data, &d); err != nil {
			t.Fatal(err)
		}
		tree = append(tree, d.ThreadID)
		turns = append(turns, waitType(ctx, t, c, d.ThreadID, "turn.started")[0].Turn)
	}
	if err := c.CancelTree(ctx, tree[0]); err != nil {
		t.Fatal(err)
	}
	if err := recv(ctx, t, "the leaf to stop", cause); !errors.Is(err, core.ErrCancelled) {
		t.Errorf("the leaf's context ended with %v, want ErrCancelled", err)
	}
	for i := range tree {
		wantEnd(ctx, t, c, tree[i], turns[i], "cancelled")
	}
}

// A thread with children can only be deleted as a tree. Deleting a tree
// whose child still runs takes the thread away from its runner.
func TestFailureDelete(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: 1500 * time.Millisecond})
	ctx := testContext(t)
	c := e.client(0)
	childRuns := make(chan struct{}, 1)
	cause := make(chan error, 10)
	closed := make(chan struct{}, 1)
	e.local(0, "a", nil, 5,
		scripted{name: "parent", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
			id, err := tn.Spawn(ctx, "kid", runtime.Child{Runtime: "child", Input: "go"})
			if err != nil {
				return err
			}
			_, err = tn.Join(ctx, id)
			return err
		}},
		scripted{name: "child",
			run: func(ctx context.Context, _ runtime.Thread, _ runtime.Turn) error {
				childRuns <- struct{}{}
				<-ctx.Done()
				cause <- context.Cause(ctx)
				return ctx.Err()
			},
			closed: func(runtime.Thread) { closed <- struct{}{} },
		})
	th, _ := newThread(ctx, t, c, "parent", "go")
	recv(ctx, t, "the child to run", childRuns)
	var d struct {
		ThreadID core.ThreadID `json:"thread_id"`
	}
	evs := waitType(ctx, t, c, th, "turn.parked")
	if err := json.Unmarshal(ofType(evs, "child.spawned")[0].Data, &d); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, th); !errors.Is(err, core.ErrHasChildren) {
		t.Errorf("Delete of a parent returned %v, want ErrHasChildren", err)
	}
	if after := must(readLog(ctx, c, th))(t); len(after) != len(evs) {
		t.Errorf("the refused delete changed the log from %d to %d events", len(evs), len(after))
	}
	if err := c.DeleteTree(ctx, th); err != nil {
		t.Fatal(err)
	}
	for _, id := range []core.ThreadID{th, d.ThreadID} {
		if _, err := c.Events(ctx, id, 0, 0); !errors.Is(err, core.ErrNotFound) {
			t.Errorf("reading deleted thread %s returned %v, want ErrNotFound", id, err)
		}
	}
	if err := recv(ctx, t, "the child's turn to stop", cause); !errors.Is(err, core.ErrLeaseLost) {
		t.Errorf("the deleted child's context ended with %v, want ErrLeaseLost", err)
	}
	recv(ctx, t, "the child's instance to close", closed)

	// A thread without children needs no tree delete.
	single, _ := newThread(ctx, t, c, "nobody")
	if err := c.Delete(ctx, single); err != nil {
		t.Errorf("Delete of a thread without children: %v", err)
	}
}

// Clients never write to a log. Submit and Answer leave it as it was until a
// runner acts on them. A cancelled turn's end is written by botcore, after
// it has claimed the thread.
func TestFailureClientCallsAppendNoEvents(t *testing.T) {
	e := newEnv(t, envOptions{instances: 2})
	ctx := testContext(t)
	c := e.client(0)
	// A reaction can come from a wake or from a sweep, which each instance does every
	// 100 ms. So the instances get a second, which is time for several sweeps, and then
	// something later that they have to react to, the cancel of a turn in another
	// thread. When that has its end, a reaction to the call would be there too.
	unchanged := func(after string, th core.ThreadID, want int) {
		t.Helper()
		time.Sleep(time.Second)
		for i := range e.botcores {
			c := e.client(i)
			other, turns := newThread(ctx, t, c, "nobody", "go")
			if err := c.CancelTurn(ctx, turns[0]); err != nil {
				t.Fatal(err)
			}
			wantEnd(ctx, t, c, other, turns[0], "cancelled")
		}
		if evs := must(readLog(ctx, c, th))(t); len(evs) != want {
			t.Fatalf("after %s with no runner connected, the log went from %d to %d events", after, want, len(evs))
		}
	}

	th, turns := newThread(ctx, t, c, "ask", "go")
	unchanged("Submit", th, 0)
	r := e.local(0, "a", nil, 1, asker())
	parked := waitType(ctx, t, c, th, "turn.parked")
	r.stop()
	if ok := must(c.Answer(ctx, th, turns[0], "q", "this"))(t).Accepted; !ok {
		t.Fatal("the answer was not accepted")
	}
	unchanged("Answer", th, len(parked))
	e.local(1, "b", nil, 1, asker())
	evs, _ := wantEnd(ctx, t, c, th, turns[0], "done")
	if n := len(ofType(evs, "answer")); n != 1 {
		t.Errorf("%d answer events, want 1", n)
	}

	queued, turns := newThread(ctx, t, c, "nobody", "go")
	if err := c.CancelTurn(ctx, turns[0]); err != nil {
		t.Fatal(err)
	}
	evs, _ = wantEnd(ctx, t, c, queued, turns[0], "cancelled")
	if len(evs) != 1 {
		t.Errorf("a turn cancelled in the queue has %d events, want only its end", len(evs))
	}
}

// Submitting twice with one key queues one turn, and answering twice leaves
// the first answer standing, also when the calls race on two instances.
func TestFailureRepeatedSubmitAndAnswer(t *testing.T) {
	e := newEnv(t, envOptions{instances: 2})
	ctx := testContext(t)
	c := e.client(0)
	th := must(c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: "ask"}))(t)

	const calls = 8
	subs, errs := make([]client.Submitted, calls), make([]error, calls)
	var wg sync.WaitGroup
	for i := range calls {
		wg.Go(func() {
			subs[i], errs[i] = e.client(i).Submit(ctx, th, client.Input{Text: "go", Key: "k"})
		})
	}
	wg.Wait()
	created := 0
	for i, s := range subs {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if s.Created {
			created++
		}
		if s.Turn != subs[0].Turn {
			t.Errorf("one key gave turns %s and %s", s.Turn, subs[0].Turn)
		}
	}
	if created != 1 {
		t.Errorf("%d of the submits say they created the turn, want 1", created)
	}
	turn := subs[0].Turn

	r := e.local(0, "a", nil, 1, asker())
	waitType(ctx, t, c, th, "turn.parked")
	r.stop() // so that the second answer surely comes before the first is used
	if ok := must(c.Answer(ctx, th, turn, "q", "first"))(t).Accepted; !ok {
		t.Error("the first answer was not accepted")
	}
	if ok := must(e.client(1).Answer(ctx, th, turn, "q", "second"))(t).Accepted; ok {
		t.Error("the second answer was accepted")
	}
	if _, err := c.Answer(ctx, th, turn, "never asked", "x"); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("answering a question nobody asked returned %v, want ErrNotFound", err)
	}
	e.local(1, "b", nil, 1, asker())
	evs, data := wantEnd(ctx, t, c, th, turn, "done")
	if string(data["result"]) != `"first"` {
		t.Errorf("the turn got the answer %s, want the first", data["result"])
	}
	if ends := ofType(evs, "turn.ended"); len(ends) != 1 {
		t.Errorf("%d turns ran for one key", len(ends))
	}
	// The key still counts after the turn has ended.
	if again := must(c.Submit(ctx, th, client.Input{Text: "go", Key: "k"}))(t); again.Created || again.Turn != turn {
		t.Errorf("a repeat after the end gave %+v, want turn %s and nothing created", again, turn)
	}
	if ok := must(c.Answer(ctx, th, turn, "q", "third"))(t).Accepted; ok {
		t.Error("an answer after the end was accepted")
	}
}

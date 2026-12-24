package example_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/openresponses"
	ort "github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The tests in this file run the Open Responses runtime against a real botcore
// on Postgres. The model is a scripted endpoint. In the ones with "Failure" in
// their name the runners are processes of cmd/orrunner, and they die by SIGKILL.

var (
	orBuildOnce sync.Once
	orBuildErr  error
)

func orBinary(t *testing.T) string {
	t.Helper()
	binaries(t) // makes buildDir
	out := filepath.Join(buildDir, "orrunner")
	orBuildOnce.Do(func() {
		if b, err := exec.Command("go", "build", "-o", out, "./cmd/orrunner").CombinedOutput(); err != nil {
			orBuildErr = fmt.Errorf("building orrunner: %v\n%s", err, b)
		}
	})
	if orBuildErr != nil {
		t.Fatal(orBuildErr)
	}
	return out
}

// orWorld is one thread on a shared botcore, with a model, a payment service and
// runners of its own. The runtime's name is what keeps other runners away.
type orWorld struct {
	t     *testing.T
	e     *env
	c     *client.Client
	name  string
	th    core.ThreadID
	model *ort.Server
	svc   *fakes.Server
	env   []string
	logs  string

	mu     sync.Mutex
	killed bool // a runner has died by SIGKILL that this test didn't send
}

func newORWorld(ctx context.Context, t *testing.T, e *env, name string, script ort.Script) *orWorld {
	t.Helper()
	w := &orWorld{t: t, e: e, c: e.client(0), name: name, model: ort.New(script), svc: fakes.NewServer(), logs: filepath.Join(t.TempDir(), "runners")}
	w.th = must(w.c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: name}))(t)
	model, svc := httptest.NewServer(w.model), httptest.NewServer(w.svc)
	// The gate steers the running turn, which is waiting for the answer. The key
	// makes this happen once, however often the tool that calls it runs.
	gate := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if _, err := w.c.Submit(r.Context(), w.th, client.Input{Text: "hurry", Key: "hurry", Mode: client.Steer}); err != nil {
			http.Error(rw, err.Error(), http.StatusInternalServerError)
		}
	}))
	t.Cleanup(func() {
		model.Close()
		svc.Close()
		gate.Close()
		if t.Failed() {
			b, _ := os.ReadFile(w.logs)
			t.Logf("---- runners of %s\n%s", name, b[max(0, len(b)-6000):])
		}
	})
	w.env = append(os.Environ(), "BOTCORE_URL="+e.urls[0], "BOTCORE_TOKEN="+token,
		"ORRUNNER_NAME="+name, "ORRUNNER_MODEL_URL="+model.URL, "ORRUNNER_SERVICES_URL="+svc.URL, "ORRUNNER_GATE_URL="+gate.URL)
	return w
}

// runner starts a runner process, which isn't started again when it dies. The
// channel is closed when it is gone.
func (w *orWorld) runner(vars ...string) (dead <-chan struct{}) {
	w.t.Helper()
	log, err := os.OpenFile(w.logs, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		w.t.Fatal(err)
	}
	cmd := exec.Command(orBinary(w.t))
	cmd.Env = append(slices.Clone(w.env), vars...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		w.t.Fatal(err)
	}
	gone := make(chan struct{})
	var stopping atomic.Bool
	go func() {
		defer close(gone)
		defer log.Close()
		var exit *exec.ExitError
		if errors.As(cmd.Wait(), &exit) && !stopping.Load() {
			if s, ok := exit.Sys().(syscall.WaitStatus); ok && s.Signal() == syscall.SIGKILL {
				w.mu.Lock()
				w.killed = true
				w.mu.Unlock()
			}
		}
	}()
	w.t.Cleanup(func() {
		stopping.Store(true)
		_ = cmd.Process.Kill()
		<-gone
	})
	return gone
}

// play submits the texts, one turn after the other, approves what is asked, and
// returns the turns and the log. When the first runner dies, another starts.
func (w *orWorld) play(ctx context.Context, dead <-chan struct{}, vars []string, texts ...string) ([]core.TurnID, []core.Event) {
	w.t.Helper()
	var turns []core.TurnID
	var evs []core.Event
	takeOver := func() {
		select {
		case <-dead:
			dead = nil
			w.runner(vars...)
		default:
		}
	}
	for _, text := range texts {
		turn := must(w.c.Submit(ctx, w.th, client.Input{Text: text, Key: text}))(w.t).Turn
		turns = append(turns, turn)
		var err error
		evs, err = waitEnd(ctx, w.c, w.th, turn, func(evs []core.Event) error {
			takeOver()
			for _, q := range ofType(evs, "question") {
				if len(ofType(evs, "answer")) == 0 && q.Turn == turn {
					if _, err := w.c.Answer(ctx, w.th, turn, q.StepKey, map[string]bool{"approve": true}); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			w.t.Fatal(err)
		}
	}
	for _, p := range w.model.Problems() {
		w.t.Error("the endpoint refused a request:", p)
	}
	return turns, evs
}

// orScript pays, reads and adds in the first turn, and adds in the second. Each
// ends with a message that holds the whole conversation.
func orScript(r ort.Request) ort.Reply {
	switch {
	case r.User() == "order" && r.Round() == 0:
		return ort.Reply{Reasoning: "three things to do", Text: "Let me see.", Calls: []ort.Call{
			{ID: "pay-1", Name: "pay", Arguments: `{"order":"o-1"}`},
			{ID: "read-1", Name: "read"},
			{ID: "add-1", Name: "add", Arguments: `{"b":2,"a":40}`},
		}}
	case r.User() == "thanks" && r.Round() == 0:
		return ort.Reply{Calls: []ort.Call{{ID: "add-2", Name: "add", Arguments: `{"a":1,"b":1}`}}}
	default:
		return ort.Reply{Reasoning: "done", Text: strings.Join(r.Transcript(), " | ")}
	}
}

// stored is what has to be the same after a kill: every event in order with its
// step, type, id and data, and how each turn ended. Left out are
//
//   - botcore's turn.started and turn.parked, which come once per attempt or
//     park, and step.retried and step.unknown, which tell of the kill itself;
//   - step.text, the early text, which a repeated step sends again;
//   - the event's number and time, which follow from those;
//   - the ending "/unknown" of a step key, for the step that looked an outcome up.
//
// Turns are numbered, because their ids are random.
func stored(turns []core.TurnID, evs []core.Event) []string {
	var out []string
	for _, ev := range evs {
		switch ev.Type {
		case "turn.started", "turn.parked", "step.retried", "step.unknown", "step.text":
			continue
		}
		var data any
		if err := json.Unmarshal(ev.Data, &data); err != nil {
			data = "not JSON: " + string(ev.Data)
		}
		b, _ := json.Marshal(data)
		out = append(out, fmt.Sprintf("turn %d, %s %s %s: %s", 1+slices.Index(turns, ev.Turn),
			strings.TrimSuffix(ev.StepKey, "/unknown"), ev.Type, ev.ID, b))
	}
	return out
}

func wantSame(t *testing.T, got, want []string) {
	t.Helper()
	for i := range max(len(got), len(want)) {
		g, w := "nothing", "nothing"
		if i < len(got) {
			g = got[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if g != w {
			t.Errorf("the log differs from a clean run's at entry %d\n got %s\nwant %s", i, g, w)
			return
		}
	}
}

// parallel runs a subtest per name, a dozen at a time: they mostly wait for a
// lease to run out.
func parallel(t *testing.T, names []string, fn func(t *testing.T, i int)) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, 12)
	for i, name := range names {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			t.Run(strings.ReplaceAll(name, "/", "."), func(t *testing.T) { fn(t, i) })
		})
	}
	wg.Wait()
}

// cleanRun plays both turns without a kill, and returns what was stored and the
// points at which the runner could have died.
func cleanRun(ctx context.Context, t *testing.T, e *env) (want, points []string) {
	t.Helper()
	w := newORWorld(ctx, t, e, "or-clean", orScript)
	trace := filepath.Join(t.TempDir(), "trace")
	turns, evs := w.play(ctx, w.runner("ORRUNNER_TRACE="+trace), nil, "order", "thanks")
	for _, turn := range turns {
		if status, data, _ := turnEnd(evs, turn); status != "done" {
			t.Fatalf("a clean run %s: %s", status, data["error"])
		}
	}
	// The steered input reached the first turn, and the second one saw it all.
	_, first, _ := turnEnd(evs, turns[0])
	_, second, _ := turnEnd(evs, turns[1])
	if s := string(first["result"]); strings.Count(s, "user: hurry") != 1 || !strings.Contains(string(second["result"]), strings.Trim(s, `"`)+" | reasoning | assistant: "+strings.Trim(s, `"`)) {
		t.Fatalf("results of a clean run: %s\nand %s", s, second["result"])
	}
	if n := w.svc.Charges("o-1"); n != 1 {
		t.Fatalf("a clean run charged %d times", n)
	}
	lines := strings.Split(strings.TrimSpace(string(must(os.ReadFile(trace))(t))), "\n")
	return stored(turns, evs), lines
}

// pick returns the one point that starts with a prefix.
func pick(t *testing.T, points []string, prefix string) string {
	t.Helper()
	var found []string
	for _, p := range points {
		if strings.HasPrefix(p, prefix) {
			found = append(found, p)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d points start with %q: %q", len(found), prefix, points)
	}
	return found[0]
}

// The runner is killed at every step boundary, once per run, and another one
// takes over. What is stored has to be the same as in a clean run, and the Once
// tool never runs twice.
func TestFailureOpenResponsesKilledAtEveryStep(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: 3 * time.Second})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	want, points := cleanRun(ctx, t, e)

	// The two windows in which the outcome of the payment is unknown.
	began := pick(t, points, "after BeginStep tool/0/0/pay-1")
	paid := pick(t, points, "before CommitStep tool/0/0/pay-1")
	// A trace that misses a kind of boundary would make the test pass for nothing.
	for _, p := range []string{
		"before BeginStep steer/1 (turn 1", "after BeginStep steer/1 (turn 1", "before BeginStep model/1 (turn 1",
		"after CommitStep model/1 (turn 1", "before StreamText model/1 (turn 1", "before EndTurn (turn 1", "after EndTurn (turn 1",
		"after CommitStep tool/0/0/pay-1", "after CommitStep tool/0/1/read-1", "before CommitStep tool/0/2/add-1", "before NextTurn", "after NextTurn", "after EndTurn (turn 2",
		"before AcceptTurn (#1)", "after AcceptTurn (#1)", "before AcceptTurn (#2)", "after AcceptTurn (#3)",
	} {
		pick(t, points, p)
	}
	if n := len(slices.DeleteFunc(slices.Clone(points), func(p string) bool { return !strings.Contains(p, "BeginStep approve/") })); n != 4 {
		t.Fatalf("%d points around the question, want 4: it is asked again after the answer", n)
	}

	var died atomic.Int32
	parallel(t, points, func(t *testing.T, i int) {
		point := points[i]
		w := newORWorld(ctx, t, e, fmt.Sprintf("or-%d", i), orScript)
		dead := w.runner("ORRUNNER_KILL_AT=" + point)
		turns, evs := w.play(ctx, dead, nil, "order", "thanks")
		select {
		case <-dead:
		case <-time.After(5 * time.Second):
		}
		w.mu.Lock()
		if !w.killed {
			t.Error("the runner did not die at the point")
		} else {
			died.Add(1)
		}
		w.mu.Unlock()
		for n, turn := range turns {
			if status, data, ends := turnEnd(evs, turn); status != "done" || ends != 1 {
				t.Fatalf("turn %d ended %d times, as %s: %s", n+1, ends, status, data["error"])
			}
		}
		for _, tool := range []string{"read", "add"} {
			runs := w.model.Ran(tool)
			if n := map[string]int{"read": 1, "add": 2}[tool]; len(runs) != n {
				t.Errorf("%s ran under %d keys, want %d: %v", tool, len(runs), n, runs)
			}
		}
		unknown := len(ofType(evs, "step.unknown"))
		if (point == began || point == paid) != (unknown == 1) {
			t.Errorf("%d steps have an unknown outcome", unknown)
		}
		charges := w.svc.Charges("o-1")
		if point == began {
			// The runner was told to run the tool and died first. The look-up finds
			// no charge, so the model is told that, and not what a clean run says.
			if charges != 0 {
				t.Errorf("charged %d times, want 0", charges)
			}
			// Up to there the log is the same. After it, the later model calls have
			// other ids and texts, because the conversation is another one, but
			// there are as many events.
			got := stored(turns, evs)
			if len(got) != len(want) {
				t.Errorf("%d events, want %d", len(got), len(want))
			}
			paid := slices.IndexFunc(want, func(s string) bool { return strings.HasPrefix(s, "turn 1, tool/0/0/pay-1") })
			wantSame(t, got[:min(paid, len(got))], want[:paid])
			if out := ofType(evs, "tool.result")[0]; !strings.Contains(string(out.Data), `"not charged o-1"`) {
				t.Errorf("the model was told %s", out.Data)
			}
			return
		}
		if charges != 1 {
			t.Errorf("charged %d times, want 1", charges)
		}
		wantSame(t, stored(turns, evs), want)
	})
	t.Logf("%d points, the runner died at %d of them:\n%s", len(points), died.Load(), strings.Join(points, "\n"))
}

// Without a way to look it up, an unknown outcome fails the turn. The tool isn't
// run again, neither in that turn nor by itself later, and the thread goes on.
func TestFailureOpenResponsesOutcomeUnknown(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: 2 * time.Second})
	ctx := testContext(t)
	_, points := cleanRun(ctx, t, e)
	parallel(t, []string{"after BeginStep tool/0/0/pay-1", "before CommitStep tool/0/0/pay-1"}, func(t *testing.T, i int) {
		point := pick(t, points, []string{"after BeginStep tool/0/0/pay-1", "before CommitStep tool/0/0/pay-1"}[i])
		w := newORWorld(ctx, t, e, fmt.Sprintf("or-lost-%d", i), orScript)
		noLookup := []string{"ORRUNNER_NO_LOOKUP=1"}
		turns, evs := w.play(ctx, w.runner("ORRUNNER_NO_LOOKUP=1", "ORRUNNER_KILL_AT="+point), noLookup, "order", "thanks")
		status, data, _ := turnEnd(evs, turns[0])
		if status != "failed" || !strings.Contains(string(data["error"]), "outcome is unknown") {
			t.Errorf("the turn ended as %s: %s", status, data["error"])
		}
		if n := w.svc.Charges("o-1"); n != i {
			t.Errorf("charged %d times, want %d", n, i)
		}
		if status, data, _ := turnEnd(evs, turns[1]); status != "done" {
			t.Errorf("the next turn ended as %s: %s", status, data["error"])
		}
		// The model learns that nobody knows, for each call that has no result.
		last := w.model.Requests()[len(w.model.Requests())-1].Transcript()
		if n := strings.Count(strings.Join(last, "\n"), "may or may not have run"); n != 3 {
			t.Errorf("%d calls are said to have no result, want 3: %q", n, last)
		}
	})
}

// A turn that lost its runner waits for one with the version that started it.
func TestFailureOpenResponsesVersion(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second})
	ctx := testContext(t)
	w := newORWorld(ctx, t, e, "or-version", orScript)
	dead := w.runner("ORRUNNER_VERSION=1", "ORRUNNER_KILL_AT=after CommitStep model/0 (turn 1, #1)")
	turn := must(w.c.Submit(ctx, w.th, client.Input{Text: "order"}))(t).Turn
	recv(ctx, t, "the first runner to die", dead)
	w.runner("ORRUNNER_VERSION=2")
	// The other version is connected and works, as another thread shows. The
	// lease of the dead runner has run out by the end of this.
	other := must(w.c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: w.name}))(t)
	hello := must(w.c.Submit(ctx, other, client.Input{Text: "hello"}))(t).Turn
	wantEnd(ctx, t, w.c, other, hello, "done")
	time.Sleep(3 * time.Second)
	evs := must(readLog(ctx, w.c, w.th))(t)
	if n := countStarts(evs, turn); n != 1 {
		t.Fatalf("the turn started %d times, want 1: only the other version is there", n)
	}
	w.runner("ORRUNNER_VERSION=1")
	for len(ofType(evs, "question")) == 0 {
		evs = waitType(ctx, t, w.c, w.th, "question")
	}
	must(w.c.Answer(ctx, w.th, turn, ofType(evs, "question")[0].StepKey, true))(t)
	wantEnd(ctx, t, w.c, w.th, turn, "done")
}

// opened counts the instances of a runtime.
type opened struct {
	runtime.Runtime
	n *atomic.Int32
}

func (o opened) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	o.n.Add(1)
	return o.Runtime.Open(ctx, th)
}

// orLocal builds the runtime for a runner in this process.
func orLocal(t *testing.T, name string, script ort.Script, tools ...openresponses.Tool) (*ort.Server, *openresponses.Runtime) {
	t.Helper()
	srv := ort.New(script)
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	return srv, must(openresponses.New(openresponses.Config{Name: name, BaseURL: hs.URL, Model: "scripted", Tools: tools}))(t)
}

// A second turn sends the same request whether its runner still has the instance
// open or is another one that only has the log.
func TestOpenResponsesWarmAndCold(t *testing.T) {
	e := newEnv(t, envOptions{})
	ctx := testContext(t)
	c := e.client(0)
	bodies := map[string][]string{}
	for _, how := range []string{"warm", "cold"} {
		srv, rt := orLocal(t, "or-"+how, func(r ort.Request) ort.Reply {
			if r.Round() == 0 {
				return ort.Reply{Reasoning: "hm", Calls: []ort.Call{{Name: "add", Arguments: `{"z":1, "a":"<&>"}`}}}
			}
			return ort.Reply{Text: strings.Join(r.Transcript(), " | ")}
		}, openresponses.Tool{Name: "add", Effect: runtime.Pure, Func: func(context.Context, openresponses.Call) (any, error) {
			return map[string]int{"sum": 2}, nil
		}})
		var opens atomic.Int32
		first := e.local(0, how+"-1", nil, 0, opened{rt, &opens})
		th, turns := newThread(ctx, t, c, "or-"+how, "one")
		wantEnd(ctx, t, c, th, turns[0], "done")
		if how == "cold" {
			first.stop()
			e.local(0, how+"-2", nil, 0, opened{rt, &opens})
		}
		wantEnd(ctx, t, c, th, must(c.Submit(ctx, th, client.Input{Text: "two"}))(t).Turn, "done")
		if want := map[string]int32{"warm": 1, "cold": 2}[how]; opens.Load() != want {
			t.Errorf("%s: %d instances were opened, want %d", how, opens.Load(), want)
		}
		if p := srv.Problems(); len(p) > 0 {
			t.Errorf("%s: %q", how, p)
		}
		for _, r := range srv.Requests() {
			var v any
			if err := json.Unmarshal(r.Body, &v); err != nil {
				t.Fatal(err)
			}
			b, _ := json.Marshal(v) // the database doesn't keep the order of fields
			bodies[how] = append(bodies[how], string(b))
		}
	}
	if len(bodies["warm"]) != 4 || !slices.Equal(bodies["warm"], bodies["cold"]) {
		t.Errorf("warm %q\ncold %q", bodies["warm"], bodies["cold"])
	}
}

// A turn that is cancelled during a tool call, or while it waits for an
// approval, leaves a conversation that the next turn can go on with.
func TestOpenResponsesCancel(t *testing.T) {
	e := newEnv(t, envOptions{})
	ctx := testContext(t)
	c := e.client(0)
	for _, during := range []string{"tool", "approval"} {
		t.Run(during, func(t *testing.T) {
			started := make(chan struct{}, 1)
			var runs atomic.Int32
			srv, rt := orLocal(t, "or-cancel-"+during, func(r ort.Request) ort.Reply {
				if r.User() == "go" {
					return ort.Reply{Text: "On it.", Calls: []ort.Call{{Name: "slow"}}}
				}
				return ort.Reply{Text: strings.Join(r.Transcript(), " | ")}
			}, openresponses.Tool{Name: "slow", Effect: runtime.Once, Approval: during == "approval",
				Func: func(ctx context.Context, _ openresponses.Call) (any, error) {
					runs.Add(1)
					started <- struct{}{}
					<-ctx.Done()
					return nil, ctx.Err()
				}})
			e.local(0, "cancel-"+during, nil, 0, rt)
			th, turns := newThread(ctx, t, c, "or-cancel-"+during, "go")
			want := int32(1)
			if during == "tool" {
				recv(ctx, t, "the tool to start", started)
			} else {
				waitType(ctx, t, c, th, "turn.parked")
				want = 0
			}
			if err := c.CancelTurn(ctx, turns[0]); err != nil {
				t.Fatal(err)
			}
			wantEnd(ctx, t, c, th, turns[0], "cancelled")
			_, data := wantEnd(ctx, t, c, th, must(c.Submit(ctx, th, client.Input{Text: "and now?"}))(t).Turn, "done")
			var got string
			_ = json.Unmarshal(data["result"], &got)
			if want := "user: go | assistant: On it. | function_call | output: The turn ended before this call had a result. " +
				"The tool may or may not have run. | user: and now?"; got != want {
				t.Errorf("the model saw %q\nwant %q", got, want)
			}
			if runs.Load() != want {
				t.Errorf("the tool ran %d times, want %d", runs.Load(), want)
			}
			if p := srv.Problems(); len(p) > 0 {
				t.Error(p)
			}
		})
	}
}

// A parent that spawned an Open Responses agent gets its last message.
func TestOpenResponsesJoin(t *testing.T) {
	e := newEnv(t, envOptions{})
	ctx := testContext(t)
	c := e.client(0)
	srv, rt := orLocal(t, "or-child", func(r ort.Request) ort.Reply { return ort.Reply{Text: "you said " + r.User()} })
	parent := runtime.Custom("or-parent", runtime.Capabilities{Replay: true, Park: true}, func(ctx context.Context, t runtime.Turn) error {
		id, err := t.Spawn(ctx, "child", runtime.Child{Runtime: "or-child", Input: t.Input()[0].Text})
		if err != nil {
			return err
		}
		res, err := t.Join(ctx, id)
		if err != nil {
			return err
		}
		if res[0].Err != nil {
			return res[0].Err
		}
		t.SetResult(res[0].Result)
		return nil
	})
	e.local(0, "join", nil, 0, rt, parent)
	th, turns := newThread(ctx, t, c, "or-parent", "hi")
	if _, data := wantEnd(ctx, t, c, th, turns[0], "done"); string(data["result"]) != `"you said hi"` {
		t.Errorf("result = %s", data["result"])
	}
	if p := srv.Problems(); len(p) > 0 {
		t.Error(p)
	}
}

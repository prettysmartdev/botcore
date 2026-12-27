package conformance

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/testkit"
)

// world is the surroundings of one scenario on a deployment: threads, runners,
// and the outside services they use. Its runtimes and runners have names of
// their own, so many worlds can share one botcore.
type world struct {
	t      *testing.T
	d      *deployment
	ctx    context.Context
	api    api
	suffix string
	dir    string

	// tool does the work of the Open Responses runtime's tools, and model is
	// the endpoint. Set them before the first runner starts.
	tool  func(toolCall) (any, error)
	model *model

	mu      sync.Mutex
	threads []*thread
	runners []*runner
	gates   map[string]chan struct{}
	refused map[string]string // by Note.What: the answer to such a note
	held    map[string]string // by Note.What: the gate that the answer waits for
	notes   []note
	rans    []ran
	calls   []toolCall
	wrong   []string // what a runner did that no runner may do
}

// note, ran and toolCall are what runners report. See the README.
type note struct {
	runner  string
	What    string            `json:"what"`
	Thread  string            `json:"thread"`
	Turn    string            `json:"turn"`
	Scope   []string          `json:"scope"`
	Refs    map[string]refRow `json:"refs"`
	LastSeq int64             `json:"last_seq"`
	Epoch   int64             `json:"epoch"`
	Code    string            `json:"code"`
}

type ran struct {
	runner         string
	Thread         string `json:"thread"`
	Turn           string `json:"turn"`
	Key            string `json:"key"`
	Attempt        int    `json:"attempt"`
	IdempotencyKey string `json:"idempotency_key"`
	Span           string `json:"span"`
}

type toolCall struct {
	Tool           string          `json:"tool"`
	CallID         string          `json:"call_id"`
	Arguments      json.RawMessage `json:"arguments"`
	IdempotencyKey string          `json:"idempotency_key"`
	Unknown        bool            `json:"unknown"`
}

func (d *deployment) world(t *testing.T) *world {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	w := &world{
		t: t, d: d, ctx: ctx, api: apiOf(d.url, protocolVersion, d.token), suffix: fmt.Sprintf(".w%d", d.worlds.Add(1)), dir: t.TempDir(),
		gates: map[string]chan struct{}{}, refused: map[string]string{}, held: map[string]string{},
	}
	t.Cleanup(func() {
		cancel()
		w.mu.Lock()
		runners := slices.Clone(w.runners)
		w.mu.Unlock()
		for _, r := range runners {
			r.Kill()
			_ = r.server.Close()
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, s := range w.wrong {
			t.Error(s)
		}
		if t.Failed() {
			for _, n := range w.notes {
				t.Logf("%s: %s thread %s turn %s %s", n.runner, n.What, n.Thread, n.Turn, n.Code)
			}
			testkit.ShowLog(t, d.log)
			for _, r := range runners {
				testkit.ShowLog(t, r.log)
				r.starved()
			}
		}
	})
	return w
}

// limit replaces how long the scenario may take.
func (w *world) limit(d time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	w.t.Cleanup(cancel)
	w.ctx = ctx
}

// runtime gives a runtime, or a runner, the name it has in this world. It is
// taken out of the record again.
func (w *world) runtime(name string) string { return name + w.suffix }

var suffixes = regexp.MustCompile(`\.w\d+\b`)

func (w *world) unscoped(s string) string { return suffixes.ReplaceAllString(s, "") }

// until polls until something is so.
func (w *world) until(what string, ok func() bool) {
	w.t.Helper()
	if !testkit.Poll(w.ctx, ok) {
		w.t.Fatalf("timed out waiting for %s%s", what, w.d.held())
	}
}

func (w *world) gate(name string) chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.gates[name] == nil {
		w.gates[name] = make(chan struct{})
	}
	return w.gates[name]
}

// open lets everything through that waits for a gate now or later.
func (w *world) open(gate string) { close(w.gate(gate)) }

// refuse makes the calls of the runtime that a note reports fail with a
// message, until it is called again with none.
func (w *world) refuse(what, message string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.refused[what] = message
}

// hold makes the calls of the runtime that a note reports last until the gate is
// open.
func (w *world) hold(what, gate string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.held[what] = gate
}

func (w *world) complain(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.wrong = append(w.wrong, fmt.Sprintf(format, args...))
}

// noted returns the notes of one kind about a thread, oldest first. An empty
// kind means all.
func (w *world) noted(th *thread, what string) (out []note) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, n := range w.notes {
		if n.Thread == th.id && (what == "" || n.What == what) {
			out = append(out, n)
		}
	}
	return out
}

func (w *world) awaitNote(th *thread, what string, n int) note {
	w.t.Helper()
	w.until(fmt.Sprintf("note %d of %q about %s", n, what, th.name), func() bool { return len(w.noted(th, what)) >= n })
	return w.noted(th, what)[n-1]
}

// runs returns the reports of a step's work. An empty turn means any.
func (w *world) runs(turn, key string) (out []ran) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, r := range w.rans {
		if r.Key == key && (turn == "" || r.Turn == turn) {
			out = append(out, r)
		}
	}
	return out
}

func (w *world) awaitRun(turn, key string, n int) ran {
	w.t.Helper()
	w.until(fmt.Sprintf("run %d of step %q", n, key), func() bool { return len(w.runs(turn, key)) >= n })
	return w.runs(turn, key)[n-1]
}

// An op is one command of a script, in the README's format.
type op map[string]any

// script writes a script as a turn's input. "@name" as an op's runtime stands
// for a runtime of this world, and ops as its script for the text of those.
func (w *world) script(ops ...op) string {
	out := make([]op, 0, len(ops))
	for _, o := range ops {
		c := op{}
		for k, v := range o {
			if s, ok := v.(string); ok && k == "runtime" {
				v = w.runtime(s)
			}
			if child, ok := v.([]op); ok && k == "script" {
				v = w.script(child...)
			}
			c[k] = v
		}
		out = append(out, c)
	}
	return string(encode(out))
}

// runtimeSpec, capabilities and toolSpec are parts of a runner's configuration.
type runtimeSpec struct {
	Kind         string       `json:"kind"`
	Name         string       `json:"name"`
	Version      string       `json:"version,omitempty"`
	Capabilities capabilities `json:"capabilities"`
	Pause        bool         `json:"pause,omitempty"`
	Tools        []toolSpec   `json:"tools,omitempty"`
	Command      []string     `json:"command,omitempty"`
	Root         string       `json:"root,omitempty"`
}

type capabilities struct {
	Replay bool `json:"replay"`
	Steer  bool `json:"steer"`
	Park   bool `json:"park"`
}

type toolSpec struct {
	Name     string `json:"name"`
	Effect   string `json:"effect"`
	Approval bool   `json:"approval,omitempty"`
	Unknown  bool   `json:"unknown,omitempty"`
}

var allCaps = capabilities{Replay: true, Steer: true, Park: true}

// scripted is the runtime of most scenarios.
var scripted = runtimeSpec{Kind: "script", Name: "script", Capabilities: allCaps}

// options of a runner.
type options struct {
	runtimes []runtimeSpec // the default is scripted
	slots    int           // the default is 4
	idle     time.Duration // the default is an hour, and a negative one gives threads up at once
	finish   time.Duration // how long turns may go on after a SIGTERM; the default is not at all
	zeros    bool          // sends 0 for slots and idle, which is the SDK's default
	url      string        // what the runner takes for botcore's URL; the default is the suite's
	token    string        // the default is the right one
	net      network
}

// runner is a conformance runner of one language: a process, and the only
// connection it has to botcore and to the suite.
type runner struct {
	*testkit.Process
	w      *world
	sdk    sdk
	id     string
	token  string
	log    string
	url    string // where it calls the suite, which takes the calls for botcore too
	server interface{ Close() error }
	*wiring
}

// start starts a runner. id is new for each in the world.
func (w *world) start(s sdk, id string, o options) *runner {
	w.t.Helper()
	r, err := w.launch(s, id, o)
	if err != nil {
		w.t.Fatal(err)
	}
	return r
}

func (w *world) launch(s sdk, id string, o options) (*runner, error) {
	if o.runtimes == nil {
		o.runtimes = []runtimeSpec{scripted}
	}
	if o.slots == 0 {
		o.slots = 4
	}
	if o.idle == 0 {
		o.idle = time.Hour
	}
	r := &runner{w: w, sdk: s, id: id, log: filepath.Join(w.dir, id+"-"+s.name+".log"), wiring: newWiring(o.net)}
	server, url, err := r.listen()
	if err != nil {
		return nil, err
	}
	r.server, r.url = server, url
	runtimes := slices.Clone(o.runtimes)
	for i := range runtimes {
		runtimes[i].Name = w.runtime(runtimes[i].Name)
	}
	idle := o.idle.Milliseconds()
	if o.idle < 0 {
		idle = -1
	}
	if o.zeros {
		o.slots, idle = 0, 0
	}
	r.token = cmp.Or(o.token, w.d.token)
	cfg := encode(map[string]any{
		"botcore_url": cmp.Or(o.url, url), "suite_url": url + r.path, "token": r.token, "runner_id": w.runtime(id),
		"max_turns": o.slots, "idle_ms": idle, "finish_ms": o.finish.Milliseconds(), "runtimes": runtimes, "traces_url": w.d.telemetry.address(w.runtime(id), "traces"), "metrics_url": w.d.telemetry.address(w.runtime(id), "metrics"),
	})
	cmd := exec.Command(s.Run[0], s.Run[1:]...)
	cmd.Dir = s.Dir
	cmd.Env = append(os.Environ(), "CONFORMANCE_CONFIG="+string(cfg))
	r.Process, err = testkit.Start(cmd, r.log)
	close(r.started)
	if err != nil {
		_ = server.Close()
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.runners = append(w.runners, r)
	return r, nil
}

// terminate asks the runner to stop, as a deploy does, and waits until it has and
// botcore knows. Until then botcore can still offer the runner a turn, and the next
// runner gets that a little later.
func (r *runner) terminate() {
	r.w.t.Helper()
	r.Signal(syscall.SIGTERM)
	if code := r.exit(); code != 0 {
		r.w.t.Errorf("runner %s ended with code %d after SIGTERM, want 0", r.id, code)
	}
	r.w.until("botcore to see that "+r.id+" has left", func() bool {
		streams := 0
		for line := range strings.Lines(r.w.d.Process().Said()) {
			if !strings.Contains(line, " runner="+r.w.runtime(r.id)+" ") {
				continue
			}
			if strings.Contains(line, `msg="a runner has connected"`) {
				streams++
			} else if strings.Contains(line, `msg="a runner has left"`) {
				streams--
			}
		}
		return streams == 0
	})
}

// exit waits until the runner has ended by itself, and returns its code.
func (r *runner) exit() int {
	r.w.t.Helper()
	if !r.Wait(time.Minute) {
		r.w.t.Fatalf("runner %s didn't stop", r.id)
	}
	return r.Code()
}

// places is how many of the subtests of all calls of parallel run at a time. They
// mostly wait for a lease to run out, but each has processes of its own.
var places = make(chan struct{}, 3*goruntime.NumCPU())

// parallel runs a subtest per name, several at a time.
func parallel(t *testing.T, names []string, fn func(t *testing.T, i int)) {
	var wg sync.WaitGroup
	for i, name := range names {
		places <- struct{}{}
		wg.Go(func() {
			defer func() { <-places }()
			t.Run(strings.ReplaceAll(name, "/", "."), func(t *testing.T) { fn(t, i) })
		})
	}
	wg.Wait()
}

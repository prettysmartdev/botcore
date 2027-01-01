package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/journal/fakeaw"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// hosted is a fixture whose agent talks to a real journal.
type hosted struct {
	*fixture
	p *process // the first runner's
	h *Host

	mu sync.Mutex
	// asked are the conversations that the model was asked with, in their order.
	asked []string
	// answers are what the model says to a prompt, by how many answers it has
	// given to it. After the last it says "done".
	answers map[string][]string // calls, separated by spaces: tool:id:text
	// oneByOne has an agent run the calls of an answer in their order.
	oneByOne bool
	// on sees each moment. It can end the agent with the function.
	on func(m fakeaw.Moment, die func())
}

func startHosted(t *testing.T, s setup) *hosted {
	t.Helper()
	x := &hosted{answers: map[string][]string{}}
	change, api := s.cfg, s.api
	s.cfg = func(c *config.Runtime) {
		journaled(c)
		if change != nil {
			change(c)
		}
	}
	s.api = func(f *fixture, p *process) {
		x.fixture, x.p = f, p
		if api != nil {
			api(f, p)
		}
	}
	if s.o.CancelWait == 0 {
		s.o.CancelWait = 200 * time.Millisecond
	}
	x.h = NewHost(0, nil)
	t.Cleanup(x.h.Close)
	if w, ok := s.o.Journal.(*whenItFails); ok {
		w.Host = x.h
	} else {
		s.o.Journal = x.h
	}
	x.fixture = start(t, s)
	x.d.Agent(func(ctx context.Context, run *daemontest.Run) error { return x.aw(ctx, run) })
	return x
}

func (x *hosted) says(prompt string, answers ...string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.answers[prompt] = answers
}

func (x *hosted) watch(on func(m fakeaw.Moment, die func())) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.on = on
}

func (x *hosted) conversations() []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	return slices.Clone(x.asked)
}

// aw is the agent.
func (x *hosted) aw(ctx context.Context, run *daemontest.Run) error {
	ctx, die := context.WithCancel(ctx)
	defer die()
	do := func(ctx context.Context, c fakeaw.Call) (fakeaw.Result, error) {
		var in struct{ Text string }
		if err := json.Unmarshal([]byte(c.Arguments), &in); err != nil {
			return fakeaw.Result{}, err
		}
		switch c.Name {
		case "act":
			if err := x.act(run, in.Text); err != nil {
				return fakeaw.Result{}, err
			}
			return fakeaw.Returns("acted " + in.Text), nil
		case "edit":
			if err := run.Write(in.Text); err != nil {
				return fakeaw.Result{}, err
			}
			return fakeaw.Returns("wrote " + in.Text), nil
		case "env":
			return fakeaw.Returns("token=" + run.Env[TokenSecret]), nil
		case "large":
			n, _ := strconv.Atoi(in.Text)
			return fakeaw.Returns(strings.Repeat("x", n)), nil
		}
		return fakeaw.Returns("looked"), nil
	}
	var tools []fakeaw.Tool
	for name, effect := range map[string]fakeaw.Effect{"act": "once", "edit": "idempotent", "look": "pure", "env": "pure", "large": "once"} {
		tools = append(tools, fakeaw.Tool{Name: name, Schema: `{"type":"object"}`, Effect: effect, Run: do})
	}
	slices.SortFunc(tools, func(a, b fakeaw.Tool) int { return strings.Compare(a.Name, b.Name) })
	x.mu.Lock()
	parallel := !x.oneByOne
	x.mu.Unlock()
	_, err := fakeaw.Run(ctx, fakeaw.Options{
		URL: "http://" + x.h.Addr().String(), Token: run.Env[TokenSecret], History: true, Tools: tools, Parallel: parallel,
		Params: []fakeaw.Pair{{"model", `"m"`}},
		Model: func(_ context.Context, conversation []fakeaw.Message) ([]fakeaw.Event, error) {
			x.mu.Lock()
			defer x.mu.Unlock()
			x.asked = append(x.asked, fakeaw.String(conversation))
			prompt, n := "", 0
			for _, m := range conversation {
				switch m.Role {
				case "user":
					prompt, n = m.Text(), 0
				case "assistant":
					n++
				}
			}
			if all := x.answers[prompt]; n < len(all) {
				var calls []fakeaw.Call
				for _, one := range strings.Fields(all[n]) {
					p := strings.SplitN(one, ":", 3)
					calls = append(calls, fakeaw.Call{ID: p[1], Name: p[0], Arguments: `{"text":` + strconv.Quote(p[2]) + `}`})
				}
				return fakeaw.Answer("next "+strconv.Itoa(n+1), calls...), nil
			}
			return fakeaw.Answer("done with " + prompt), nil
		},
		On: func(m fakeaw.Moment) {
			x.mu.Lock()
			on := x.on
			x.mu.Unlock()
			if on != nil {
				on(m, die)
			}
		},
	}, run.Prompt)
	if ctx.Err() != nil {
		return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 137"}
	}
	return err
}

// dies ends the agent once, at a moment of a call.
func (x *hosted) dies(what, key string) {
	var once sync.Once
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.What == what && m.Key == key {
			once.Do(die)
		}
	})
}

// texts are the turn's text by step, as a reader puts it together: what a step
// said before it was tried again doesn't count.
func (x *hosted) texts(turn core.TurnID) string {
	var out []string
	for _, e := range x.Events() {
		if e.Turn == turn && e.Type == "step.text" {
			var piece struct{ Text string }
			if err := json.Unmarshal(e.Data, &piece); err != nil {
				x.t.Fatal(err)
			}
			out = append(out, piece.Text)
		}
	}
	return strings.Join(out, "|")
}

func (x *hosted) lastAsked() string {
	all := x.conversations()
	return all[len(all)-1]
}

func TestHostedTurn(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "act:a:first look:b:x", "edit:a:files")
	turn := x.must("one")
	x.want(t, "first")
	if got := x.texts(turn); got != "next 1|next 2|done with one" {
		t.Errorf("the text is %q", got)
	}
	if got := find[Text](x.fixture, turn, EventMessage); got.Text != "done with one" {
		t.Errorf("the message is %q", got.Text)
	}
	calls := map[string][]string{}
	for _, e := range x.Events() {
		if e.Type == EventToolCall {
			var c ToolCall
			if err := json.Unmarshal(e.Data, &c); err != nil {
				t.Fatal(err)
			}
			calls[c.ID] = append(calls[c.ID], c.Status)
		}
	}
	for _, id := range []string{"a", "b", "a#2"} {
		if !slices.Equal(calls[id], []string{"in_progress", "completed"}) {
			t.Errorf("the call %s has %v", id, calls[id])
		}
	}
	for _, key := range []string{"model/1", "model/2", "model/3", "a", "b", "a#2", "awman/history", "awman/asked/a", "awman/asked/a#2"} {
		if !slices.Contains(x.keys(turn, ""), key) {
			t.Errorf("there is no step %s", key)
		}
	}
	x.must("two")
	last := x.lastAsked()
	for _, want := range []string{"one", "next 1", "acted first", "looked", "wrote files", "done with one", "two"} {
		if !strings.Contains(last, want) {
			t.Errorf("the next turn's model was not told %q: %s", want, last)
		}
	}
}

// Wherever the agent is cut off, nothing is done twice, and the model is told of
// a call that nobody knows the end of.
func TestHostedAgentIsCutOff(t *testing.T) {
	for name, tc := range map[string]struct {
		what, key string
		unknown   bool // the model hears that the first act was cut off
		acted     int
		starts    int
	}{
		"before the model":     {fakeaw.Began, "model/1", false, 1, 2},
		"after the model":      {fakeaw.Ran, "model/1", false, 1, 2},
		"model stored":         {fakeaw.Stored, "model/1", false, 1, 2},
		"before the act":       {fakeaw.Began, "a", true, 0, 2},
		"after the act":        {fakeaw.Ran, "a", true, 1, 2},
		"act stored":           {fakeaw.Stored, "a", false, 1, 2},
		"before the edit":      {fakeaw.Began, "b", false, 1, 2},
		"at the second answer": {fakeaw.Ran, "model/2", false, 1, 2},
	} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{})
			x.says("one", "act:a:first", "edit:b:files")
			x.dies(tc.what, tc.key)
			turn := x.must("one")
			if n := x.count("first"); n != tc.acted {
				t.Errorf("the act was done %d times, want %d", n, tc.acted)
			}
			if got := x.d.Starts("one"); got != tc.starts {
				t.Errorf("%d starts", got)
			}
			if got := strings.Contains(x.lastAsked(), cutOff); got != tc.unknown {
				t.Errorf("the model was told of a cut-off call: %v, want %v: %s", got, tc.unknown, x.lastAsked())
			}
			if got := x.texts(turn); got != "next 1|next 2|done with one" {
				t.Errorf("the text is %q", got)
			}
			if got := find[Stop](x.fixture, turn, EventStop); got.Recovered != Replayed {
				t.Errorf("stop is %+v", got)
			}
			// The next turn is told the same as this one was.
			before := x.lastAsked()
			x.must("two")
			if got := x.lastAsked(); !strings.HasPrefix(got, before) {
				t.Errorf("the next turn's conversation is\n%s\nand does not go on from\n%s", got, before)
			}
		})
	}
}

// The runner can die as well as the agent.
func TestHostedRunnerDies(t *testing.T) {
	for _, tc := range []struct {
		what, key string
		unknown   bool
	}{{fakeaw.Stored, "model/1", false}, {fakeaw.Ran, "a", true}, {fakeaw.Stored, "b", false}} {
		t.Run(tc.what+" "+tc.key, func(t *testing.T) {
			x := startHosted(t, setup{o: Options{CancelWait: 30 * time.Millisecond}})
			x.o.CancelWait = 5 * time.Second
			x.says("one", "act:a:first", "edit:b:files", "act:c:last")
			var once sync.Once
			there := make(chan struct{})
			x.watch(func(m fakeaw.Moment, die func()) {
				if m.What == tc.what && m.Key == tc.key {
					once.Do(func() { close(there); time.Sleep(200 * time.Millisecond); die() })
				}
			})
			turn := x.Submit("one")
			x.untilClosed("the moment", there)
			x.crash(x.p)
			x.fresh()
			x.end(turn, runtimetest.Done)
			x.want(t, "first", "last")
			if got := strings.Contains(x.lastAsked(), cutOff); got != tc.unknown {
				t.Errorf("the model was told of a cut-off call: %v, want %v", got, tc.unknown)
			}
			before := x.lastAsked()
			x.must("two")
			if got := x.lastAsked(); !strings.HasPrefix(got, before) {
				t.Errorf("the next turn's conversation is\n%s\nand does not go on from\n%s", got, before)
			}
		})
	}
}

// An agent that ends by itself with an error is not started again.
func TestHostedAgentFails(t *testing.T) {
	x := startHosted(t, setup{})
	x.d.Agent(func(context.Context, *daemontest.Run) error {
		return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 1"}
	})
	x.fails("one", "(step_failed)")
	x.wantStarts("one", 1)
}

// A command whose submission got no answer is stopped, if awman has it, and
// the turn gets another one.
func TestHostedSubmitGetsNoAnswer(t *testing.T) {
	for name, arrives := range map[string]bool{"arrived": true, "lost": false} {
		t.Run(name, func(t *testing.T) {
			var x *hosted
			n := 0
			x = startHosted(t, setup{o: Options{StopWait: time.Second}, api: func(_ *fixture, p *process) {
				p.submit = func(ctx context.Context, _ daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
					if n++; n > 1 {
						return next(ctx)
					}
					if arrives {
						if _, err := next(ctx); err != nil {
							t.Error(err)
						}
					}
					return daemon.Command{}, errors.New("the connection broke")
				}
			}})
			x.says("one", "act:a:first")
			x.must("one")
			if n != 2 {
				t.Errorf("%d commands were submitted", n)
			}
			// The first agent can have begun the call before it was refused.
			if got := x.total(); got > 1 {
				t.Errorf("the action happened %d times", got)
			}
			x.wantNothingAlive()
		})
	}
}

// Stopping an agent has all of its time also after an earlier one of the turn has
// used it up.
func TestHostedAgentIsStoppedAfterAnother(t *testing.T) {
	n := 0
	x := startHosted(t, setup{o: Options{StopWait: 300 * time.Millisecond}, api: func(_ *fixture, p *process) {
		p.submit = func(ctx context.Context, _ daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			if n++; n > 1 {
				return next(ctx)
			}
			return daemon.Command{}, errors.New("the connection broke")
		}
	}})
	alive := make(chan struct{})
	x.d.Agent(func(ctx context.Context, _ *daemontest.Run) error {
		close(alive)
		<-ctx.Done()
		return ctx.Err()
	})
	turn := x.Submit("one")
	x.untilClosed("the second agent", alive)
	x.Cancel(turn)
	x.end(turn, runtimetest.Cancelled)
	x.wantNothingAlive()
	if strings.Contains(x.log.String(), "could not cancel the command") {
		t.Error("the runner had no time left to stop the agent before the turn ended")
	}
}

func TestHostedAgentIsKilledTooOften(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "act:a:first")
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.Key == "a" && m.What != fakeaw.Began {
			die()
		}
	})
	x.fails("one", "(step_failed)")
	x.wantStarts("one", maxStarts)
	x.want(t, "first")
}

// The attempt's token is in the agent's environment, and a tool can print it.
func TestTokenInAnOutput(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "env:a:x")
	turn := x.fails("one", "the output of call a has the token of the journal")
	for _, c := range x.d.Commands() {
		if strings.Contains(x.log.String(), "token=") {
			t.Error("the log has the output")
		}
		_ = c
	}
	for _, s := range x.Steps(turn) {
		if strings.Contains(string(s.Result), "token=") {
			t.Errorf("the step %s has the output", s.Key)
		}
		if s.Key == "a" && !strings.Contains(string(s.Result), `"unknown":true`) {
			t.Errorf("the call's step is %s", s.Result)
		}
	}
	x.must("two")
	if !strings.Contains(x.lastAsked(), cutOff) {
		t.Errorf("the next turn is told %s", x.lastAsked())
	}
}

func TestOutputIsTooLarge(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "large:a:4300000")
	x.fails("one", "the output of call a is larger than the 4 MiB that can be stored; the call counts as one whose outcome is unknown")
	x.says("two", "large:a:2000000")
	x.must("two")
	x.must("three")
	if last := x.lastAsked(); !strings.Contains(last, tooBig) || strings.Contains(last, "xxxx") {
		t.Errorf("the history has a large output: %.500s", last)
	}
}

// A turn can give its calls far more than a history can have. The next turn has to
// read what is in the log for it, so there is an end to that, and a rerun gets
// the outputs all the same.
func TestATurnThatStoresTooMuchForTheNextOne(t *testing.T) {
	x := startHosted(t, setup{})
	// The race detector makes this ten times slower, and with outputs of a megabyte the turn
	// then takes about as long as the tests wait for one. Half shows the same.
	size := 1_000_000
	if raceDetector {
		size = 500_000
	}
	x.h.maxLogged = 4 * size / 1_000_000 << 20
	const calls = 6
	var ids []string
	for i := range calls {
		ids = append(ids, fmt.Sprintf("large:c%d:%d", i, size))
	}
	x.says("one", strings.Join(ids, " "), "look:b:x", fmt.Sprintf("large:last:%d", size))
	// Under -race, encoding the multi-megabyte outputs and replaying them
	// can together take more than runtimetest's ten-second turn wait on a busy runner. Observe each
	// durable result and each replay with the same bounded wait instead.
	progress := make(chan fakeaw.Moment, 2*calls+1)
	var killed sync.Once
	x.watch(func(m fakeaw.Moment, die func()) {
		if m.What == fakeaw.Began && m.Key == "b" {
			killed.Do(die)
		}
		if strings.HasPrefix(m.Key, "c") && (m.What == fakeaw.Stored || m.What == fakeaw.Replayed) || m.Key == "last" && m.What == fakeaw.Stored {
			select {
			case progress <- m:
			case <-t.Context().Done():
			}
		}
	})
	turn := x.Submit("one")
	seen := map[string]bool{}
	for range 2*calls + 1 {
		select {
		case m := <-progress:
			key := m.What + " " + m.Key
			if seen[key] {
				t.Fatalf("repeated journal progress %s", key)
			}
			seen[key] = true
		case <-time.After(10 * time.Second):
			t.Fatalf("journal recovery stopped progressing after %v", seen)
		}
	}
	for i := range calls {
		for _, what := range []string{fakeaw.Stored, fakeaw.Replayed} {
			if key := fmt.Sprintf("%s c%d", what, i); !seen[key] {
				t.Errorf("missing journal progress %s", key)
			}
		}
	}
	x.end(turn, runtimetest.Done)
	if x.d.Starts("one") != 2 {
		t.Errorf("%d starts", x.d.Starts("one"))
	}
	// The second agent got all of them back.
	if got := strings.Count(x.lastAsked(), strings.Repeat("x", size)); got != calls+1 {
		t.Errorf("the rerun was given %d of %d outputs", got, calls)
	}
	logged, left, last := 0, 0, ""
	for _, e := range x.Events() {
		if e.Turn == turn && strings.HasPrefix(e.Type, "awman.journal.") {
			logged += len(e.Data)
			left += strings.Count(string(e.Data), leftOut)
			if e.Type == EventJournalResult {
				last = string(e.Data)
			}
		}
	}
	if logged > x.h.maxLogged+1<<20 || logged < x.h.maxLogged/2 || left != 3 || !strings.Contains(last, leftOut) {
		t.Errorf("the turn stored %d bytes for the next one, and left %d outputs out", logged, left)
	}
	x.must("two")
	if last := x.lastAsked(); !strings.Contains(last, leftOut) || !strings.Contains(last, "looked") || len(last) > 2*maxHistory {
		t.Errorf("the next turn was told %d bytes: %.500s", len(last), last)
	}
}

func TestHostListens(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	port := busy.Addr().(*net.TCPAddr).Port
	h := NewHost(port, nil)
	defer h.Close()
	if err := h.Listen("127.0.0.1"); err == nil || !strings.Contains(err.Error(), "journal_port") {
		t.Fatalf("a port that is taken gives %v", err)
	}
	// Another address is another place, and the old one is left.
	if err := h.Listen("127.0.0.2"); err != nil {
		t.Skip("this machine has no 127.0.0.2:", err)
	}
	old := "http://" + h.Addr().String()
	busy.Close()
	if err := h.Listen("127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	// It finishes there what it is answering, in the background.
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		res, err := http.Post(old+"/v1/calls/begin", "application/json", bytes.NewReader(nil))
		if err != nil {
			break
		}
		res.Body.Close()
		if time.Now().After(end) {
			t.Error("the host still listens on the old address")
			break
		}
	}
	res, err := http.Post("http://"+h.Addr().String()+"/v1/calls/begin", "application/json", bytes.NewReader(nil))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Errorf("without a token: %s", res.Status)
	}
	if err := h.Listen("0.0.0.0"); err == nil {
		t.Error("the host listens on every address")
	}
	h.Close()
	if err := h.Listen("127.0.0.1"); !errors.Is(err, http.ErrServerClosed) {
		t.Errorf("a closed host listens: %v", err)
	}
}

// awman can give another address when it is started again.
func TestAddressChanges(t *testing.T) {
	x := startHosted(t, setup{})
	x.must("one")
	x.d.HostAddress("127.0.0.2")
	turn := x.Submit("two")
	end := x.Wait(turn)
	if end.Status == runtimetest.Failed && strings.Contains(end.Error, errNoHost.Error()) {
		t.Skip("this machine has no 127.0.0.2")
	}
	if end.Status != runtimetest.Done || !strings.HasPrefix(x.h.Addr().String(), "127.0.0.2:") {
		t.Errorf("the turn ended as %+v, and the host is at %s", end, x.h.Addr())
	}
	x.d.HostAddress("192.0.2.1") // of no machine
	x.fails("three", errNoHost.Error())
	x.d.HostAddress("127.0.0.1")
	x.must("four")
}

// Package probe is a runtime for tests that watch a runner from outside. A
// turn's input is a short script, and every call the runner makes is written to
// a file that several runner processes can share.
package probe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// Call is one line of the file.
type Call struct {
	Runner string `json:"runner"`
	// What is "open", "run", "pause", "close", "deleted", "hold", "steered",
	// "child",
	// "refused" or "failed".
	What   string        `json:"what"`
	Thread core.ThreadID `json:"thread"`
	Turn   core.TurnID   `json:"turn,omitempty"`
	Detail string        `json:"detail,omitempty"`
	// Refs is set for "open" and "deleted".
	Refs map[string]runtime.Ref `json:"refs,omitempty"`
}

// Runtime runs scripts. Commands are separated by ";":
//
//	say X          a step that emits the event "said"
//	ref K V        a step that saves a ref
//	hold G         wait until the gate G is open, or fail when stopped
//	drain          wait until the runner stops, and end well all the same
//	lateref K V G  a step that saves a ref once G is open, whatever its context says
//	ask K          ask a question; the answer is the turn's result
//	steer K        take steer input; its texts are the turn's result
//	spawn K T S    spawn a child on runtime T, or on bot B if T is "bot=B", with
//	               script S, in which "|" stands for ";"
//	join           join all children; the number that ended well is the result
//	tryjoin        the same, but a refusal is noted and the turn goes on
//
// A thread with a ref "broken" can't be opened. Deleted fails while the gate
// "deleted-fails" is open.
type Runtime struct {
	ID, Ver string // the runtime's name and version
	Caps    runtime.Capabilities
	Dir     string // where the file and the gates are
	Runner  string // who writes
}

func (r *Runtime) Name() string                       { return r.ID }
func (r *Runtime) Version() string                    { return r.Ver }
func (r *Runtime) Capabilities() runtime.Capabilities { return r.Caps }

func (r *Runtime) Open(_ context.Context, th runtime.Thread) (runtime.Session, error) {
	r.note(Call{What: "open", Thread: th.ID, Refs: th.Refs})
	if ref, ok := th.Refs["broken"]; ok {
		return nil, fmt.Errorf("can't restore from ref broken=%s", ref.Value)
	}
	return &session{r: r, th: th.ID}, nil
}

func (r *Runtime) Deleted(_ context.Context, th runtime.Thread) error {
	r.note(Call{What: "deleted", Thread: th.ID, Refs: th.Refs, Detail: strings.Join(th.Scope, "/")})
	if IsOpen(r.Dir, "deleted-fails") {
		return errors.New("the clean-up service is down")
	}
	return nil
}

func (r *Runtime) note(c Call) {
	c.Runner = r.Runner
	line, err := json.Marshal(c)
	if err == nil {
		var f *os.File
		if f, err = os.OpenFile(callsFile(r.Dir), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			_, err = f.Write(append(line, '\n'))
			_ = f.Close()
		}
	}
	if err != nil {
		panic(fmt.Sprintf("probe: writing a call: %v", err)) // the test can't work without it
	}
}

func callsFile(dir string) string { return filepath.Join(dir, "calls.jsonl") }

// Calls reads the file, oldest first.
func Calls(dir string) ([]Call, error) {
	b, err := os.ReadFile(callsFile(dir))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var calls []Call
	for line := range strings.Lines(string(b)) {
		if !strings.HasSuffix(line, "\n") {
			break // still being written
		}
		var c Call
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			return nil, err
		}
		calls = append(calls, c)
	}
	return calls, nil
}

// Open opens a gate. Shut shuts it again.
func Open(dir, gate string) error {
	return os.WriteFile(filepath.Join(dir, "gate-"+gate), nil, 0o644)
}

func Shut(dir, gate string) error { return os.Remove(filepath.Join(dir, "gate-"+gate)) }

func IsOpen(dir, gate string) bool {
	_, err := os.Stat(filepath.Join(dir, "gate-"+gate))
	return err == nil
}

// pass waits for a gate.
func (r *Runtime) pass(ctx context.Context, gate string) error {
	for !IsOpen(r.Dir, gate) {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

type session struct {
	r     *Runtime
	th    core.ThreadID
	turns int
}

func (s *session) Close() error { s.r.note(Call{What: "close", Thread: s.th}); return nil }

func (s *session) Pause(context.Context) (map[string]string, error) {
	s.r.note(Call{What: "pause", Thread: s.th})
	return map[string]string{"snap": fmt.Sprintf("%s after %d", s.r.Runner, s.turns)}, nil
}

func (s *session) RunTurn(ctx context.Context, t runtime.Turn) error {
	s.turns++
	in := t.Input()[0]
	s.r.note(Call{What: "run", Thread: s.th, Turn: t.ID(), Detail: in.Text})
	if in.Role == "child" {
		s.r.note(Call{What: "child", Thread: s.th, Turn: t.ID(), Detail: in.Text})
		return nil
	}
	var children []core.ThreadID
	for i, cmd := range strings.Split(in.Text, ";") {
		if err := s.do(ctx, t, fmt.Sprintf("%d", i), strings.Fields(cmd), &children); err != nil {
			s.r.note(Call{What: "failed", Thread: s.th, Turn: t.ID(), Detail: err.Error()})
			return err
		}
	}
	return nil
}

func (s *session) do(ctx context.Context, t runtime.Turn, key string, f []string, children *[]core.ThreadID) error {
	note := func(what, detail string) {
		s.r.note(Call{What: what, Thread: s.th, Turn: t.ID(), Detail: detail})
	}
	step := func(fn func(context.Context, *runtime.Step) error) error {
		_, err := t.Step(ctx, key, runtime.Pure, func(ctx context.Context, st *runtime.Step) (any, error) { return nil, fn(ctx, st) })
		return err
	}
	arg := func(i int) string {
		if i < len(f) {
			return f[i]
		}
		return ""
	}
	switch arg(0) {
	case "say":
		return step(func(_ context.Context, st *runtime.Step) error { st.Emit("said", "", arg(1)); return nil })
	case "ref":
		return step(func(_ context.Context, st *runtime.Step) error { st.SetRef(arg(1), arg(2)); return nil })
	case "lateref":
		return step(func(ctx context.Context, st *runtime.Step) error {
			note("hold", arg(3))
			err := s.r.pass(context.WithoutCancel(ctx), arg(3))
			st.SetRef(arg(1), arg(2))
			return err
		})
	case "hold":
		note("hold", arg(1))
		return s.r.pass(ctx, arg(1))
	case "drain":
		note("hold", "")
		<-ctx.Done()
		return nil
	case "ask":
		a, err := t.Ask(ctx, arg(1), runtime.Question{Text: arg(1)})
		t.SetResult(a.Data)
		return err
	case "steer":
		in, err := t.Steer(ctx, arg(1))
		if err != nil {
			return err
		}
		texts := []string{}
		for _, m := range in {
			texts = append(texts, m.Text)
		}
		note("steered", arg(1)+": "+strings.Join(texts, ", "))
		t.SetResult(texts)
		return nil
	case "spawn":
		c := runtime.Child{Runtime: arg(2), Input: strings.ReplaceAll(strings.Join(f[3:], " "), "|", ";")}
		if bot, ok := strings.CutPrefix(c.Runtime, "bot="); ok {
			c.Runtime, c.Bot = "", bot
		}
		id, err := t.Spawn(ctx, arg(1), c)
		*children = append(*children, id)
		return err
	case "join", "tryjoin":
		results, err := t.Join(ctx, *children...)
		if arg(0) == "tryjoin" && errors.Is(err, core.ErrInvalid) {
			note("refused", err.Error())
			return nil
		}
		n := 0
		for _, r := range results {
			if r.Err == nil {
				n++
			}
		}
		t.SetResult(n)
		return err
	}
	return fmt.Errorf("probe: no command %q", f)
}

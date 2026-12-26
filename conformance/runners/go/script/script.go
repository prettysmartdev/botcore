// Package script is the scripted runtime of the conformance suite in Go: a
// turn's input says what the turn does. conformance/README.md specifies the
// scripts, and every language's runner implements the same ones.
package script

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// Runtime runs scripts. It implements runtime.Runtime and runtime.Deleter.
type Runtime struct {
	ID, Ver  string // the runtime's name and version
	Caps     runtime.Capabilities
	Pause    bool   // whether Pause returns a ref
	RunnerID string // for that ref
	Suite    Suite
}

var (
	_ runtime.Runtime = (*Runtime)(nil)
	_ runtime.Deleter = (*Runtime)(nil)
	_ runtime.Pauser  = (*session)(nil)
)

// Name implements runtime.Runtime.
func (r *Runtime) Name() string { return r.ID }

// Version is announced with the name.
func (r *Runtime) Version() string { return r.Ver }

// Capabilities implements runtime.Runtime.
func (r *Runtime) Capabilities() runtime.Capabilities { return r.Caps }

// Open implements runtime.Runtime.
func (r *Runtime) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	err := r.Suite.note(ctx, Note{What: "open", Thread: string(th.ID), Scope: th.Scope, Refs: refs(th.Refs), LastSeq: th.LastSeq, Epoch: th.Epoch})
	if err != nil {
		return nil, err
	}
	return &session{r: r, thread: string(th.ID)}, nil
}

// Deleted implements runtime.Deleter.
func (r *Runtime) Deleted(ctx context.Context, th runtime.Thread) error {
	return r.Suite.note(ctx, Note{What: "deleted", Thread: string(th.ID), Scope: th.Scope, Refs: refs(th.Refs)})
}

type session struct {
	r      *Runtime
	thread string
	turns  int
}

func (s *session) Pause(ctx context.Context) (map[string]string, error) {
	if err := s.r.Suite.note(ctx, Note{What: "pause", Thread: s.thread}); err != nil || !s.r.Pause {
		return nil, err
	}
	return map[string]string{"snap": fmt.Sprintf("%s after %d", s.r.RunnerID, s.turns)}, nil
}

func (s *session) Close() error {
	return s.r.Suite.note(context.Background(), Note{What: "close", Thread: s.thread})
}

// An op is one command of a script. The README says which fields each uses.
type op struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	As    string `json:"as"`
	Catch bool   `json:"catch"`

	Effect string            `json:"effect"`
	Value  any               `json:"value"`
	Broken bool              `json:"broken"`
	Events []event           `json:"events"`
	Text   []string          `json:"text"`
	TextMS int               `json:"text_pause_ms"`
	Refs   map[string]string `json:"refs"`
	Fail   string            `json:"fail"`
	Gate   string            `json:"gate"`
	Deaf   bool              `json:"deaf"`
	Jobs   []job             `json:"jobs"`

	Question string   `json:"question"`
	Data     any      `json:"data"`
	Runtime  string   `json:"runtime"`
	Bot      string   `json:"bot"`
	Script   string   `json:"script"`
	Keys     []string `json:"keys"`
	After    int64    `json:"after"`
	Queue    string   `json:"queue"`
	Kind     string   `json:"kind"`
}

// value is what the op returns: Value, or something whose encoding breaks.
func (o op) value() any {
	if o.Broken {
		return broken{}
	}
	return o.Value
}

type broken struct{}

func (broken) MarshalJSON() ([]byte, error) { panic("broken") }

type job struct {
	Queue string `json:"queue"`
	Kind  string `json:"kind"`
	Data  any    `json:"data"`
}

type event struct {
	Type string `json:"type"`
	ID   string `json:"id"`
	Data any    `json:"data"`
}

// run is one run of one turn.
type run struct {
	s        *session
	t        runtime.Turn
	children map[string]core.ThreadID
	spawned  []string // the keys of children, in order
	outcomes map[string]any
	result   bool // whether the op "result" set the result
}

func (s *session) RunTurn(ctx context.Context, t runtime.Turn) error {
	s.turns++
	turn := string(t.ID())
	if err := s.r.Suite.note(ctx, Note{What: "run", Thread: s.thread, Turn: turn}); err != nil {
		return err
	}
	err := s.script(ctx, t)
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, core.ErrParked) {
		// Not under ctx, which is over.
		_ = s.r.Suite.note(context.WithoutCancel(ctx), Note{What: "stopped", Thread: s.thread, Turn: turn, Code: stopCode(cause)})
	}
	return err
}

func (s *session) script(ctx context.Context, t runtime.Turn) error {
	r := &run{s: s, t: t, children: map[string]core.ThreadID{}, outcomes: map[string]any{}}
	for _, m := range t.Input() {
		if m.Role == "child" {
			var v any
			if err := json.Unmarshal([]byte(m.Text), &v); err != nil {
				return err
			}
			r.outcomes["child"] = v
			continue
		}
		var ops []op
		if err := json.Unmarshal([]byte(m.Text), &ops); err != nil {
			return errors.New("the input is not a script")
		}
		for _, o := range ops {
			v, err := r.do(ctx, o)
			if err != nil {
				if v = failure(err); v == nil || !o.Catch || ctx.Err() != nil {
					return err
				}
			}
			if o.As != "" {
				r.outcomes[o.As] = v
			}
		}
	}
	if !r.result && len(r.outcomes) > 0 {
		t.SetResult(r.outcomes)
	}
	return nil
}

// failure is the outcome of an op that failed and is caught, or nil for an
// error that must not be.
func failure(err error) any {
	var step *runtime.StepError
	var typed *core.Error
	switch {
	case errors.Is(err, core.ErrParked), errors.Is(err, core.ErrLeaseLost), errors.Is(err, core.ErrCancelled):
		return nil
	case errors.As(err, &step):
		return map[string]string{"error": "step_failed", "message": step.Message}
	case errors.As(err, &typed):
		return map[string]string{"error": string(typed.Code)}
	}
	return map[string]string{"error": "other", "message": err.Error()}
}

func stopCode(cause error) string {
	switch {
	case errors.Is(cause, core.ErrCancelled):
		return "cancelled"
	case errors.Is(cause, core.ErrLeaseLost):
		return "lease_lost"
	}
	return "stopping"
}

func (r *run) do(ctx context.Context, o op) (any, error) {
	switch o.Op {
	case "step":
		return r.step(ctx, o)
	case "ask":
		var data json.RawMessage
		if o.Data != nil {
			var err error
			if data, err = json.Marshal(o.Data); err != nil {
				return nil, err
			}
		}
		a, err := r.t.Ask(ctx, o.Key, runtime.Question{Text: o.Question, Data: data})
		if err != nil {
			return nil, err
		}
		var v any
		return v, a.Decode(&v)
	case "spawn":
		id, err := r.t.Spawn(ctx, o.Key, runtime.Child{Runtime: o.Runtime, Bot: o.Bot, Input: o.Script, Refs: o.Refs})
		if err != nil {
			return nil, err
		}
		r.children[o.Key] = id
		r.spawned = append(r.spawned, o.Key)
		return string(id), nil
	case "join":
		return r.join(ctx, o)
	case "steer":
		msgs, err := r.t.Steer(ctx, o.Key)
		if err != nil {
			return nil, err
		}
		texts := []string{}
		for _, m := range msgs {
			texts = append(texts, m.Text)
		}
		return texts, nil
	case "history":
		seen := []string{}
		for e, err := range r.t.History(ctx, o.After) {
			if err != nil {
				return nil, err
			}
			seen = append(seen, fmt.Sprintf("%d %s", e.Seq, e.Type))
		}
		return seen, nil
	case "gate":
		return nil, r.s.r.Suite.pass(ctx, o.Gate)
	case "drain":
		<-ctx.Done()
		return nil, nil
	case "result":
		r.t.SetResult(o.value())
		r.result = true
		return nil, nil
	case "send":
		r.t.Send(o.Queue, o.Kind, o.Data)
		return nil, nil
	case "fail":
		return nil, errors.New(o.Fail)
	}
	return nil, fmt.Errorf("the script has an unknown op %q", o.Op)
}

// Effects are the names of the effects in scripts and configurations.
var Effects = map[string]runtime.Effect{"pure": runtime.Pure, "idempotent": runtime.Idempotent, "once": runtime.Once}

func (r *run) step(ctx context.Context, o op) (any, error) {
	suite := r.s.r.Suite
	stored, err := r.t.Step(ctx, o.Key, Effects[o.Effect], func(ctx context.Context, s *runtime.Step) (any, error) {
		if o.Deaf {
			ctx = context.WithoutCancel(ctx)
		}
		if err := suite.ran(ctx, Ran{
			Thread: r.s.thread, Turn: string(r.t.ID()), Key: o.Key, Attempt: s.Attempt(), IdempotencyKey: s.IdempotencyKey(),
		}); err != nil {
			return nil, err
		}
		for i, piece := range o.Text {
			if i > 0 && o.TextMS > 0 {
				select {
				case <-time.After(time.Duration(o.TextMS) * time.Millisecond):
				case <-ctx.Done():
					return nil, context.Cause(ctx)
				}
			}
			s.Text(piece)
		}
		if o.Gate != "" {
			if err := suite.pass(ctx, o.Gate); err != nil {
				return nil, err
			}
		}
		for _, e := range o.Events {
			s.Emit(e.Type, e.ID, e.Data)
		}
		for k, v := range o.Refs {
			s.SetRef(k, v)
		}
		for _, j := range o.Jobs {
			s.Send(j.Queue, j.Kind, j.Data)
		}
		if o.Fail != "" {
			return nil, errors.New(o.Fail)
		}
		return o.value(), nil
	})
	if err != nil {
		return nil, err
	}
	var v any
	return v, json.Unmarshal(stored, &v)
}

func (r *run) join(ctx context.Context, o op) (any, error) {
	keys := o.Keys
	if keys == nil {
		keys = r.spawned
	}
	var ids []core.ThreadID
	for _, k := range keys {
		ids = append(ids, r.children[k])
	}
	results, err := r.t.Join(ctx, ids...)
	if err != nil {
		return nil, err
	}
	out := []any{}
	for _, c := range results {
		switch {
		case errors.Is(c.Err, core.ErrCancelled):
			out = append(out, map[string]string{"error": "cancelled"})
		case c.Err != nil:
			out = append(out, map[string]string{"error": "failed"})
		default:
			var v any
			if c.Result != nil {
				if err := json.Unmarshal(c.Result, &v); err != nil {
					return nil, err
				}
			}
			out = append(out, map[string]any{"result": v})
		}
	}
	return out, nil
}

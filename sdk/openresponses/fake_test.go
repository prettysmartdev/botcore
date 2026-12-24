package openresponses

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// world stands in for botcore's database: one thread's log and journal. It
// follows the rules of BeginStep and CommitStep, but it is not botcore. What
// holds here has to be tested against the real one too.
type world struct {
	events  []core.Event
	steps   map[string]*fakeStep // by turn and key
	answers map[string]string    // by key
	steers  map[string][]core.Message
	results map[core.TurnID]any
}

type fakeStep struct {
	effect  runtime.Effect
	begun   bool
	done    bool
	value   json.RawMessage
	failure string
}

func newWorld() *world {
	return &world{
		steps: map[string]*fakeStep{}, answers: map[string]string{},
		steers: map[string][]core.Message{}, results: map[core.TurnID]any{},
	}
}

// stored does to JSON what a jsonb column does: the order of fields is lost.
func stored(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var x any
	if err := json.Unmarshal(raw, &x); err != nil {
		panic(err)
	}
	return mustMarshal(x)
}

func (w *world) append(turn core.TurnID, key, typ, id string, data any) {
	w.events = append(w.events, core.Event{
		Seq: int64(len(w.events) + 1), Turn: turn, StepKey: key, Type: typ, ID: id, Data: stored(data),
	})
}

// own returns the events a runtime wrote, without the steps they came from.
func (w *world) own() []string {
	var out []string
	for _, e := range w.events {
		if !strings.HasPrefix(e.Type, "turn.") && !strings.HasPrefix(e.Type, "step.") {
			out = append(out, fmt.Sprintf("%s %s %s %s", e.Turn, e.Type, e.ID, e.Data))
		}
	}
	return out
}

func (w *world) ofType(typ string) []string {
	var out []string
	for _, e := range w.events {
		if e.Type == typ {
			out = append(out, string(e.Data))
		}
	}
	return out
}

type killed struct{ point string }

// fakeTurn is one attempt of a turn. at is called at each point where a runner
// could die.
type fakeTurn struct {
	w     *world
	id    core.TurnID
	input []core.Message
	at    func(point string)
}

func (t *fakeTurn) ID() core.TurnID       { return t.id }
func (t *fakeTurn) Input() []core.Message { return t.input }
func (t *fakeTurn) SetResult(v any)       { t.w.results[t.id] = v }

func (t *fakeTurn) History(_ context.Context, after int64) iter.Seq2[core.Event, error] {
	return func(yield func(core.Event, error) bool) {
		for _, e := range t.w.events[after:] {
			if !yield(e, nil) {
				return
			}
		}
	}
}

func (t *fakeTurn) step(key string) *fakeStep {
	k := string(t.id) + "/" + key
	if t.w.steps[k] == nil {
		t.w.steps[k] = &fakeStep{}
	}
	return t.w.steps[k]
}

type stagedStep struct {
	events []core.Event
	text   string
}

func (s *stagedStep) Text(c string) { s.text += c }
func (s *stagedStep) Emit(typ, id string, data any) {
	s.events = append(s.events, core.Event{Type: typ, ID: id, Data: mustMarshal(data)})
}

func (t *fakeTurn) Step(ctx context.Context, key string, e runtime.Effect, fn stepFunc) (json.RawMessage, error) {
	t.at("before " + key)
	st := t.step(key)
	switch {
	case st.done && st.failure != "":
		return nil, &runtime.StepError{Key: key, Message: st.failure}
	case st.done:
		return st.value, nil
	case st.begun && st.effect == runtime.Once:
		return nil, &core.Error{Code: core.CodeOutcomeUnknown, Message: "step " + key}
	}
	st.begun, st.effect = true, e
	t.at("began " + key)
	s := &stagedStep{}
	v, err := fn(ctx, s)
	t.at("ran " + key)
	if err != nil {
		if e == runtime.Once && ctx.Err() == nil {
			st.done, st.failure = true, err.Error()
			return nil, &runtime.StepError{Key: key, Message: st.failure}
		}
		return nil, err
	}
	st.done, st.value = true, stored(v)
	for _, ev := range s.events {
		t.w.append(t.id, key, ev.Type, ev.ID, ev.Data)
	}
	t.at("after " + key)
	return st.value, nil
}

func (t *fakeTurn) Ask(_ context.Context, key string, q runtime.Question) (runtime.Answer, error) {
	t.at("before " + key)
	st := t.step(key)
	if !st.begun {
		st.begun = true
		t.w.append(t.id, key, "question", "", q)
	}
	a, ok := t.w.answers[key]
	if !ok {
		return runtime.Answer{}, core.ErrParked
	}
	t.at("after " + key)
	return runtime.Answer{Data: json.RawMessage(a)}, nil
}

func (t *fakeTurn) Steer(_ context.Context, key string) ([]core.Message, error) {
	t.at("before " + key)
	st := t.step(key)
	msgs := t.w.steers[string(t.id)+"/"+key]
	if !st.done {
		st.done = true
		if len(msgs) > 0 {
			t.w.append(t.id, key, eventTurnSteered, "", map[string]any{"key": key, "input": msgs})
		}
	}
	t.at("after " + key)
	return msgs, nil
}

// attempt runs a turn once, on s. It returns killed as an error if at panicked
// with it.
func (w *world) attempt(ctx context.Context, s *session, id core.TurnID, text string, at func(string)) (err error) {
	input := []core.Message{{Role: "user", Text: text}}
	w.append(id, "", eventTurnStarted, "", map[string]any{"attempt": 1, "input": input})
	if at == nil {
		at = func(string) {}
	}
	defer func() {
		if p := recover(); p != nil {
			k, ok := p.(killed)
			if !ok {
				panic(p)
			}
			err = errors.New("killed " + k.point)
			return
		}
		if !errors.Is(err, core.ErrParked) {
			w.append(id, "", "turn.ended", "", map[string]any{"status": "x"})
		}
	}()
	return s.run(ctx, &fakeTurn{w: w, id: id, input: input, at: at})
}

// serve starts a scripted endpoint and builds a runtime for it.
func serve(t *testing.T, script openresponsestest.Script, change func(*Config)) (*openresponsestest.Server, *Runtime) {
	t.Helper()
	srv := openresponsestest.New(script)
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	cfg := Config{Name: "agent", BaseURL: hs.URL, Model: "scripted", HTTPClient: hs.Client()}
	if change != nil {
		change(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return srv, r
}

func noProblems(t *testing.T, srv *openresponsestest.Server) {
	t.Helper()
	for _, p := range srv.Problems() {
		t.Error("the endpoint refused a request:", p)
	}
}

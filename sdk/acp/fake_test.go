package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// fakeThread keeps a thread's log and refs in memory and runs turns on it as a
// runner would. It stores text at once, and refuses what botcore's database
// can't store. It is no botcore: it has no leases, and stores nothing for good.
type fakeThread struct {
	// answer replies to questions. Without it a question waits until the turn
	// stops.
	answer func(q runtime.Question) (runtime.Answer, error)
	// refuse makes storing a step fail.
	refuse func(key string) error

	mu      sync.Mutex
	events  []core.Event
	refs    map[string]runtime.Ref
	turns   int
	changed chan struct{} // closed at each new event

	rt     *Runtime
	sess   *session
	cancel context.CancelCauseFunc
	ended  chan struct{}
	err    error
}

func newFakeThread() *fakeThread {
	return &fakeThread{refs: make(map[string]runtime.Ref), changed: make(chan struct{})}
}

func (f *fakeThread) thread() runtime.Thread {
	f.mu.Lock()
	defer f.mu.Unlock()
	return runtime.Thread{ID: "th-1", Refs: maps.Clone(f.refs), LastSeq: int64(len(f.events)), Epoch: 1}
}

func (f *fakeThread) append(e core.Event) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e.Seq, e.Thread, e.Time = int64(len(f.events)+1), "th-1", time.Now()
	f.events = append(f.events, e)
	close(f.changed)
	f.changed = make(chan struct{})
}

// Events returns the log.
func (f *fakeThread) Events(context.Context) ([]core.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events), nil
}

// Use gives the thread to a runner with this runtime.
func (f *fakeThread) Use(rt runtime.Runtime) error {
	f.rt, f.sess = rt.(*Runtime), nil
	return nil
}

// Submit starts a turn, and opens an instance if there is none.
func (f *fakeThread) Submit(ctx context.Context, text string) error {
	return f.submit(ctx, core.Message{Role: "user", Text: text})
}

func (f *fakeThread) submit(ctx context.Context, input ...core.Message) error {
	f.mu.Lock()
	f.turns++
	t := &fakeTurn{th: f, id: core.TurnID(fmt.Sprintf("turn-%d", f.turns)), input: input}
	f.mu.Unlock()
	ctx, f.cancel = context.WithCancelCause(context.WithoutCancel(ctx))
	f.ended, f.err = make(chan struct{}), nil
	t.emit("", "turn.started", "", map[string]any{"attempt": 1, "input": input})
	go func() {
		defer close(f.ended)
		f.err = f.run(ctx, t)
		end := map[string]any{"status": "done", "result": t.result}
		switch {
		case f.err == nil:
		case errors.Is(context.Cause(ctx), core.ErrCancelled):
			end = map[string]any{"status": "cancelled"}
		case errors.Is(context.Cause(ctx), core.ErrLeaseLost):
			end = map[string]any{"status": "failed", "error": "the turn lost its runner"}
		default:
			end = map[string]any{"status": "failed", "error": f.err.Error()}
		}
		t.emit("", "turn.ended", "", end)
	}()
	return nil
}

func (f *fakeThread) run(ctx context.Context, t *fakeTurn) (err error) {
	if f.sess == nil {
		if f.sess, err = f.rt.open(ctx, f.thread()); err != nil {
			return err
		}
	}
	return f.sess.runTurn(ctx, t)
}

// Wait waits for the turn to end and returns why it failed.
func (f *fakeThread) Wait(ctx context.Context) error {
	select {
	case <-f.ended:
		return f.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Kill loses the runner: the turn stops at once and stores nothing more.
func (f *fakeThread) Kill() {
	if f.cancel != nil {
		f.cancel(core.ErrLeaseLost)
		<-f.ended
	}
	f.close()
}

func (f *fakeThread) close() {
	if f.sess != nil {
		_ = f.sess.Close()
		f.sess = nil
	}
}

type fakeTurn struct {
	th     *fakeThread
	id     core.TurnID
	input  []core.Message
	result any
}

func (t *fakeTurn) ID() core.TurnID       { return t.id }
func (t *fakeTurn) Input() []core.Message { return t.input }
func (t *fakeTurn) SetResult(v any)       { t.result = v }

func (t *fakeTurn) History(_ context.Context, after int64) iter.Seq2[core.Event, error] {
	events, _ := t.th.Events(context.Background())
	return func(yield func(core.Event, error) bool) {
		for _, e := range events[after:] {
			if !yield(e, nil) {
				return
			}
		}
	}
}

func (t *fakeTurn) emit(key, typ, id string, data any) {
	raw, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	t.th.append(core.Event{Turn: t.id, StepKey: key, Type: typ, ID: id, Data: raw})
}

func (t *fakeTurn) Ask(ctx context.Context, key string, q runtime.Question) (runtime.Answer, error) {
	t.emit(key, "question", "", map[string]any{"key": key, "question": q})
	if t.th.answer == nil {
		<-ctx.Done()
		return runtime.Answer{}, context.Cause(ctx)
	}
	a, err := t.th.answer(q)
	if err == nil {
		t.emit(key, "answer", "", map[string]any{"key": key, "answer": a.Data})
	}
	return a, err
}

func (t *fakeTurn) step(ctx context.Context, key string, fn func(step) error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	s := &fakeStep{t: t, key: key}
	if err := fn(s); err != nil {
		return err
	}
	if errors.Is(context.Cause(ctx), core.ErrLeaseLost) {
		return core.ErrLeaseLost
	}
	if t.th.refuse != nil {
		if err := t.th.refuse(key); err != nil {
			return err
		}
	}
	for _, e := range s.events {
		if strings.Contains(string(e.Data), `\u0000`) {
			return core.ErrInvalid
		}
	}
	for _, e := range s.events {
		t.th.append(e)
	}
	t.th.mu.Lock()
	defer t.th.mu.Unlock()
	for k, v := range s.refs {
		t.th.refs[k] = runtime.Ref{Value: v, Seq: int64(len(t.th.events))}
	}
	return nil
}

type fakeStep struct {
	t      *fakeTurn
	key    string
	events []core.Event
	refs   map[string]string
	offset int
}

func (s *fakeStep) Emit(typ, id string, data any) {
	raw, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	s.events = append(s.events, core.Event{Turn: s.t.id, StepKey: s.key, Type: typ, ID: id, Data: raw})
}

func (s *fakeStep) SetRef(key, value string) {
	if s.refs == nil {
		s.refs = make(map[string]string)
	}
	s.refs[key] = value
}

func (s *fakeStep) Text(chunk string) {
	s.t.emit(s.key, "step.text", "", map[string]any{"offset": s.offset, "text": chunk})
	s.offset += len(chunk)
}

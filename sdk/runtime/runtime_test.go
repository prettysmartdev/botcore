package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// agent is a runtime that counts its instances.
type agent struct {
	run     func(ctx context.Context, t runtime.Turn) error
	openErr error
	open    func(ctx context.Context) error
	// forgetful: it can't replay.
	forgetful bool

	mu             sync.Mutex
	threads        []runtime.Thread
	opened, closed atomic.Int32
}

func (a *agent) Name() string    { return "agent" }
func (a *agent) Version() string { return "v7" }
func (a *agent) Capabilities() runtime.Capabilities {
	return runtime.Capabilities{Replay: !a.forgetful, Park: true}
}
func (a *agent) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	if a.open != nil {
		if err := a.open(ctx); err != nil {
			return nil, err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.threads = append(a.threads, th)
	if a.openErr != nil {
		return nil, a.openErr
	}
	a.opened.Add(1)
	return &session{a}, nil
}

type session struct{ a *agent }

func (s *session) RunTurn(ctx context.Context, t runtime.Turn) error { return s.a.run(ctx, t) }
func (s *session) Close() error                                      { s.a.closed.Add(1); return nil }

func assignment(turn core.TurnID, ttl time.Duration) wire.Assignment {
	return wire.Assignment{
		Lease: wire.Lease{Thread: "th", Epoch: 4, RunnerID: "r1"},
		TTL:   ttl,
		Thread: wire.ThreadInfo{
			ID: "th", Scope: core.Scope{"acme"}, Runtime: "agent", LastSeq: 9,
			Refs: map[string]wire.Ref{"box": {Value: "b1", Seq: 5}},
		},
		Turn: wire.TurnInfo{ID: turn, Input: []core.Message{{Role: "user", Text: "hi"}}},
	}
}

const longTTL = time.Minute

// start runs a runner until the test ends or stop is called. stop waits for it.
// It keeps no thread between turns, unless change says otherwise.
func start(t *testing.T, s *wiretest.Server, a runtime.Runtime, change ...func(*runtime.Config)) (stop func()) {
	cfg := runtime.Config{
		URL: s.URL, Token: "secret", RunnerID: "r1", Runtimes: []runtime.Runtime{a}, MaxThreads: 3,
		IdleTimeout: -1, Logger: slog.New(slog.DiscardHandler),
	}
	if s.URL == "" {
		cfg.Handler = s.Handler
	}
	for _, fn := range change {
		fn(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx, cfg)
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(time.Minute):
			t.Error("Run didn't stop")
		}
	})
	t.Cleanup(stop)
	return stop
}

// bubble runs fn on a clock of its own, which goes on only when nothing else can. So
// a lease can't end because the machine is slow. The Server must be InMemory.
func bubble(t *testing.T, fn func(t *testing.T)) {
	synctest.Test(t, func(t *testing.T) {
		// After the runner has stopped, until the idle connections are closed.
		t.Cleanup(func() { time.Sleep(5 * time.Minute) })
		fn(t)
	})
}

// beforeSelfStop checks that what has just happened to a lease of longTTL was the
// doing of a heartbeat, and not of the runner itself, which stops at two thirds.
func beforeSelfStop(t *testing.T, begun time.Time) {
	t.Helper()
	if d := time.Since(begun); d >= longTTL/2 {
		t.Errorf("it took %v, so the runner stopped by itself", d)
	}
}

// runTurn runs fn as one turn and waits until the instance is closed.
func runTurn(t *testing.T, hooks wiretest.Hooks, fn func(ctx context.Context, t runtime.Turn) error) *wiretest.Server {
	t.Helper()
	s := wiretest.New(t, hooks)
	a := &agent{run: fn}
	stop := start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	stop()
	if a.opened.Load() != 1 || a.closed.Load() != 1 {
		t.Errorf("opened %d and closed %d instances", a.opened.Load(), a.closed.Load())
	}
	return s
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %+v\nwant %+v", what, got, want)
	}
}

func wantDone(t *testing.T, s *wiretest.Server) {
	t.Helper()
	equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnDone}})
}

func TestAssignmentReachesTheRuntime(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	a := &agent{run: func(_ context.Context, tn runtime.Turn) error {
		if tn.ID() != "turn" || len(tn.Input()) != 1 || tn.Input()[0].Text != "hi" {
			return fmt.Errorf("turn %q with input %v", tn.ID(), tn.Input())
		}
		tn.SetResult(map[string]int{"n": 1})
		return nil
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })

	equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnDone, Result: json.RawMessage(`{"n":1}`)}})
	equal(t, "thread", a.threads, []runtime.Thread{{
		ID: "th", Scope: core.Scope{"acme"}, LastSeq: 9, Epoch: 4, LeaseTTL: longTTL,
		Refs: map[string]runtime.Ref{"box": {Value: "b1", Seq: 5}},
	}})
	equal(t, "hello", s.Hellos(), []wire.Hello{{
		RunnerID: "r1", MaxTurns: 3,
		Runtimes: []wire.RuntimeInfo{{Name: "agent", Version: "v7", Replay: true, Park: true}},
	}})
}

func TestStepRunsAndCommits(t *testing.T) {
	s := runTurn(t, wiretest.Hooks{}, func(ctx context.Context, tn runtime.Turn) error {
		calls := 0
		for range 2 { // the second time, the stored result comes back
			got, err := tn.Step(ctx, "s1", runtime.Idempotent, func(_ context.Context, s *runtime.Step) (any, error) {
				calls++
				if s.Attempt() != 1 || s.IdempotencyKey() != "turn/s1" {
					t.Errorf("attempt %d, key %q", s.Attempt(), s.IdempotencyKey())
				}
				s.Emit("note", "m1", map[string]string{"a": "b"})
				s.SetRef("box", "b2")
				s.Send("mail", "welcome", 7)
				s.Text("héllo ")
				s.Text("wörld")
				return []int{1, 2}, nil
			})
			if err != nil || string(got) != "[1,2]" {
				t.Errorf("got %s, %v", got, err)
			}
		}
		if calls != 1 {
			t.Errorf("the step ran %d times", calls)
		}
		return nil
	})
	equal(t, "commits", s.Commits(), []wire.Commit{{
		Turn: "turn", Key: "s1", Result: wire.Result{Value: json.RawMessage("[1,2]")},
		Events: []wire.NewEvent{{Type: "note", ID: "m1", Data: json.RawMessage(`{"a":"b"}`)}},
		Refs:   map[string]string{"box": "b2"},
		Outbox: []wire.Job{{Queue: "mail", Kind: "welcome", Data: json.RawMessage("7")}},
	}})
	equal(t, "texts", s.Texts(), []wiretest.Text{{Key: "s1", Text: "héllo wörld"}})
	equal(t, "effect", s.Begins()[0].Effect, wire.Idempotent)
	equal(t, "lease", s.Leases()[0], wire.Lease{Thread: "th", Epoch: 4, RunnerID: "r1"})
	wantDone(t, s)
}

// A turn's jobs go with its end if that is a good one. A job that can't be
// encoded fails what it was added to.
func TestJobs(t *testing.T) {
	bad := func(_ context.Context, s *runtime.Step) (any, error) { s.Send("mail", "", func() {}); return nil, nil }
	for _, tc := range []struct {
		name, err string
		run       func(ctx context.Context, tn runtime.Turn) error
	}{
		{"done", "", func(context.Context, runtime.Turn) error { return nil }},
		{"failed", "no", func(context.Context, runtime.Turn) error { return errors.New("no") }},
		{"bad job", `queue "log"`, func(_ context.Context, tn runtime.Turn) error { tn.Send("log", "", func() {}); return nil }},
		{"bad job in a step", `queue "mail"`, func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "s", runtime.Pure, bad)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := runTurn(t, wiretest.Hooks{}, func(ctx context.Context, tn runtime.Turn) error {
				tn.Send("mail", "bye", map[string]int{"n": 1})
				tn.Send("log", "", nil)
				return tc.run(ctx, tn)
			})
			end := s.Ends()[0]
			if tc.err != "" {
				if end.Status != wire.TurnFailed || !strings.Contains(end.Error, tc.err) || end.Outbox != nil {
					t.Errorf("the turn ended with %+v; want a failure with %q and no jobs", end, tc.err)
				}
				return
			}
			equal(t, "end", end, wire.End{Turn: "turn", Status: wire.TurnDone, Outbox: []wire.Job{
				{Queue: "mail", Kind: "bye", Data: json.RawMessage(`{"n":1}`)}, {Queue: "log", Data: json.RawMessage("null")}}})
		})
	}
}

func TestTextIsSentWhileTheStepRuns(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	s.FailNext("StreamText", wiretest.ErrPlain) // sent again from the same place
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "s1", runtime.Pure, func(_ context.Context, st *runtime.Step) (any, error) {
			st.Text("caf\xc3") // half of é
			wiretest.Wait(t, "the first text", func() bool { return len(s.Texts()) == 1 })
			st.Text("\xa9 \xff!")
			return nil, nil
		})
		return err
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	// The step may end before the answer to the first piece arrives. Then it is
	// sent once more, with what came since.
	whole := "café \uFFFD!"
	last := s.Texts()[len(s.Texts())-1]
	equal(t, "the first piece", s.Texts()[0], wiretest.Text{Key: "s1", Text: "caf"})
	equal(t, "the last piece", last, wiretest.Text{Key: "s1", Offset: last.Offset, Text: whole[last.Offset:]})
	if last.Offset != 0 && last.Offset != 3 {
		t.Errorf("the last piece starts at %d", last.Offset)
	}
	wantDone(t, s)
}

// Live readers get text at once and without repeats. It is stored all the
// same, whether they get it or not.
func TestEarlyText(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "s1", runtime.Pure, func(_ context.Context, st *runtime.Step) (any, error) {
			for i, chunk := range []string{"caf\xc3", "\xa9 ", "for two"} {
				st.Text(chunk)
				wiretest.Wait(t, "early text", func() bool { return len(s.Early()) == i+1 })
			}
			return nil, nil
		})
		return err
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	var all strings.Builder
	for _, p := range s.Early() {
		equal(t, "offset", p.Offset, int64(all.Len()))
		all.WriteString(p.Text)
	}
	equal(t, "early text", all.String(), "café for two")
	var stored strings.Builder
	for _, p := range s.Texts() {
		equal(t, "offset", p.Offset, int64(stored.Len()))
		stored.WriteString(p.Text)
	}
	equal(t, "stored text", stored.String(), "café for two")
	wantDone(t, s)
}

// botcore learns that a step runs again, because the text of the first run
// doesn't count then.
func TestStepRunsAgainInOneTurn(t *testing.T) {
	s := runTurn(t, wiretest.Hooks{}, func(ctx context.Context, tn runtime.Turn) error {
		for i := range 2 {
			_, err := tn.Step(ctx, "s1", runtime.Pure, func(_ context.Context, st *runtime.Step) (any, error) {
				if i == 0 {
					return nil, errors.New("try again")
				}
				return 1, nil
			})
			if (err != nil) != (i == 0) {
				t.Errorf("run %d: %v", i, err)
			}
		}
		return nil
	})
	equal(t, "reruns", []bool{s.Begins()[0].Rerun, s.Begins()[1].Rerun}, []bool{false, true})
	wantDone(t, s)
}

func TestStepOutcomes(t *testing.T) {
	never := func(context.Context, *runtime.Step) (any, error) {
		t.Error("the step ran")
		return nil, nil
	}
	hooks := wiretest.Hooks{Begin: func(b wire.Begin) (wire.Outcome, error) {
		switch b.Key {
		case "stored":
			return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: json.RawMessage(`"x"`)}}, nil
		case "failed":
			return wire.Outcome{Decision: wire.Done, Result: wire.Result{Failed: true, Error: "boom"}}, nil
		case "unknown":
			return wire.Outcome{Decision: wire.Unknown}, nil
		case "refused":
			return wire.Outcome{}, core.ErrInvalid
		}
		return wire.Outcome{}, nil // an outcome from the future
	}}
	s := runTurn(t, hooks, func(ctx context.Context, tn runtime.Turn) error {
		if got, err := tn.Step(ctx, "stored", runtime.Once, never); err != nil || string(got) != `"x"` {
			t.Errorf("stored: got %s, %v", got, err)
		}
		_, err := tn.Step(ctx, "failed", runtime.Once, never)
		if se := new(runtime.StepError); !errors.As(err, &se) || *se != (runtime.StepError{Key: "failed", Message: "boom"}) {
			t.Errorf("failed: got %v", err)
		}
		if _, err := tn.Step(ctx, "unknown", runtime.Once, never); !errors.Is(err, core.ErrOutcomeUnknown) {
			t.Errorf("unknown: got %v", err)
		}
		if _, err := tn.Step(ctx, "refused", runtime.Once, never); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("refused: got %v", err)
		}
		if _, err := tn.Step(ctx, "future", runtime.Once, never); !errors.Is(err, core.ErrInternal) {
			t.Errorf("future: got %v", err)
		}
		return nil
	})
	wantDone(t, s)
}

func TestOnceFailureIsStoredAndReplayed(t *testing.T) {
	s := runTurn(t, wiretest.Hooks{}, func(ctx context.Context, tn runtime.Turn) error {
		calls := 0
		var messages []string
		for range 2 {
			_, err := tn.Step(ctx, "pay", runtime.Once, func(_ context.Context, s *runtime.Step) (any, error) {
				calls++
				s.Emit("paid", "", nil)
				return nil, errors.New("card refused")
			})
			var se *runtime.StepError
			if !errors.As(err, &se) {
				t.Fatalf("got %v", err)
			}
			messages = append(messages, err.Error())
		}
		if calls != 1 || messages[0] != messages[1] {
			t.Errorf("%d calls, errors %q", calls, messages)
		}
		return nil
	})
	equal(t, "commits", s.Commits(), []wire.Commit{{Turn: "turn", Key: "pay", Result: wire.Result{Failed: true, Error: "card refused"}}})
	wantDone(t, s)
}

// The work of a step is done when botcore refuses to store what came of it. A
// Once step then stores that, instead of leaving its outcome unknown.
func TestRefusedResult(t *testing.T) {
	refuse := wiretest.Hooks{Commit: func(c wire.Commit) error {
		if !c.Result.Failed {
			return &core.Error{Code: core.CodeInvalid, Message: "a zero byte"}
		}
		return nil
	}}
	s := runTurn(t, refuse, func(ctx context.Context, tn runtime.Turn) error {
		step := func(e runtime.Effect) error {
			_, err := tn.Step(ctx, fmt.Sprint("s", e), e, func(_ context.Context, s *runtime.Step) (any, error) {
				s.Send("mail", "", 1)
				return "a\x00b", nil
			})
			return err
		}
		if err := step(runtime.Idempotent); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("an idempotent step: %v", err)
		}
		for range 2 {
			var se *runtime.StepError
			if err := step(runtime.Once); !errors.As(err, &se) || !strings.Contains(se.Message, "the work was done") {
				t.Errorf("a once step: %v", err)
			}
		}
		return nil
	})
	if c := s.Commits(); len(c) != 1 || !strings.HasSuffix(c[0].Result.Error, "a zero byte") || c[0].Outbox != nil {
		t.Errorf("commits %+v; want one failure without jobs", c)
	}
	wantDone(t, s)
}

func TestOtherFailuresAreNotStored(t *testing.T) {
	boom := errors.New("boom")
	s := runTurn(t, wiretest.Hooks{}, func(ctx context.Context, tn runtime.Turn) error {
		for _, e := range []runtime.Effect{runtime.Pure, runtime.Idempotent} {
			if _, err := tn.Step(ctx, "s", e, func(context.Context, *runtime.Step) (any, error) { return nil, boom }); !errors.Is(err, boom) {
				t.Errorf("got %v", err)
			}
		}
		if _, err := tn.Step(ctx, "bad event", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
			s.Emit("x", "", make(chan int))
			return nil, nil
		}); err == nil {
			t.Error("an event that can't be encoded was dropped silently")
		}
		return nil
	})
	if len(s.Commits()) != 0 {
		t.Errorf("commits: %v", s.Commits())
	}
	wantDone(t, s)
}

// botcore answers "run" again under the same lease, because the first answer
// may have been lost. That must not run a Once step twice.
func TestOnceStepNeverRunsTwiceInATurn(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{Commit: func(wire.Commit) error { return core.ErrInternal }})
		a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			// Both times the work was done and nobody knows what is stored.
			for key, own := range map[string]error{"pay": nil, "break": errors.New("card declined")} {
				calls := 0
				for range 2 {
					_, err := tn.Step(ctx, key, runtime.Once, func(context.Context, *runtime.Step) (any, error) { calls++; return 1, own })
					if !errors.Is(err, core.ErrOutcomeUnknown) || calls != 1 {
						t.Errorf("%s: got %v after %d calls", key, err, calls)
					}
				}
			}
			return nil
		}}
		start(t, s, a)
		s.Assign(assignment("turn", longTTL))
		time.Sleep(5 * time.Minute) // botcore gets a minute for each, to recover
		wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
		wantDone(t, s)
	})
}

func TestAskParks(t *testing.T) {
	hooks := wiretest.Hooks{Begin: func(wire.Begin) (wire.Outcome, error) { return wire.Outcome{Decision: wire.Parked}, nil }}
	s := runTurn(t, hooks, func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Ask(ctx, "ok?", runtime.Question{Text: "Deploy?", Data: json.RawMessage(`{"n":1}`)})
		if !errors.Is(err, core.ErrParked) || !errors.Is(context.Cause(ctx), core.ErrParked) {
			t.Errorf("got %v, cause %v", err, context.Cause(ctx))
		}
		return fmt.Errorf("asking: %w", err)
	})
	equal(t, "begins", s.Begins(), []wire.Begin{{Turn: "turn", Key: "ok?", Ask: json.RawMessage(`{"text":"Deploy?","data":{"n":1}}`)}})
	if len(s.Ends()) != 0 {
		t.Errorf("a parked turn was ended: %v", s.Ends())
	}
}

func TestAskWaits(t *testing.T) {
	var n atomic.Int32
	hooks := wiretest.Hooks{Begin: func(wire.Begin) (wire.Outcome, error) {
		if n.Add(1) < 3 {
			return wire.Outcome{Decision: wire.Wait, RetryAfter: 5 * time.Millisecond}, nil
		}
		return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: json.RawMessage(`{"yes":true}`)}}, nil
	}}
	s := runTurn(t, hooks, func(ctx context.Context, tn runtime.Turn) error {
		a, err := tn.Ask(ctx, "ok?", runtime.Question{Text: "Deploy?"})
		var v struct{ Yes bool }
		if err != nil || a.Decode(&v) != nil || !v.Yes {
			t.Errorf("got %s, %v", a.Data, err)
		}
		return nil
	})
	equal(t, "begins", len(s.Begins()), 3)
	wantDone(t, s)
}

func TestSpawnAndJoin(t *testing.T) {
	hooks := wiretest.Hooks{Begin: func(b wire.Begin) (wire.Outcome, error) {
		value := `{"thread_id":"c1"}`
		if b.Join != nil {
			value = `[{"thread_id":"c1","status":"done","result":{"n":1}},` +
				`{"thread_id":"c2","status":"failed","error":"boom"},{"thread_id":"c3","status":"cancelled","result":null}]`
		}
		return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: json.RawMessage(value)}}, nil
	}}
	s := runTurn(t, hooks, func(ctx context.Context, tn runtime.Turn) error {
		id, err := tn.Spawn(ctx, "child", runtime.Child{Runtime: "other", Input: "go", Refs: map[string]string{"a": "b"}})
		if err != nil || id != "c1" {
			t.Errorf("spawn: got %q, %v", id, err)
		}
		got, err := tn.Join(ctx, "c1", "c2", "c3")
		if err != nil || len(got) != 3 {
			t.Fatalf("join: got %v, %v", got, err)
		}
		if got[0].Thread != "c1" || string(got[0].Result) != `{"n":1}` || got[0].Err != nil {
			t.Errorf("first child: %+v", got[0])
		}
		if got[1].Err == nil || !strings.Contains(got[1].Err.Error(), "boom") {
			t.Errorf("second child: %+v", got[1])
		}
		if !errors.Is(got[2].Err, core.ErrCancelled) {
			t.Errorf("third child: %+v", got[2])
		}
		_, _ = tn.Join(ctx, "c1", "c2", "c3")
		_, _ = tn.Join(ctx, "c3", "c2", "c1")
		return nil
	})
	b := s.Begins()
	equal(t, "spawn", b[0], wire.Begin{Turn: "turn", Key: "child", Spawn: &wire.Spawn{
		Runtime: "other", Input: []core.Message{{Role: "user", Text: "go"}}, Refs: map[string]string{"a": "b"},
	}})
	equal(t, "join", b[1].Join, []core.ThreadID{"c1", "c2", "c3"})
	if !strings.HasPrefix(b[1].Key, "join/") || b[1].Key != b[2].Key || b[1].Key == b[3].Key {
		t.Errorf("join keys %q, %q, %q", b[1].Key, b[2].Key, b[3].Key)
	}
	wantDone(t, s)
}

func TestHistoryReadsAllPages(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	var events []core.Event
	for i := range 5 {
		events = append(events, core.Event{Thread: "th", Seq: int64(i + 1), Type: "x"})
	}
	s.SetEvents(events)
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		var got []int64
		for e, err := range tn.History(ctx, 1) {
			if err != nil {
				return err
			}
			got = append(got, e.Seq)
		}
		equal(t, "events", got, []int64{2, 3, 4, 5})
		for range tn.History(ctx, 0) {
			break
		}
		for _, l := range s.Reads() {
			equal(t, "the lease of a read", l, wire.Lease{Thread: "th", Epoch: 4, RunnerID: "r1"})
		}
		s.FailNext("ListEvents", core.ErrDenied)
		for _, err := range tn.History(ctx, 0) {
			if !errors.Is(err, core.ErrDenied) {
				t.Errorf("got %v", err)
			}
		}
		return nil
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	wantDone(t, s)
}

// A read is refused like a write once the thread has another owner, and the turn
// ends the same way.
func TestLeaseLostOnHistory(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	s.FailNext("ListEvents", core.ErrLeaseLost)
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		for _, err := range tn.History(ctx, 0) {
			if !errors.Is(err, core.ErrLeaseLost) {
				t.Errorf("got %v", err)
			}
		}
		<-ctx.Done()
		if !errors.Is(context.Cause(ctx), core.ErrLeaseLost) {
			t.Errorf("cause %v", context.Cause(ctx))
		}
		return nil
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	if n := len(s.Ends()); n != 0 {
		t.Errorf("the turn was ended %d times", n)
	}
}

func TestLeaseLostOnCommit(t *testing.T) {
	hooks := wiretest.Hooks{Commit: func(wire.Commit) error { return core.ErrLeaseLost }}
	s := runTurn(t, hooks, func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "s", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		if !errors.Is(err, core.ErrLeaseLost) {
			t.Errorf("got %v", err)
		}
		<-ctx.Done()
		if !errors.Is(context.Cause(ctx), core.ErrLeaseLost) {
			t.Errorf("cause %v", context.Cause(ctx))
		}
		return nil // even so, nothing is reported
	})
	if len(s.Ends()) != 0 {
		t.Errorf("ends: %v", s.Ends())
	}
}

// untilStopped is a turn that runs until its context ends, and reports why.
func untilStopped(cause chan<- error) func(context.Context, runtime.Turn) error {
	return func(ctx context.Context, _ runtime.Turn) error {
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	}
}

func receive(t *testing.T, cause <-chan error) error {
	t.Helper()
	select {
	case err := <-cause:
		return err
	case <-time.After(time.Minute):
		t.Fatal("the turn wasn't stopped")
		return nil
	}
}

func TestHeartbeatSaysLost(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
			return []wire.LeaseState{{Thread: l[0].Thread, Lost: true}}, nil
		}})
		cause := make(chan error, 1)
		a := &agent{run: untilStopped(cause)}
		start(t, s, a)
		s.Assign(assignment("turn", longTTL))
		begun := time.Now()
		if err := receive(t, cause); !errors.Is(err, core.ErrLeaseLost) {
			t.Errorf("cause %v", err)
		}
		beforeSelfStop(t, begun)
		wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
		if len(s.Ends()) != 0 {
			t.Errorf("ends: %v", s.Ends())
		}
	})
}

func TestCancel(t *testing.T) {
	wantCancelled := func(t *testing.T, s *wiretest.Server, a *agent, cause <-chan error) {
		if err := receive(t, cause); !errors.Is(err, core.ErrCancelled) {
			t.Errorf("cause %v", err)
		}
		wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
		equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnCancelled}})
	}
	t.Run("by heartbeat", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			s := wiretest.InMemory(wiretest.Hooks{Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
				return []wire.LeaseState{{Thread: l[0].Thread, Cancelled: "turn"}}, nil
			}})
			cause := make(chan error, 1)
			a := &agent{run: untilStopped(cause)}
			start(t, s, a)
			s.Assign(assignment("turn", longTTL))
			wantCancelled(t, s, a, cause)
		})
	})
	t.Run("by notice", func(t *testing.T) {
		s := wiretest.New(t, wiretest.Hooks{})
		cause := make(chan error, 1)
		running := make(chan struct{})
		a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			close(running)
			return untilStopped(cause)(ctx, tn)
		}}
		start(t, s, a)
		s.Assign(assignment("turn", longTTL))
		<-running
		s.Cancel("th", "an earlier turn")
		s.Cancel("another thread", "turn")
		s.Cancel("th", "turn")
		wantCancelled(t, s, a, cause)
	})
}

// A cancel doesn't throw away work that was finished, and doesn't record work
// that was cut short as failed.
func TestStepsAroundACancel(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		var wg sync.WaitGroup
		var begun sync.WaitGroup
		begun.Add(2)
		wg.Go(func() {
			_, err := tn.Step(ctx, "finished", runtime.Once, func(ctx context.Context, _ *runtime.Step) (any, error) {
				begun.Done()
				<-ctx.Done()
				return "paid", nil
			})
			if err != nil {
				t.Errorf("finished: %v", err)
			}
		})
		wg.Go(func() {
			_, err := tn.Step(ctx, "cut short", runtime.Once, func(ctx context.Context, _ *runtime.Step) (any, error) {
				begun.Done()
				<-ctx.Done()
				return nil, ctx.Err()
			})
			if !errors.Is(err, core.ErrCancelled) {
				t.Errorf("cut short: %v", err)
			}
		})
		begun.Wait()
		s.Cancel("th", "turn")
		wg.Wait()
		return ctx.Err()
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	equal(t, "commits", s.Commits(), []wire.Commit{{Turn: "turn", Key: "finished", Result: wire.Result{Value: json.RawMessage(`"paid"`)}}})
	equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnCancelled}})
}

func TestHeartbeatsKeepTheLease(t *testing.T) {
	bubble(t, func(t *testing.T) {
		const ttl = 15 * time.Second
		s := wiretest.InMemory(wiretest.Hooks{})
		a := &agent{run: func(ctx context.Context, _ runtime.Turn) error {
			return wire.Sleep(ctx, 3*ttl)
		}}
		start(t, s, a)
		s.Assign(assignment("turn", ttl))
		wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
		wantDone(t, s)
	})
}

func TestSelfStop(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{Heartbeat: func([]wire.Lease) ([]wire.LeaseState, error) {
			return nil, wiretest.ErrUnreachable
		}})
		cause := make(chan error, 1)
		var begun time.Time
		a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			begun = time.Now()
			err := untilStopped(cause)(ctx, tn)
			if d := time.Since(begun); d < longTTL/2 || d >= longTTL {
				t.Errorf("stopped after %v of a lease of %v", d, longTTL)
			}
			return err
		}}
		start(t, s, a)
		s.Assign(assignment("turn", longTTL))
		if err := receive(t, cause); !errors.Is(err, core.ErrLeaseLost) {
			t.Errorf("cause %v", err)
		}
		wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
		if len(s.Ends()) != 0 {
			t.Errorf("ends: %v", s.Ends())
		}
	})
}

// A call that gives up without an answer of botcore's is no failure of the turn,
// whatever the runtime makes of it. The runner gives the thread back without a pause,
// once the instance is closed, and the attempt counts.
func TestUnansweredCallIsNoFailure(t *testing.T) {
	step := func(tn runtime.Turn, ctx context.Context, e runtime.Effect, text string) error {
		_, err := tn.Step(ctx, "work", e, func(_ context.Context, s *runtime.Step) (any, error) {
			s.Text(text)
			return 1, nil
		})
		return err
	}
	for _, tc := range []struct {
		name, method string
		call         func(ctx context.Context, tn runtime.Turn) error
	}{
		{"beginning a step", "BeginStep", func(ctx context.Context, tn runtime.Turn) error { return step(tn, ctx, runtime.Pure, "") }},
		{"storing a step", "CommitStep", func(ctx context.Context, tn runtime.Turn) error { return step(tn, ctx, runtime.Pure, "") }},
		{"storing text", "StreamText", func(ctx context.Context, tn runtime.Turn) error { return step(tn, ctx, runtime.Idempotent, "hello") }},
		{"asking", "BeginStep", func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Ask(ctx, "q", runtime.Question{Text: "Go on?"})
			return err
		}},
		{"reading the history", "ListEvents", func(ctx context.Context, tn runtime.Turn) error {
			for _, err := range tn.History(ctx, 0) {
				return err
			}
			return nil
		}},
	} {
		for how, outage := range map[string]struct {
			failure error
			as      func(error) error // what the runtime makes of the error
		}{
			"unreachable":                {wiretest.ErrUnreachable, func(err error) error { return err }},
			"unavailable, its own error": {core.ErrUnavailable, func(error) error { return errors.New("the agent gave up") }},
		} {
			t.Run(tc.name+", "+how, func(t *testing.T) {
				bubble(t, func(t *testing.T) {
					s := wiretest.InMemory(wiretest.Hooks{})
					a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
						err := tc.call(ctx, tn)
						if err == nil || ctx.Err() != nil {
							t.Errorf("the call returned %v, and the turn was stopped with %v; want an error and no stop", err, context.Cause(ctx))
						}
						return outage.as(err)
					}}
					start(t, s, a, warm)
					s.FailNext(tc.method, slices.Repeat([]error{outage.failure}, 1000)...)
					s.Assign(assignment("turn", longTTL))
					wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
					wiretest.Wait(t, "the thread to be given back", func() bool { return len(s.Saves()) == 1 })
					wantDropped(t, s)
					beats := s.Calls("Heartbeat")
					time.Sleep(longTTL)
					if n := s.Calls("Heartbeat"); beats == 0 || n != beats {
						t.Errorf("%d heartbeats before the turn was dropped and %d after, want some and none", beats, n-beats)
					}
				})
			})
		}
	}
}

// wantDropped checks that botcore got a thread back whose turn has to run again, and
// that the attempt counts.
func wantDropped(t *testing.T, s *wiretest.Server) {
	t.Helper()
	if len(s.Ends()) != 0 {
		t.Errorf("ends %+v, want none", s.Ends())
	}
	equal(t, "saves", s.Saves(), []wire.Save{{Release: true}})
}

// Failures of calls that say nothing against the turn's own.
func TestAnsweredCallsAndFailures(t *testing.T) {
	failed := func(why string) []wire.End {
		return []wire.End{{Turn: "turn", Status: wire.TurnFailed, Error: why}}
	}
	step := func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "work", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		return err
	}
	unreachable := slices.Repeat([]error{wiretest.ErrUnreachable}, 1000)
	for _, tc := range []struct {
		name string
		fail []error
		run  func(ctx context.Context, tn runtime.Turn) error
		want []wire.End
	}{
		{"botcore refuses", []error{&core.Error{Code: core.CodeInvalid, Message: "the key is too long"}}, step, failed("the key is too long")},
		{"botcore fails", []error{&core.Error{Code: core.CodeInternal, Message: "a bug"}}, step, failed("a bug")},
		{"a tenant limit", []error{&core.Error{Code: core.CodeBusy, Message: "too much"}}, step, failed("too much")},
		{"an outage that is over in time", slices.Repeat([]error{wiretest.ErrUnreachable}, 10), func(ctx context.Context, tn runtime.Turn) error {
			return errors.Join(step(ctx, tn), errors.New("a bug of its own"))
		}, failed("a bug of its own")},
		{"the runtime did without", unreachable, func(ctx context.Context, tn runtime.Turn) error {
			_ = step(ctx, tn)
			return nil
		}, []wire.End{{Turn: "turn", Status: wire.TurnDone}}},
		{"the runtime cancels the call", unreachable, func(ctx context.Context, tn runtime.Turn) error {
			ctx, cancel := context.WithCancel(ctx)
			defer time.AfterFunc(5*time.Second, cancel).Stop()
			_ = step(ctx, tn)
			return errors.New("a bug of its own")
		}, failed("a bug of its own")},
		{"its time is up, but not in a call", nil, func(ctx context.Context, tn runtime.Turn) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := tn.Step(ctx, "work", runtime.Pure, func(ctx context.Context, _ *runtime.Step) (any, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			})
			return err
		}, failed("context deadline exceeded")},
		{"its time is up before the next call", nil, func(ctx context.Context, tn runtime.Turn) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if _, err := tn.Step(ctx, "long", runtime.Pure, func(context.Context, *runtime.Step) (any, error) {
				<-ctx.Done()
				return 1, nil
			}); err != nil {
				t.Errorf("the long step returned %v", err)
			}
			_, err := tn.Ask(ctx, "q", runtime.Question{Text: "Go on?"})
			for _, again := range tn.History(ctx, 0) {
				err = errors.Join(err, again)
			}
			return errors.Join(err, step(ctx, tn))
		}, failed("context deadline exceeded\ncontext deadline exceeded\ncontext deadline exceeded")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				s := wiretest.InMemory(wiretest.Hooks{})
				a := &agent{run: tc.run}
				start(t, s, a)
				s.FailNext("BeginStep", tc.fail...)
				s.Assign(assignment("turn", longTTL))
				wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
				equal(t, "ends", s.Ends(), tc.want)
			})
		})
	}
}

// A time limit of the runtime's own can end a call that botcore doesn't answer.
func TestTimeLimitInAnOutage(t *testing.T) {
	step := func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "work", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		return err
	}
	for name, tc := range map[string]struct {
		method string
		call   func(ctx context.Context, tn runtime.Turn) error
	}{
		"beginning a step": {"BeginStep", step},
		"with a reason of its own": {"BeginStep", func(ctx context.Context, tn runtime.Turn) error {
			ctx, cancel := context.WithTimeoutCause(ctx, time.Second, fmt.Errorf("too slow: %w", context.DeadlineExceeded))
			defer cancel()
			return step(ctx, tn)
		}},
		"passed on by a cancel": {"BeginStep", func(ctx context.Context, tn runtime.Turn) error {
			ctx, cancel := context.WithCancelCause(ctx)
			defer time.AfterFunc(time.Second, func() { cancel(fmt.Errorf("too slow: %w", context.DeadlineExceeded)) }).Stop()
			return step(ctx, tn)
		}},
		"reading the history": {"ListEvents", func(ctx context.Context, tn runtime.Turn) error {
			for _, err := range tn.History(ctx, 0) {
				return err
			}
			return nil
		}},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				s := wiretest.InMemory(wiretest.Hooks{})
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					err := tc.call(ctx, tn)
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("the call returned %v", err)
					}
					return errors.New("the agent gave up")
				}}
				start(t, s, a, warm)
				s.FailNext(tc.method, slices.Repeat([]error{wiretest.ErrUnreachable}, 1000)...)
				s.Assign(assignment("turn", longTTL))
				wiretest.Wait(t, "the thread to be given back", func() bool { return len(s.Saves()) == 1 })
				wantDropped(t, s)
			})
		})
	}
}

// botcore has said that there is no answer yet, so the time limit of the wait is the
// runtime's own, whatever becomes of the call that it ends.
func TestTimeLimitOfAWait(t *testing.T) {
	bubble(t, func(t *testing.T) {
		var s *wiretest.Server
		s = wiretest.InMemory(wiretest.Hooks{Begin: func(wire.Begin) (wire.Outcome, error) {
			s.FailNext("BeginStep", slices.Repeat([]error{wiretest.ErrUnreachable}, 1000)...)
			return wire.Outcome{Decision: wire.Wait, RetryAfter: time.Second}, nil
		}})
		start(t, s, &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := tn.Ask(ctx, "q", runtime.Question{Text: "Go on?"})
			return err
		}})
		s.Assign(assignment("turn", longTTL))
		wiretest.Wait(t, "the thread to be given up", func() bool { return len(s.Saves()) == 1 })
		if n := s.Calls("BeginStep"); n < 2 {
			t.Errorf("%d calls, so the limit ended none that came after the answer", n)
		}
		equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnFailed, Error: "context deadline exceeded"}})
	})
}

// Text that botcore gets with a later try leaves no doubt.
func TestTextThatArrivesLate(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{})
		a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "work", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
				s.Text("hello")
				return 1, wire.Sleep(ctx, 45*time.Second)
			})
			return errors.Join(err, errors.New("a bug of its own"))
		}}
		start(t, s, a)
		// More than fit into the time of one call.
		s.FailNext("StreamText", slices.Repeat([]error{wiretest.ErrUnreachable}, 30)...)
		s.Assign(assignment("turn", 15*time.Second))
		wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
		equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnFailed, Error: "a bug of its own"}})
	})
}

// A heartbeat that could not extend the lease is no loss: the next one comes
// soon enough. But the runner doesn't count on it either.
func TestLeaseNotRenewed(t *testing.T) {
	const ttl = 15 * time.Second
	run := func(t *testing.T, renewed func(beat int32) bool, run func(context.Context, runtime.Turn) error) *wiretest.Server {
		var beats atomic.Int32
		s := wiretest.InMemory(wiretest.Hooks{Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
			return []wire.LeaseState{{Thread: l[0].Thread, NotRenewed: !renewed(beats.Add(1))}}, nil
		}})
		start(t, s, &agent{run: run})
		s.Assign(assignment("turn", ttl))
		return s
	}
	t.Run("once in a while", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			s := run(t, func(beat int32) bool { return beat%2 == 0 }, func(ctx context.Context, _ runtime.Turn) error {
				select {
				case <-ctx.Done():
					return context.Cause(ctx)
				case <-time.After(3 * ttl):
					return nil
				}
			})
			wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
			wantDone(t, s)
		})
	})
	t.Run("never", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			cause := make(chan error, 1)
			run(t, func(int32) bool { return false }, untilStopped(cause))
			if err := receive(t, cause); !errors.Is(err, core.ErrLeaseLost) {
				t.Errorf("cause %v", err)
			}
		})
	})
}

func TestNextTurnUsesTheSameInstance(t *testing.T) {
	hooks := wiretest.Hooks{End: func(e wire.End) (*wire.Assignment, error) {
		if e.Turn == "t3" {
			return nil, nil
		}
		next := assignment(map[core.TurnID]core.TurnID{"t1": "t2", "t2": "t3"}[e.Turn], longTTL)
		return &next, nil
	}}
	s := wiretest.New(t, hooks)
	a := &agent{run: func(_ context.Context, tn runtime.Turn) error {
		if tn.ID() == "t2" {
			panic("oops")
		}
		return nil
	}}
	start(t, s, a)
	s.Assign(assignment("t1", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	equal(t, "ends", s.Ends(), []wire.End{
		{Turn: "t1", Status: wire.TurnDone},
		{Turn: "t2", Status: wire.TurnFailed, Error: "panic: oops"},
		{Turn: "t3", Status: wire.TurnDone},
	})
	equal(t, "instances", a.opened.Load(), int32(1))
}

func TestTurnFailures(t *testing.T) {
	run := func(t *testing.T, a *agent, as wire.Assignment, hooks wiretest.Hooks, ends int) *wiretest.Server {
		s := wiretest.New(t, hooks)
		start(t, s, a)
		s.Assign(as)
		wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == ends })
		return s
	}
	t.Run("error", func(t *testing.T) {
		a := &agent{run: func(context.Context, runtime.Turn) error { return errors.New("bad \xff bytes") }}
		s := run(t, a, assignment("turn", longTTL), wiretest.Hooks{}, 1)
		equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnFailed, Error: "bad \uFFFD bytes"}})
	})
	t.Run("open", func(t *testing.T) {
		a := &agent{openErr: errors.New("no box")}
		s := run(t, a, assignment("turn", longTTL), wiretest.Hooks{}, 1)
		equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnFailed, Error: "opening the instance: no box"}})
	})
	t.Run("unknown runtime", func(t *testing.T) {
		as := assignment("turn", longTTL)
		as.Thread.Runtime = "else"
		s := run(t, &agent{}, as, wiretest.Hooks{}, 0)
		// Another runner can have it. Nothing was started, so nothing is undone.
		wiretest.Wait(t, "the thread to be given back", func() bool { return len(s.Saves()) == 1 })
		equal(t, "saves", s.Saves(), []wire.Save{{Release: true}})
		equal(t, "accepts", len(s.Accepts()), 0)
	})
	t.Run("result refused", func(t *testing.T) {
		a := &agent{run: func(_ context.Context, tn runtime.Turn) error {
			tn.SetResult("big")
			tn.Send("mail", "", 1)
			return nil
		}}
		s := run(t, a, assignment("turn", longTTL), wiretest.Hooks{End: func(e wire.End) (*wire.Assignment, error) {
			if e.Status == wire.TurnDone {
				return nil, &core.Error{Code: core.CodeInvalid, Message: "too big"}
			}
			return nil, nil
		}}, 2)
		if e := s.Ends()[1]; e.Status != wire.TurnFailed || !strings.Contains(e.Error, "too big") || e.Result != nil || e.Outbox != nil {
			t.Errorf("end: %+v", e)
		}
	})
}

func TestStoppingTheRunner(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	cause := make(chan error, 1)
	running := make(chan struct{})
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		close(running)
		return untilStopped(cause)(ctx, tn)
	}}
	stop := start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	<-running
	stop() // returns only when Run has
	if a.closed.Load() != 1 {
		t.Error("the instance wasn't closed")
	}
	if len(s.Ends()) != 0 {
		t.Errorf("an unfinished turn was ended: %v", s.Ends())
	}
}

func TestReconnectKeepsTurnsRunning(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	running, finish := make(chan struct{}), make(chan struct{})
	a := &agent{run: func(ctx context.Context, _ runtime.Turn) error {
		close(running)
		<-finish
		return ctx.Err()
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	<-running
	s.FailNext("Work", wiretest.ErrUnreachable)
	s.DropStream()
	wiretest.Wait(t, "the second connection", func() bool { return len(s.Hellos()) == 2 })
	close(finish)
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	wantDone(t, s)
}

// The same text is in the test of the SDK for TypeScript.
var long, cut = strings.Repeat("é", 1000), strings.Repeat("é", 450) + "… (cut, it had 2000 bytes)"

func tooLong(text string) error {
	if len(text) > 1000 {
		return &core.Error{Code: core.CodeInvalid, Message: "too long"}
	}
	return nil
}

func TestLongErrorEndsTheTurnOnce(t *testing.T) {
	s := runTurn(t, wiretest.Hooks{End: func(e wire.End) (*wire.Assignment, error) { return nil, tooLong(e.Error) }},
		func(context.Context, runtime.Turn) error { return errors.New(long) })
	equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnFailed, Error: long}, {Turn: "turn", Status: wire.TurnFailed, Error: cut}})
}

func TestLongErrorOfAOnceStep(t *testing.T) {
	s := runTurn(t, wiretest.Hooks{Commit: func(c wire.Commit) error { return tooLong(c.Result.Error) }}, func(ctx context.Context, turn runtime.Turn) error {
		_, err := turn.Step(ctx, "pay", runtime.Once, func(context.Context, *runtime.Step) (any, error) { return nil, errors.New(long) })
		var failed *runtime.StepError
		if !errors.As(err, &failed) || failed.Message != cut {
			t.Errorf("got %v", err)
		}
		return nil
	})
	if c := s.Commits(); len(c) != 1 || !c[0].Result.Failed || c[0].Result.Error != cut {
		t.Errorf("stored %+v", c)
	}
	equal(t, "ends", s.Ends(), []wire.End{{Turn: "turn", Status: wire.TurnDone}})
}

func TestRunRefusals(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	rt := runtime.Custom("fn", runtime.Capabilities{}, func(context.Context, runtime.Turn) error { return nil })
	for _, cfg := range []runtime.Config{
		{Runtimes: []runtime.Runtime{rt}},
		{URL: "localhost:8080", Runtimes: []runtime.Runtime{rt}},
		{URL: s.URL},
		{URL: s.URL, Handler: s.Handler, Runtimes: []runtime.Runtime{rt}},
		{URL: s.URL, Runtimes: []runtime.Runtime{rt, rt}},
		{URL: s.URL, Runtimes: []runtime.Runtime{rt}, MaxThreads: -1},
		{URL: s.URL, Runtimes: []runtime.Runtime{rt}, PauseTimeout: -1},
		{URL: s.URL, Runtimes: []runtime.Runtime{rt}, FinishTimeout: -1},
	} {
		if err := runtime.Run(t.Context(), cfg); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("got %v", err)
		}
	}
	// The defaults are those for 0.
	stopped, stop := context.WithCancel(t.Context())
	stop()
	if err := runtime.Run(stopped, runtime.Config{URL: s.URL, Runtimes: []runtime.Runtime{rt}, MaxThreads: 0, IdleTimeout: 0, PauseTimeout: 0}); err != nil {
		t.Errorf("with the defaults: %v", err)
	}
	s.FailNext("Work", core.ErrDenied)
	err := runtime.Run(t.Context(), runtime.Config{URL: s.URL, Runtimes: []runtime.Runtime{rt}})
	if !errors.Is(err, core.ErrDenied) {
		t.Errorf("got %v", err)
	}
}

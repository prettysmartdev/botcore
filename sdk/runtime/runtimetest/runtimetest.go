// Package runtimetest lets the author of a runtime test it without a botcore or
// a database. It runs the real runner, runtime.Run, against a stand-in for
// botcore in the same process, with one thread for the test to work with:
//
//	th := runtimetest.Start(t, myRuntime, runtimetest.Config{})
//	turn := th.Submit("hello")
//	if end := th.Wait(turn); end.Status != "done" {
//		t.Fatalf("the turn %s: %s", end.Status, end.Error)
//	}
//
// The stand-in keeps a journal, a log and refs. It parks turns or makes them
// wait, hands steer input on, and lets a test stop or kill the runner and start
// another, which takes the thread over with a higher epoch. The old one's writes
// are refused from then on.
//
// It is a stand-in and not botcore's engine. It is meant to follow the engine's
// rules as far as one runtime and one thread can see them, but nothing proves
// that it does, so a runtime also needs a test against a real botcore. It
// differs in these ways:
//
//   - Nothing is stored, and there is one thread and one runner at a time. There
//     are no bots, limits on queues or trees, or tokens. Only a ref has a limit of its
//     size, so a result or an event that botcore refuses as too large passes here.
//   - Jobs go nowhere. Jobs returns what was stored.
//   - A spawned child doesn't run. The test says how it ended, with EndChild.
//   - A killed runner loses its lease at once instead of when it runs out, and
//     its instances are closed, which a real crash would not do.
//   - The order of events that have nothing to do with each other can differ.
//
// The methods of Thread fail the test if something doesn't happen within 10
// seconds. Call them from the test's own goroutine, as with t.Fatal.
package runtimetest

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// patience is how long anything may take before the test fails.
const patience = 10 * time.Second

// Config changes the defaults. The zero value is fine for most tests.
type Config struct {
	Scope core.Scope
	// Refs are what the thread starts with, as it would from a bot.
	Refs map[string]string
	// IdleTimeout and PauseTimeout are those of runtime.Config. With a negative
	// IdleTimeout, the instance is paused and closed after every turn.
	IdleTimeout, PauseTimeout time.Duration
	// AskLimit is how long a question may wait for its answer if the runtime
	// can't park. The default is 15 minutes.
	AskLimit time.Duration
	// Spawns are the runtimes that a turn may start children on besides its own,
	// as "botcore token create runner --spawn" lists them. Any other spawn is
	// refused with core.ErrDenied. Nil allows all, and an empty list only the
	// runtime itself. There are no bots here, so to allow a bot, list its name.
	Spawns []string
	// Logger is the runner's. By default it writes to the test's log.
	Logger *slog.Logger
}

// Thread is a thread on the stand-in, and the runner that works for it.
type Thread struct {
	t   testing.TB
	b   *botcore
	url string
	cfg Config

	started int
	running *running // nil if there is no runner
}

// running is a call of runtime.Run.
type running struct {
	id     string
	cancel context.CancelCauseFunc
	done   chan struct{}
}

// Turn statuses, as in End.
const (
	Done      = "done"
	Failed    = "failed"
	Cancelled = "cancelled"
)

// End is how a turn, or a child, ended.
type End struct {
	// Status is Done, Failed or Cancelled.
	Status string
	// Result is the JSON of what the turn passed to SetResult, or nil.
	Result json.RawMessage
	Error  string
}

// Question is a question that waits for its answer.
type Question struct {
	Key string
	runtime.Question
}

// Step is an entry in a turn's journal.
type Step struct {
	Key string
	// Kind is "step", "ask", "spawn", "join" or "steer".
	Kind string
	// Effect is set if Kind is "step".
	Effect runtime.Effect
	// State is "begun", "done", "failed" or "unknown".
	State string
	// Attempts is how often the step began, once per owner of the thread.
	Attempts int
	Result   json.RawMessage
	Error    string
}

// Child is a thread that a turn spawned.
type Child struct {
	ID   core.ThreadID
	Turn core.TurnID
	Key  string
	runtime.Child
}

// Job is a job that a step or a turn sent.
type Job struct {
	Turn core.TurnID
	// Step is the key of the step that sent it, or empty if the turn did.
	Step        string
	Queue, Kind string
	Data        json.RawMessage
}

// Start makes a thread for the runtime and starts a runner. Both end with the
// test.
func Start(t testing.TB, rt runtime.Runtime, cfg Config) *Thread {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	if cfg.AskLimit == 0 {
		cfg.AskLimit = 15 * time.Minute
	}
	b := newBotcore(rt.Name(), cfg)
	th := &Thread{t: t, b: b, url: wiretest.Serve(t, b), cfg: cfg}
	t.Cleanup(b.close)
	t.Cleanup(func() {
		if th.running != nil {
			th.Kill()
		}
	})
	th.StartRunner(rt)
	return th
}

// StartRunner starts another runner, after Stop or Kill. Give it a new value of
// the runtime to be sure that nothing survives in memory. It must have the same
// name. A turn that was running or parked goes on only if it also has the same
// version.
func (th *Thread) StartRunner(rt runtime.Runtime) {
	th.t.Helper()
	if th.running != nil {
		th.t.Fatal("runtimetest: there is a runner already; call Stop or Kill first")
	}
	if rt.Name() != th.b.runtime {
		th.t.Fatalf("runtimetest: the thread belongs to runtime %q, not %q", th.b.runtime, rt.Name())
	}
	th.started++
	ctx, cancel := context.WithCancelCause(context.Background())
	r := &running{id: "runner-" + strconv.Itoa(th.started), cancel: cancel, done: make(chan struct{})}
	th.running = r
	th.b.addRunner(r.id)
	go func() {
		defer close(r.done)
		err := runtime.Run(ctx, runtime.Config{
			URL: th.url, Token: "runtimetest", RunnerID: r.id, Runtimes: []runtime.Runtime{rt},
			IdleTimeout: th.cfg.IdleTimeout, PauseTimeout: th.cfg.PauseTimeout, Logger: th.cfg.Logger,
		})
		if err != nil {
			th.t.Errorf("runtimetest: runtime.Run returned %v", err)
		}
	}()
}

// Stop stops the runner as a deploy would: a running turn is told to stop, the
// instance is paused and closed, and the thread is given up with its refs.
func (th *Thread) Stop() {
	th.t.Helper()
	th.end(false, nil)
}

// Kill makes the runner lose the thread, as in a crash. Pause is not called.
// What the instance still tries to store is refused, and its contexts end. Kill
// returns when the instance is closed.
func (th *Thread) Kill() {
	th.t.Helper()
	th.end(true, wire.ErrCrashed)
}

func (th *Thread) end(kill bool, cause error) {
	th.t.Helper()
	r := th.running
	if r == nil {
		th.t.Fatal("runtimetest: there is no runner")
	}
	th.running = nil
	th.b.retire(r.id, kill)
	r.cancel(cause)
	limit := patience
	if !kill && th.cfg.PauseTimeout == 0 {
		limit += 30 * time.Second // the runner's default
	} else if !kill {
		limit += th.cfg.PauseTimeout
	}
	select {
	case <-r.done:
	case <-time.After(limit):
		th.t.Fatal("runtimetest: the runner didn't stop; does a method of the runtime go on after its context has ended?")
	}
}

// ID is the thread's id.
func (th *Thread) ID() core.ThreadID { return threadID }

// Submit sends a text as the user, for a new turn.
func (th *Thread) Submit(text string) core.TurnID {
	return th.SubmitMessages(core.Message{Role: "user", Text: text})
}

// SubmitMessages queues a new turn.
func (th *Thread) SubmitMessages(input ...core.Message) core.TurnID {
	return th.b.submit(input)
}

// Steer sends a text as the user to the running turn. If no turn is running, or
// the runtime can't steer, it becomes a new turn and steered is false.
func (th *Thread) Steer(text string) (turn core.TurnID, steered bool) {
	return th.b.steer([]core.Message{{Role: "user", Text: text}})
}

// Cancel cancels a turn. It does nothing if the turn has ended.
func (th *Thread) Cancel(turn core.TurnID) { th.b.cancel(turn) }

// Question waits until the turn has a question without an answer, and returns the
// first of them.
func (th *Thread) Question(turn core.TurnID) Question {
	th.t.Helper()
	var q Question
	th.await("a question from "+string(turn), func() bool {
		s := th.b.openQuestion(turn)
		if s == nil {
			return false
		}
		q.Key = s.Key
		_ = json.Unmarshal(s.question, &q.Question)
		return true
	})
	return q
}

// Answer answers a question, with a value that is sent as JSON.
func (th *Thread) Answer(turn core.TurnID, key string, answer any) {
	th.t.Helper()
	raw, err := json.Marshal(answer)
	if err != nil {
		th.t.Fatalf("runtimetest: encoding the answer: %v", err)
	}
	if !th.b.answer(turn, key, raw) {
		th.t.Fatalf("runtimetest: turn %s has no question %q that waits for an answer", turn, key)
	}
}

// Wait waits until a turn has ended.
func (th *Thread) Wait(turn core.TurnID) End {
	th.t.Helper()
	var end End
	th.await(string(turn)+" to end", func() bool {
		t := th.b.turn(turn)
		if t == nil || !t.ended() {
			return false
		}
		end = End{Status: t.status, Result: t.result, Error: t.err}
		return true
	})
	return end
}

// WaitEvent waits until the turn has an event of a type in the log, and returns
// the first. Botcore's own types include "turn.started", "turn.requeued",
// "turn.parked", "question", "question.expired" and "step.text".
func (th *Thread) WaitEvent(turn core.TurnID, typ string) core.Event {
	th.t.Helper()
	var found core.Event
	th.await("event "+typ+" of "+string(turn), func() bool {
		for _, e := range th.b.events {
			if e.Turn == turn && e.Type == typ {
				found = e
				return true
			}
		}
		return false
	})
	return found
}

// WaitReleased waits until no runner holds the thread, so that its refs are
// final: after Config.IdleTimeout, or when a turn has parked.
func (th *Thread) WaitReleased() {
	th.t.Helper()
	th.await("the thread to be given up", func() bool { return th.b.owner == "" })
}

// Events returns the thread's log so far.
func (th *Thread) Events() []core.Event {
	th.b.mu.Lock()
	defer th.b.mu.Unlock()
	return append([]core.Event(nil), th.b.events...)
}

// Refs returns the refs as the next Open would get them.
func (th *Thread) Refs() map[string]runtime.Ref {
	th.b.mu.Lock()
	defer th.b.mu.Unlock()
	refs := make(map[string]runtime.Ref, len(th.b.refs))
	for k, r := range th.b.refs {
		refs[k] = runtime.Ref(r)
	}
	return refs
}

// Steps returns a turn's journal, in the order the steps first began.
func (th *Thread) Steps(turn core.TurnID) []Step {
	th.b.mu.Lock()
	defer th.b.mu.Unlock()
	var steps []Step
	if t := th.b.turn(turn); t != nil {
		for _, s := range t.steps {
			steps = append(steps, s.Step)
		}
	}
	return steps
}

// Jobs returns the jobs that were stored, in order.
func (th *Thread) Jobs() []Job {
	th.b.mu.Lock()
	defer th.b.mu.Unlock()
	return append([]Job(nil), th.b.jobs...)
}

// Children returns the threads that were spawned, in order.
func (th *Thread) Children() []Child {
	th.b.mu.Lock()
	defer th.b.mu.Unlock()
	var out []Child
	for _, c := range th.b.children {
		out = append(out, c.Child)
	}
	return out
}

// EndChild says how a child's turn ended. The parent gets that from Join or, if
// its runtime can't park, as a new turn.
func (th *Thread) EndChild(id core.ThreadID, end End) {
	th.t.Helper()
	if !th.b.endChild(id, end) {
		th.t.Fatalf("runtimetest: there is no child %q that is still running", id)
	}
}

// Delete deletes the thread and waits until the runtime has cleaned up. The
// runtime's Deleted is called again after an error, and as with a real botcore
// it can also be called again after it worked.
func (th *Thread) Delete() {
	th.t.Helper()
	th.b.delete()
	repeat := time.NewTicker(200 * time.Millisecond)
	defer repeat.Stop()
	timeout := time.NewTimer(patience)
	defer timeout.Stop()
	for {
		cleaned, changed := th.b.isCleaned()
		if cleaned {
			return
		}
		select {
		case <-changed:
		case <-repeat.C:
			th.b.delete()
		case <-timeout.C:
			th.t.Fatal("runtimetest: timed out waiting for the runtime to clean up the deleted thread")
		}
	}
}

// await waits until ok returns true. ok runs with the stand-in locked.
func (th *Thread) await(what string, ok func() bool) {
	th.t.Helper()
	timeout := time.NewTimer(patience)
	defer timeout.Stop()
	for {
		th.b.mu.Lock()
		if ok() {
			th.b.mu.Unlock()
			return
		}
		changed := th.b.changed
		th.b.mu.Unlock()
		select {
		case <-changed:
		case <-timeout.C:
			th.t.Fatalf("runtimetest: timed out waiting for %s\n%s", what, th.b.describe())
		}
	}
}

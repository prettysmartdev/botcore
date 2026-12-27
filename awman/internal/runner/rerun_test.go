package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// startJournaled is startCrashable with a journal.
func startJournaled(t *testing.T) (*fixture, *process) {
	t.Helper()
	var p *process
	f := start(t, setup{cfg: journaled, o: Options{CancelWait: 30 * time.Millisecond}, api: func(_ *fixture, q *process) { p = q }})
	f.o.CancelWait = 5 * time.Second
	return f, p
}

// keys are the steps of a turn that start with prefix.
func (f *fixture) keys(turn core.TurnID, prefix string) []string {
	var out []string
	for _, s := range f.Steps(turn) {
		if strings.HasPrefix(s.Key, prefix) {
			out = append(out, s.Key)
		}
	}
	return out
}

// A turn that lost its runner runs again with a new command, once the old one's
// sandbox is gone, and keeps what the old one said.
func TestJournaledTurnRunsAgain(t *testing.T) {
	f, p := startJournaled(t)
	gone := make(chan struct{})
	n := 0
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		n++
		if n == 1 {
			defer close(gone)
		} else {
			if !isClosed(gone) {
				t.Error("the new command started before the old agent was gone")
			}
			if alive := f.d.Alive(); !slices.Equal(alive, []string{run.Command}) {
				t.Errorf("%v runs beside the new command", alive)
			}
		}
		run.Conversation(fmt.Sprintf("conversation-%d", n))
		run.Output(fmt.Sprintf("try %d", n))
		run.Activity("tool_use", "ls")
		if err := f.act(run, fmt.Sprintf("one/%d", n)); err != nil {
			return err
		}
		if n > 1 {
			run.Message("done")
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	})
	turn := f.Submit("one")
	f.untilDone("one/1")
	f.WaitEvent(turn, EventToolCall)
	f.crash(p)
	f.fresh()
	f.end(turn, runtimetest.Done)
	f.want(t, "one/1", "one/2")

	cs := f.d.Commands()
	if len(cs) != 2 || cs[0].Status != daemon.Cancelled || cs[1].Status != daemon.Done {
		t.Fatalf("the commands are %+v", cs)
	}
	for i, c := range cs {
		if c.Labels[LabelTurn] != string(turn) || c.Labels[LabelStart] != fmt.Sprint(i+1) || c.Resume != "" {
			t.Errorf("command %d is %+v", i+1, c)
		}
	}
	if got := f.keys(turn, "awman/start"); !slices.Equal(got, []string{"awman/start", "awman/start/2"}) {
		t.Errorf("the steps of the starts are %q", got)
	}
	if len(f.keys(turn, "awman/1/")) == 0 || len(f.keys(turn, "awman/2/")) == 0 {
		t.Errorf("the steps are %q", f.keys(turn, ""))
	}
	if got := f.text(turn); got != "try 1\ntry 2\ndone\n" {
		t.Errorf("the text is %q", got)
	}
	var starts []string
	calls := map[string]bool{}
	for _, e := range f.Events() {
		switch e.Type {
		case EventStart:
			var s Start
			if err := json.Unmarshal(e.Data, &s); err != nil {
				t.Fatal(err)
			}
			starts = append(starts, s.Conversation)
		case EventToolCall:
			var c ToolCall
			if err := json.Unmarshal(e.Data, &c); err != nil {
				t.Fatal(err)
			}
			calls[c.ID] = true
		}
	}
	if !slices.Equal(starts, []string{Fresh, Replayed}) || len(calls) != 2 {
		t.Errorf("the starts are %q and the calls %v", starts, calls)
	}
	if s := find[Stop](f, turn, EventStop); s != (Stop{Recovered: Replayed}) {
		t.Errorf("stop is %+v", s)
	}
	if r, ok := f.Refs()[RefConversation]; ok {
		t.Errorf("a journaled thread has the conversation %q", r.Value)
	}
	// The next turn is a new conversation too.
	f.wantConversation(f.must("two"), Fresh)
	if c := f.commandOf("two"); c.Resume != "" {
		t.Errorf("the next turn resumes %q", c.Resume)
	}
}

// Nobody knows whether awman got a command when the runner died before the
// answer. The step of that start is not run again, and the command is stopped.
func TestJournaledTurnAfterAnUnknownStart(t *testing.T) {
	for name, took := range map[string]bool{"awman has it": true, "awman never got it": false} {
		t.Run(name, func(t *testing.T) {
			var p *process
			asked := make(chan struct{})
			f := start(t, setup{cfg: journaled, o: Options{CancelWait: 30 * time.Millisecond}, api: func(_ *fixture, q *process) {
				p = q
				q.submit = func(ctx context.Context, _ daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
					if took {
						if _, err := next(ctx); err != nil {
							t.Error(err)
						}
					}
					close(asked)
					<-q.dead
					return daemon.Command{}, ctx.Err()
				}
			}})
			f.o.CancelWait = 5 * time.Second
			first := make(chan struct{}, 1)
			first <- struct{}{}
			f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
				if took {
					select {
					case <-first:
						<-ctx.Done()
						return ctx.Err()
					default:
					}
				}
				return f.act(run, "one")
			})
			turn := f.Submit("one")
			f.untilClosed("the command to be submitted", asked)
			if took {
				f.until("the agent", func() bool { return len(f.d.Alive()) == 1 })
			}
			f.crash(p)
			f.fresh()
			f.end(turn, runtimetest.Done)
			f.want(t, "one")
			f.wantNothingAlive()
			f.wantConversation(turn, Replayed)
			if got := f.keys(turn, "awman/start"); !slices.Equal(got, []string{"awman/start", "awman/start/2"}) {
				t.Errorf("the steps of the starts are %q", got)
			}
		})
	}
}

// A turn can be cut off again and again. Each run has its own number, and
// botcore has the last word on how often.
func TestJournaledTurnRunsAgainAndAgain(t *testing.T) {
	f, p := startJournaled(t)
	starts := make(chan struct{}, 10)
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		run.Output("working")
		starts <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	turn := f.Submit("one")
	runs := 0
	for {
		<-starts
		runs++
		if runs == 5 {
			break
		}
		f.crash(p)
		p = newProcess(f.d.Client())
		o := f.o
		o.CancelWait = 30 * time.Millisecond // it crashes too
		f.StartRunner(New(f.cfg, p, o))
	}
	f.crash(p)
	f.fresh()
	f.failed(turn, "lost its runner")
	if got := f.keys(turn, "awman/start"); len(got) != runs || got[len(got)-1] != "awman/start/5" {
		t.Errorf("the steps of the starts are %q", got)
	}
	f.must("two")
	f.wantNothingAlive()
}

// A refused command gets one more inside a run, and the numbers go on after
// that in the next.
func TestJournaledRetryAndRerun(t *testing.T) {
	f, p := startJournaled(t)
	// A command that is lost with the daemon leaves its sandbox and a busy
	// profile behind.
	f.holds("zero", nil)
	zero := f.Submit("zero")
	f.untilDone("zero/first")
	f.d.Restart()
	f.end(zero, runtimetest.Failed)
	started := make(chan struct{}, 2)
	n := 0
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		n++
		started <- struct{}{}
		if n == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return f.act(run, "one")
	})
	turn := f.Submit("one")
	<-started
	f.crash(p)
	f.fresh()
	f.end(turn, runtimetest.Done)
	f.want(t, "zero/first", "one")
	want := []string{"awman/start", "awman/start/2", "awman/start/3"}
	if got := f.keys(turn, "awman/start"); !slices.Equal(got, want) {
		t.Errorf("the steps of the starts are %q, want %q", got, want)
	}
}

// The refs that the end of a run would have stored are stored by the next one.
func TestJournaledTurnAfterAStoredEnd(t *testing.T) {
	var p *process
	ended := make(chan struct{})
	h := &holdsEnd{ended: ended}
	f := start(t, setup{cfg: journaled, api: func(_ *fixture, q *process) { p = q },
		wrap: func(r *Runtime) runtime.Runtime { h.Runtime = r; return h }})
	f.agent("one", func(_ context.Context, run *daemontest.Run) error { run.Commit("c0ffee42"); return nil })
	turn := f.Submit("one")
	f.untilClosed("the end to be stored", ended)
	f.crash(p)
	f.agent("one", func(_ context.Context, run *daemontest.Run) error { run.Commit("c0ffee43"); return nil })
	f.fresh()
	f.end(turn, runtimetest.Done)
	if got := f.keys(turn, "awman/end"); !slices.Equal(got, []string{"awman/end", "awman/end/2"}) {
		t.Errorf("the steps of the end are %q", got)
	}
	if got := f.Refs()[RefCommit].Value; got != "c0ffee43" {
		t.Errorf("the commit is %q", got)
	}
}

// holdsEnd is a runtime whose first turn gets no further once its end is stored.
type holdsEnd struct {
	*Runtime
	ended chan struct{}
}

type holdsEndSession struct {
	runtime.Session
	h *holdsEnd
}

type holdsEndTurn struct {
	runtime.Turn
	h *holdsEnd
}

func (h *holdsEnd) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := h.Runtime.Open(ctx, th)
	if err != nil {
		return nil, err
	}
	return holdsEndSession{s, h}, nil
}

func (s holdsEndSession) RunTurn(ctx context.Context, t runtime.Turn) error {
	return s.Session.RunTurn(ctx, holdsEndTurn{t, s.h})
}

func (t holdsEndTurn) Step(ctx context.Context, key string, e runtime.Effect, fn runtime.StepFunc) (json.RawMessage, error) {
	v, err := t.Turn.Step(ctx, key, e, fn)
	if key == "awman/end" && err == nil {
		close(t.h.ended)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return v, err
}

// Without a journal the same crash fails the turn, even if botcore ran it again.
func TestTurnWithoutAJournalNeverStartsTwice(t *testing.T) {
	f, p := startCrashable(t)
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.crash(p)
	f.StartRunner(replaying{New(f.cfg, f.d.Client(), f.o)})
	f.end(turn, runtimetest.Failed)
	f.wantStarts("one", 1)
	if got := f.keys(turn, "awman/start"); len(got) != 1 {
		t.Errorf("the steps of the starts are %q", got)
	}
}

// replaying has botcore run the turns of a runtime without a journal again.
type replaying struct{ *Runtime }

func (replaying) Capabilities() runtime.Capabilities { return runtime.Capabilities{Replay: true} }

// The thread can have a conversation from before its runtime had a journal. It
// is not gone on in, and neither is one that awman tells of.
func TestJournaledTurnNeverResumes(t *testing.T) {
	refs := map[string]string{}
	f := start(t, setup{cfg: journaled, refs: refs, api: func(_ *fixture, p *process) {
		s, err := p.CreateSession(t.Context(), "key", daemon.NewSession{
			Repo: testRepo, Branch: "botcore/thread-1", Push: true, Labels: map[string]string{LabelThread: "thread-1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		refs[RefConversation] = s.ID + " conversation-0"
	}})
	for _, prompt := range []string{"one", "two"} {
		f.agent(prompt, func(_ context.Context, run *daemontest.Run) error { run.Conversation("conversation-1"); return nil })
		f.wantConversation(f.must(prompt), Fresh)
	}
	f.Stop()
	f.fresh()
	f.wantConversation(f.must("three"), Fresh)
	for _, c := range f.d.Commands() {
		if c.Resume != "" || strings.Contains(strings.Join(c.Args, " "), "--agent-session") {
			t.Errorf("the command resumes %q: %q", c.Resume, c.Args)
		}
	}
	if len(f.d.Commands()) != 3 || len(f.d.Sessions()) != 1 {
		t.Errorf("there were %d commands in %d sessions", len(f.d.Commands()), len(f.d.Sessions()))
	}
	if r := f.Refs()[RefConversation].Value; strings.Contains(r, "conversation-1") {
		t.Errorf("the ref is %q", r)
	}
}

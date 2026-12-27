package runner

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// host stands in for the journal service. It knows which tokens are good.
type host struct {
	mu    sync.Mutex
	begun []begun
	// refuse is what Begin fails with, if set.
	refuse func(token string) error
	// ending runs inside end.
	ending func(Attempt)
}

type begun struct {
	Attempt
	token string
	ctx   context.Context
	ends  int
}

func (h *host) Begin(ctx context.Context, token string, a Attempt) (func() string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refuse != nil {
		return nil, h.refuse(token)
	}
	n := len(h.begun)
	h.begun = append(h.begun, begun{Attempt: a, token: token, ctx: ctx})
	a.Heard()
	return func() string {
		h.mu.Lock()
		h.begun[n].ends++
		ending := h.ending
		h.mu.Unlock()
		if ending != nil {
			ending(a)
		}
		return ""
	}, nil
}

func (h *host) attempts() []begun {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.begun)
}

// good reports whether an agent with this token would get an answer.
func (h *host) good(token string) bool {
	return slices.ContainsFunc(h.attempts(), func(b begun) bool { return b.token == token && b.ends == 0 })
}

// wantAttempts checks that there were n attempts with a token each, that each
// was ended once, and that no token can be seen anywhere.
func (f *fixture) wantAttempts(n int) {
	f.t.Helper()
	f.until("the attempts to be ended", func() bool {
		return !slices.ContainsFunc(f.host.attempts(), func(b begun) bool { return b.ends == 0 })
	})
	all := f.host.attempts()
	if len(all) != n {
		f.t.Fatalf("there were %d attempts, want %d", len(all), n)
	}
	seen := map[string]bool{}
	for i, b := range all {
		if raw, err := base64.RawURLEncoding.DecodeString(b.token); err != nil || len(raw) != 32 || seen[b.token] {
			f.t.Errorf("attempt %d has a bad or an old token", i+1)
		}
		seen[b.token] = true
		if b.ends != 1 || b.ctx.Err() == nil {
			f.t.Errorf("attempt %d was ended %d times, and its ctx has %v", i+1, b.ends, b.ctx.Err())
		}
		if b.Address != "127.0.0.1" || b.Session == "" || b.Runtime.Name != "coder" || b.Thread.ID == "" || b.Turn == nil {
			f.t.Errorf("attempt %d is %+v", i+1, b.Attempt)
		}
		if strings.Contains(f.log.String(), b.token) {
			f.t.Error("the log has a token")
		}
		if strings.Contains(fmt.Sprint(f.d.Commands()), b.token) {
			f.t.Error("awman shows a token")
		}
		f.secrets = append(f.secrets, b.token)
	}
	for turn := range f.turns() {
		f.wantNoLeak(turn, runtimetest.End{})
	}
}

// turns are the turns that have events.
func (f *fixture) turns() map[core.TurnID]bool {
	out := map[core.TurnID]bool{}
	for _, e := range f.Events() {
		out[e.Turn] = true
	}
	return out
}

// needsToken sets an agent that checks that its token is good, says it aloud and
// then does what next says.
func (f *fixture) needsToken(prompt string, next daemontest.Agent) {
	f.agent(prompt, func(ctx context.Context, run *daemontest.Run) error {
		token := run.Env[TokenSecret]
		if !f.host.good(token) || len(run.Env) != 2 || run.Env[ManifestVariable] != "journaled" {
			f.t.Errorf("the agent has the variables %v", run.Env)
		}
		run.Output("my token is " + token)
		run.Stderr("my token is " + token)
		run.Activity("tool_use", "curl "+token)
		run.Message("it was " + token)
		return next(ctx, run)
	})
}

func hold(ctx context.Context, _ *daemontest.Run) error { <-ctx.Done(); return ctx.Err() }

func TestTokenOfAnAttempt(t *testing.T) {
	f, p := startJournaled(t)
	f.needsToken("one", hold)
	turn := f.Submit("one")
	f.until("the agent to say its token", func() bool { return strings.Contains(f.log.String(), "[token]") })
	f.crash(p)
	f.needsToken("one", func(context.Context, *daemontest.Run) error { return nil })
	f.fresh()
	f.end(turn, runtimetest.Done)
	if got := find[Text](f, turn, EventMessage); got.Text != "it was [token]" {
		t.Errorf("the message is %q", got.Text)
	}
	f.needsToken("two", func(context.Context, *daemontest.Run) error { return nil })
	f.must("two")
	f.wantAttempts(3)
	for _, c := range f.d.Commands() {
		for _, want := range []string{"--overlay=env(" + TokenSecret + ")", "--overlay=env(" + ManifestVariable + ")", "--yolo"} {
			if !slices.Contains(c.Args[:slices.Index(c.Args, "--")], want) {
				t.Errorf("the command has no %s: %q", want, c.Args)
			}
		}
		if !slices.Equal(c.SecretNames, []string{TokenSecret, ManifestVariable}) {
			t.Errorf("the command has the secrets %q", c.SecretNames)
		}
	}
}

// awman cuts the summary of a tool call, and the text of a failure, wherever that
// is.
func TestPieceOfATokenIsHidden(t *testing.T) {
	f := start(t, setup{cfg: journaled})
	const code = "agent_turn_failed"
	pieces := make(chan string, 1)
	f.agent("one", func(_ context.Context, run *daemontest.Run) error {
		token := run.Env[TokenSecret]
		pieces <- token[:8]
		run.Activity("tool_use", strings.Repeat("x", 180)+token)
		run.Activity("tool_use", "curl "+token[:42]+"…")
		run.Activity("tool_result", "curl "+token[:8])
		return &daemontest.Failure{Code: code, Message: "it said " + token[:30]}
	})
	turn := f.Submit("one")
	f.failed(turn, "(step_failed)")
	piece := <-pieces
	f.secrets = append(f.secrets, piece)
	if strings.Contains(f.log.String(), piece) {
		t.Error("the log has a piece of the token")
	}
	f.wantAttempts(1)
	a := &attempt{token: "the-token-of-an-attempt"}
	for text, want := range map[string]string{
		"curl " + a.token + " x":    "curl [token] x",
		"curl " + a.token[:8]:       "curl [token]",
		"curl " + a.token[:9] + "…": "curl [token]…",
		"curl " + a.token[:7]:       "curl " + a.token[:7],
	} {
		if got := a.hide(text); got != want {
			t.Errorf("%q became %q, want %q", text, got, want)
		}
	}
	if got := (&attempt{}).hide("any text"); got != "any text" {
		t.Errorf("without a token: %q", got)
	}
}

// The name of the manifest is not given as a secret: it can be part of awman's
// code for what is wrong with it.
func TestManifestIsNoSecret(t *testing.T) {
	var given daemon.NewCommand
	f := start(t, setup{cfg: journaled, api: func(_ *fixture, p *process) {
		p.submit = func(_ context.Context, n daemon.NewCommand, _ func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			given = n
			return daemon.Command{}, &daemon.Error{HTTP: 400, Code: "aw_manifest_not_found"}
		}
	}})
	f.fails("one", "(aw_manifest_not_found)")
	if len(given.Secrets) != 1 || given.Secrets[TokenSecret] == "" || !maps.Equal(given.Variables, map[string]string{ManifestVariable: "journaled"}) {
		t.Errorf("awman was given the secrets %v and the variables %v", slices.Collect(maps.Keys(given.Secrets)), given.Variables)
	}
	f.wantAttempts(1)
}

// However a command ends, its token is good no longer.
func TestAttemptIsAlwaysEnded(t *testing.T) {
	for name, tc := range map[string]struct {
		agent  daemontest.Agent
		change func(*fixture, *process)
		during func(*fixture, core.TurnID)
		want   string // how the turn ends, or empty if it goes on elsewhere
		starts int    // if it isn't one
	}{
		"success": {agent: func(context.Context, *daemontest.Run) error { return nil }, want: runtimetest.Done},
		"failure": {agent: func(context.Context, *daemontest.Run) error {
			return &daemontest.Failure{Code: "agent_turn_failed", Message: "no"}
		}, want: runtimetest.Failed},
		"cancel":      {agent: hold, during: func(f *fixture, turn core.TurnID) { f.Cancel(turn) }, want: runtimetest.Cancelled},
		"runner stop": {agent: hold, during: func(f *fixture, _ core.TurnID) { f.Stop() }},
		"lost lease":  {agent: hold, during: func(f *fixture, _ core.TurnID) { f.Kill() }},
		"killed sandbox": {agent: hold, during: func(f *fixture, _ core.TurnID) {
			for n := 1; n <= maxStarts; n++ {
				f.until("the next agent", func() bool {
					all := f.d.Commands()
					return len(all) == n && slices.Equal(f.d.Alive(), []string{all[n-1].ID})
				})
				f.d.KillSandbox(f.d.Alive()[0])
			}
		}, want: runtimetest.Failed, starts: maxStarts},
		"cancel in awman": {agent: hold, during: func(f *fixture, _ core.TurnID) {
			if err := f.d.Client().Cancel(f.t.Context(), f.commandOf("one").ID); err != nil {
				f.t.Error(err)
			}
		}, want: runtimetest.Failed},
		"no answer to the submission": {agent: hold, change: func(_ *fixture, p *process) {
			p.submit = func(ctx context.Context, _ daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
				_, _ = next(ctx)
				return daemon.Command{}, errors.New("the connection broke")
			}
		}, want: runtimetest.Failed, starts: maxStarts},
		"a refused submission": {agent: hold, change: func(_ *fixture, p *process) {
			p.submit = func(context.Context, daemon.NewCommand, func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
				return daemon.Command{}, &daemon.Error{HTTP: 400, Code: "invalid_secrets"}
			}
		}, want: runtimetest.Failed},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{cfg: journaled, api: func(f *fixture, p *process) {
				if tc.change != nil {
					tc.change(f, p)
				}
			}})
			f.agent("one", func(ctx context.Context, run *daemontest.Run) error { run.Output("working"); return tc.agent(ctx, run) })
			turn := f.Submit("one")
			if tc.during != nil {
				f.WaitEvent(turn, EventStart)
				f.until("the agent", func() bool { return len(f.d.Alive()) == 1 })
				tc.during(f, turn)
			}
			if tc.want != "" {
				f.end(turn, tc.want)
			}
			f.wantAttempts(max(tc.starts, 1))
			f.until("the agent to go", func() bool { return len(f.d.Alive()) == 0 })
		})
	}
}

// When the turn has to stop, the token is refused at once, and not only when
// awman has stopped the agent.
func TestTokenIsRefusedBeforeTheAgentIsGone(t *testing.T) {
	f := start(t, setup{cfg: journaled})
	f.d.SlowCancel(500 * time.Millisecond)
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	alive := make(chan int, 1)
	f.host.mu.Lock()
	f.host.ending = func(Attempt) { alive <- len(f.d.Alive()) }
	f.host.mu.Unlock()
	f.Cancel(turn)
	if n := <-alive; n != 1 {
		t.Errorf("%d agents ran when the token was refused, want 1", n)
	}
	f.end(turn, runtimetest.Cancelled)
	f.wantAttempts(1)
}

// What the journal can't store fails the turn: during the command, which is
// stopped, and also after it, when the last answers are stored.
func TestJournalFails(t *testing.T) {
	t.Run("during the command", func(t *testing.T) {
		f := start(t, setup{cfg: journaled})
		f.holds("one", nil)
		turn := f.Submit("one")
		f.untilDone("one/first")
		a := f.host.attempts()[0]
		a.Fail(fmt.Errorf("a call could not be stored, says %s", a.token))
		a.Fail(errors.New("later"))
		f.failed(turn, "a call could not be stored, says [token]")
		f.wantNothingAlive()
		f.wantAttempts(1)
		f.must("two")
	})
	t.Run("after the command", func(t *testing.T) {
		f := start(t, setup{cfg: journaled})
		f.host.ending = func(a Attempt) { a.Fail(errStore) }
		f.acts("one")
		f.fails("one", errStore.Error())
		f.wantAttempts(1)
	})
	t.Run("before the command", func(t *testing.T) {
		f := start(t, setup{cfg: journaled})
		f.host.refuse = func(token string) error {
			f.secrets = append(f.secrets, token)
			return errors.New("no port for " + token)
		}
		f.fails("one", "no port for [token]")
		f.wantStarts("one", 0)
	})
}

// The turn doesn't end before the journal has let go of it.
func TestTurnWaitsForTheJournal(t *testing.T) {
	f := start(t, setup{cfg: journaled})
	ending, stored := make(chan struct{}), make(chan struct{})
	f.host.ending = func(Attempt) { close(ending); <-stored }
	f.acts("one")
	turn := f.Submit("one")
	f.untilClosed("the attempt to be ended", ending)
	time.Sleep(50 * time.Millisecond)
	if got := f.keys(turn, "awman/end"); len(got) > 0 {
		t.Error("the turn's end was stored before the journal was done")
	}
	close(stored)
	f.end(turn, runtimetest.Done)
	f.wantAttempts(1)
}

// awman loses the token of a command that waits when it is started again. The
// agent never starts without one: the turn gets another command.
func TestTokenIsLostWithTheDaemon(t *testing.T) {
	f := start(t, setup{cfg: journaled})
	f.d.MaxJobs(0)
	f.acts("one")
	turn := f.Submit("one")
	f.WaitEvent(turn, EventStart)
	f.d.Restart()
	f.d.MaxJobs(1)
	f.end(turn, runtimetest.Done)
	f.wantStarts("one", 1)
	f.wantAttempts(2)
	f.want(t, "one")
	f.must("two")
}

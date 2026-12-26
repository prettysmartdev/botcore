//go:build unix

package killtest

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

// What can be killed.
const (
	runner  = "runner"
	sandbox = "sandbox"
	botcore = "botcore"
)

// kill kills a victim, and returns when it is gone. The sandbox is that of the
// turn. False means that there was none.
func (e *env) kill(victim, prompt string) bool {
	switch victim {
	case runner:
		e.machines[0].runner.kill()
	case botcore:
		e.botcore.kill()
	case sandbox:
		killed := false
		for _, a := range e.ledger.started(prompt) {
			if a.alive() {
				daemontest.KillGroup(a.pid)
				killed = true
			}
		}
		if !e.waited(func() bool { return len(e.aliveOf(prompt)) == 0 }) {
			e.t.Error("a sandbox outlived SIGKILL")
		}
		return killed
	}
	return true
}

func (e *env) aliveOf(prompt string) (out []agent) {
	for _, a := range e.ledger.started(prompt) {
		if a.alive() {
			out = append(out, a)
		}
	}
	return out
}

// restore starts a victim again. awman starts no sandbox again.
func (e *env) restore(victim string) {
	e.t.Helper()
	switch victim {
	case runner:
		e.start(e.machines[0].runner)
	case botcore:
		e.start(e.botcore)
	}
}

// filesOf are the files that must be in the clone now: the agent of alternating
// writes one before each action.
func (e *env) filesOf(s script) (files []string) {
	for _, act := range s.acts {
		if len(s.together) == 0 && e.ledger.arrived(act) {
			files = append(files, file(act))
		}
	}
	return files
}

// TestKillAtPoint kills one process at each point where it could hurt. The
// ledger, which the agent waits for, says when a point is reached, so the
// process is dead before the agent goes on.
func TestKillAtPoint(t *testing.T) {
	for _, tc := range []struct {
		name string
		make func(string) script
		// kind and id say what the ledger gets when it is time.
		kind string
		id   func(script) string
	}{
		// The turn has begun in botcore, and the runner waits for the clone.
		{"before the command", alternating, "clone", func(script) string { return "" }},
		// The runner may not know yet that awman took the command, and botcore
		// may not know that it was submitted.
		{"as the agent starts", alternating, "start", func(s script) string { return s.prompt }},
		{"during an action", alternating, "act", func(s script) string { return s.acts[1] }},
		{"between two actions", alternating, "mark", func(s script) string { return s.mark("after-1") }},
		{"in the middle of parallel calls", parallel, "act", func(s script) string { return s.together[2] }},
		// The agent has done everything, and its end is not stored.
		{"after the last action", alternating, "mark", func(s script) string { return s.mark("last") }},
	} {
		for _, victim := range []string{runner, sandbox, botcore} {
			if tc.kind == "clone" && victim == sandbox {
				continue // there is none yet
			}
			t.Run(tc.name+"/"+victim, func(t *testing.T) {
				t.Parallel()
				e := newEnv(t, lease)
				e.addMachine("http://" + e.addr)
				th, s := e.newThread(), tc.make("one")
				killed := make(chan struct{})
				if len(s.together) > 0 {
					// Two calls have arrived and don't know it. Two are still to come.
					e.ledger.hold(killed, s.together[:2]...)
				}
				e.ledger.on(tc.kind, tc.id(s), func() {
					e.kill(victim, s.prompt)
					close(killed)
				})
				turn := e.submit(th, s)
				e.recv("the kill", killed)
				e.restore(victim)
				switch victim {
				case runner:
					e.wantEnd(turn, "failed", lost)
				case sandbox:
					e.wantEnd(turn, "failed", "(agent_turn_failed)")
				case botcore:
					// It is back at once. Whether the runner still has the thread by
					// then is a matter of luck, and both ends are right.
					end := e.end(turn)
					t.Logf("the turn is %s (%s)", end.Status, end.Error)
				}
				if n := len(e.ledger.started(s.prompt)); tc.kind == "clone" && victim == runner && n != 0 {
					t.Errorf("%d agents got the prompt, and the runner died before it could submit it", n)
				}
				e.finish(th, e.filesOf(s)...)
			})
		}
	}
}

// rounds runs a test many times, each time with a seed that decides what is
// killed and when. BOTCORE_AWMAN_KILL_ROUNDS sets how many times, and
// BOTCORE_AWMAN_KILL_SEED runs one seed alone. A seed gives the same plan again,
// but the processes don't run at the same speed again.
func rounds(t *testing.T, normal int, round func(t *testing.T, r *rand.Rand)) {
	var seeds []uint64
	if v := os.Getenv("BOTCORE_AWMAN_KILL_SEED"); v != "" {
		seed, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("BOTCORE_AWMAN_KILL_SEED: %v", err)
		}
		seeds = []uint64{seed}
	} else {
		if v := os.Getenv("BOTCORE_AWMAN_KILL_ROUNDS"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				t.Fatalf("BOTCORE_AWMAN_KILL_ROUNDS is %q, and has to be 1 or more", v)
			}
			normal = n
		}
		for range normal {
			seeds = append(seeds, uint64(rand.Uint32()))
		}
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			t.Logf("BOTCORE_AWMAN_KILL_SEED=%d runs this round again", seed)
			round(t, rand.New(rand.NewPCG(seed, seed)))
		})
	}
}

func pick[T any](r *rand.Rand, from ...T) T { return from[r.IntN(len(from))] }

func upTo(r *rand.Rand, d time.Duration) time.Duration { return time.Duration(r.Int64N(int64(d))) }

// The moment of a random kill comes from the seed, so these tests do wait for a
// time. They rely on it for nothing else.

// span is a little longer than a script takes with the clone before it.
const span = 600 * time.Millisecond

// outage is how long a killed process stays away at most. That is longer than
// the runner may go on without botcore.
const outage = lease

func TestKillRandomly(t *testing.T) {
	rounds(t, 8, func(t *testing.T, r *rand.Rand) {
		victim, shape := pick(r, runner, sandbox, botcore), pick(r, alternating, parallel)
		wait, away := upTo(r, span), upTo(r, outage)
		s := shape("one")
		t.Logf("%s dies after %v and is away for %v; %d calls at once", victim, wait, away, len(s.together))

		e := newEnv(t, lease)
		e.addMachine("http://" + e.addr)
		th := e.newThread()
		turn := e.submit(th, s)
		time.Sleep(wait)
		if !e.kill(victim, s.prompt) {
			t.Log("no sandbox ran at that moment")
		}
		time.Sleep(away)
		e.restore(victim)
		end := e.end(turn)
		t.Logf("the turn is %s (%s)", end.Status, end.Error)
		e.finish(th, e.filesOf(s)...)
	})
}

// TestKillTwice kills two things while a thread has work. The second can come
// while the first is still away, and hit what came back.
func TestKillTwice(t *testing.T) {
	const cancel = "cancel" // the client cancels the turn, which kills nothing by itself
	rounds(t, 8, func(t *testing.T, r *rand.Rand) {
		first, second := pick(r, runner, sandbox, botcore, cancel), pick(r, runner, botcore)
		if first == second {
			second = pick(r, runner, sandbox, botcore)
		}
		wait, between, away := upTo(r, span), upTo(r, span), upTo(r, outage)
		together := first != second && pick(r, true, false)
		queued := pick(r, true, false)
		s := pick(r, alternating, parallel)("one")
		t.Logf("%s after %v, %s after %v more, away for %v; both away at once: %v; another turn waits: %v; %d calls at once",
			first, wait, second, between, away, together, queued, len(s.together))

		e := newEnv(t, lease)
		e.addMachine("http://" + e.addr)
		th := e.newThread()
		turns := []*turn{e.submit(th, s)}
		if queued {
			turns = append(turns, e.submit(th, alternating("two")))
		}
		time.Sleep(wait)
		if first == cancel {
			if err := e.cancel(turns[0]); err != nil {
				t.Fatal(err)
			}
		} else {
			e.kill(first, s.prompt)
		}
		if !together {
			time.Sleep(away)
			e.restore(first)
		}
		time.Sleep(between)
		e.kill(second, s.prompt)
		time.Sleep(away)
		e.restore(second)
		if together {
			e.restore(first)
		}
		for _, tn := range turns {
			end := e.end(tn)
			t.Logf("the turn %s is %s (%s)", tn.name, end.Status, end.Error)
		}
		e.finish(th)
	})
}

//go:build unix

package killtest

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	rt "github.com/prettysmartdev/botcore/awman/internal/runner"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// More that can be killed.
const (
	awman = "awman"
	whole = "machine" // with all on it, and another one takes over
)

// The text that aw's protocol has for a call that nobody knows the end of.
const cutOff = "This call was cut off before its result was stored. It may have taken effect. Check before you try it again."

// asks is a script for an agent with a journal. Each answer names its calls as
// "act:ID", "write:ID" and "look:ID". It leaves a commit at the end.
func asks(name string, answers ...string) script {
	lines := []string{"# " + name}
	for _, a := range answers {
		var calls []string
		for _, c := range strings.Fields(a) {
			calls = append(calls, strings.Replace(c, ":", ":"+name+"-", 1))
		}
		lines = append(lines, "ask "+strings.Join(calls, " "))
	}
	return script{name: name, prompt: strings.Join(append(lines, "commit c0ffee-"+name), "\n")}
}

func inTurns(name string) script {
	return asks(name, "act:0", "write:a", "act:1", "write:b", "act:2", "write:c")
}

func atOnce(name string) script {
	return asks(name, "act:0", "act:p1 write:a act:p2 look:l write:b act:p3", "act:1")
}

// calls are the ids of the script's tool calls, with the tools.
func (s script) calls() (ids, tools []string) {
	for _, line := range strings.Split(s.prompt, "\n") {
		if op, rest, _ := strings.Cut(line, " "); op == "ask" {
			for _, c := range strings.Fields(rest) {
				tool, id, _ := strings.Cut(c, ":")
				ids, tools = append(ids, id), append(tools, tool)
			}
		}
	}
	return ids, tools
}

func newJournaled(t *testing.T) *snaps {
	s := newSnaps(t, lease)
	s.journaled, s.ledger.journaled = true, true
	return s
}

// steps are the states of a turn's steps, as botcore has them.
func (s *snaps) steps(tn *turn) map[string]string {
	s.t.Helper()
	out := map[string]string{}
	for t, err := range s.c.AllTurns(s.ctx, tn.thread) {
		if err != nil {
			s.t.Fatal(err)
		}
		if t.ID == tn.id {
			for _, step := range t.Steps {
				out[step.Key] = string(step.Status)
			}
		}
	}
	return out
}

// callStored hears of each step that botcore has stored, and wants the files of
// a stored call to be safe. s.mu is held, and the ref is the new one.
func (s *snaps) callStored(th core.ThreadID, key, commit string) {
	if !strings.Contains(commit, rt.EventJournalResult) || s.lost[s.refs[th][rt.RefSnapshot]] {
		return // of another step, or one without a result
	}
	files, ok := s.files[s.refs[th][rt.RefSnapshot]]
	if !ok {
		s.t.Errorf("the call %s is stored, and its files are in no stored snapshot", key)
	}
	only := strings.HasPrefix(key[strings.LastIndex(key, "-")+1:], "l") // look does nothing
	if !only && !strings.Contains(files, `"`+key+`"`) {
		s.t.Errorf("the call %s is stored with a snapshot that has only %s", key, files)
	}
}

// killed ends a victim. It returns what brings it back, which must not run in
// a hook.
func (s *snaps) killed(h *host, victim, prompt string) (back func()) {
	switch victim {
	case all:
		return s.killedAll(h, prompt)
	case awman:
		h.d.Kill()
		return h.d.Restart
	case whole:
		h.gone()
		return func() { s.addHost() }
	case runner:
		h.runner.kill()
		return func() { s.start(h.runner) }
	}
	s.kill(victim, prompt)
	return func() { s.restore(victim) }
}

// results reads what the model was last told of a turn's calls.
func (s *snaps) results(tn *turn) map[string]string {
	s.t.Helper()
	return resultsIn(s.t, s.ledger.lastAsked(tn.prompt))
}

func (l *ledger) lastAsked(prompt string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.asked[prompt]
}

func resultsIn(t *testing.T, conversation string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, line := range strings.Split(conversation, "\n") {
		var m struct {
			Parts []struct {
				Type    string
				Call    string `json:"call-id"`
				Content []struct{ Text string }
			}
		}
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("the conversation has %q: %v", line, err)
		}
		for _, p := range m.Parts {
			if p.Type == "tool-result" && len(p.Content) == 1 {
				if _, twice := out[p.Call]; twice {
					t.Errorf("the model was told of the call %s twice", p.Call)
				}
				out[p.Call] = p.Content[0].Text
			}
		}
	}
	return out
}

// wantTold checks what the model was told of each call against what happened,
// and returns the calls whose end nobody knew.
func (s *snaps) wantTold(tn *turn, results map[string]string) (unknown []string) {
	s.t.Helper()
	ids, tools := tn.calls()
	for i, id := range ids {
		switch got, told := results[id]; {
		case !told:
			s.t.Errorf("the model was not told what became of %s", id)
		case got == cutOff:
			unknown = append(unknown, id)
		case got != "did "+id:
			s.t.Errorf("the model was told of %s that %q", id, got)
		case tools[i] == "act" && !s.ledger.arrived(id):
			s.t.Errorf("the model was told that %s was done, and it never arrived", id)
		}
	}
	return unknown
}

// goesOn runs one more turn, and checks that nothing of the first one was lost
// or done twice. The first one is over.
func (s *snaps) goesOn(tn *turn) (unknown []string) {
	s.t.Helper()
	done := s.end(tn).Status == "done"
	if done {
		unknown = s.wantTold(tn, s.results(tn))
		// Its snapshots may still be there: awman can be away just when the runner
		// asks it to remove them, and then the next turn does. That one is checked.
		s.wantRef(tn.thread, "")
	}
	next := s.submit(tn.thread, asks("next", "act:0 write:a"))
	s.wantDone(next)
	told := s.ledger.lastAsked(next.prompt)
	results := resultsIn(s.t, told)
	if !done {
		for id, text := range results {
			if text == cutOff && strings.HasPrefix(id, tn.name+"-") {
				unknown = append(unknown, id)
			}
		}
	}
	if done {
		if before := s.ledger.lastAsked(tn.prompt); !strings.HasPrefix(told, before+"\n") {
			s.t.Errorf("the next turn's conversation is\n%s\nand does not go on from\n%s", told, before)
		}
	} else {
		for _, a := range s.ledger.arrivals() {
			if _, ok := results[a.id]; !ok {
				s.t.Errorf("the next turn's model was not told of %s", a.id)
			}
		}
	}
	// What the model believes to be written is there.
	b, _ := s.ran(next)
	ids, tools := tn.calls()
	for i, id := range ids {
		if tools[i] != "look" && results[id] == "did "+id && !strings.Contains(b.files, `"`+id+`"`) {
			s.t.Errorf("the next turn has the files %s without %s", b.files, id)
		}
	}
	s.check()
	return unknown
}

// TestKillAroundAStoredCall kills one thing at each point of the way from a
// tool's end to its stored step.
func TestKillAroundAStoredCall(t *testing.T) {
	const x = "one-1" // an outside action in the middle
	// Whether the call counts as cut off then.
	const (
		no     = "no"
		yes    = "yes"
		either = "either"
	)
	for _, p := range []struct {
		name string
		// at has fn run at the point, which ends the runner's request if it is
		// false.
		at func(s *snaps, h *host, fn func() bool)
		// release ends what holds the point.
		release func(h *host)
		cutOff  map[string]string
	}{
		{
			name: "taken and not safe",
			at: func(s *snaps, h *host, fn func() bool) {
				s.ledger.on("mark", "ran "+x, func() { h.d.HoldSnapshots(true) })
				s.ledger.on("mark", "stored "+x, func() { fn() })
			},
			release: func(h *host) { h.d.HoldSnapshots(false) },
			cutOff:  map[string]string{runner: yes, sandbox: no, botcore: either, awman: no, whole: yes, all: yes},
		},
		{
			name: "safe and not stored",
			at: func(_ *snaps, h *host, fn func() bool) {
				h.botcore.on(arrives, commit+x, func(*http.Request) bool { return fn() })
			},
			cutOff: map[string]string{runner: yes, sandbox: no, botcore: either, awman: no, whole: yes, all: yes},
		},
		{
			name: "stored",
			at: func(_ *snaps, h *host, fn func() bool) {
				h.botcore.on(answered, commit+x, func(*http.Request) bool { return fn() })
			},
			cutOff: map[string]string{runner: no, sandbox: no, botcore: no, awman: no, whole: no, all: no},
		},
	} {
		for victim, want := range p.cutOff {
			t.Run(p.name+"/"+victim, func(t *testing.T) {
				t.Parallel()
				s := newJournaled(t)
				h := s.addHost()
				one := inTurns("one")
				killed := make(chan struct{})
				var back func()
				var once sync.Once
				p.at(s, h, func() bool {
					once.Do(func() {
						back = s.killed(h, victim, one.prompt)
						close(killed)
					})
					return victim != runner && victim != whole && victim != all
				})
				tn := s.submit(s.newThread(), one)
				s.recv("the kill", killed)
				back()
				if p.release != nil {
					p.release(h)
				}
				s.wantEnd(tn, "done", "")
				unknown := s.goesOn(tn)
				if got := slices.Contains(unknown, x); want != either && got != (want == yes) {
					t.Errorf("the call counts as cut off: %v, want %s", got, want)
				}
				for _, id := range unknown {
					if id != x {
						t.Errorf("the call %s counts as cut off", id)
					}
				}
			})
		}
	}
}

// The store of the snapshots can be slow, refuse them, and come back.
func TestJournaledTurnAndItsStore(t *testing.T) {
	t.Run("slow", func(t *testing.T) {
		t.Parallel()
		s := newJournaled(t)
		h := s.addHost()
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			for {
				h.d.HoldSnapshots(true)
				select {
				case <-stop:
					h.d.HoldSnapshots(false)
					return
				case <-time.After(200 * time.Millisecond):
				}
				h.d.HoldSnapshots(false)
			}
		}()
		tn := s.submit(s.newThread(), atOnce("one"))
		s.wantEnd(tn, "done", "")
		close(stop)
		<-stopped
		if unknown := s.goesOn(tn); len(unknown) > 0 {
			t.Errorf("the calls %q count as cut off, and nothing was killed", unknown)
		}
	})
	t.Run("refuses", func(t *testing.T) {
		t.Parallel()
		s := newJournaled(t)
		h := s.addHost()
		s.ledger.on("mark", "ran one-1", func() { h.d.FailSnapshots("push_failed") })
		tn := s.submit(s.newThread(), inTurns("one"))
		s.wantEnd(tn, "failed", "awman could not store a snapshot of the thread's files (push_failed)")
		if s.ledger.arrived("one-2") {
			t.Error("the agent went on without a snapshot")
		}
		// The call was done, and its step says nothing else: it has no end.
		steps := s.steps(tn)
		t.Logf("the steps are %v", steps)
		if got := steps["one-1"]; got == "" || got == "failed" || got == "done" {
			t.Errorf("the call is stored as %q", got)
		}
		if steps["one-0"] != "done" {
			t.Errorf("the steps are %v", steps)
		}
		h.d.FailSnapshots("")
		s.goesOn(tn)
		if got := resultsIn(t, s.ledger.lastAsked(asks("next", "act:0 write:a").prompt))["one-1"]; got != cutOff {
			t.Errorf("the next turn is told of the call that %q", got)
		}
	})
}

// However many calls a turn makes, awman keeps only the last snapshots.
func TestSnapshotsDontGrowWithCalls(t *testing.T) {
	t.Parallel()
	s := newJournaled(t)
	h := s.addHost()
	var answers []string
	for i := range 12 {
		answers = append(answers, fmt.Sprintf("write:a%d", i))
	}
	most := 0
	for i := range answers {
		s.ledger.on("mark", fmt.Sprintf("began one-a%d", i), func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			for th := range s.refs {
				most = max(most, len(h.d.Snapshots(repo, string(th))))
			}
		})
	}
	tn := s.submit(s.newThread(), asks("one", answers...))
	s.wantEnd(tn, "done", "")
	s.mu.Lock()
	// The one in the ref, and the one that takes its place.
	if most < 1 || most > 3 {
		t.Errorf("awman had up to %d snapshots", most)
	}
	s.mu.Unlock()
	s.goesOn(tn)
}

// TestKillJournaledTurn kills one or two things at any moment. Most of the first
// kills come where they can cut a call off.
func TestKillJournaledTurn(t *testing.T) {
	const (
		anywhere = "at any time"
		inCall   = "in a call"
		untold   = "before a call is stored" // that aw was told is taken
	)
	var mu sync.Mutex
	played, cut := 0, 0
	t.Cleanup(func() { t.Logf("%d of %d rounds had a call that was cut off", cut, played) })
	rounds(t, 8, func(t *testing.T, r *rand.Rand) {
		shape := pick(r, inTurns, atOnce)("one")
		moment := pick(r, anywhere, inCall, inCall, untold)
		victims := []string{runner, sandbox, awman, whole, all}
		if moment != inCall {
			victims = append(victims, botcore)
		}
		first := pick(r, victims...)
		second := pick(r, "", runner, sandbox, botcore, awman)
		wait, away, between, awayToo := upTo(r, 2*span), upTo(r, outage), upTo(r, span), upTo(r, outage/2)
		slow := pick(r, false, true)
		calls, tools := shape.calls()
		at := ""
		for at == "" {
			if i := r.IntN(len(calls)); tools[i] == "act" {
				at = calls[i]
			}
		}
		if moment != anywhere {
			wait = upTo(r, 20*time.Millisecond) // as long as a call takes
		}
		t.Logf("%s %s (%s) after %v, away for %v; then %q after %v, away for %v; slow snapshots: %v; %s", first, moment, at, wait, away, second, between, awayToo, slow, shape.prompt)

		s := newJournaled(t)
		h := s.addHost()
		reached := make(chan struct{})
		switch moment {
		case anywhere:
			close(reached)
			if slow {
				h.d.HoldSnapshots(true)
				time.AfterFunc(wait, func() { h.d.HoldSnapshots(false) })
			}
		case inCall:
			s.ledger.on("mark", "began "+at, func() { close(reached) })
		case untold:
			s.ledger.on("mark", "ran "+at, func() { h.d.HoldSnapshots(true) })
			s.ledger.on("mark", "stored "+at, func() { close(reached) })
		}
		tn := s.submit(s.newThread(), shape)
		s.recv("the moment", reached)
		time.Sleep(wait)
		back := s.killed(h, first, shape.prompt)
		time.Sleep(away)
		back()
		if moment == untold {
			h.d.HoldSnapshots(false)
		}
		if second != "" {
			time.Sleep(between)
			h = s.hosts[len(s.hosts)-1]
			back = s.killed(h, second, shape.prompt)
			time.Sleep(awayToo)
			back()
		}
		// A runner that starts while awman is away ends with an error, and whoever runs it
		// starts it again.
		h = s.hosts[len(s.hosts)-1]
		s.until("the turn to end", func() bool {
			if !h.runner.running() {
				s.start(h.runner)
			}
			return len(s.endings(tn)) > 0
		})
		end := s.end(tn)
		t.Logf("the turn is %s (%s)", end.Status, end.Error)
		// It runs again as often as it has to.
		if end.Status != "done" {
			t.Errorf("the turn ended as %s (%s), want done", end.Status, end.Error)
		}
		unknown := s.goesOn(tn)
		t.Logf("cut off: %q", unknown)
		mu.Lock()
		defer mu.Unlock()
		if played++; len(unknown) > 0 {
			cut++
		}
	})
}

// A runner that is told to stop doesn't wait for a step that is on its way to
// botcore. If that arrives after the runner has given the thread up, with a newer
// snapshot in its refs, it must not bring the older one back.
func TestAStepArrivesAfterTheRunnerHasStopped(t *testing.T) {
	t.Parallel()
	s := newJournaled(t)
	h := s.addHost()
	began, arrived, taken, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	// Both calls begin, and only then the first one ends. The other one changes
	// the files while the step of the first one is on its way.
	s.ledger.on("mark", "ran one-0", func() { <-began })
	s.ledger.on("mark", "began one-a", func() { close(began); <-arrived })
	s.ledger.on("mark", "stored one-a", func() { close(taken) })
	h.botcore.on(arrives, commit+"one-0", func(*http.Request) bool {
		close(arrived)
		<-stopped
		return true
	})
	late := make(chan struct{})
	h.botcore.on(answered, commit+"one-0", func(*http.Request) bool { close(late); return true })
	tn := s.submit(s.newThread(), asks("one", "act:0 write:a", "act:1"))
	s.recv("the second call", taken)
	h.rest()
	id, files := s.ref(tn.thread)
	if !strings.Contains(files, `"one-0"`) || !strings.Contains(files, `"one-a"`) {
		t.Errorf("the runner left the files %s", files)
	}
	close(stopped)
	s.recv("the late step", late)
	s.wantRef(tn.thread, id)
	if got := s.steps(tn)["one-0"]; got == "done" {
		t.Error("a step was stored after its runner had given the thread up")
	}
	s.start(h.runner)
	s.wantEnd(tn, "done", "")
	if unknown := s.goesOn(tn); !slices.Contains(unknown, "one-0") {
		t.Errorf("the calls %q count as cut off", unknown)
	}
}

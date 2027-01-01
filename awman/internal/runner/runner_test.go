// The tests of this package run the real runner (runtime.Run, on the stand-in
// for botcore of runtimetest) against the stand-in for awman of daemontest, over
// a real socket.
//
// What matters most is that an outside action of the agent never happens twice
// because of the runner. The tests see that in a ledger: a count for each action,
// which only the agent of the stand-in writes, and only from inside Run.Do, which
// does nothing once the sandbox is gone. Neither the runner nor awman's records
// have a part in it. So the ledger says what really happened outside, whatever
// the runner believes, and an action that is in it twice was done twice.
package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"iter"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/lease"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

const (
	testRepo = "https://example.com/acme/app.git"
	testBase = "release-7"
)

// ledger counts the outside actions of agents.
type ledger struct {
	mu   sync.Mutex
	done map[string]int
}

// act does an outside action in a sandbox.
func (l *ledger) act(run *daemontest.Run, id string) error {
	return run.Do(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.done == nil {
			l.done = map[string]int{}
		}
		l.done[id]++
	})
}

func (l *ledger) count(id string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.done[id]
}

// total is how many actions there were, repeated ones included.
func (l *ledger) total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, c := range l.done {
		n += c
	}
	return n
}

// want checks that these actions happened once each, and no others.
func (l *ledger) want(t *testing.T, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if n := l.count(id); n != 1 {
			t.Errorf("the action %q happened %d times, want once", id, n)
		}
	}
	if n := l.total(); n != len(ids) {
		l.mu.Lock()
		defer l.mu.Unlock()
		t.Errorf("the ledger is %v, want %v", l.done, ids)
	}
}

// wantNoRepeat checks that nothing happened twice.
func (l *ledger) wantNoRepeat(t *testing.T) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, n := range l.done {
		if n > 1 {
			t.Errorf("the action %q happened %d times", id, n)
		}
	}
}

// logbook keeps what the runner logs.
type logbook struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logbook) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logbook) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// process is the runner's side of the connection to awman. A test can put
// itself between, or end the process: then no call gets out or comes back, which
// is what a crash of the runner looks like to awman. runtimetest's Kill alone is
// kinder, because the runtime can still clean up.
type process struct {
	daemon.API
	// The hooks are optional, and set before the runner starts.
	submit     func(ctx context.Context, c daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error)
	command    func(ctx context.Context, id string, next func() (daemon.Command, error)) (daemon.Command, error)
	unfinished func(next func() ([]daemon.Command, error)) ([]daemon.Command, error)
	events     func(daemon.Event)                     // sees each one before the runner does
	stream     func()                                 // runs before a request for the events reaches awman
	again      func(daemon.Event) bool                // makes one of a second attempt
	release    func(ctx context.Context, keep string) // runs before a release reaches awman
	take       func()                                 // runs before a request for a snapshot reaches awman
	create     func(daemon.Session) daemon.Session    // changes awman's answer
	// claim runs before a claim or a renewal reaches awman, which doesn't get it if
	// there is an error.
	claim func(ctx context.Context, l daemon.Lease) error

	dead chan struct{}
	once sync.Once
}

var errDead = errors.New("the process is dead")

func newProcess(api daemon.API) *process { return &process{API: api, dead: make(chan struct{})} }

func (p *process) die() { p.once.Do(func() { close(p.dead) }) }

// over waits for ctx if the process is dead, and returns its error.
func (p *process) over(ctx context.Context) error {
	select {
	case <-p.dead:
		<-ctx.Done()
		return ctx.Err()
	default:
		return nil
	}
}

func through[T any](ctx context.Context, p *process, call func() (T, error)) (T, error) {
	var none T
	if err := p.over(ctx); err != nil {
		return none, err
	}
	v, err := call()
	if dead := p.over(ctx); dead != nil {
		return none, dead
	}
	return v, err
}

func (p *process) Sessions(ctx context.Context, labels map[string]string) ([]daemon.Session, error) {
	return through(ctx, p, func() ([]daemon.Session, error) { return p.API.Sessions(ctx, labels) })
}

func (p *process) CreateSession(ctx context.Context, key string, s daemon.NewSession) (daemon.Session, error) {
	return through(ctx, p, func() (daemon.Session, error) {
		made, err := p.API.CreateSession(ctx, key, s)
		if err == nil && p.create != nil {
			made = p.create(made)
		}
		return made, err
	})
}

func (p *process) Session(ctx context.Context, id string) (daemon.Session, error) {
	return through(ctx, p, func() (daemon.Session, error) { return p.API.Session(ctx, id) })
}

func (p *process) CloseSession(ctx context.Context, id string, epoch uint64) error {
	_, err := through(ctx, p, func() (any, error) { return nil, p.API.CloseSession(ctx, id, epoch) })
	return err
}

func (p *process) Claim(ctx context.Context, session string, l daemon.Lease) (daemon.Held, error) {
	return through(ctx, p, func() (daemon.Held, error) {
		if p.claim != nil {
			if err := p.claim(ctx, l); err != nil {
				return daemon.Held{}, err
			}
		}
		return p.API.Claim(ctx, session, l)
	})
}

// Release fails at once for a dead process: the runner waits a moment for it, and a
// crash waits for nothing.
func (p *process) Release(ctx context.Context, session string, epoch uint64) error {
	if isClosed(p.dead) {
		return errDead
	}
	_, err := through(ctx, p, func() (any, error) { return nil, p.API.Release(ctx, session, epoch) })
	return err
}

func (p *process) Unfinished(ctx context.Context, session string) ([]daemon.Command, error) {
	return through(ctx, p, func() ([]daemon.Command, error) {
		next := func() ([]daemon.Command, error) { return p.API.Unfinished(ctx, session) }
		if p.unfinished != nil {
			return p.unfinished(next)
		}
		return next()
	})
}

func (p *process) Submit(ctx context.Context, key string, c daemon.NewCommand) (daemon.Command, error) {
	return through(ctx, p, func() (daemon.Command, error) {
		next := func(ctx context.Context) (daemon.Command, error) { return p.API.Submit(ctx, key, c) }
		if p.submit != nil {
			return p.submit(ctx, c, next)
		}
		return next(ctx)
	})
}

func (p *process) Command(ctx context.Context, id string) (daemon.Command, error) {
	return through(ctx, p, func() (daemon.Command, error) {
		next := func() (daemon.Command, error) { return p.API.Command(ctx, id) }
		if p.command != nil {
			return p.command(ctx, id, next)
		}
		return next()
	})
}

func (p *process) Cancel(ctx context.Context, id string) error {
	_, err := through(ctx, p, func() (any, error) { return nil, p.API.Cancel(ctx, id) })
	return err
}

func (p *process) Events(ctx context.Context, id, after string) iter.Seq2[daemon.Event, error] {
	return func(yield func(daemon.Event, error) bool) {
		if err := p.over(ctx); err != nil {
			yield(daemon.Event{}, err)
			return
		}
		if p.stream != nil {
			p.stream()
		}
		for ev, err := range p.API.Events(ctx, id, after) {
			if dead := p.over(ctx); dead != nil {
				ev, err = daemon.Event{}, dead
			}
			if err == nil && p.events != nil {
				p.events(ev)
			}
			if err == nil && p.again != nil && p.again(ev) {
				ev.Attempt = 2
			}
			if !yield(ev, err) || err != nil {
				return
			}
		}
	}
}

// fixture is a thread on the stand-in for botcore, with a runner beside the
// stand-in for awman.
type fixture struct {
	*runtimetest.Thread
	t   *testing.T
	d   *daemontest.Daemon
	cfg config.Runtime
	o   Options
	log *logbook
	ledger
	// host is the journal of a runtime that has one.
	host host
	// secrets are more texts that nobody may see in the thread.
	secrets []string

	mu     sync.Mutex
	agents map[string]daemontest.Agent
}

// setup is what a test changes. The zero value is a thread with a repository.
type setup struct {
	refs map[string]string
	cfg  func(*config.Runtime)
	o    Options
	// api changes the first runner's connection to awman. It can also change
	// refs.
	api func(*fixture, *process)
	// wrap changes the first runner's runtime.
	wrap func(*Runtime) runtime.Runtime
}

// quickLease has the times for runtimetest, whose lease is 5 seconds long. awman's
// is a little more than one second then.
var quickLease = lease.Rule{Margin: 500 * time.Millisecond, Stopping: 200 * time.Millisecond, Renew: 300 * time.Millisecond, ShortestAwman: 100 * time.Millisecond}

// longLease is quickLease with a lease of awman that nothing in a test waits for. A
// runner that died leaves its sandbox running then, as it does for a moment with any
// lease, and the next runner has to stop it.
func longLease(botcore time.Duration) (lease.Times, error) {
	times, err := quickLease.For(botcore)
	times.Awman = time.Minute
	return times, err
}

func start(t *testing.T, s setup) *fixture {
	t.Helper()
	f := &fixture{
		t: t, d: daemontest.Start(t), log: &logbook{}, agents: map[string]daemontest.Agent{},
		cfg: config.Runtime{Name: "coder", Agent: "claude", Model: "model-1", OnInterrupt: config.Stop},
		o:   s.o,
	}
	// By default, only the tests of a limit ever reach one.
	limit := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	limit(&f.o.Poll, 2*time.Millisecond)
	limit(&f.o.Settle, 15*time.Millisecond)
	limit(&f.o.CancelWait, 5*time.Second)
	limit(&f.o.StopWait, f.o.CancelWait)
	limit(&f.o.Chase, 10*time.Second)
	limit(&f.o.DaemonWait, 5*time.Second)
	if f.o.Lease == nil {
		f.o.Lease = quickLease.For
	}
	f.d.ShortestLease(quickLease.ShortestAwman)
	f.o.Logger = slog.New(slog.NewTextHandler(f.log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if s.cfg != nil {
		s.cfg(&f.cfg)
	}
	if f.cfg.Journal && f.o.Journal == nil {
		f.o.Journal = &f.host
	}
	f.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		f.mu.Lock()
		play := f.agents[run.Prompt]
		f.mu.Unlock()
		if play == nil {
			return nil
		}
		return play(ctx, run)
	})
	p := newProcess(f.d.Client())
	if s.api != nil {
		s.api(f, p)
	}
	refs := map[string]string{RefRepo: testRepo}
	for k, v := range s.refs {
		if refs[k] = v; v == "" {
			delete(refs, k)
		}
	}
	var rt runtime.Runtime = New(f.cfg, p, f.o)
	if s.wrap != nil {
		rt = s.wrap(rt.(*Runtime))
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the runner's log:\n%s", f.log)
		}
	})
	f.Thread = runtimetest.Start(t, rt, runtimetest.Config{Refs: refs, Logger: slog.New(slog.DiscardHandler)})
	return f
}

// fresh starts another runner, with nothing of the last one in memory.
func (f *fixture) fresh() {
	f.t.Helper()
	f.StartRunner(New(f.cfg, f.d.Client(), f.o))
}

// agent sets what plays the agent for a prompt. For any other prompt it is done
// at once.
func (f *fixture) agent(prompt string, a daemontest.Agent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agents[prompt] = a
}

// holds sets an agent that acts and then works until release is closed or its
// sandbox goes. With release it acts once more.
func (f *fixture) holds(prompt string, release <-chan struct{}) {
	f.agent(prompt, func(ctx context.Context, run *daemontest.Run) error {
		run.Output("working")
		if err := f.act(run, prompt+"/first"); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return f.act(run, prompt+"/second")
		}
	})
}

// acts sets an agent that does one action, which has the prompt's name, and that
// fails if another sandbox runs when it starts.
func (f *fixture) acts(prompt string) {
	f.agent(prompt, func(_ context.Context, run *daemontest.Run) error {
		if alive := f.d.Alive(); !slices.Equal(alive, []string{run.Command}) {
			f.t.Errorf("when %q started, the sandboxes %v ran, and not only its own %s", prompt, alive, run.Command)
		}
		return f.act(run, prompt)
	})
}

// until polls until something is so.
func (f *fixture) until(what string, ok func() bool) {
	f.t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			f.t.Fatalf("waited too long for %s; commands: %+v", what, f.d.Commands())
		}
	}
}

func (f *fixture) untilClosed(what string, c <-chan struct{}) {
	f.t.Helper()
	f.until(what, func() bool { return isClosed(c) })
}

func (f *fixture) untilDone(action string) {
	f.t.Helper()
	f.until("the action "+action, func() bool { return f.count(action) > 0 })
}

// end waits for a turn, and checks its status and that nothing leaked.
func (f *fixture) end(turn core.TurnID, want string) runtimetest.End {
	f.t.Helper()
	end := f.Wait(turn)
	if end.Status != want {
		f.t.Fatalf("%s ended as %s (%s), want %s", turn, end.Status, end.Error, want)
	}
	f.wantNoLeak(turn, end)
	return end
}

// must runs a turn that has to end well.
func (f *fixture) must(prompt string) core.TurnID {
	f.t.Helper()
	turn := f.Submit(prompt)
	f.end(turn, runtimetest.Done)
	return turn
}

// fails runs a turn that has to fail with an error that contains want.
func (f *fixture) fails(prompt, want string) core.TurnID {
	f.t.Helper()
	turn := f.Submit(prompt)
	f.failed(turn, want)
	return turn
}

func (f *fixture) failed(turn core.TurnID, want string) {
	f.t.Helper()
	if end := f.end(turn, runtimetest.Failed); !strings.Contains(end.Error, want) {
		f.t.Errorf("%s failed with %q, want %q", turn, end.Error, want)
	}
}

// wantNoLeak checks that nothing a reader of the thread can see holds the value
// of a ref, an id of awman's or a path of the machine.
func (f *fixture) wantNoLeak(turn core.TurnID, end runtimetest.End) {
	f.t.Helper()
	secrets := append([]string{f.d.Socket(), f.d.Home()}, f.secrets...)
	for name, r := range f.Refs() {
		if name == RefJournal {
			continue // a number, which is in many texts
		}
		secrets = append(secrets, r.Value)
		secrets = append(secrets, strings.Fields(r.Value)...)
	}
	for _, s := range f.d.Sessions() {
		secrets = append(secrets, s.ID)
	}
	for _, c := range f.d.Commands() {
		secrets = append(secrets, c.ID)
	}
	check := func(what, text string) {
		f.t.Helper()
		for _, s := range secrets {
			if s != "" && strings.Contains(text, s) {
				f.t.Errorf("%s gives away %q: %s", what, s, text)
			}
		}
	}
	check("the turn's error", end.Error)
	check("the turn's result", string(end.Result))
	for _, e := range f.Events() {
		check("the event "+e.Type, e.ID+" "+string(e.Data))
	}
	for _, s := range f.Steps(turn) {
		check("the step "+s.Key, s.Key+" "+string(s.Result)+" "+s.Error)
	}
}

// types lists the events of a turn that the runtime wrote, without text.
func (f *fixture) types(turn core.TurnID) []string {
	var out []string
	for _, e := range f.Events() {
		if e.Turn == turn && !strings.HasPrefix(e.Type, "turn.") && e.Type != "step.text" {
			out = append(out, e.Type)
		}
	}
	return out
}

func (f *fixture) wantTypes(turn core.TurnID, want ...string) {
	f.t.Helper()
	if got := f.types(turn); !slices.Equal(got, want) {
		f.t.Errorf("the events of %s are %v, want %v", turn, got, want)
	}
}

// text is what the turn's text pieces add up to.
func (f *fixture) text(turn core.TurnID) string {
	f.t.Helper()
	var out strings.Builder
	for _, e := range f.Events() {
		if e.Turn == turn && e.Type == "step.text" {
			var piece struct{ Text string }
			if err := json.Unmarshal(e.Data, &piece); err != nil {
				f.t.Fatal(err)
			}
			out.WriteString(piece.Text)
		}
	}
	return out.String()
}

// find decodes the turn's only event of a type.
func find[T any](f *fixture, turn core.TurnID, typ string) T {
	f.t.Helper()
	var v T
	n := 0
	for _, e := range f.Events() {
		if e.Turn == turn && e.Type == typ {
			n++
			if err := json.Unmarshal(e.Data, &v); err != nil {
				f.t.Fatal(err)
			}
		}
	}
	if n != 1 {
		f.t.Fatalf("%s has %d events %s, want 1", turn, n, typ)
	}
	return v
}

func (f *fixture) wantConversation(turn core.TurnID, want string) {
	f.t.Helper()
	if got := find[Start](f, turn, EventStart).Conversation; got != want {
		f.t.Errorf("%s starts with a conversation that is %s, want %s", turn, got, want)
	}
	if got := find[Stop](f, turn, EventStop).Recovered; got != want {
		f.t.Errorf("%s stops with a conversation that is %s, want %s", turn, got, want)
	}
}

// commandOf returns the only command that awman ever had for a prompt.
func (f *fixture) commandOf(prompt string) daemontest.Command {
	f.t.Helper()
	var found []daemontest.Command
	for _, c := range f.d.Commands() {
		if c.Prompt == prompt {
			found = append(found, c)
		}
	}
	if len(found) != 1 {
		f.t.Fatalf("awman has %d commands for %q, want 1", len(found), prompt)
	}
	return found[0]
}

func (f *fixture) wantStarts(prompt string, want int) {
	f.t.Helper()
	if got := f.d.Starts(prompt); got != want {
		f.t.Errorf("%q was started %d times, want %d", prompt, got, want)
	}
}

func (f *fixture) wantNothingAlive() {
	f.t.Helper()
	if alive := f.d.Alive(); len(alive) > 0 {
		f.t.Errorf("sandboxes still run: %v", alive)
	}
}

func (f *fixture) wantSessions(want int) []daemontest.Session {
	f.t.Helper()
	all := f.d.Sessions()
	if len(all) != want {
		f.t.Fatalf("awman made %d sessions, want %d: %+v", len(all), want, all)
	}
	return all
}

// isClosed reports whether a channel is closed.
func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

var errStore = errors.New("the database is on fire")

// unstorable is a runtime whose turns can't store the step with this key. With
// after, the step runs first, and it is its result that gets lost. It happens to
// the first turn that has the step, and only to that one.
type unstorable struct {
	*Runtime
	key   string
	after bool
	once  sync.Once
}

type unstorableSession struct {
	runtime.Session
	u *unstorable
}

type unstorableTurn struct {
	runtime.Turn
	u *unstorable
}

func (u *unstorable) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := u.Runtime.Open(ctx, th)
	if err != nil {
		return nil, err
	}
	return unstorableSession{s, u}, nil
}

func (s unstorableSession) RunTurn(ctx context.Context, t runtime.Turn) error {
	return s.Session.RunTurn(ctx, unstorableTurn{t, s.u})
}

func (t unstorableTurn) Step(ctx context.Context, key string, e runtime.Effect, fn runtime.StepFunc) (json.RawMessage, error) {
	broken := false
	if key == t.u.key {
		t.u.once.Do(func() { broken = true })
	}
	if broken && !t.u.after {
		return nil, errStore
	}
	v, err := t.Turn.Step(ctx, key, e, fn)
	if broken && err == nil {
		return nil, errStore
	}
	return v, err
}

func (p *process) TakeSnapshot(ctx context.Context, session string, t daemon.TakeSnapshot) (daemon.Snapshot, error) {
	return through(ctx, p, func() (daemon.Snapshot, error) {
		if p.take != nil {
			p.take()
		}
		return p.API.TakeSnapshot(ctx, session, t)
	})
}

func (p *process) SnapshotState(ctx context.Context, session, id string, wait time.Duration) (daemon.Snapshot, error) {
	return through(ctx, p, func() (daemon.Snapshot, error) { return p.API.SnapshotState(ctx, session, id, wait) })
}

func (p *process) ReleaseSnapshots(ctx context.Context, repo, key string, epoch uint64, keep string) (int, int, error) {
	type counts struct{ removed, failed int }
	c, err := through(ctx, p, func() (counts, error) {
		if p.release != nil {
			p.release(ctx, keep)
		}
		removed, failed, err := p.API.ReleaseSnapshots(ctx, repo, key, epoch, keep)
		return counts{removed, failed}, err
	})
	return c.removed, c.failed, err
}

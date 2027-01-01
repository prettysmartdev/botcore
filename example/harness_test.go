package example_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/testkit"
)

var (
	buildOnce sync.Once
	buildDir  string
	buildErr  error
)

// binaries builds botcore and the example runner once per test run. The
// tests start them as programs, so they depend on neither's insides.
func binaries(t *testing.T) (botcore, runner string) {
	t.Helper()
	buildOnce.Do(func() {
		buildDir, buildErr = os.MkdirTemp("", "botcore-example-")
		if buildErr != nil {
			return
		}
		buildErr = testkit.Build(
			testkit.Program{Out: filepath.Join(buildDir, "botcore"), Dir: "../server", Pkg: "./cmd/botcore"},
			testkit.Program{Out: filepath.Join(buildDir, "runner"), Pkg: "./cmd/runner"},
			testkit.Program{Out: filepath.Join(buildDir, "probe"), Pkg: "./cmd/probe"},
			testkit.Program{Out: filepath.Join(buildDir, "embedded"), Pkg: "./cmd/embedded"},
		)
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return filepath.Join(buildDir, "botcore"), filepath.Join(buildDir, "runner")
}

func TestMain(m *testing.M) {
	if os.Getenv("EXAMPLE_JOBS_DIR") != "" { // started by a test, as its botcore
		fmt.Fprintln(os.Stderr, jobsProcess())
		os.Exit(1)
	}
	code := m.Run()
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}
	os.Exit(code)
}

// proc is a supervised process: when it dies, it is started again, until
// stop is called. kill is what the tests use to make it die.
type proc struct {
	name string
	path string
	args []string
	env  []string
	log  string
	addr *testkit.Addr // where a botcore listens; nil for a runner

	mu      sync.Mutex
	now     *testkit.Process
	stopped bool
	starts  int
	done    chan struct{}
}

func (p *proc) run(t *testing.T) {
	t.Helper()
	p.done = make(chan struct{})
	if _, err := p.start(); err != nil {
		t.Fatalf("%s: %v", p.name, err)
	}
	go func() {
		defer close(p.done)
		for {
			<-p.process().Dead()
			time.Sleep(50 * time.Millisecond)
			again, err := p.start()
			if err != nil {
				t.Errorf("%s: %v", p.name, err)
			}
			if !again {
				return
			}
		}
	}()
}

// start starts the process unless it is to stay down.
func (p *proc) start() (started bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return false, nil
	}
	cmd := exec.Command(p.path, p.args...)
	// Several instances are on this machine, and each wants a port for the bus.
	cmd.Env = append(append(os.Environ(), "EXAMPLE_END_WITH_STDIN=1", "BOTCORE_BUS_LISTEN=127.0.0.1:0"), p.env...)
	if p.addr != nil {
		cmd.Env = append(cmd.Env, "BOTCORE_LISTEN="+p.addr.String())
	}
	now, err := testkit.Start(cmd, p.log)
	if err != nil {
		return false, err
	}
	p.now, p.starts = now, p.starts+1
	return true, nil
}

func (p *proc) process() *testkit.Process {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.now
}

// kill ends the process the way a crash does.
func (p *proc) kill() { p.process().Kill() }

func (p *proc) stop() {
	p.stayDown().Kill()
	<-p.done
}

// terminate asks the process to stop, as a deploy does, and waits until it has.
func (p *proc) terminate(t *testing.T) {
	t.Helper()
	if !p.stayDown().Terminate() {
		t.Fatalf("%s didn't stop", p.name)
	}
	<-p.done
}

// stayDown has the process not start again, and returns the last one.
func (p *proc) stayDown() *testkit.Process {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopped = true
	return p.now
}

// env is a botcore deployment for one test: a fresh database, botcore instances as processes, and the fake model and payment service.
type env struct {
	t        *testing.T
	dir      string
	dsn      string
	db       *sql.DB
	token    string // of an administrator; no other deployment knows it
	svc      *fakes.Server
	svcURL   string
	botcores []*proc
	urls     []string
	runners  []*proc
}

type envOptions struct {
	instances int
	leaseTTL  time.Duration
	attempts  int
	env       []string   // more settings for botcore
	each      [][]string // optional; more for each instance, by its number
	// embedded starts cmd/embedded, which is botcore and the example runner in
	// one process, instead of botcore.
	embedded bool
	// jobs starts jobsProcess instead of botcore.
	jobs bool
	addr *testkit.Addr // where the first instance listens; the default is an address of its own
}

func newEnv(t *testing.T, o envOptions) *env {
	t.Helper()
	e, err := tryEnv(t, o)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// tryEnv returns an error if a botcore doesn't get its address.
func tryEnv(t *testing.T, o envOptions) (*env, error) {
	t.Helper()
	botcore, _ := binaries(t)
	dsn := testkit.Database(t, "example")
	e := &env{t: t, dir: t.TempDir(), dsn: dsn, db: testkit.Writer(t, dsn), token: testkit.Token("example"), svc: fakes.NewServer()}
	hs := httptest.NewServer(e.svc)
	e.svcURL = hs.URL

	path, args, serving := botcore, []string{"serve"}, testkit.Serving
	switch {
	case o.embedded:
		path, args = filepath.Join(buildDir, "embedded"), nil // it migrates by itself
		serving = "runners and clients can connect"
	case o.jobs:
		path, args = must(os.Executable())(t), nil // so does it
	default:
		testkit.Migrate(t, botcore, append(os.Environ(), "BOTCORE_DATABASE_URL="+e.dsn))
	}
	// All instances get the key of their database. The embedded example makes its own
	// next to a SQLite file.
	var key []string
	if !o.embedded || !strings.HasPrefix(dsn, "sqlite:") {
		key = []string{"BOTCORE_INSTALLATION_KEY=" + testkit.Key(t, botcore, dsn)}
	}
	if o.instances < 1 {
		o.instances = 1
	}
	if o.leaseTTL == 0 {
		o.leaseTTL = 2 * time.Second
	}
	if o.attempts == 0 {
		o.attempts = 5
	}
	t.Cleanup(func() {
		for _, p := range e.runners {
			p.stop()
		}
		for _, p := range e.botcores {
			p.stop()
		}
		hs.Close()
		if t.Failed() {
			e.dumpLogs()
		}
	})
	for i := range o.instances {
		addr := o.addr
		if i > 0 || addr == nil {
			addr = testkit.Reserve(t)
		}
		p := &proc{name: fmt.Sprintf("botcore-%d", i), path: path, args: args, addr: addr, log: filepath.Join(e.dir, fmt.Sprintf("botcore-%d.log", i)),
			env: append([]string{"BOTCORE_DATABASE_URL=" + e.dsn, "BOTCORE_TOKEN=" + e.token,
				"BOTCORE_LEASE_TTL=" + o.leaseTTL.String(), "BOTCORE_SWEEP_INTERVAL=100ms",
				"BOTCORE_MAX_ATTEMPTS=" + fmt.Sprint(o.attempts), "EXAMPLE_SERVICES_URL=" + e.svcURL}, slices.Concat(key, o.env)...)}
		if i < len(o.each) {
			p.env = append(p.env, o.each[i]...)
		}
		p.run(t)
		e.botcores = append(e.botcores, p)
		if err := addr.Await(p.process(), serving); err != nil {
			return e, err
		}
		e.urls = append(e.urls, addr.URL())
	}
	return e, nil
}

// crashEnv makes an example runner kill itself at the agent's marked points.
func crashEnv(rate float64) []string {
	return []string{fmt.Sprintf("EXAMPLE_CRASH_RATE=%g", rate), fmt.Sprintf("EXAMPLE_CRASH_AFTER_CHARGE_RATE=%g", 5*rate)}
}

// startRunner starts an example runner process against one instance.
func (e *env) startRunner(instance int, crashRate float64) *proc {
	_, runner := binaries(e.t)
	n := len(e.runners)
	p := &proc{name: fmt.Sprintf("runner-%d", n), path: runner, log: filepath.Join(e.dir, fmt.Sprintf("runner-%d.log", n)),
		env: append(crashEnv(crashRate), "BOTCORE_URL="+e.urls[instance%len(e.urls)], "BOTCORE_TOKEN="+e.token,
			"EXAMPLE_SERVICES_URL="+e.svcURL)}
	p.run(e.t)
	e.runners = append(e.runners, p)
	return p
}

func (e *env) client(instance int) *client.Client {
	return client.New(client.Config{URL: e.urls[instance%len(e.urls)], Token: e.token})
}

func (e *env) dumpLogs() {
	files, _ := filepath.Glob(filepath.Join(e.dir, "*.log"))
	for _, f := range files {
		testkit.ShowLog(e.t, f)
	}
}

// A test has a botcore of its own. If another one has its address, it doesn't start,
// and isn't taken for running because the other one answers.
func TestOwnBotcore(t *testing.T) {
	for name, o := range map[string]envOptions{"botcore": {}, "embedded": {embedded: true}} {
		t.Run(name, func(t *testing.T) {
			o.addr = testkit.Reserve(t)
			first := newEnv(t, envOptions{addr: o.addr})
			if _, err := tryEnv(t, o); err == nil || !strings.Contains(err.Error(), "address already in use") {
				t.Errorf("a second botcore at %s: %v; want none", first.urls[0], err)
			}
			ctx := testContext(t)
			th, _ := newThread(ctx, t, first.client(0), "nobody")
			must(first.client(0).Events(ctx, th, 0, 0))(t)
		})
	}
}

// Each deployment has a token of its own, so a runner that a test has left behind
// gets nothing from the botcore of another one that has the address now.
func TestOwnToken(t *testing.T) {
	first, second := newEnv(t, envOptions{}), newEnv(t, envOptions{})
	ctx := testContext(t)
	stranger := client.New(client.Config{URL: second.urls[0], Token: first.token})
	if _, err := stranger.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: "nobody"}); !errors.Is(err, core.ErrDenied) {
		t.Errorf("the token of another deployment: %v; want %v", err, core.ErrDenied)
	}
}

// retry repeats fn until it succeeds, for calls made while instances are
// being killed. An error that a retry can't fix ends it.
func retry[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	return testkit.Retry(ctx, fn, func(err error) bool {
		return errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrInvalid) || errors.Is(err, core.ErrDenied)
	})
}

// log reads a thread's whole log and checks that its numbers have no gaps.
func readLog(ctx context.Context, c *client.Client, th core.ThreadID) ([]core.Event, error) {
	var all []core.Event
	for {
		page, err := retry(ctx, func() (client.Page, error) { return c.Events(ctx, th, int64(len(all)), 0) })
		if err != nil {
			return nil, err
		}
		all = append(all, page.Events...)
		if int64(len(all)) >= page.LastSeq {
			break
		}
	}
	for i, ev := range all {
		if ev.Seq != int64(i+1) {
			return nil, fmt.Errorf("thread %s: event %d has number %d: a gap or a repeat", th, i+1, ev.Seq)
		}
	}
	return all, nil
}

// turnEnd finds the end of a turn in a log.
func turnEnd(evs []core.Event, turn core.TurnID) (status string, data map[string]json.RawMessage, n int) {
	for _, ev := range evs {
		if ev.Type == "turn.ended" && ev.Turn == turn {
			n++
			_ = json.Unmarshal(ev.Data, &data)
			_ = json.Unmarshal(data["status"], &status)
		}
	}
	return status, data, n
}

func ofType(evs []core.Event, typ string) []core.Event {
	var out []core.Event
	for _, ev := range evs {
		if ev.Type == typ {
			out = append(out, ev)
		}
	}
	return out
}

// waitEnd polls a thread until the turn has ended, and calls onEvents with
// each reading of the log.
func waitEnd(ctx context.Context, c *client.Client, th core.ThreadID, turn core.TurnID, onEvents func([]core.Event) error) ([]core.Event, error) {
	for {
		evs, err := readLog(ctx, c, th)
		if err != nil {
			return nil, err
		}
		if onEvents != nil {
			if err := onEvents(evs); err != nil {
				return nil, err
			}
		}
		if _, _, n := turnEnd(evs, turn); n > 0 {
			return evs, nil
		}
		select {
		case <-ctx.Done():
			return evs, fmt.Errorf("thread %s: turn %s has not ended: %w", th, turn, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

package example_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const token = "example-token"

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
		for _, b := range []struct{ out, dir, pkg string }{
			{"botcore", "../server", "./cmd/botcore"},
			{"runner", ".", "./cmd/runner"},
			{"probe", ".", "./cmd/probe"},
			{"embedded", ".", "./cmd/embedded"},
		} {
			cmd := exec.Command("go", "build", "-o", filepath.Join(buildDir, b.out), b.pkg)
			cmd.Dir = b.dir
			if out, err := cmd.CombinedOutput(); err != nil {
				buildErr = fmt.Errorf("building %s: %v\n%s", b.out, err, out)
				return
			}
		}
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

	mu      sync.Mutex
	cmd     *exec.Cmd
	stopped bool
	starts  int
	done    chan struct{}
}

func (p *proc) run(t *testing.T) {
	p.done = make(chan struct{})
	started := make(chan struct{})
	go func() {
		defer close(p.done)
		for first := true; ; first = false {
			p.mu.Lock()
			if p.stopped {
				p.mu.Unlock()
				return
			}
			f, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				p.mu.Unlock()
				t.Errorf("%s: %v", p.name, err)
				return
			}
			cmd := exec.Command(p.path, p.args...)
			cmd.Env = append(os.Environ(), p.env...)
			cmd.Stdout, cmd.Stderr = f, f
			if err := cmd.Start(); err != nil {
				p.mu.Unlock()
				f.Close()
				t.Errorf("%s: %v", p.name, err)
				return
			}
			p.cmd = cmd
			p.starts++
			p.mu.Unlock()
			if first {
				close(started)
			}
			_ = cmd.Wait()
			f.Close()
			time.Sleep(50 * time.Millisecond)
		}
	}()
	<-started
}

// kill ends the process the way a crash does.
func (p *proc) kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Signal(syscall.SIGKILL)
	}
}

func (p *proc) stop() {
	p.mu.Lock()
	p.stopped = true
	if p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Signal(syscall.SIGKILL)
	}
	p.mu.Unlock()
	<-p.done
}

// env is a botcore deployment for one test: a fresh database, botcore instances as processes, and the fake model and payment service.
type env struct {
	t        *testing.T
	dir      string
	dsn      string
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
	env       []string // more settings for botcore
	// embedded starts cmd/embedded, which is botcore and the example runner in
	// one process, instead of botcore.
	embedded bool
	// jobs starts jobsProcess instead of botcore.
	jobs bool
	// poolConns is how many connections a botcore on Postgres may have open for
	// calls. 0 is its default.
	poolConns int
}

// newDatabase returns the URL of an empty database that is gone after the
// test: a schema in the Postgres that BOTCORE_TEST_DATABASE_URL names, or a
// SQLite file if that is not set.
func newDatabase(t *testing.T) string {
	t.Helper()
	base := os.Getenv("BOTCORE_TEST_DATABASE_URL")
	if base == "" {
		if os.Getenv("BOTCORE_TEST_REQUIRE_DB") == "1" {
			t.Fatal("BOTCORE_TEST_DATABASE_URL is not set")
		}
		return sqliteDatabase(t)
	}
	ctx := context.Background()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	schema := "example_" + hex.EncodeToString(b)
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(ctx)
	})
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	return base + sep + "search_path=" + schema
}

func sqliteDatabase(t *testing.T) string {
	return "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
}

func newEnv(t *testing.T, o envOptions) *env {
	t.Helper()
	botcore, _ := binaries(t)
	e := &env{t: t, dir: t.TempDir(), dsn: newDatabase(t), svc: fakes.NewServer()}
	hs := httptest.NewServer(e.svc)
	e.svcURL = hs.URL

	path, args := botcore, []string{"serve"}
	switch {
	case o.embedded:
		path, args = filepath.Join(buildDir, "embedded"), nil // it migrates by itself
	case o.jobs:
		path, args = must(os.Executable())(t), nil // so does it
	default:
		migrate := exec.Command(botcore, "migrate")
		migrate.Env = append(os.Environ(), "BOTCORE_DATABASE_URL="+e.dsn)
		if out, err := migrate.CombinedOutput(); err != nil {
			t.Fatalf("migrate: %v\n%s", err, out)
		}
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
	if o.poolConns > 0 && !strings.HasPrefix(e.dsn, "sqlite:") {
		o.env = append(o.env, fmt.Sprintf("BOTCORE_DATABASE_URL=%s&pool_max_conns=%d", e.dsn, o.poolConns))
	}
	for i := range o.instances {
		addr := freeAddr(t)
		p := &proc{name: fmt.Sprintf("botcore-%d", i), path: path, args: args, log: filepath.Join(e.dir, fmt.Sprintf("botcore-%d.log", i)),
			env: append([]string{"BOTCORE_DATABASE_URL=" + e.dsn, "BOTCORE_TOKEN=" + token, "BOTCORE_LISTEN=" + addr,
				"BOTCORE_LEASE_TTL=" + o.leaseTTL.String(), "BOTCORE_SWEEP_INTERVAL=100ms",
				"BOTCORE_MAX_ATTEMPTS=" + fmt.Sprint(o.attempts), "EXAMPLE_SERVICES_URL=" + e.svcURL}, o.env...)}
		p.run(t)
		e.botcores = append(e.botcores, p)
		e.urls = append(e.urls, "http://"+addr)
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
	for _, u := range e.urls {
		waitListening(t, strings.TrimPrefix(u, "http://"))
	}
	return e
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
		env: append(crashEnv(crashRate), "BOTCORE_URL="+e.urls[instance%len(e.urls)], "BOTCORE_TOKEN="+token,
			"EXAMPLE_SERVICES_URL="+e.svcURL)}
	p.run(e.t)
	e.runners = append(e.runners, p)
	return p
}

func (e *env) client(instance int) *client.Client {
	return client.New(client.Config{URL: e.urls[instance%len(e.urls)], Token: token})
}

func (e *env) dumpLogs() {
	files, _ := filepath.Glob(filepath.Join(e.dir, "*.log"))
	for _, f := range files {
		b, _ := os.ReadFile(f)
		if len(b) > 4000 {
			b = b[len(b)-4000:]
		}
		e.t.Logf("---- %s (tail)\n%s", filepath.Base(f), b)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func waitListening(t *testing.T, addr string) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if c, err := net.Dial("tcp", addr); err == nil {
			c.Close()
			return
		}
	}
	t.Fatalf("nothing listens on %s", addr)
}

// retry repeats fn until it succeeds, for calls made while instances are
// being killed. An error that a retry can't fix ends it.
func retry[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	for {
		v, err := fn()
		if err == nil || errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrInvalid) || errors.Is(err, core.ErrDenied) {
			return v, err
		}
		select {
		case <-ctx.Done():
			return v, fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(100 * time.Millisecond):
		}
	}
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

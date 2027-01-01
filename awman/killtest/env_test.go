//go:build unix

package killtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	token = "token-of-the-kill-tests"
	repo  = "https://git.example/secret-team/secret-app.git"
	// lease is botcore's lease in most tests. A turn whose runner died ends when
	// that has run out, so it sets how long a test takes. awman's lease has to fit
	// into the last third of it, and outlast a moment in which the machine is busy.
	lease = 3 * time.Second
	// stopTakes is how long the stand-in needs to stop a cancelled sandbox. A
	// container isn't gone at once either, and a runner that didn't wait for it
	// would not be noticed otherwise.
	stopTakes = 150 * time.Millisecond
	// bound is how long a turn may take to end once everything runs again. A
	// restarted botcore takes no thread over for as long as a lease, a runner waits up to
	// 5 seconds before it connects again, and the machine is busy.
	bound = 30 * time.Second
)

// env is one botcore with the machines beside it, for one test.
type env struct {
	t        *testing.T
	ctx      context.Context
	dir      string
	lease    time.Duration
	ledger   *ledger
	addr     string
	botcore  *proc
	c        *client.Client
	machines []*machine
	// journaled has each machine's runtime keep a journal, on a port of its own.
	journaled bool
	// settings go to the top of the configuration of each runner that is added, and
	// stopTakes is how long its awman needs to stop a sandbox. killTakes is the same for
	// one whose lease has ended, which gets no time to end by itself.
	settings             string
	stopTakes, killTakes time.Duration

	mu    sync.Mutex
	turns []*turn
	// tokens are those that agents got for the journal.
	tokens []string
}

// machine is a host with an awman daemon and the runner beside it.
type machine struct {
	e   *env
	dir string
	// daemon is nil if the stand-in runs in the test's own process.
	daemon *proc
	runner *proc
	// journal is where the runner serves the journal, if it does.
	journal string
}

// turn is one that a test has submitted.
type turn struct {
	script
	thread core.ThreadID
	id     core.TurnID
}

// newEnv starts botcore. It has no machine yet.
func newEnv(t *testing.T, lease time.Duration) *env {
	t.Helper()
	bin := binaries(t)
	// The path of a socket has to be short, and that of t.TempDir isn't.
	dir, err := os.MkdirTemp("/tmp", "bck")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	e := &env{t: t, ctx: ctx, dir: dir, lease: lease, ledger: newLedger(t), stopTakes: stopTakes}
	t.Cleanup(func() {
		cancel()
		e.close()
	})
	db := "BOTCORE_DATABASE_URL=sqlite:" + filepath.Join(dir, "botcore.db")
	migrate := exec.Command(filepath.Join(bin, "botcore"), "migrate")
	migrate.Env = append(environ(), db)
	if out, err := migrate.CombinedOutput(); err != nil {
		t.Fatalf("migrate: %v\n%s", err, out)
	}
	key := filepath.Join(dir, "installation.key")
	if out, err := exec.Command(filepath.Join(bin, "botcore"), "key", "create", "--output", key).CombinedOutput(); err != nil {
		t.Fatalf("key create: %v\n%s", err, out)
	}
	for range 10 {
		e.addr = freeAddr(t)
		e.botcore = &proc{name: "botcore", path: filepath.Join(bin, "botcore"), args: []string{"serve"},
			log: filepath.Join(dir, "botcore.log"), env: []string{db, "BOTCORE_INSTALLATION_KEY_FILE=" + key, "BOTCORE_TOKEN=" + token, "BOTCORE_LISTEN=" + e.addr,
				"BOTCORE_LEASE_TTL=" + lease.String(), "BOTCORE_SWEEP_INTERVAL=100ms", "BOTCORE_MAX_ATTEMPTS=5",
				"BOTCORE_DELETION_REDELIVERY=2s"}}
		e.start(e.botcore)
		e.until("botcore to serve", func() bool { return e.botcore.said("botcore is serving") || !e.botcore.running() })
		if e.botcore.running() {
			e.c = client.New(client.Config{URL: "http://" + e.addr, Token: token})
			return e
		}
		if !e.botcore.said("address already in use") {
			break
		}
		_ = os.Remove(e.botcore.log)
	}
	t.Fatalf("botcore doesn't serve\n%s", e.botcore.logged())
	return nil
}

func (e *env) close() {
	for _, m := range e.machines {
		m.runner.kill()
	}
	if e.botcore != nil {
		e.botcore.kill()
	}
	e.ledger.close()
	for _, m := range e.machines {
		if m.daemon != nil {
			m.daemon.stop() // and with it the agents
		}
	}
	for _, a := range e.ledger.alive() {
		daemontest.KillGroup(a.pid)
	}
	if e.t.Failed() {
		e.dumpLogs()
	}
	_ = os.RemoveAll(e.dir)
}

func (e *env) dumpLogs() {
	files, _ := filepath.Glob(filepath.Join(e.dir, "*.log"))
	for _, f := range files {
		b, _ := os.ReadFile(f)
		if len(b) > 6000 {
			b = b[len(b)-6000:]
		}
		e.t.Logf("---- %s (tail)\n%s", filepath.Base(f), b)
	}
	for _, a := range e.ledger.started("") {
		name, _, _ := strings.Cut(a.prompt, "\n")
		e.t.Logf("%s agent %s: pid %d, command %s", a.at.Format(time.StampMilli), name, a.pid, a.command)
	}
	for _, a := range e.ledger.arrivals() {
		e.t.Logf("%s action %s: command %s", a.at.Format(time.StampMilli), a.id, a.command)
	}
}

func (e *env) start(p *proc) {
	e.t.Helper()
	if err := p.start(); err != nil {
		e.t.Fatal(err)
	}
}

// addMachine starts a daemon on a new machine, and a runner beside it that finds
// botcore at url.
func (e *env) addMachine(url string) *machine {
	e.t.Helper()
	bin, n := binaries(e.t), len(e.machines)
	m := e.newMachine(url, "api.sock")
	socket := filepath.Join(m.dir, "api.sock")
	m.daemon = &proc{name: "awman", path: filepath.Join(bin, "fakeawman"), args: []string{m.dir, filepath.Join(bin, "fakeagent")},
		log: filepath.Join(e.dir, fmt.Sprintf("awman-%d.log", n)), env: []string{"KILLTEST_LEDGER=" + e.ledger.srv.URL, "KILLTEST_STOP_TAKES=" + e.stopTakes.String(), "KILLTEST_KILL_TAKES=" + e.killTakes.String()}}
	e.start(m.daemon)
	api, err := daemon.Dial(socket)
	if err != nil {
		e.t.Fatal(err)
	}
	defer api.Close()
	e.until("the daemon to answer", func() bool { _, err := api.Status(e.ctx); return err == nil })
	e.start(m.runner)
	return m
}

// newMachine makes a machine whose runner finds botcore at url and awman at the
// socket in the machine's directory. Nothing is started.
func (e *env) newMachine(url, socket string) *machine {
	e.t.Helper()
	n := len(e.machines)
	m := &machine{e: e, dir: filepath.Join(e.dir, fmt.Sprintf("m%d", n))}
	if err := os.Mkdir(m.dir, 0o700); err != nil {
		e.t.Fatal(err)
	}
	text := fmt.Sprintf("botcore = %q\nawman_socket = %q\nmax_threads = 4\n[[runtime]]\nname = \"coder\"\nagent = \"claude\"\n",
		url, filepath.Join(m.dir, socket))
	text = e.settings + text
	if e.journaled {
		addr := freeAddr(e.t)
		m.journal = "http://" + addr
		_, port, _ := net.SplitHostPort(addr)
		text = fmt.Sprintf("journal_port = %s\n%s", port, strings.Replace(text, "agent = \"claude\"", "agent = \"aw\"\nmanifest = \"journaled\"\njournal = true", 1))
	}
	if err := os.WriteFile(filepath.Join(m.dir, "runner.toml"), []byte(text), 0o600); err != nil {
		e.t.Fatal(err)
	}
	m.runner = m.newRunner(fmt.Sprintf("runner-%d", n))
	e.machines = append(e.machines, m)
	return m
}

// newRunner is another runner for the machine, which isn't started.
func (m *machine) newRunner(name string) *proc {
	return &proc{name: name, path: filepath.Join(binaries(m.e.t), "runner"), args: []string{filepath.Join(m.dir, "runner.toml")},
		log: filepath.Join(m.e.dir, name+".log"),
		// After two thirds of the lease the SDK ends a turn. What is left of the
		// lease has to be enough to stop the command.
		// awman may be away for longer than a test keeps it away.
		env: []string{"BOTCORE_TOKEN=" + token, "KILLTEST_POLL=20ms", "KILLTEST_SETTLE=50ms",
			"KILLTEST_CANCEL_WAIT=" + (m.e.lease / 4).String(), "KILLTEST_DAEMON_WAIT=5s"}}
}

// freeAddr returns an address that nobody listens on. The system gives its port
// to nobody by itself, so that it stays free while botcore is restarted.
func freeAddr(t *testing.T) string {
	t.Helper()
	for range 100 {
		addr := fmt.Sprintf("127.0.0.1:%d", 10000+rand.IntN(22000))
		if ln, err := net.Listen("tcp", addr); err == nil {
			_ = ln.Close()
			return addr
		}
	}
	t.Fatal("found no port that is free")
	return ""
}

// until polls until something is so, and ends the test if that takes too long.
func (e *env) until(what string, ok func() bool) {
	e.t.Helper()
	if !e.waited(ok) {
		e.t.Fatalf("waited too long for %s", what)
	}
}

func (e *env) waited(ok func() bool) bool {
	for end := time.Now().Add(bound); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			return false
		}
	}
	return true
}

// recv waits until the channel closes.
func (e *env) recv(what string, ch <-chan struct{}) {
	e.t.Helper()
	select {
	case <-ch:
	case <-time.After(bound):
		e.t.Fatalf("waited too long for %s", what)
	}
}

// retry repeats a call while botcore is away. An error that trying again can't
// fix ends it.
func retry[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	for {
		v, err := fn()
		if err == nil || errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrInvalid) || errors.Is(err, core.ErrDenied) {
			return v, err
		}
		select {
		case <-ctx.Done():
			return v, fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// newThread makes a thread for the repository.
func (e *env) newThread() core.ThreadID {
	e.t.Helper()
	th, err := retry(e.ctx, func() (core.ThreadID, error) {
		if _, _, err := e.c.PutBot(e.ctx, client.NewBot{Name: "coder", Runtime: "coder", Refs: map[string]string{"repo": repo}}); err != nil {
			return "", err
		}
		return e.c.Create(e.ctx, client.NewThread{Scope: core.Scope{"acme"}, Bot: "coder"})
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return th
}

// submit gives a thread a turn. It can be called while botcore is away.
func (e *env) submit(th core.ThreadID, s script) *turn {
	e.t.Helper()
	e.ledger.expect(s.prompt, th)
	sub, err := retry(e.ctx, func() (client.Submitted, error) {
		return e.c.Submit(e.ctx, th, client.Input{Text: s.prompt, Key: s.name})
	})
	if err != nil {
		e.t.Fatal(err)
	}
	tn := &turn{script: s, thread: th, id: sub.Turn}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.turns = append(e.turns, tn)
	return tn
}

func (e *env) cancel(tn *turn) error {
	_, err := retry(e.ctx, func() (struct{}, error) { return struct{}{}, e.c.CancelTurn(e.ctx, tn.id) })
	return err
}

// events reads a thread's whole log.
func (e *env) events(th core.ThreadID) []core.Event {
	e.t.Helper()
	var all []core.Event
	for {
		page, err := retry(e.ctx, func() (client.Page, error) { return e.c.Events(e.ctx, th, int64(len(all)), 0) })
		if err != nil {
			e.t.Fatal(err)
		}
		all = append(all, page.Events...)
		if int64(len(all)) >= page.LastSeq {
			return all
		}
	}
}

// ending is how a turn ended.
type ending struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	at     time.Time
}

func (e *env) endings(tn *turn) (out []ending) {
	e.t.Helper()
	for _, ev := range e.events(tn.thread) {
		if ev.Type == "turn.ended" && ev.Turn == tn.id {
			end := ending{at: ev.Time}
			if err := json.Unmarshal(ev.Data, &end); err != nil {
				e.t.Fatal(err)
			}
			out = append(out, end)
		}
	}
	return out
}

// end waits until a turn has ended.
func (e *env) end(tn *turn) ending {
	e.t.Helper()
	var ends []ending
	e.until("the turn "+tn.name+" to end", func() bool { ends = e.endings(tn); return len(ends) > 0 })
	return ends[0]
}

func (e *env) wantEnd(tn *turn, status, text string) ending {
	e.t.Helper()
	end := e.end(tn)
	if end.Status != status || !strings.Contains(end.Error, text) {
		e.t.Errorf("the turn %s ended as %s (%s), want %s (%s)", tn.name, end.Status, end.Error, status, text)
	}
	return end
}

// lost is in the error of a turn whose runner went away.
const lost = "lost its runner"

// ids matches awman's ids of sessions, commands and snapshots.
var ids = regexp.MustCompile(`(ses|cmd)_[0-9a-f]{8,}|git-refs\.1\.[0-9a-f]+`)

// finish runs one more turn on each thread, which has to end well, and then
// checks everything that has to be so at the end of a test. The files are those
// that the thread's clone has to have.
//
// Every process has to run again before this. If a runner was killed, its last
// agent can still be alive then: that the next turn waits for its end is what
// the ledger checks when that turn's agent starts.
func (e *env) finish(th core.ThreadID, files ...string) {
	e.t.Helper()
	next := e.submit(th, after("next", files...))
	e.wantEnd(next, "done", "")
	e.check()
}

func (e *env) check() {
	e.t.Helper()
	e.mu.Lock()
	turns := e.turns
	e.mu.Unlock()
	threads := map[core.ThreadID]bool{}
	for _, tn := range turns {
		threads[tn.thread] = true
		status := e.end(tn).Status
		if n := len(e.endings(tn)); n != 1 {
			e.t.Errorf("the turn %s ended %d times", tn.name, n)
		}
		if status != "done" && status != "failed" && status != "cancelled" {
			e.t.Errorf("the turn %s ended as %q", tn.name, status)
		}
		if err := tn.check(e.ledger, status == "done"); err != nil {
			e.t.Error(err)
		}
	}
	// A command ends after its agent, so nothing has to be waited for.
	for _, a := range e.ledger.alive() {
		e.t.Errorf("the agent of command %s (pid %d) is alive at the end", a.command, a.pid)
	}
	if err := e.ledger.check(); err != nil {
		e.t.Error(err)
	}
	for th := range threads {
		e.checkSecrets(th)
	}
}

// checkSecrets looks for what nobody who reads a thread may learn. The agents
// and the stand-in name such things in what only the runner's log may have.
func (e *env) checkSecrets(th core.ThreadID) {
	e.t.Helper()
	e.mu.Lock()
	tokens := slices.Clone(e.tokens)
	e.mu.Unlock()
	for _, ev := range e.events(th) {
		data, err := json.Marshal(ev)
		if err != nil {
			e.t.Fatal(err)
		}
		for _, secret := range append(tokens, repo, "secret-app", e.dir, "api.sock", "gate.sock", buildDir, token, e.addr, "dial tcp") {
			if strings.Contains(string(data), secret) {
				e.t.Errorf("the log has %q: %s", secret, data)
			}
		}
		if id := ids.Find(data); id != nil {
			e.t.Errorf("the log has awman's id %s: %s", id, data)
		}
	}
}

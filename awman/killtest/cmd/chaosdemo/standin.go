//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/script"
	"github.com/prettysmartdev/botcore/sdk/client"
)

// token is botcore's root token here. Everything listens on the loopback, and
// goes with the demo.
const token = "token-of-the-chaos-demo"

// local is what the two worlds of one machine share: the ledger and botcore as
// processes, on SQLite, in a directory of the demo's own.
type local struct {
	bin string // where the programs are
	// root is where the demo's directory is made. The path of a socket has to
	// be short, and that of the system's own temporary directory isn't everywhere.
	root string
	dir  string
	// lease is botcore's. A turn whose runner died ends when it has run out.
	lease time.Duration

	ledgerAt, botcoreAt string
	book, core          *proc
	c                   *client.Client
}

func (l *local) client() *client.Client { return l.c }
func (l *local) ledger() string         { return "http://" + l.ledgerAt }
func (l *local) logs() string           { return l.dir }

// need says which of the programs are missing.
func (l *local) need(names ...string) error {
	for _, name := range names {
		if _, err := os.Stat(filepath.Join(l.bin, name)); err != nil {
			return fmt.Errorf("the program %s is not in %s: `make chaos-demo` builds it there", name, l.bin)
		}
	}
	return nil
}

// begin makes the directory and starts the ledger and botcore.
func (l *local) begin(ctx context.Context, self string) error {
	var err error
	if l.dir, err = os.MkdirTemp(l.root, "bcd"); err != nil {
		return err
	}
	l.ledgerAt = freeAddr()
	l.book = &proc{name: "the ledger", path: self, args: []string{"ledger", "-lifeline", "-listen", l.ledgerAt}, log: filepath.Join(l.dir, "ledger.log")}
	if err := l.book.start(); err != nil {
		return err
	}
	if err := waitFor(ctx, 20*time.Second, "the ledger to listen", func() bool { return dials(l.ledgerAt) }); err != nil {
		return err
	}
	db := "BOTCORE_DATABASE_URL=sqlite:" + filepath.Join(l.dir, "botcore.db")
	migrate := exec.CommandContext(ctx, filepath.Join(l.bin, "botcore"), "migrate")
	migrate.Env = append(environ(), db)
	if out, err := migrate.CombinedOutput(); err != nil {
		return fmt.Errorf("botcore migrate: %w\n%s", err, out)
	}
	key := filepath.Join(l.dir, "installation.key")
	if out, err := exec.CommandContext(ctx, filepath.Join(l.bin, "botcore"), "key", "create", "--output", key).CombinedOutput(); err != nil {
		return fmt.Errorf("botcore key create: %w\n%s", err, out)
	}
	l.botcoreAt = freeAddr()
	l.core = &proc{name: "botcore", path: filepath.Join(l.bin, "botcore"), args: []string{"serve"}, log: filepath.Join(l.dir, "botcore.log"),
		env: []string{db, "BOTCORE_INSTALLATION_KEY_FILE=" + key, "BOTCORE_TOKEN=" + token, "BOTCORE_LISTEN=" + l.botcoreAt, "BOTCORE_LEASE_TTL=" + l.lease.String(),
			"BOTCORE_SWEEP_INTERVAL=100ms", "BOTCORE_MAX_ATTEMPTS=5"}}
	if err := l.startBotcore(ctx); err != nil {
		return err
	}
	l.c = client.New(client.Config{URL: "http://" + l.botcoreAt, Token: token})
	return nil
}

func (l *local) startBotcore(ctx context.Context) error {
	if err := l.core.start(); err != nil {
		return err
	}
	return waitFor(ctx, 30*time.Second, "botcore to serve (see "+l.core.log+")", func() bool { return dials(l.botcoreAt) || !l.core.running() })
}

func (l *local) end(keep bool) {
	if l.core != nil {
		l.core.kill()
	}
	if l.book != nil {
		l.book.kill()
	}
	if l.dir != "" && !keep {
		// awman leaves directories that nobody may write to.
		_ = filepath.WalkDir(l.dir, func(path string, d os.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(path, 0o700)
			}
			return nil
		})
		_ = os.RemoveAll(l.dir)
	}
}

// freeAddr returns an address on the loopback that nobody listens on. The
// system gives its port to nobody by itself, so it stays free while botcore is
// started again.
func freeAddr() string {
	for range 200 {
		addr := fmt.Sprintf("127.0.0.1:%d", 10000+rand.IntN(22000))
		if ln, err := net.Listen("tcp", addr); err == nil {
			_ = ln.Close()
			return addr
		}
	}
	panic("found no port that is free")
}

func dials(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err == nil {
		_ = c.Close()
	}
	return err == nil
}

func waitFor(ctx context.Context, most time.Duration, what string, ok func() bool) error {
	for end := time.Now().Add(most); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) || ctx.Err() != nil {
			return fmt.Errorf("waited %v for %s", most, what)
		}
	}
	return nil
}

// standin is the world of a machine without microVMs. botcore, the runner's
// packages and the ledger are real. awman is cmd/fakeawman and a sandbox is a
// process group that runs cmd/fakeagent, as in the kill tests.
type standin struct {
	local
	why  string // why the stand-ins are used
	self string

	daemon, run *proc
	socket      string
}

func (s *standin) title() string {
	return "Chaos demo with STAND-INS for awman and the sandbox, because " + s.why + ". " +
		"botcore, the runner and the ledger are real; a sandbox is a group of processes, and awman's death and aw are played. It says nothing about a real awman, aw or a microVM."
}

func (s *standin) bound() time.Duration { return time.Minute }

func (s *standin) bot(runtime string) client.NewBot {
	return client.NewBot{Name: runtime, Runtime: runtime, Refs: map[string]string{"repo": "https://git.example/demo/shop.git"}}
}

func (s *standin) prompt(runtime, name string, acts []string) string {
	if runtime == plain {
		return script.Steps(name, acts).Prompt
	}
	// What the model of the journaled fakeagent answers: one call at a time.
	lines := []string{"# " + name}
	for _, act := range acts {
		lines = append(lines, "ask act:"+act)
	}
	return strings.Join(lines, "\n")
}

func (s *standin) start(ctx context.Context) error {
	if err := s.need("botcore", "runner", "fakeawman", "fakeagent"); err != nil {
		return err
	}
	s.lease = 3 * time.Second
	if err := s.begin(ctx, s.self); err != nil {
		return err
	}
	machine := filepath.Join(s.dir, "m")
	if err := os.Mkdir(machine, 0o700); err != nil {
		return err
	}
	s.socket = filepath.Join(machine, "api.sock")
	journal := freeAddr()
	_, journalPort, _ := strings.Cut(journal, ":")
	s.daemon = &proc{name: "the stand-in for awman", path: filepath.Join(s.bin, "fakeawman"), args: []string{machine, filepath.Join(s.bin, "fakeagent")},
		log: filepath.Join(s.dir, "awman.log"), env: []string{"KILLTEST_LEDGER=" + s.ledger(), "KILLTEST_STOP_TAKES=150ms", "KILLTEST_JOURNAL=http://" + journal}}
	if err := s.startDaemon(ctx); err != nil {
		return err
	}
	config := fmt.Sprintf(`botcore = %q
awman_socket = %q
max_threads = 4
journal_port = %s

[[runtime]]
name = %q
agent = "claude"

[[runtime]]
name = %q
agent = "aw"
journal = true
manifest = %q
`, "http://"+s.botcoreAt, s.socket, journalPort, plain, journaled, manifestName)
	file := filepath.Join(machine, "runner.toml")
	if err := os.WriteFile(file, []byte(config), 0o600); err != nil {
		return err
	}
	// The times of the kill tests: the real runner has no settings for them, and
	// waits for much longer than a demo should take.
	s.run = &proc{name: "the runner", path: filepath.Join(s.bin, "runner"), args: []string{file}, log: filepath.Join(s.dir, "runner.log"),
		env: []string{"BOTCORE_TOKEN=" + token, "KILLTEST_POLL=20ms", "KILLTEST_SETTLE=50ms",
			"KILLTEST_CANCEL_WAIT=" + (s.lease / 4).String(), "KILLTEST_DAEMON_WAIT=2s",
			"KILLTEST_STOP_WAIT=5s", "KILLTEST_SNAPSHOT_WAIT=5s"}}
	return s.run.start()
}

func (s *standin) startDaemon(ctx context.Context) error {
	if err := s.daemon.start(); err != nil {
		return err
	}
	return s.answers(ctx, true)
}

// answers waits until the stand-in for awman answers, or until it does no more.
func (s *standin) answers(ctx context.Context, want bool) error {
	api, err := daemon.Dial(s.socket)
	if err != nil {
		return err
	}
	defer api.Close()
	what := "the stand-in for awman to answer"
	if !want {
		what = "the stand-in for awman to be dead"
	}
	return waitFor(ctx, 30*time.Second, what+" (see "+s.daemon.log+")", func() bool {
		_, err := api.Status(ctx)
		return (err == nil) == want
	})
}

// die has the stand-in play awman's death, and back has it play that awman starts
// again. Its process goes on in between, because it keeps in its memory what
// awman keeps on a disk.
func (s *standin) die(ctx context.Context) error {
	if err := s.daemon.signal(syscall.SIGUSR1); err != nil {
		return err
	}
	return s.answers(ctx, false)
}

func (s *standin) back(ctx context.Context) error {
	if err := s.daemon.signal(syscall.SIGUSR2); err != nil {
		return err
	}
	return s.answers(ctx, true)
}

func (s *standin) stop(keep bool) {
	for _, p := range []*proc{s.run, s.daemon} {
		if p != nil {
			p.stop(15 * time.Second) // the stand-in kills its sandboxes then
		}
	}
	if s.book != nil {
		pids, _ := s.agents("")
		for _, pid := range pids {
			daemontest.KillGroup(pid)
		}
	}
	s.end(keep)
}

// agents are the process groups of the agents that the ledger has heard of and
// that are alive. With a prompt, they are those of that prompt.
func (s *standin) agents(prompt string) ([]int, error) {
	var out []int
	ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	recs, err := newBook(s.ledger()).after(ctx, 0, 0)
	for _, r := range recs {
		if r.Kind == "start" && (prompt == "" || r.ID == prompt) && r.PID > 0 && daemontest.GroupAlive(r.PID) {
			out = append(out, r.PID)
		}
	}
	return out, err
}

func (s *standin) sandboxes(context.Context) ([]string, error) {
	pids, err := s.agents("")
	var out []string
	for _, pid := range pids {
		out = append(out, fmt.Sprintf("the process group %d", pid))
	}
	return out, err
}

func (s *standin) kill(ctx context.Context, victim string, t *turn) (string, error) {
	switch victim {
	case sandbox:
		return s.killSandbox(ctx, t)
	case runner:
		return fmt.Sprintf("the runner dies (SIGKILL to the process %d)", s.run.pid()), s.run.crash()
	case awman:
		// The sandbox goes on until the next start, which stops it.
		return "the stand-in for awman dies (it plays that, and keeps what awman has on its disk)", s.die(ctx)
	case botcore:
		return fmt.Sprintf("botcore dies (SIGKILL to the process %d)", s.core.pid()), s.core.crash()
	case machine:
		// As if the machine lost its power: nothing is told, and nothing waits for
		// anything else. Only the ledger, which is the world outside, goes on.
		// The sandbox is last here: awman would hear of its end otherwise.
		s.run.kill()
		if err := s.die(ctx); err != nil {
			return "", err
		}
		s.core.kill()
		pids, err := s.killSandbox(ctx, t)
		return "everything dies at once, as on a machine that loses its power: botcore, the runner, the stand-in for awman (it plays that), and " + pids, err
	}
	return "", errors.New("no such victim")
}

func (s *standin) killSandbox(ctx context.Context, t *turn) (string, error) {
	pids, err := s.agents(t.prompt)
	if err != nil {
		return "", err
	}
	if len(pids) == 0 {
		return "", errors.New("the turn has no sandbox")
	}
	for _, pid := range pids {
		daemontest.KillGroup(pid)
	}
	err = waitFor(ctx, 10*time.Second, "the sandbox to be gone", func() bool {
		left, err := s.agents(t.prompt)
		return err == nil && len(left) == 0
	})
	return fmt.Sprintf("the sandbox dies (SIGKILL to the process group %d)", pids[0]), err
}

func (s *standin) restore(ctx context.Context, victim string) (string, error) {
	switch victim {
	case sandbox:
		return "", nil // awman starts no sandbox again
	case runner:
		return "the runner", s.run.start()
	case awman:
		return "the stand-in for awman", s.back(ctx)
	case botcore:
		return "botcore", s.startBotcore(ctx)
	case machine:
		if err := s.back(ctx); err != nil {
			return "", err
		}
		if err := s.startBotcore(ctx); err != nil {
			return "", err
		}
		return "the stand-in for awman, botcore, the runner", s.run.start()
	}
	return "", errors.New("no such victim")
}

// Package daemontest is a stand-in for the awman daemon. It serves awman's API
// on a real Unix socket, and behaves as awman 0.16 does, also where that is
// awkward. The agent in a sandbox is a function of the test.
//
// It can be killed and started again. What awman stores outlives that. The
// sandboxes go on while the daemon is dead, because they are not part of it, and it
// stops them when it is back.
package daemontest

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

const (
	// Version is the awman version that the stand-in says it is.
	Version = "0.16.0"
	// DefaultMaxJobs is how many commands run at once, unless MaxJobs says
	// something else.
	DefaultMaxJobs = 8
	// stopLimit is how long the stand-in waits for an agent function to return
	// after its sandbox was stopped. After that it says what awman says if it
	// could not see a sandbox go.
	stopLimit = 5 * time.Second
)

// Agent plays the agent of a command. The command is done if it returns nil,
// and has failed if it returns an error. A *Failure sets the error's code and
// stage.
//
// ctx ends when the sandbox is stopped or killed. The function should return
// soon after, because a real process would be gone at once.
type Agent func(ctx context.Context, run *Run) error

// Failure is an error with one of awman's codes. Stage is how far awman had come.
// Left empty, a command failed in "step" and the setup of a session in "clone".
type Failure struct{ Code, Message, Stage string }

func (f *Failure) Error() string { return f.Message }

// Daemon is the stand-in. Its methods are safe for concurrent use.
type Daemon struct {
	t      host
	dir    string
	socket string
	agents sync.WaitGroup

	mu sync.Mutex
	// life counts the starts. A handler or a timer that belongs to an earlier
	// one does nothing any more.
	life    int
	up      bool
	server  *http.Server
	changed chan struct{} // closed and replaced when anything changes

	// What awman has in its database.
	sessions []*session
	commands []*command
	keys     map[string]*answer

	// store is the remote side of the snapshots. It isn't part of the daemon.
	store *store

	// What the test has set.
	agent         Agent
	setup         func(ctx context.Context, s Session) error
	maxJobs       int
	holdLaunch    bool
	slowCancel    time.Duration
	leaveCancel   bool
	refuseResume  string
	profileSticks bool
	lateEvents    bool
	slowStart     time.Duration
	failPush      *Failure
	skipPush      bool
	beforePush    func(command string)
	loseAnswers   int
	secretsOff    bool
	hostAddress   string // empty if awman gives none
	snapshotsOff  bool
	holdSnapshots bool
	look          func(session string) (string, bool) // see Look
	failSnapshots string
	busyReleases  int
	incomplete    [2]string // the path and the reason of what a snapshot would miss
	leasesOff     bool
	shortestLease time.Duration
	slowKill      time.Duration
}

// session is awman's record of a clone.
type session struct {
	id, repo, branch, base string
	push                   bool
	labels                 map[string]string
	status                 string
	setup, setupError      string
	setupStage, setupCode  string
	created                string
	closed                 string
	stopSetup              context.CancelFunc
	profiles               map[string]*profile

	files                     string // what the clone holds
	remote                    string // what its branch held on the remote when the clone last had it
	pushedSince               bool   // awman pushed, or had nothing new to push, since the last snapshot
	snapshotKey, snapshotFrom string
	// lease is that of the session's last owner, or nil.
	lease *lease
	// epoch is the highest lease epoch that the session has seen, also in a
	// request for a snapshot.
	epoch uint64
	// leftovers are the sandboxes that awman still had to stop after their
	// command had ended.
	leftovers []*Run
	// snapshots are those that the session knows, the latest last.
	snapshots []*snapshot
}

// profile is where an agent keeps its conversations. awman has it once per
// clone, agent and name.
type profile struct {
	conversations map[string]bool
	// left is a sandbox that awman lost sight of. The profile can't be used
	// until awman has seen that it is gone.
	left *Run
	// closing is a profile that awman has not finished with: a run in it
	// ended before the agent had named its conversation. The profile can't be
	// used until it is closed with "agents profile close".
	closing bool
}

// command is awman's record of a prompt.
type command struct {
	id              string
	sub             string // the subcommand
	session         *session
	key             string
	args            []string
	opts            options
	labels          map[string]string
	header          http.Header
	status          string
	attempt, starts int
	queued, started string
	begun           time.Time // when it left the queue
	finished        string
	cancelled       string // when Cancel was asked for
	over            string // the code of the lease's end that ends the command, or empty
	epoch           *uint64
	onRestart       string
	result          map[string]any
	code            string // of the failure
	events          []event
	read            int // how many events have been sent to someone
	run             *Run
	execution       string
	// secretNames are stored with the command, and secrets only in memory,
	// until the command has ended.
	secretNames []string
	secrets     map[string]string
}

// Start starts a stand-in that ends with the test. Without an Agent, every
// command is done at once.
func Start(t testing.TB) *Daemon {
	t.Helper()
	// A socket's path can't be longer than about 100 bytes, and t.TempDir can.
	dir, err := os.MkdirTemp("", "aw")
	if err == nil && len(dir) > 80 {
		_ = os.Remove(dir)
		dir, err = os.MkdirTemp("/tmp", "aw")
	}
	if err != nil {
		t.Fatal(err)
	}
	d := newDaemon(t, dir)
	t.Cleanup(func() {
		d.close()
		_ = os.RemoveAll(dir)
	})
	d.Restart()
	return d
}

func newDaemon(t host, dir string) *Daemon {
	return &Daemon{
		t: t, dir: dir, socket: filepath.Join(dir, "api.sock"),
		changed: make(chan struct{}), keys: map[string]*answer{}, store: newStore(), maxJobs: DefaultMaxJobs,
		hostAddress: "127.0.0.1", shortestLease: daemon.ShortestLease,
		agent: func(context.Context, *Run) error { return nil },
	}
}

func (d *Daemon) close() {
	d.Kill()
	d.mu.Lock()
	for _, c := range d.commands {
		if c.run != nil {
			c.run.stop()
		}
	}
	d.mu.Unlock()
	ended := make(chan struct{})
	go func() {
		d.agents.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(2 * stopLimit):
		d.t.Error("an agent or a setup function did not return after its context ended")
	}
}

// Socket is the path of the stand-in's socket. It stays the same over Restart.
func (d *Daemon) Socket() string { return d.socket }

// Home is a data home as awman's, for AWMAN_HOME.
func (d *Daemon) Home() string { return d.dir }

// Client is a new client for the stand-in.
func (d *Daemon) Client() daemon.API {
	c, err := daemon.Dial(d.socket)
	if err != nil {
		d.t.Error(err)
		return nil
	}
	d.t.Cleanup(c.Close)
	return c
}

// Agent sets what plays the agent in every sandbox that starts from now on.
func (d *Daemon) Agent(a Agent) {
	d.set(func() { d.agent = a })
}

// Setup sets what happens while awman sets a new session up. The session is
// ready when the function returns nil, and has failed if it returns an error.
// ctx ends when the daemon is killed or the session is closed. Without it, a
// session is ready at once.
func (d *Daemon) Setup(fn func(ctx context.Context, s Session) error) {
	d.set(func() { d.setup = fn })
}

// MaxJobs sets how many commands run at once.
func (d *Daemon) MaxJobs(n int) {
	d.set(func() { d.maxJobs = n; d.dispatch() })
}

// HoldLaunch keeps commands in the short time after awman took them from the
// queue and before their sandbox starts. If the daemon dies there, a prompt ends as
// one that had started.
func (d *Daemon) HoldLaunch(on bool) {
	d.set(func() {
		d.holdLaunch = on
		for _, c := range d.commands {
			if !on && d.up && c.status == daemon.Running && c.run == nil {
				d.launch(c)
			}
		}
		d.dispatch()
	})
}

// SlowCancel sets how long awman needs to stop a sandbox. The agent goes on
// until then.
func (d *Daemon) SlowCancel(wait time.Duration) {
	d.set(func() { d.slowCancel = wait })
}

// LeaveSandbox sets that awman can't stop a sandbox. A cancelled command then
// ends while its agent goes on, and awman says so. It takes no command for the
// session until the sandbox is gone. awman keeps trying, so it stops them all once
// this is called with false.
func (d *Daemon) LeaveSandbox(on bool) {
	d.set(func() {
		d.leaveCancel = on
		for _, s := range d.sessions {
			for _, r := range s.leftovers {
				if !on && d.up && !r.returned {
					r.stop()
				}
			}
		}
	})
}

// ProfileSticks has a cancelled run leave its profile closing, as awman does
// when the run ends before the agent has named its conversation. Every later
// command with the profile is then refused with settings_profile_busy until
// the profile is closed.
func (d *Daemon) ProfileSticks(on bool) {
	d.set(func() { d.profileSticks = on })
}

// RefuseResume has awman refuse every command that is to go on in a
// conversation, with the given code and before it starts anything. awman does
// that with native_capability_unavailable when it can't hand a conversation to
// the agent any more, for example after a run that it lost. An empty code ends
// it.
func (d *Daemon) RefuseResume(code string) {
	d.set(func() { d.refuseResume = code })
}

// LateEvents keeps the events of a command back until it has ended. awman does
// that with an agent that writes little, because it only passes on what it has
// written to its log. If the daemon dies before that, they are lost.
func (d *Daemon) LateEvents(on bool) {
	d.set(func() { d.lateEvents = on })
}

// SlowStart is for how long after a command has left the queue there is nothing of it
// to follow yet. awman needs a few milliseconds for that. A stream that is opened in
// that time, or while the command is queued, is told that it waits, and gets the
// command's events only when it has ended, as LateEvents has it for all: awman looks
// for such a stream only once a second, and what it missed by then holds the rest up.
// With 0, which is the default, every stream gets the events as they happen.
func (d *Daemon) SlowStart(wait time.Duration) {
	d.set(func() { d.slowStart = wait })
}

// FailPush makes every push fail in this way, or succeed again with nil.
func (d *Daemon) FailPush(f *Failure) {
	d.set(func() { d.failPush = f })
}

// SkipPush has commands end as awman ends one that it finds after it was
// killed between the agent's end and the push: done, with the files in the
// clone, nothing committed or pushed, and no word on a push in the result.
func (d *Daemon) SkipPush(on bool) {
	d.set(func() { d.skipPush = on })
}

// BeforePush has fn run each time an agent has ended well, after awman noted that
// and before it pushes the work. The sandbox still counts as running until fn
// returns. A daemon that is killed in fn never pushes the work.
func (d *Daemon) BeforePush(fn func(command string)) {
	d.set(func() { d.beforePush = fn })
}

// SecretsOff has the stand-in behave as an awman without command secrets: it
// takes no notice of them.
func (d *Daemon) SecretsOff(on bool) {
	d.set(func() { d.secretsOff = on })
}

// HostAddress sets the address that awman gives for a process of the machine
// that its sandboxes are to reach. With an empty one, awman gives none, as one
// that doesn't know of it. The real one can only change over a restart, which
// is up to the test. It is 127.0.0.1 at first.
func (d *Daemon) HostAddress(address string) {
	d.set(func() { d.hostAddress = address })
}

// LoseAnswers breaks the connection instead of answering the next n requests
// that change something. Their work is done all the same. Go's HTTP client
// sends some requests again by itself then, and each of these counts.
func (d *Daemon) LoseAnswers(n int) {
	d.set(func() { d.loseAnswers = n })
}

func (d *Daemon) set(fn func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	fn()
	d.notify()
}

// notify wakes everyone who waits for a change. It needs the lock.
func (d *Daemon) notify() {
	close(d.changed)
	d.changed = make(chan struct{})
}

// Kill ends the daemon as SIGKILL does. Its connections break and its socket
// refuses new ones. The sandboxes go on, and awman never hears of how they end.
// It does nothing if the daemon is dead.
func (d *Daemon) Kill() {
	d.mu.Lock()
	if !d.up {
		d.mu.Unlock()
		return
	}
	d.up = false
	d.life++
	for _, c := range d.commands {
		c.secrets = nil
		if c.run != nil {
			c.run.lost = true
		}
	}
	for _, s := range d.sessions {
		if s.stopSetup != nil {
			s.stopSetup()
		}
	}
	server := d.server
	d.notify()
	d.mu.Unlock()
	_ = server.Close()
}

// Restart starts the daemon again, and kills it first if it runs. It does with
// what it finds what awman does:
//
//   - A running command that was being cancelled ends as cancelled.
//   - One with --automation whose agent had ended well is done. Its result says
//     nothing of a push, and there was none.
//   - Any other one with --automation ends with the error execution_lost, also under a lease.
//   - Any other one under a lease ends as cancelled, with daemon_restarted.
//   - Any other prompt ends with execution_lost, unless it was submitted with
//     on_restart: rerun. Then it is queued again, with the next attempt, as is a
//     command that is no prompt.
//   - The sandboxes of all these are stopped, and nothing starts in a session before
//     they are gone.
//   - A queued command stays queued. If it had secrets, they are lost, and it
//     fails with secrets_lost when its turn comes.
//   - A lease goes on with the time that is left of it. One that ran out in the
//     meantime ends before anything starts.
//   - A session that was being set up has failed, and is closed.
//   - A pending snapshot has failed, with daemon_restarted.
//
// Of a running command, awman still has the events that somebody has read. The
// others are lost, and new ones take their numbers.
func (d *Daemon) Restart() {
	d.Kill()
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, s := range d.sessions {
		s.failPending("daemon_restarted", "awman stopped before the snapshot was stored")
		if s.status != closed && s.setup != daemon.SetupReady {
			if s.setup != daemon.SetupFailed {
				s.setup, s.setupError, s.setupStage = daemon.SetupFailed, "Server restarted during session setup", "server_restart"
			}
			s.close()
		}
	}
	for _, c := range d.commands {
		if c.status == daemon.Running {
			d.recover(c)
		}
	}
	for _, s := range d.sessions {
		left := s.leftovers
		s.leftovers = nil
		for _, r := range left {
			d.sweep(s, r)
		}
		for _, p := range s.profiles {
			p.look()
		}
		d.lapse(s)
		d.drain(s)
	}

	_ = os.Remove(d.socket)
	l, err := net.Listen("unix", d.socket)
	if err != nil {
		d.t.Errorf("starting the stand-in for awman: %v", err)
		return
	}
	// A daemon that is killed leaves its socket behind.
	l.(*net.UnixListener).SetUnlinkOnClose(false)
	d.life++
	d.up = true
	for _, s := range d.sessions {
		if s.lease != nil && s.lease.state == daemon.LeaseHeld {
			d.watch(s)
		}
	}
	d.server = &http.Server{Handler: d.routes(d.life), ErrorLog: log.New(discard{}, "", 0)}
	go func(s *http.Server) { _ = s.Serve(l) }(d.server)
	d.writeAddress()
	d.dispatch()
	d.notify()
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

// recover settles a command that ran when the daemon died.
func (d *Daemon) recover(c *command) {
	c.events = c.events[:c.read]
	if c.run != nil {
		c.session.leftovers = append(c.session.leftovers, c.run)
	}
	const message = "awman stopped while this execution was running; it was finalized without replay (use an explicit native resume to continue)"
	lost := func(result map[string]any) {
		result["exit_code"], result["outcome"], result["error"] = 1, "error", message
		result["failure"] = map[string]any{"stage": "step", "code": daemon.ExecutionLost, "message": message}
		d.end(c, daemon.Failed, daemon.ExecutionLost, result)
	}
	switch {
	case c.opts.automation != "" && c.run != nil:
		automation := map[string]any{
			"execution_id": c.execution, "native_session_id": nil, "last_turn_id": nil,
			"native_start_mode": "default", "workspace_access": "read_write", "status_support": "none",
			"completion_verified": false, "output_status": "incomplete", "cleanup_status": "pending",
		}
		switch {
		case c.over != "":
			result := cancelledResult("step", c.over)
			result["automation"], result["outcome"] = automation, "aborted"
			d.end(c, daemon.Cancelled, c.over, result)
			return
		case c.cancelled != "":
			d.end(c, daemon.Cancelled, "", map[string]any{"automation": automation, "exit_code": 130, "outcome": "aborted"})
			return
		case c.run.ended:
			automation["native_session_id"], automation["cleanup_status"] = c.run.conversation, "complete"
			automation["completion_verified"], automation["output_status"] = true, "complete"
			c.profile().conversations[c.run.conversation] = true
			d.end(c, daemon.Done, "", map[string]any{"automation": automation, "exit_code": 0, "outcome": "done"})
			return
		}
		lost(map[string]any{"automation": automation})
	case c.over != "":
		d.end(c, daemon.Cancelled, c.over, cancelledResult("step", c.over))
	case c.cancelled != "":
		d.end(c, daemon.Cancelled, "cancelled", cancelledResult("step", "cancelled"))
	case c.opts.automation != "":
		lost(map[string]any{})
	case c.epoch != nil:
		d.end(c, daemon.Cancelled, daemon.Restarted, cancelledResult("step", daemon.Restarted))
	case c.sub != closeProfile && c.onRestart != "rerun":
		lost(map[string]any{})
	default:
		c.run = nil
		c.status, c.started = daemon.Queued, ""
		c.attempt++
	}
}

// writeAddress writes the file that says where the daemon is.
func (d *Daemon) writeAddress() {
	dir := filepath.Join(d.dir, "data", "daemon")
	data, err := json.Marshal(map[string]any{
		"version": Version, "protocol": map[string]int{"api": 1, "frontend": 1}, "pid": os.Getpid(),
		"transport": map[string]string{"kind": "unix_socket", "address": d.socket}, "started_at": now(),
	})
	if err == nil {
		err = os.MkdirAll(dir, 0o700)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "server.json"), data, 0o600)
	}
	if err != nil {
		d.t.Errorf("starting the stand-in for awman: %v", err)
	}
}

// KillSandbox ends a command's sandbox as if the machine had run out of memory
// for it. It reports whether there was one that ran.
func (d *Daemon) KillSandbox(command string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	c := d.command(command)
	if c == nil || c.run == nil || !c.run.alive() {
		return false
	}
	c.run.killed = true
	d.stopSandbox(c, c.run)
	return true
}

// Session is what a test can see of a session.
type Session struct {
	ID, Repo, Branch, Base string
	Push                   bool
	Labels                 map[string]string
	// Status is "active", "closing" or "closed", and Setup as in
	// daemon.Session.
	Status, Setup string
	// SnapshotKey and SnapshotFrom are empty for a session without them.
	SnapshotKey, SnapshotFrom string
	// Owner and Epoch are those of the session's last lease, and LeaseState is what
	// became of it, as in daemon.Session.
	Owner      string
	Epoch      uint64
	LeaseState string
}

// Command is what a test can see of a command.
type Command struct {
	ID, Session, Status string
	// Subcommand is "exec prompt", or "agents profile close".
	Subcommand string
	Attempt    int
	// Starts counts the sandboxes that were started for the command.
	Starts int
	// Code is awman's code for why the command failed, or empty.
	Code string
	// Key is the idempotency key, Args the arguments as they came, and Header
	// the header of the request.
	Key    string
	Args   []string
	Header http.Header
	Labels map[string]string
	// The rest is what awman read from Args.
	Agent, Model, Profile, Resume, Prompt string
	// SecretNames are the names of the command's secrets. awman never shows
	// their values.
	SecretNames []string
	// CancelAsked says that somebody asked to cancel the command.
	CancelAsked bool
	// Epoch is the lease's that the command was submitted with, or
	// daemon.NoLease, and OnRestart what it asked for, or empty.
	Epoch     uint64
	OnRestart string
}

// Sessions lists every session there ever was, the oldest first.
func (d *Daemon) Sessions() []Session {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]Session, len(d.sessions))
	for i, s := range d.sessions {
		out[i] = s.view()
	}
	return out
}

// Commands lists every command there ever was, the oldest first.
func (d *Daemon) Commands() []Command {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]Command, len(d.commands))
	for i, c := range d.commands {
		out[i] = Command{
			Subcommand: c.sub,
			ID:         c.id, Session: c.session.id, Status: c.status, Attempt: c.attempt, Starts: c.starts, Code: c.code,
			Key: c.key, Args: slices.Clone(c.args), Header: c.header.Clone(), Labels: c.labels,
			Agent: c.opts.agent, Model: c.opts.model, Profile: c.opts.profile, Resume: c.opts.resume, Prompt: c.opts.prompt,
			CancelAsked: c.cancelled != "", SecretNames: slices.Clone(c.secretNames), OnRestart: c.onRestart,
		}
		if c.epoch != nil {
			out[i].Epoch = *c.epoch
		}
	}
	return out
}

// Starts counts the sandboxes that were started with a prompt.
func (d *Daemon) Starts(prompt string) int {
	n := 0
	for _, c := range d.Commands() {
		if c.Prompt == prompt {
			n += c.Starts
		}
	}
	return n
}

// Alive lists the commands whose sandbox runs now. One that awman lost sight of
// is among them.
func (d *Daemon) Alive() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for _, r := range d.sandboxes() {
		if r.alive() {
			out = append(out, r.Command)
		}
	}
	return out
}

func now() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000Z") }

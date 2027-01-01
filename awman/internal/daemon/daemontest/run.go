package daemontest

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

const (
	active  = "active"
	closing = "closing"
	closed  = "closed"
)

// ErrGone is what Do returns once the sandbox is gone.
var ErrGone = errors.New("the sandbox is gone")

// Run is a sandbox with an agent in it. Its methods are safe for concurrent
// use, so an agent can use several tools at the same time.
type Run struct {
	d *Daemon
	c *command

	// Command and Session are awman's ids.
	Command, Session string
	Agent, Model     string
	Prompt           string
	Profile, Resume  string
	Labels           map[string]string
	Attempt          int
	// Env is what the command's overlays put into the agent's environment. A
	// secret that no overlay asks for is not in it.
	Env map[string]string

	// The rest needs the daemon's lock.
	cancel       context.CancelFunc
	returned     bool // the agent function has returned
	stopped      bool // the sandbox was stopped or killed
	killed       bool // by KillSandbox
	lost         bool // awman doesn't watch it any more
	ended        bool // awman has noted that the agent ended well
	conversation string
	message      string
	commit       string
}

func (r *Run) alive() bool { return !r.returned && !r.stopped }

// stop ends the sandbox. What the agent does from now on has no effect.
func (r *Run) stop() {
	r.stopped = true
	r.cancel()
}

// Alive reports whether the sandbox still runs.
func (r *Run) Alive() bool {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	return r.alive()
}

// Output writes a line, as the agent does to its standard output.
func (r *Run) Output(line string) { r.emit("stdout_line", line) }

// Stderr writes a line to the standard error.
func (r *Run) Stderr(line string) { r.emit("stderr_line", line) }

// Activity reports something the agent does. The kind is one of the Activity
// constants of the package daemon. awman cuts the summary to 200 characters.
func (r *Run) Activity(kind, summary string) {
	if s := []rune(summary); len(s) > 200 {
		summary = string(s[:200])
	}
	r.emit("step_activity", map[string]any{"kind": kind, "summary": summary})
}

func (r *Run) emit(kind string, data any) {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	if r.alive() && !r.lost {
		r.c.log(kind, data)
		r.d.notify()
	}
}

// Conversation sets the agent's own id of its conversation. Without it, the
// stand-in makes one up, or goes on with the one that the command names. awman
// passes the id on when the agent has ended, and never if the daemon died
// before that.
func (r *Run) Conversation(id string) { r.set(func() { r.conversation = id }) }

// Message sets the agent's last message. awman also writes it as output.
func (r *Run) Message(text string) { r.set(func() { r.message = text }) }

// Commit says that the agent left changes, and which commit awman makes of
// them. awman pushes it if the session pushes and the agent ends well.
func (r *Run) Commit(sha string) { r.set(func() { r.commit = sha }) }

// Write changes what the session's clone holds, as SetFiles does. It returns
// ErrGone if the sandbox is gone. The loss of the daemon doesn't matter to it.
func (r *Run) Write(files string) error {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	if !r.alive() {
		return ErrGone
	}
	r.c.session.files = files
	return nil
}

func (r *Run) set(fn func()) {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	fn()
}

// Do does something outside the sandbox, such as a call to another service. It
// does nothing and returns ErrGone if the sandbox is gone. The loss of the
// daemon doesn't matter to it.
func (r *Run) Do(action func()) error {
	if !r.Alive() {
		return ErrGone
	}
	action()
	return nil
}

func newID(prefix string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

// Everything below needs the daemon's lock, unless it says otherwise.

func (d *Daemon) command(id string) *command {
	for _, c := range d.commands {
		if c.id == id {
			return c
		}
	}
	return nil
}

func (d *Daemon) session(id string) *session {
	for _, s := range d.sessions {
		if s.id == id {
			return s
		}
	}
	return nil
}

// running returns the command that runs in a session, or nil.
func (d *Daemon) running(s *session) *command {
	for _, c := range d.commands {
		if c.session == s && c.status == daemon.Running {
			return c
		}
	}
	return nil
}

// dispatch starts what can start: one command per session, the oldest first,
// and no more than maxJobs in all.
func (d *Daemon) dispatch() {
	for d.up && d.startNext() {
	}
}

// startNext starts one command, and reports whether it found one.
func (d *Daemon) startNext() bool {
	n := 0
	busy := map[*session]bool{}
	for _, c := range d.commands {
		if c.status == daemon.Running {
			busy[c.session] = true
			n++
		}
	}
	if n >= d.maxJobs {
		return false
	}
	for _, c := range d.commands {
		if c.status != daemon.Queued || busy[c.session] || c.session.setup != daemon.SetupReady || c.session.occupied() {
			continue
		}
		c.status, c.started, c.begun = daemon.Running, now(), time.Now()
		c.run, c.events, c.read = nil, nil, 0
		if c.attempt > 1 {
			c.log("status_message", map[string]any{"phase": "info", "message": "re-queued after restart"})
		}
		c.log("status_message", map[string]any{"phase": "info", "message": "exec prompt: using agent '" + c.opts.agent + "'"})
		if !d.holdLaunch {
			d.launch(c)
		}
		return true
	}
	return false
}

// launch starts the sandbox of a command, or ends the command if awman would
// not start one.
func (d *Daemon) launch(c *command) {
	refuse := func(code, message string) {
		// Nothing has started, so awman says nothing of a sandbox.
		d.end(c, daemon.Failed, code, map[string]any{
			"exit_code": 1, "outcome": "error", "error": message,
			"failure": map[string]any{"stage": "preflight", "code": code, "message": message},
		})
		d.settle(c.session)
	}
	if c.sub == closeProfile {
		// It stops a sandbox of the profile that still runs.
		p := c.profile()
		if p.left != nil && p.left.alive() {
			if d.leaveCancel {
				refuse("profile_cleanup_unconfirmed", "the profile's sandbox could not be stopped")
				return
			}
			p.left.stop()
		}
		p.left, p.closing = nil, false
		d.end(c, daemon.Done, "", map[string]any{"exit_code": 0, "outcome": "success"})
		d.settle(c.session)
		return
	}
	if len(c.secretNames) > 0 && c.secrets == nil {
		refuse(daemon.SecretsLost, "the command's secrets were lost when awman was started again; submit it again")
		return
	}
	if c.opts.agent == "aw" && c.opts.automation != "" {
		refuse("status_support_insufficient", "exec prompt --automation="+c.opts.automation+": agent `aw` has no lifecycle that awman can go by")
		return
	}
	if c.opts.profile != "" {
		p := c.profile()
		if p.closing {
			refuse("settings_profile_busy", "settings profile busy: the profile is closing")
			return
		}
		if p.left != nil {
			refuse("settings_profile_busy", "settings profile busy: previous execution cleanup is unconfirmed")
			return
		}
		if code := d.refuseResume; c.opts.resume != "" && code != "" {
			refuse(code, "the agent's conversation can't be resumed")
			return
		}
		if c.opts.resume != "" && !p.conversations[c.opts.resume] {
			refuse("native_session_not_found", "native session not found in this profile")
			return
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &Run{
		d: d, c: c, Command: c.id, Session: c.session.id, Agent: c.opts.agent, Model: c.opts.model,
		Prompt: c.opts.prompt, Profile: c.opts.profile, Resume: c.opts.resume, Labels: maps.Clone(c.labels),
		Attempt: c.attempt, cancel: cancel, conversation: c.opts.resume, Env: map[string]string{},
	}
	for _, name := range strings.Fields(c.opts.overlays) {
		if value, ok := c.secrets[name]; ok {
			r.Env[name] = value
		}
	}
	if r.conversation == "" {
		r.conversation = newID("conversation")
	}
	c.run = r
	c.starts++
	c.execution = newID("exe")
	play := d.agent
	d.agents.Add(1)
	go func() {
		defer d.agents.Done()
		// This stays if the function ends with runtime.Goexit, as t.Fatal does.
		err := errors.New("the agent function did not return")
		defer func() {
			cancel()
			d.mu.Lock()
			defer d.mu.Unlock()
			r.returned = true
			d.exited(c, r, err)
			if d.up { // something can wait for a sandbox that awman was still stopping
				d.settle(c.session)
				d.dispatch()
			}
			d.notify()
		}()
		if err = play(ctx, r); err == nil {
			d.ended(r)
		}
	}()
}

// ended notes that an agent has ended well, and lets the test do something before
// awman pushes the work. It is called without the lock.
func (d *Daemon) ended(r *Run) {
	d.mu.Lock()
	well, before := !r.lost && !r.stopped, d.beforePush
	r.ended = well
	d.mu.Unlock()
	if well && before != nil {
		before(r.Command)
	}
}

// stopSandbox stops a sandbox and has the command end, even if the agent
// function doesn't return.
func (d *Daemon) stopSandbox(c *command, r *Run) {
	r.stop()
	life := d.life
	time.AfterFunc(stopLimit, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.life == life && !r.returned && !r.lost {
			d.exited(c, r, errors.New("the agent did not stop"))
			d.notify()
		}
	})
	d.notify()
}

// cancelCommand does what awman does for a cancel request.
func (d *Daemon) cancelCommand(c *command) {
	switch {
	case c.status == daemon.Queued:
		d.end(c, daemon.Cancelled, "cancelled", cancelledResult("preflight", "cancelled"))
	case c.status == daemon.Running && c.cancelled == "":
		c.cancelled = now()
		if c.run == nil {
			// Its sandbox had not started.
			d.end(c, daemon.Cancelled, "cancelled", cancelledResult("step", "cancelled"))
			d.settle(c.session)
			d.dispatch()
			return
		}
		if d.slowCancel <= 0 {
			d.stopCancelled(c, c.run)
			return
		}
		life, r := d.life, c.run
		time.AfterFunc(d.slowCancel, func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.life == life && !r.lost && !r.returned {
				d.stopCancelled(c, r)
				d.notify()
			}
		})
	}
}

func (d *Daemon) stopCancelled(c *command, r *Run) {
	if !d.leaveCancel {
		d.stopSandbox(c, r)
		return
	}
	d.exited(c, r, context.Canceled)
}

// exited ends a command whose agent has ended, or that awman gave up on.
func (d *Daemon) exited(c *command, r *Run, err error) {
	if r.lost || c.run != r || c.status != daemon.Running {
		return
	}
	gone := r.returned
	if r.lost = !gone; !gone {
		c.session.leftovers = append(c.session.leftovers, r)
	}
	result := map[string]any{"git": map[string]any{
		"branch": c.session.branch, "base_sha": "", "head_sha": r.commit, "dirty": false,
		"changed_files": []string{}, "changed_files_truncated": false,
	}}
	if c.opts.profile != "" {
		p := c.profile()
		p.conversations[r.conversation] = true
		cleanup := "complete"
		if !gone {
			cleanup = "pending"
			p.left = r
		}
		if c.opts.automation != "" {
			result["automation"] = map[string]any{
				"execution_id": c.execution, "native_session_id": r.conversation, "last_turn_id": newID("turn"),
				"native_start_mode": "default", "workspace_access": "read_write", "status_support": "full",
				"completion_verified": err == nil, "output_status": "complete", "cleanup_status": cleanup,
			}
			c.log("agent_identity", map[string]any{"execution_id": c.execution, "native_session_id": r.conversation})
		}
	}
	if r.killed {
		err = errors.New("the agent exited with status 137")
	}
	status, code := daemon.Done, ""
	fail := func(stage, name, message string) {
		status, code = daemon.Failed, name
		result["exit_code"], result["outcome"], result["error"] = 1, "error", message
		result["failure"] = map[string]any{"stage": stage, "code": name, "message": message}
	}
	switch {
	case c.over != "":
		status, code = daemon.Cancelled, c.over
		maps.Copy(result, cancelledResult("step", c.over))
	case c.cancelled != "":
		status, code = daemon.Cancelled, "cancelled"
		maps.Copy(result, cancelledResult("step", "cancelled"))
		result["cancelled_at"] = c.cancelled
	case err != nil:
		var f *Failure
		isFailure := errors.As(err, &f)
		if c.opts.agent == "aw" && !(isFailure && f.Code != "agent_turn_failed") {
			// Without its automation mode, awman knows only the exit code.
			exit := 1
			if strings.HasSuffix(err.Error(), "exited with status 137") {
				exit = 137
			}
			fail("step", "step_failed", fmt.Sprintf("Command exited with code %d", exit))
			result["exit_code"] = exit
		} else if isFailure {
			fail(cmp.Or(f.Stage, "step"), f.Code, f.Message)
		} else {
			fail("step", "agent_turn_failed", "agent_turn_failed: "+err.Error())
		}
	default:
		result["exit_code"], result["outcome"] = 0, "done"
		if r.message != "" {
			result["final_message"] = r.message
			c.log("stdout_line", r.message)
		}
		// after is what the branch comes after once this session has pushed,
		// or found nothing new to push.
		after := func() {
			ids := []string{c.session.snapshotFrom}
			for _, n := range c.session.snapshots {
				ids = append(ids, n.ID)
			}
			d.store.pushed(branch{c.session.repo, c.session.branch}, c.session.files, ids)
			c.session.remote, c.session.pushedSince = c.session.files, true
		}
		switch {
		case !c.session.push:
		case d.skipPush:
			delete(result, "git")
		case r.commit == "":
			result["pushed"] = nil
			if d.store.branch(branch{c.session.repo, c.session.branch}) == c.session.files && c.session.remote == c.session.files {
				// Nothing new to push: the branch has all that the clone has.
				after()
			}
		case d.failPush != nil:
			result["pushed"] = nil
			fail("push", d.failPush.Code, d.failPush.Message)
		case d.store.branch(branch{c.session.repo, c.session.branch}) != c.session.remote:
			// Someone else pushed to the branch since this clone had it.
			result["pushed"] = nil
			fail("push", "push_failed", "the remote rejected the push (non-fast-forward)")
		default:
			after()
			result["pushed"] = map[string]any{"remote": "origin", "branch": c.session.branch, "sha": r.commit}
		}
	}
	d.end(c, status, code, result)
	d.settle(c.session)
	d.dispatch()
}

// end stores how a command ended.
func (d *Daemon) end(c *command, status, code string, result map[string]any) {
	c.status, c.code, c.result, c.finished = status, code, result, now()
	c.secrets = nil
	if d.profileSticks && status == daemon.Cancelled && c.opts.profile != "" && c.starts > 0 {
		c.profile().closing = true
	}
	c.log("command_status", map[string]any{"status": status, "exit_code": result["exit_code"], "error": result["error"], "result": result})
	c.log("done", nil)
}

// settle does what awman does with a session once a command in it has ended.
func (d *Daemon) settle(s *session) {
	for _, p := range s.profiles {
		p.look()
	}
	d.drain(s)
}

// look has awman see whether a sandbox that it lost sight of is gone. awman
// looks when it starts and after each command, and not in between.
func (p *profile) look() {
	if p.left != nil && !p.left.alive() {
		p.left = nil
	}
}

// drain closes a closing session once nothing runs in it.
func (d *Daemon) drain(s *session) {
	if s.status == closing && d.running(s) == nil {
		s.close()
	}
}

func (s *session) close() {
	s.status, s.closed = closed, now()
	if s.stopSetup != nil {
		s.stopSetup()
	}
	s.failPending("session_closed", "the session was closed before the snapshot was stored")
	if l := s.lease; l != nil && l.state == daemon.LeaseHeld {
		l.state = daemon.LeaseFreed
	}
}

func (s *session) view() Session {
	last := lease{}
	if s.lease != nil {
		last = *s.lease
	}
	return Session{
		Owner: last.owner, Epoch: last.epoch, LeaseState: last.state,
		ID: s.id, Repo: s.repo, Branch: s.branch, Base: s.base, Push: s.push,
		Labels: maps.Clone(s.labels), Status: s.status, Setup: s.setup,
		SnapshotKey: s.snapshotKey, SnapshotFrom: s.snapshotFrom,
	}
}

// profile returns the profile that a command uses.
func (c *command) profile() *profile {
	key := c.opts.agent + "/" + c.opts.profile
	p := c.session.profiles[key]
	if p == nil {
		p = &profile{conversations: map[string]bool{}}
		c.session.profiles[key] = p
	}
	return p
}

// sandboxes returns every sandbox there ever was.
func (d *Daemon) sandboxes() []*Run {
	var out []*Run
	for _, c := range d.commands {
		if c.run != nil {
			out = append(out, c.run)
		}
		for _, p := range c.session.profiles {
			if p.left != nil && !slices.Contains(out, p.left) {
				out = append(out, p.left)
			}
		}
	}
	return out
}

func cancelledResult(stage, code string) map[string]any {
	return map[string]any{
		"outcome": "cancelled", "exit_code": 130, "error": code,
		"failure": map[string]any{"stage": stage, "code": code, "message": code},
	}
}

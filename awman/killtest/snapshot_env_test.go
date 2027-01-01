//go:build unix

package killtest

import (
	"context"
	"encoding/json"
	"maps"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	rt "github.com/prettysmartdev/botcore/awman/internal/runner"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/clones"
	"github.com/prettysmartdev/botcore/awman/killtest/internal/times"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// snapshotWait is how long a runner waits for a snapshot. That is much longer
// than it takes, unless a test holds it up.
const snapshotWait = 5 * time.Second

// snaps is an env that knows what awman has stored and what each thread's refs
// are, and holds one against the other after every request that can change
// either. For that, the daemons run in the test's process, and each runner
// talks to its daemon and to botcore through a gate.
type snaps struct {
	*env
	hosts []*host

	mu   sync.Mutex
	over bool
	refs map[core.ThreadID]map[string]string // as botcore has stored them
	// files has those of each snapshot that was ever stored, by its id.
	files map[string]string
	of    map[string]core.ThreadID // whose each one is
	by    map[string]string        // the session that took it
	// gone are the snapshots that were stored and then removed.
	gone map[string]bool
	// again are those that awman named as the newest after it had removed them.
	// awman never does: a session without changes gets a new snapshot then.
	again map[string]bool
	// lost are those that the test has removed behind awman's back.
	lost   map[string]bool
	clones map[string]origin // by the id of the session
	begun  []begun
}

// origin is where a session comes from.
type origin struct {
	from  string // the id of the snapshot, or empty for the branch
	files string // what that had
}

// begun is one start of a sandbox.
type begun struct {
	h               *host
	prompt, session string
	files           string // what the clone had
}

// host is a machine whose daemon runs in the test's process.
type host struct {
	*machine
	s              *snaps
	d              *daemontest.Daemon
	awman, botcore *gate
	net            *proxy
	stopDaemon     func()
	lost           bool // it is gone for good
}

func newSnaps(t *testing.T, lease time.Duration) *snaps {
	return &snaps{
		env: newEnv(t, lease), refs: map[core.ThreadID]map[string]string{}, files: map[string]string{},
		of: map[string]core.ThreadID{}, by: map[string]string{}, gone: map[string]bool{}, again: map[string]bool{}, lost: map[string]bool{}, clones: map[string]origin{},
	}
}

// addHost starts a machine. Its awman keeps its snapshots where those of the
// others do.
func (s *snaps) addHost() *host {
	s.t.Helper()
	bin := binaries(s.t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		s.t.Fatal(err)
	}
	h := &host{s: s, net: newProxy(s.t, l.Addr().String())}
	h.machine = s.newMachine(h.net.url(), "gate.sock")
	h.runner.env = append(h.runner.env, "KILLTEST_STOP_WAIT=5s", "KILLTEST_SNAPSHOT_WAIT="+snapshotWait.String())

	tcp := func(ctx context.Context) (net.Conn, error) { return new(net.Dialer).DialContext(ctx, "tcp", s.addr) }
	h.botcore = newGate(s.t, "http://"+s.addr, tcp, botcoreName)
	h.botcore.done = h.passed
	h.botcore.serve(l)
	if l, err = net.Listen("unix", filepath.Join(h.dir, "gate.sock")); err != nil {
		s.t.Fatal(err)
	}
	unix := func(ctx context.Context) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", filepath.Join(h.dir, "api.sock"))
	}
	h.awman = newGate(s.t, "http://awman", unix, awmanName)
	h.awman.done = h.passed
	h.awman.serve(l)

	d, stop := daemontest.New(h.dir, func(err error) { s.t.Errorf("the stand-in: %v", err) }, func(d *daemontest.Daemon) {
		h.d = d
		d.SlowCancel(stopTakes)
		d.ShortestLease(times.Rule.ShortestAwman)
		if len(s.hosts) > 0 {
			d.ShareSnapshots(s.hosts[0].d)
		}
		c := clones.New(d, h.dir, filepath.Join(bin, "fakeagent"), s.ledger.srv.URL)
		c.Started = h.started
		if h.journal != "" {
			c.Journal = h.journal
			d.Look(c.Look)
		}
		d.Agent(c.Agent())
		d.Setup(func(ctx context.Context, made daemontest.Session) error {
			h.cloned(made)
			return c.Setup(ctx, made)
		})
	})
	h.d, h.stopDaemon = d, sync.OnceFunc(stop)
	s.hosts = append(s.hosts, h)
	s.t.Cleanup(func() {
		s.mu.Lock()
		s.over = true
		s.mu.Unlock()
		h.gone()
	})
	s.start(h.runner)
	return h
}

// gone is the loss of the machine with everything on it.
func (h *host) gone() {
	h.lost = true
	h.runner.kill()
	h.stopDaemon()
}

// rest has the runner end as it does when it is told to: it gives its threads
// up, and what it has not stored yet goes with them.
func (h *host) rest() {
	h.s.t.Helper()
	h.runner.quit()
	h.s.until("the runner to end", func() bool { return !h.runner.running() })
}

// kills returns a hook that kills the host's runner, and a channel that closes
// when that is done.
func (h *host) kills() (func(*http.Request) bool, <-chan struct{}) {
	dead := make(chan struct{})
	return func(*http.Request) bool {
		h.runner.kill()
		close(dead)
		return false
	}, dead
}

// passed hears of every request that can change a ref or a snapshot, when its
// work is done and before the runner knows. The runner waits for the answer, so
// nothing of the thread changes while this looks.
func (h *host) passed(name string, req []byte, status int, answer []byte) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.over {
		return
	}
	switch {
	case status >= 300:
	case name == saveRefs || strings.HasPrefix(name, commit):
		th, refs := stored(name, req)
		if s.refs[core.ThreadID(th)] == nil {
			s.refs[core.ThreadID(th)] = map[string]string{}
		}
		maps.Copy(s.refs[core.ThreadID(th)], refs)
		if s.journaled && strings.HasPrefix(name, commit) {
			defer s.callStored(core.ThreadID(th), strings.TrimPrefix(name, commit), string(req))
		}
	case name == take:
		var got struct {
			ID      string `json:"id"`
			Changed bool   `json:"changed"`
		}
		if err := json.Unmarshal(answer, &got); err != nil {
			s.t.Errorf("awman's answer to a snapshot: %v", err)
		}
		if !got.Changed && s.gone[got.ID] {
			s.again[got.ID] = true
		}
	}
	for th, refs := range s.refs {
		here := map[string]bool{}
		for _, n := range h.d.Snapshots(repo, string(th)) {
			if n.State == daemon.SnapshotStored {
				here[n.ID], s.files[n.ID], s.of[n.ID], s.by[n.ID] = true, n.Files, th, n.Session
			}
		}
		for id, of := range s.of {
			if of == th && !here[id] {
				s.gone[id] = true
			}
		}
		id := refs[rt.RefSnapshot]
		switch {
		case id == "" || here[id] || s.lost[id]:
		case s.again[id]:
			s.t.Errorf("awman named a snapshot again that it had removed, and the ref of thread %s has it (after %q)", th, name)
		default:
			s.t.Errorf("after %q, the ref of thread %s is %q, which awman doesn't have stored; it has %v", name, th, id, h.d.Snapshots(repo, string(th)))
		}
	}
}

// cloned hears of a new session before awman gets its files.
func (h *host) cloned(made daemontest.Session) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if id := made.SnapshotFrom; id != "" {
		s.clones[made.ID] = origin{id, s.files[id]}
		return
	}
	s.clones[made.ID] = origin{"", h.d.Branch(repo, made.Branch)}
}

// started hears of each sandbox before it starts, with what is in its clone.
func (h *host) started(run *daemontest.Run, files string) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.ContainsFunc(s.begun, func(b begun) bool { return b.session == run.Session }) {
		// The runner has stored the refs before it submits, so they say where
		// the session comes from. Or the session had a turn before whose agent
		// never started, and then the ref can have a snapshot of its own.
		of := s.clones[run.Session]
		if id := s.refs[s.ledger.threadOf(run.Prompt)][rt.RefSnapshot]; of.from != id && s.by[id] != run.Session {
			s.t.Errorf("a new session starts from the snapshot %q, and the ref is %q", of.from, id)
		}
		// awman merges the branch into a snapshot that is older than it.
		if files != of.files && !(of.from != "" && holds(files, of.files)) {
			s.t.Errorf("the first agent of a new session found the files %s, want %s", files, of.files)
		}
	}
	if token := run.Env[rt.TokenSecret]; token != "" {
		s.env.mu.Lock()
		s.tokens = append(s.tokens, token)
		s.env.mu.Unlock()
	}
	s.begun = append(s.begun, begun{h, run.Prompt, run.Session, files})
}

// ran returns the sandbox that a turn had. ok is false if it had none.
func (s *snaps) ran(tn *turn) (last begun, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.begun {
		if b.prompt == tn.prompt {
			last, ok = b, true
		}
	}
	return last, ok
}

// ref returns the id in a thread's ref, and the files of that snapshot.
func (s *snaps) ref(th core.ThreadID) (id, files string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id = s.refs[th][rt.RefSnapshot]
	return id, s.files[id]
}

// isAgain reports whether awman named a snapshot after it had removed it.
func (s *snaps) isAgain(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.again[id]
}

func (s *snaps) wantRef(th core.ThreadID, want string) {
	s.t.Helper()
	if id, _ := s.ref(th); id != want {
		s.t.Errorf("the ref is %q, want %q", id, want)
	}
}

// left returns what a turn that is over has left in its clone.
func (s *snaps) left(tn *turn) string {
	s.t.Helper()
	b, ok := s.ran(tn)
	if !ok {
		s.t.Fatalf("the turn %s had no agent", tn.name)
	}
	return b.h.d.Files(b.session)
}

// wantKept fails unless the thread's ref leads to these files, and returns the
// id. That is more than the rule asks for while the session is there. But the
// session goes without a word to the runner.
func (s *snaps) wantKept(tn *turn, files string) string {
	s.t.Helper()
	id, got := s.ref(tn.thread)
	if id == "" || got != files {
		s.t.Errorf("after the turn %s, the ref %q leads to the files %s, want %s", tn.name, id, got, files)
	}
	return id
}

// wantDone waits for a turn that has to end well. It leaves no snapshot.
func (s *snaps) wantDone(tn *turn) {
	s.t.Helper()
	s.wantEnd(tn, "done", "")
	s.wantRef(tn.thread, "")
	// awman removes them after the turn, in the background.
	if !s.waited(func() bool { return len(s.stored(tn.thread)) == 0 }) {
		s.t.Errorf("after the turn %s, awman still has %+v", tn.name, s.stored(tn.thread))
	}
}

// stored lists the thread's snapshots that awman has.
func (s *snaps) stored(th core.ThreadID) []daemontest.StoredSnapshot {
	return slices.DeleteFunc(s.hosts[len(s.hosts)-1].d.Snapshots(repo, string(th)), func(n daemontest.StoredSnapshot) bool {
		return n.State != daemon.SnapshotStored
	})
}

// How an agent of work ends.
const (
	good  = "good"  // it leaves a commit, which awman pushes
	fails = "fails" // with an error
	quiet = "quiet" // well, and it leaves no commit
	stuck = "stuck" // not at all, until somebody cancels it
)

// work is a script that writes a file of its own name, acts, and ends as told.
// It fails unless the files of the earlier scripts are there.
func work(name, end string, need ...string) script {
	lines := []string{"# " + name}
	for _, n := range need {
		lines = append(lines, "need "+file(n))
	}
	act := name + "/act"
	lines = append(lines, "write "+file(name)+" by "+name, "act "+act, "say did "+act)
	switch end {
	case good:
		lines = append(lines, "commit c0ffee-"+name)
	case fails:
		lines = append(lines, "fail")
	case stuck:
		lines = append(lines, "mark "+name+"/ready", "sleep 60000")
	}
	return script{name: name, acts: []string{act}, prompt: strings.Join(lines, "\n")}
}

// failed has a thread's turn fail, and returns the id of the snapshot that is
// left of it.
func (s *snaps) failed(th core.ThreadID, name string, need ...string) (*turn, string) {
	s.t.Helper()
	tn := s.submit(th, work(name, fails, need...))
	s.wantEnd(tn, "failed", "(agent_turn_failed)")
	return tn, s.wantKept(tn, s.left(tn))
}

// begin submits a turn that doesn't end by itself, and returns once it has
// written its file.
func (s *snaps) begin(th core.ThreadID, name string, need ...string) *turn {
	s.t.Helper()
	ready := make(chan struct{})
	s.ledger.on("mark", name+"/ready", func() { close(ready) })
	tn := s.submit(th, work(name, stuck, need...))
	s.recv("the agent of "+name, ready)
	return tn
}

// cancelled has a client cancel a thread's turn while its agent works.
func (s *snaps) cancelled(th core.ThreadID, name string, need ...string) *turn {
	s.t.Helper()
	tn := s.begin(th, name, need...)
	if err := s.cancel(tn); err != nil {
		s.t.Fatal(err)
	}
	s.wantEnd(tn, "cancelled", "")
	return tn
}

// holds reports whether files have every file of want as it is there. A clone
// that starts from a snapshot has more if its branch has moved on since.
func holds(files, want string) bool {
	var got, all map[string]json.RawMessage
	if json.Unmarshal([]byte(files), &got) != nil || json.Unmarshal([]byte(want), &all) != nil {
		return false
	}
	for name, file := range all {
		if string(got[name]) != string(file) {
			return false
		}
	}
	return true
}

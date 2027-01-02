// Package acp runs any agent that speaks the Agent Client Protocol
// (agentclientprotocol.com, version 1) over stdio as a botcore runtime. The
// runner is the ACP client: it starts the agent as a child process and sends
// each turn as one prompt.
//
// # What it promises
//
// An ACP agent runs its own tools and keeps its own session, so botcore can't
// carry on in the middle of its work. The promise is "the next turn works", not
// "this turn survives": a turn that loses its runner or its agent fails, and
// its prompt is never sent again. The next turn starts an agent and gives it
// its memory back.
//
// # Restoring
//
// These are tried in order, and the event EventSession says which one it was:
//
//  1. The agent's own resume, if it offers one and the thread has a session.
//  2. The agent's own load, under the same conditions. What the agent replays
//     while it loads is in the log already and isn't stored again. If it
//     replays no conversation at all, the session is empty and gets the
//     transcript, as below.
//  3. A new session that starts with a transcript of the thread's log.
//
// Resume is skipped for a session in which no prompt has ended yet, because
// nothing shows that the agent stored anything of it.
//
// The first two work only where the agent's own session files are. Those stay
// on the machine, and mostly outside the working directory, unless a Workspace
// brings them along. With the ready-made Dir, a thread that moves to another
// machine always starts from the transcript.
//
// # What an agent is offered
//
// The client offers neither its file system nor terminals: the agent has its
// own access to the thread's directory, and requests for either are refused as
// unsupported. A request for permission becomes a question to the thread's
// clients. Input that arrives during a turn waits for the next one.
//
// What an agent sends while it has no prompt to answer isn't stored.
package acp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The refs the runtime keeps on a thread. Every other name is free for a
// Workspace to use.
const (
	// RefSession is the id of the agent's session.
	RefSession = "acp.session"
	// RefPrompted is the id of the last session in which a prompt has ended.
	RefPrompted = "acp.prompted"
	// RefBehind is set if the agent was paused before it could be told what it
	// had missed (see Place.AsOf). It is the place in the log it knows up to.
	RefBehind = "acp.behind"
)

const (
	defaultTranscriptLimit = 100_000
	defaultStartTimeout    = time.Minute
	defaultCancelTimeout   = 10 * time.Second
)

// Config describes an agent.
type Config struct {
	// Name is what threads refer to the runtime by.
	Name string
	// Command starts the agent, for example []string{"my-agent", "--acp"}. It
	// is not run through a shell.
	Command []string
	// Env is the agent's environment, as "KEY=value". If it is nil, the agent
	// gets the runner's own, including every secret in it, such as the runner's
	// token for botcore.
	Env []string
	// Workspace gives each thread its working directory. Dir is the simplest.
	Workspace Workspace
	// AuthMethod is the id of the ACP authentication method to use. Leave it
	// empty for an agent that finds its own login or key.
	AuthMethod string
	// Mode is the id of the ACP session mode that every session is set to when it
	// is opened, before its first prompt: a new one, and one that is resumed or
	// loaded, as an agent can open it in another mode than it had. If the agent
	// doesn't offer the mode or doesn't set it, the turn fails and no prompt is
	// sent. Leave it empty to keep the mode that the agent starts in.
	Mode string
	// TranscriptLimit is the most bytes of the thread's log that a new session
	// starts with. The oldest part is left out. The default is 100,000.
	TranscriptLimit int
	// StartTimeout bounds each request that sets up the agent or its session.
	// The default is one minute.
	StartTimeout time.Duration
	// CancelTimeout is how long a cancelled agent may take to stop its work.
	// After that it is killed, and the next turn restores it. The default is
	// 10 seconds.
	CancelTimeout time.Duration
	// Logger is optional, and also gets what the agent writes to stderr. The
	// default is slog.Default().
	Logger *slog.Logger
}

// Workspace prepares the place where the agent of a thread works, and can keep
// what the agent leaves there. The adapter doesn't know where an agent keeps
// its session, so only a Workspace can make the agent's own resume or load work
// on another machine: Save copies the files to shared storage and returns a ref
// to the copy, and Open puts them back.
type Workspace interface {
	// Open prepares the thread's place before its agent starts. th.Refs has
	// what Save returned before. There can be files from an earlier run on this
	// machine. They are newer than the last copy if only a crash came between,
	// and older if the thread has been elsewhere since.
	Open(ctx context.Context, th runtime.Thread) (Place, error)
	// Save is called before the runner lets go of an idle thread, after the
	// agent has stopped. The refs it returns are stored. Write a new object
	// each time and never overwrite one that a ref points to. It is not called
	// after a crash.
	Save(ctx context.Context, th runtime.Thread, p Place) (refs map[string]string, err error)
	// Delete is called after the thread was deleted, on any runner, and maybe
	// more than once.
	Delete(ctx context.Context, th runtime.Thread) error
}

// Place is where the agent of one thread works.
type Place struct {
	// Dir is the agent's working directory.
	Dir string
	// Env is added to Config.Env, for example a HOME for the thread, where the
	// agent then keeps its session.
	Env []string
	// AsOf is the place in the thread's log that the agent's session files date
	// from, if Open restored them from a copy: usually the Seq of the ref that
	// names the copy. The agent is told what happened after it. Leave it 0 if
	// the files are as the agent left them.
	AsOf int64
}

// Dir is a Workspace that gives each thread a directory of its own under Root,
// on this machine only. It is made when the thread is opened, and removed with
// everything in it when the thread is deleted, if that notice reaches a runner
// on the same machine. It saves nothing.
type Dir struct{ Root string }

func (d Dir) path(th runtime.Thread) (string, error) {
	id := string(th.ID)
	if d.Root == "" {
		return "", errors.New("acp: Dir needs a Root")
	}
	if !filepath.IsLocal(id) || filepath.Base(id) != id || id == "." {
		return "", fmt.Errorf("thread id %q can't be a directory name", id)
	}
	return filepath.Abs(filepath.Join(d.Root, id))
}

// Open makes the thread's directory if it isn't there.
func (d Dir) Open(_ context.Context, th runtime.Thread) (Place, error) {
	dir, err := d.path(th)
	if err != nil {
		return Place{}, err
	}
	return Place{Dir: dir}, os.MkdirAll(dir, 0o700)
}

// Save does nothing.
func (d Dir) Save(context.Context, runtime.Thread, Place) (map[string]string, error) {
	return nil, nil
}

// Delete removes the thread's directory.
func (d Dir) Delete(_ context.Context, th runtime.Thread) error {
	dir, err := d.path(th)
	if err != nil {
		return err
	}
	return os.RemoveAll(dir)
}

// Runtime runs an ACP agent. It implements runtime.Runtime and
// runtime.Deleter, and its sessions implement runtime.Pauser.
type Runtime struct {
	cfg Config
	// settle is how long an update may wait to be stored with others.
	settle time.Duration
}

var (
	_ runtime.Runtime = (*Runtime)(nil)
	_ runtime.Deleter = (*Runtime)(nil)
	_ runtime.Pauser  = (*session)(nil)
)

// New checks the configuration and returns the runtime. It starts nothing.
func New(cfg Config) (*Runtime, error) {
	invalid := func(message string) error {
		return &core.Error{Code: core.CodeInvalid, Message: "acp: " + message}
	}
	switch {
	case cfg.Name == "":
		return nil, invalid("the runtime needs a Name")
	case len(cfg.Command) == 0 || cfg.Command[0] == "":
		return nil, invalid("the runtime needs a Command")
	case cfg.Workspace == nil:
		return nil, invalid("the runtime needs a Workspace, such as acp.Dir")
	case cfg.TranscriptLimit < 0, cfg.StartTimeout < 0, cfg.CancelTimeout < 0:
		return nil, invalid("a limit or timeout is negative")
	}
	if d, ok := cfg.Workspace.(Dir); ok && d.Root == "" {
		return nil, invalid("Dir needs a Root")
	}
	if cfg.TranscriptLimit == 0 {
		cfg.TranscriptLimit = defaultTranscriptLimit
	}
	if cfg.StartTimeout == 0 {
		cfg.StartTimeout = defaultStartTimeout
	}
	if cfg.CancelTimeout == 0 {
		cfg.CancelTimeout = defaultCancelTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Runtime{cfg: cfg, settle: time.Second}, nil
}

// Name returns Config.Name.
func (r *Runtime) Name() string { return r.cfg.Name }

// Capabilities are all false. The agent keeps its state to itself, so a turn
// can't be repeated, steered or parked.
func (r *Runtime) Capabilities() runtime.Capabilities { return runtime.Capabilities{} }

// Open starts the agent and restores its session, if the thread has one and the
// agent can. Everything that needs the log waits for the first turn.
func (r *Runtime) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := r.open(ctx, th)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (r *Runtime) open(ctx context.Context, th runtime.Thread) (*session, error) {
	th.Refs = maps.Clone(th.Refs)
	if th.Refs == nil {
		th.Refs = make(map[string]runtime.Ref)
	}
	place, err := r.cfg.Workspace.Open(ctx, th)
	if err != nil {
		return nil, fmt.Errorf("preparing the workspace: %w", err)
	}
	if place.Dir == "" {
		return nil, errors.New("the workspace gave no directory")
	}
	if place.Dir, err = filepath.Abs(place.Dir); err != nil {
		return nil, err
	}
	if n, err := strconv.ParseInt(th.Refs[RefBehind].Value, 10, 64); err == nil && n < place.AsOf {
		place.AsOf = n
	}
	s := &session{rt: r, thread: th, place: place, log: r.cfg.Logger.With("runtime", r.cfg.Name, "thread", th.ID)}
	if err := s.connect(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// Deleted passes the notice on to the Workspace.
func (r *Runtime) Deleted(ctx context.Context, th runtime.Thread) error {
	return r.cfg.Workspace.Delete(ctx, th)
}

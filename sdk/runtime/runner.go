package runtime

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

const (
	defaultMaxTurns = 10
	minReconnect    = 100 * time.Millisecond
	maxReconnect    = 5 * time.Second
)

// Config says what a runner runs and which botcore it works for.
type Config struct {
	// URL is botcore's base URL, such as "http://localhost:8080".
	URL string
	// Token is a runner token.
	Token    string
	Runtimes []Runtime
	// MaxTurns is how many threads the runner holds at once. The default
	// is 10.
	MaxTurns int
	// IdleTimeout is how long the runner holds a thread after its last turn,
	// with the instance open, before it pauses the instance and gives the
	// thread up. The default is 5 minutes. A negative value gives a thread
	// up as soon as it has no turn to run.
	IdleTimeout time.Duration
	// PauseTimeout bounds one Pause and the storing of its refs. The default
	// is 30 seconds. When the runner stops, it waits this long at most for
	// all its instances together.
	PauseTimeout time.Duration
	// RunnerID names this process. It must be new each time a runner starts,
	// so leave it empty for a random one unless something needs to know it.
	RunnerID string
	// HTTPClient is optional. It must not have a Timeout, because the runner
	// keeps one request open for as long as it runs.
	HTTPClient *http.Client
	// Logger is optional. The default is slog.Default().
	Logger *slog.Logger
}

// Run connects to botcore and runs the turns it sends, until ctx ends. It
// reconnects by itself when the connection breaks, and turns that are running
// carry on meanwhile.
//
// When ctx ends, the running turns are told to stop and Run returns nil once
// they have. botcore gives them to another runner when their leases run out.
// Run returns an error if the configuration is wrong, or if botcore refuses the
// runner in a way that trying again won't change.
func Run(ctx context.Context, cfg Config) error {
	r, err := newRunner(cfg)
	if err != nil {
		return err
	}
	return r.run(ctx)
}

// runner is one connection's worth of turns. All state is in here and ends
// with run.
type runner struct {
	conn     *wire.Conn
	log      *slog.Logger
	hello    wire.Hello
	runtimes map[string]Runtime

	wg   sync.WaitGroup
	wake chan struct{} // tells the heartbeat loop that there is a new lease

	mu   sync.Mutex
	held map[core.ThreadID]*hold
}

func newRunner(cfg Config) (*runner, error) {
	invalid := func(format string, args ...any) error {
		return &core.Error{Code: core.CodeInvalid, Message: fmt.Sprintf(format, args...)}
	}
	if cfg.URL == "" {
		return nil, invalid("the runner needs botcore's URL")
	}
	if len(cfg.Runtimes) == 0 {
		return nil, invalid("the runner has no runtimes")
	}
	if cfg.MaxTurns < 0 {
		return nil, invalid("MaxTurns is negative")
	}
	r := &runner{
		conn:     wire.New(wire.Options{URL: cfg.URL, Token: cfg.Token, HTTPClient: cfg.HTTPClient}),
		log:      cfg.Logger,
		hello:    wire.Hello{RunnerID: cfg.RunnerID, MaxTurns: cfg.MaxTurns},
		runtimes: make(map[string]Runtime, len(cfg.Runtimes)),
		wake:     make(chan struct{}, 1),
		held:     make(map[core.ThreadID]*hold),
	}
	if r.hello.MaxTurns == 0 {
		r.hello.MaxTurns = defaultMaxTurns
	}
	if r.hello.RunnerID == "" {
		r.hello.RunnerID = rand.Text()
	}
	if r.log == nil {
		r.log = slog.Default()
	}
	r.log = r.log.With("runner", r.hello.RunnerID)
	for _, rt := range cfg.Runtimes {
		name := rt.Name()
		if _, dup := r.runtimes[name]; dup || name == "" {
			return nil, invalid("runtime name %q is empty or used twice", name)
		}
		r.runtimes[name] = rt
		c := rt.Capabilities()
		info := wire.RuntimeInfo{Name: name, Replay: c.Replay, Steer: c.Steer, Park: c.Park}
		if v, ok := rt.(interface{ Version() string }); ok {
			info.Version = v.Version()
		}
		r.hello.Runtimes = append(r.hello.Runtimes, info)
	}
	return r, nil
}

func (r *runner) run(ctx context.Context) error {
	ctx, stop := context.WithCancel(ctx)
	defer r.wg.Wait()
	defer stop()
	r.wg.Go(func() { r.heartbeats(ctx) })

	for try := 0; ; try++ {
		err := r.conn.Work(ctx, r.hello,
			func() { try = 0 },
			func(a wire.Assignment) { r.accept(ctx, a) },
			r.cancelled,
		)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, core.ErrDenied) || errors.Is(err, core.ErrUnsupportedVersion) || errors.Is(err, core.ErrInvalid) {
			return fmt.Errorf("botcore refused the runner: %w", err)
		}
		r.log.Warn("connection to botcore broke, reconnecting", "error", err)
		if wire.Sleep(ctx, wire.Backoff(try, minReconnect, maxReconnect)) != nil {
			return nil
		}
	}
}

// accept takes on a thread and starts running its turns.
func (r *runner) accept(ctx context.Context, a wire.Assignment) {
	log := r.log.With("thread", a.Lease.Thread, "epoch", a.Lease.Epoch)
	if a.TTL <= 0 {
		log.Error("ignored an assignment without a lease length")
		return
	}
	r.mu.Lock()
	if old := r.held[a.Lease.Thread]; old != nil {
		if old.lease.Epoch >= a.Lease.Epoch {
			r.mu.Unlock()
			log.Warn("ignored an assignment that is not newer than the lease held")
			return
		}
		// A newer epoch means that the older one is over.
		old.lose(core.ErrLeaseLost)
	}
	h := newHold(ctx, r.conn, a, log)
	r.held[a.Lease.Thread] = h
	r.mu.Unlock()

	select {
	case r.wake <- struct{}{}:
	default:
	}
	r.wg.Go(func() {
		defer r.drop(h)
		r.serve(h, a)
	})
}

func (r *runner) drop(h *hold) {
	h.release()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held[h.lease.Thread] == h {
		delete(r.held, h.lease.Thread)
	}
}

// serve runs a thread's turns, one after the other, for as long as botcore
// hands on the next one under the same lease.
func (r *runner) serve(h *hold, a wire.Assignment) {
	var s Session
	defer func() {
		if s == nil {
			return
		}
		if err := guard(h.log, s.Close); err != nil {
			h.log.Warn("closing the instance failed", "error", err)
		}
	}()
	for {
		t := newTurn(r.conn, h, a.Turn)
		var err error
		if s == nil {
			s, err = r.open(h, a)
		}
		if err == nil && t.ctx.Err() != nil {
			err = context.Cause(t.ctx)
		}
		if err == nil {
			err = guard(h.log, func() error { return s.RunTurn(t.ctx, t) })
		}
		end := t.conclude(err)
		if end == nil {
			return
		}
		next, err := r.end(h, *end)
		if err != nil {
			t.log.Warn("ending the turn failed, letting go of the thread", "error", err)
			return
		}
		if next == nil {
			return
		}
		if h.work.Err() != nil {
			t.log.Info("stopping with a turn of the thread still to run", "next", next.Turn.ID)
			return
		}
		a = *next
	}
}

func (r *runner) open(h *hold, a wire.Assignment) (Session, error) {
	rt := r.runtimes[a.Thread.Runtime]
	if rt == nil {
		return nil, fmt.Errorf("this runner has no runtime %q", a.Thread.Runtime)
	}
	refs := make(map[string]Ref, len(a.Thread.Refs))
	for k, ref := range a.Thread.Refs {
		refs[k] = Ref(ref)
	}
	th := Thread{ID: a.Thread.ID, Scope: a.Thread.Scope, Refs: refs, LastSeq: a.Thread.LastSeq, Epoch: a.Lease.Epoch}
	var s Session
	err := guard(h.log, func() (err error) {
		s, err = rt.Open(h.work, th)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("opening the instance: %w", err)
	}
	if s == nil {
		return nil, errors.New("opening the instance: the runtime returned no session")
	}
	return s, nil
}

func (r *runner) end(h *hold, end wire.End) (*wire.Assignment, error) {
	next, err := h.calls.EndTurn(h.owned, end)
	if errors.Is(err, core.ErrInvalid) && end.Status == wire.TurnDone {
		// botcore won't store this result, for example because it is too big.
		// The turn can still end, with the reason.
		end.Status, end.Result, end.Error = wire.TurnFailed, nil, "storing the turn's result: "+err.Error()
		next, err = h.calls.EndTurn(h.owned, end)
	}
	return next, err
}

// guard calls fn and turns a panic into an error, so that one turn can't take
// down the others.
func guard(log *slog.Logger, fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			log.Error("panic in the runtime", "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return fn()
}

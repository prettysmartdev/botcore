// Package instance is the life of one botcore: it opens the database, runs the
// engine and the bridges, takes calls and stops all of it in order. The binary
// and the library that a program embeds are both this, so there is one way to
// start and one way to stop.
package instance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

// stopTimeout is how long open calls have to finish when an instance stops, and
// how long they have to return after they were cut off. It is less if the whole stop
// has little time.
const stopTimeout = 3 * time.Second

// Options are what an instance has besides its configuration.
type Options struct {
	App command.AppOptions
	// Listen makes it listen on the address in the configuration, with the
	// certificate there. Without it, the program serves the handler itself.
	Listen bool
	// Metrics answers /metrics. Without it there is no such path. It is only served
	// with Listen.
	Metrics http.Handler
	// Finish sends what is left of the telemetry when the instance stops. It is the
	// last that Run does, and has to return when its context ends. If Open fails, it
	// isn't called.
	Finish func(context.Context)
}

// finishWithin is how long Finish may take.
const finishWithin = 2 * time.Second

// Instance is one botcore. Run must be called, because it also closes what Open
// opened.
type Instance struct {
	app   *command.App
	rpc   http.Handler
	log   *slog.Logger
	calls calls
	ran   atomic.Bool
	// close closes the database.
	close func() error
	grace time.Duration // stopTimeout
	// answerWithin and cutAfter are the constants of these names.
	answerWithin, cutAfter time.Duration
	// drain is how long it goes on after it was told to stop, and limit how long the
	// stop may take after that.
	drain, limit time.Duration
	// leaving says that callers should take their next call elsewhere.
	leaving atomic.Bool

	srv    *http.Server // nil without a listener
	ln     net.Listener
	secure bool
	// ops is the server for the paths that need no token, if they have an address of
	// their own.
	ops   *http.Server
	opsLn net.Listener

	health  *health
	metrics http.Handler          // nil for none
	finish  func(context.Context) // never nil

	// endStreams ends the calls that last. cut ends every call.
	endStreams context.CancelFunc
	cut        context.Context
	cutOff     context.CancelFunc

	firstFromOutside sync.Once
}

// Open opens the database, connects the parts and, if it is to listen, takes the
// address. If one of these fails, nothing stays open.
func Open(ctx context.Context, cfg config.Config, o Options) (*Instance, error) {
	if o.App.Logger == nil {
		o.App.Logger = slog.Default()
	}
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = 5 * stopTimeout
	}
	i := &Instance{log: o.App.Logger, grace: min(stopTimeout, cfg.StopTimeout/4), drain: cfg.DrainDelay, limit: cfg.StopTimeout, answerWithin: answerWithin, cutAfter: cutAfter, calls: calls{none: make(chan struct{})}, metrics: o.Metrics, finish: o.Finish}
	if i.finish == nil {
		i.finish = func(context.Context) {}
	}
	// It asks no one before Run.
	i.health = newHealth(func(ctx context.Context) (string, error) { return i.app.Ready(ctx) }, i.log)
	if o.Listen {
		if err := i.configure(cfg); err != nil {
			return nil, err
		}
	}
	app, err := command.OpenApp(ctx, cfg, o.App)
	if err != nil {
		return nil, err
	}
	i.app, i.close = app, app.Close
	if o.Listen {
		if i.ln, err = net.Listen("tcp", cfg.Listen); err != nil {
			_ = app.Close()
			return nil, command.CantListen(cfg.Listen, err)
		}
		if i.ops != nil {
			if i.opsLn, err = net.Listen("tcp", cfg.OpsListen); err != nil {
				_ = i.ln.Close()
				_ = app.Close()
				return nil, fmt.Errorf("can't listen on %s: %w; BOTCORE_OPS_LISTEN has to be an address that is free", cfg.OpsListen, err)
			}
		}
		i.srv.MaxHeaderBytes = app.Access.Limits().Header
	}
	var stopping context.Context
	stopping, i.endStreams = context.WithCancel(context.Background())
	i.cut, i.cutOff = context.WithCancel(context.Background())
	i.rpc = rpc.NewHandler(app.Commands, app.Access, rpc.Options{Stopping: stopping})
	return i, nil
}

// configure makes the HTTP server: HTTP/1.1 and HTTP/2 on one port, with TLS if
// there is a certificate, else without, for a proxy in front that ends it.
func (i *Instance) configure(cfg config.Config) error {
	secure, err := cfg.TLS(i.log)
	if err != nil {
		return err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(secure != nil)
	protocols.SetUnencryptedHTTP2(secure == nil)
	i.secure = secure != nil
	// Its base context is not the one of Run: that would cut every call off in
	// the middle, commits included, once the instance is told to stop.
	api := i.Handler()
	errorLog := slog.NewLogLogger(i.log.Handler(), slog.LevelWarn)
	if cfg.OpsListen == "" {
		api = i.withOps(api)
	} else {
		// Whoever asks here is a stranger, and has nothing to send.
		i.ops = &http.Server{Handler: i.withOps(http.NotFoundHandler()), ErrorLog: errorLog, MaxHeaderBytes: 16 << 10,
			ReadTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 3 * time.Minute}
	}
	i.srv = &http.Server{Handler: api, Protocols: protocols, TLSConfig: secure, ConnContext: withConn,
		// Without it, the server writes past the log, and into a view in the terminal.
		ErrorLog: errorLog,
		// The frontend limits the body. There is no ReadTimeout, because it would
		// end the streams too.
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 3 * time.Minute,
		// Notice a runner whose host vanished without closing its stream.
		HTTP2: &http.HTTP2Config{SendPingTimeout: 15 * time.Second, PingTimeout: 15 * time.Second}}
	return nil
}

// Addr is the address that it listens on. Empty without a listener.
func (i *Instance) Addr() string {
	if i.ln == nil {
		return ""
	}
	return i.ln.Addr().String()
}

// OpsAddr is the address of the health endpoints and the metrics, if they have one of
// their own.
func (i *Instance) OpsAddr() string {
	if i.opsLn == nil {
		return ""
	}
	return i.opsLn.Addr().String()
}

// Handler takes calls that need a token. It works from Open until Run stops.
func (i *Instance) Handler() http.Handler {
	return i.counted(func(w http.ResponseWriter, r *http.Request) {
		if i.srv == nil {
			// Only now is it known that the program takes calls from outside. In
			// memory, nobody needs a token.
			i.firstFromOutside.Do(func() { i.warnWithoutToken(context.WithoutCancel(r.Context())) })
		}
		i.rpc.ServeHTTP(w, r)
	})
}

// LocalHandler takes calls from this process, which need no token. Nothing that
// arrives over a connection may get there.
func (i *Instance) LocalHandler() http.Handler {
	return i.counted(func(w http.ResponseWriter, r *http.Request) {
		i.rpc.ServeHTTP(w, r.WithContext(rpc.Local(r.Context())))
	})
}

// counted lets a call in until Run stops. Then Run waits for it or cuts it off.
func (i *Instance) counted(serve http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if i.leaving.Load() {
			// The caller makes its next call over a new connection, which a balancer
			// takes elsewhere. With HTTP/2 the calls that are open on this one go on.
			w.Header().Set("Connection", "close")
		}
		if !i.calls.enter() {
			http.Error(w, "botcore has stopped", http.StatusServiceUnavailable)
			return
		}
		defer i.calls.leave()
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		defer context.AfterFunc(i.cut, cancel)()
		serve(w, r.WithContext(ctx))
	})
}

// warnWithoutToken says that nobody will get in, if that is so. Without it, all
// that shows is that every caller is refused.
func (i *Instance) warnWithoutToken(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if !i.app.Access.Closed(ctx) {
		return
	}
	refused := "every call"
	if i.srv == nil {
		refused = "every call from outside of this process"
	}
	i.log.Warn("there is no token, so " + refused + " is refused; create one with \"botcore token create\"")
}

// Run works until ctx ends, the listener fails or the engine does. Then it stops
// everything, always in the same order, and returns what failed. It can be
// called once.
//
// If there is a time to drain, it goes on for that long after ctx has ended, and says
// that it isn't ready. The stop after that takes no longer than its limit. If something
// hangs then, such as the database, it returns without waiting for that.
//
// The database closes last, after the engine, the bridges and the calls, because
// all of them use it.
func (i *Instance) Run(ctx context.Context) error {
	if i.ran.Swap(true) {
		return errors.New("botcore: Run was called before")
	}
	about := []any{}
	if i.srv != nil {
		i.warnWithoutToken(ctx)
		about = append(about, "listen", i.ln.Addr().String(), "tls", i.secure)
	}
	if i.ops != nil {
		about = append(about, "ops_listen", i.OpsAddr())
	}
	i.log.Info("botcore is serving", about...)

	// The engine works on for a moment after ctx has ended, if there is a time to
	// drain.
	working, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()
	engine := start(func() error {
		err := i.app.Run(working)
		if working.Err() != nil && only(err, working.Err()) {
			return nil // that is how it was told to stop
		}
		return err
	})
	ending := make(chan struct{}) // closed when the stop begins
	listener := start(func() error {
		if i.srv == nil {
			<-ending
			return nil
		}
		return i.listen()
	})
	ops := start(func() error {
		if i.ops == nil {
			<-ending
			return nil
		}
		return served(i.opsLn, i.ops.Serve(i.opsLn))
	})
	i.health.serving()
	outdated := make(chan struct{}) // closed when the tables are newer than this build
	watch := start(func() error {
		if i.app.AwaitNewer(working) {
			close(outdated)
		}
		return nil
	})
	var wrongKey error
	select {
	case <-ctx.Done():
	case wrongKey = <-i.app.WrongKey():
		// The key was replaced while this instance started. It must not go on.
		i.log.Error("the installation key of this instance is not the database's any more, so it stops", "err", wrongKey)
	case <-outdated:
		i.retire(stopWork)
		// Nothing works any more, but it can be asked what it is.
		select {
		case <-ctx.Done():
		case <-listener.done:
		case <-ops.done:
		}
	case <-engine.done:
	case <-listener.done:
	case <-ops.done:
	}
	asked := ctx.Err() != nil
	failure := func() error { return errors.Join(wrongKey, listener.failure(), ops.failure(), engine.failure()) }
	if i.drain > 0 && asked && !i.calls.refuses() && failure() == nil {
		// Whoever sends calls here hears first that it should stop.
		i.log.Info("botcore is about to stop, and still takes calls until load balancers have noticed", "for", i.drain)
		i.health.never(isStopping)
		i.leaving.Store(true)
		select {
		case <-time.After(i.drain):
		case <-outdated:
			// Nobody can use it any more, so there is nothing to wait for either.
			i.retire(stopWork)
		case <-engine.done:
		case <-listener.done:
		case <-ops.done:
		}
	}
	began := time.Now()
	if err := failure(); err != nil {
		i.log.Error("botcore is stopping, because a part of it failed", "calls_have", i.grace, "err", err)
	} else {
		i.log.Info("botcore is stopping", "calls_have", i.grace)
	}

	i.health.never(isStopping)
	i.leaving.Store(true)
	close(ending)
	// No new claims. Submits that wait for their threads end with the engine: their
	// calls withdraw them and answer, so they take nothing of the time that calls
	// have, and the database is there for that.
	stopWork()
	i.calls.refuse()
	i.endStreams()
	var unfinished, closing error
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		err := i.finishCalls(asked)
		<-listener.done
		<-engine.done // and the bridges
		<-watch.done
		i.health.stop()
		i.flush()
		failed := i.close()
		if failed != nil {
			failed = fmt.Errorf("closing the database: %w", failed)
			i.log.Error("the database didn't close as it should", "err", failed)
		}
		unfinished, closing = err, failed
	}()
	// The telemetry gets its time also if the database takes all of the rest.
	last := min(finishWithin, i.limit/4)
	inTime := true
	select {
	case <-closed:
	case <-time.After(i.limit - last):
		inTime = false
		// Whatever hangs goes on for as long as the process does, and closes the
		// database then. No commit is cut in half by that: the database has all of a
		// transaction, or nothing.
		i.log.Error("botcore ends without waiting any longer; perhaps the database does not answer", "after", time.Since(began).Round(time.Millisecond),
			"calls", i.calls.count())
	}
	// What the stop did is in it too.
	final, cancel := context.WithTimeout(context.Background(), last)
	defer cancel()
	sent := start(func() error { i.finish(final); return nil })
	select {
	case <-sent.done:
	case <-final.Done():
	}
	if i.ops != nil {
		_ = i.ops.Close() // up to here it says that botcore is stopping
	}
	if !inTime {
		return errors.Join(listener.failure(), ops.failure(), engine.failure())
	}
	<-ops.done
	i.log.Info("botcore has stopped", "after", time.Since(began).Round(time.Millisecond))
	return errors.Join(listener.err, ops.err, engine.err, unfinished, closing)
}

// retire ends all work of an instance that is older than the database's tables,
// because nobody knows what it would do to them. It goes on saying why.
func (i *Instance) retire(stopWork func()) {
	i.log.Error("a newer botcore has migrated the database, so this instance has stopped working and refuses every call; replace it with the newer one")
	i.app.Retire()
	i.health.never(isOutdated)
	i.leaving.Store(true)
	stopWork()
	i.calls.refuse()
	i.endStreams()
	select {
	case <-i.calls.none:
	case <-time.After(i.grace):
		i.cutOff()
	}
}

// flush lets the other instances know of what the last calls committed, submits
// that were decided here and wait there included. They find it without that too,
// only later, so it doesn't hold the end up for long.
func (i *Instance) flush() {
	ctx, cancel := context.WithTimeout(context.Background(), min(time.Second, i.grace))
	defer cancel()
	i.app.Flush(ctx)
}

func (i *Instance) listen() error {
	var err error
	if i.secure {
		err = i.srv.ServeTLS(i.ln, "", "")
	} else {
		err = i.srv.Serve(i.ln)
	}
	return served(i.ln, err)
}

// served is the error of a server that has ended.
func served(ln net.Listener, err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil // Shutdown or Close did it
	}
	return fmt.Errorf("listening on %s: %w", ln.Addr(), err)
}

// finishCalls closes the listener, gives the calls that are open a moment and
// cuts off those that are left. Its callers repeat such a call, so if the
// instance was asked to stop, that is a warning and no failure.
func (i *Instance) finishCalls(asked bool) error {
	soon, cancel := context.WithTimeout(context.Background(), i.grace)
	defer cancel()
	var err error
	if i.srv != nil {
		// It also waits until the answers are written.
		err = i.srv.Shutdown(soon)
	}
	select {
	case <-i.calls.none:
	case <-soon.Done():
	}
	late := errors.Is(err, context.DeadlineExceeded)
	if late {
		err = nil // perhaps only a connection on which nobody asked anything
	} else if err != nil {
		err = fmt.Errorf("closing the listener: %w", err)
	}
	if n := i.calls.count(); n > 0 {
		i.log.Warn("calls took too long and were cut off; their callers have to repeat them", "calls", n)
		if !asked {
			err = errors.Join(err, fmt.Errorf("%d calls didn't end within %s", n, i.grace))
		}
	}
	i.cutOff()
	if late {
		// A call that reads from a caller or writes to one ends with its
		// connection only.
		_ = i.srv.Close()
	}
	select {
	case <-i.calls.none:
	case <-time.After(i.grace):
		// The process has to end some time, and what they still do fails.
		i.log.Error("calls that were cut off go on; the database closes without them", "calls", i.calls.count())
	}
	return err
}

// calls counts the calls that are open.
type calls struct {
	mu      sync.Mutex
	open    int
	refused bool
	none    chan struct{} // closed once new ones are refused and none is open
}

// enter reports whether a call may begin. Then leave has to follow.
func (c *calls) enter() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.refused {
		c.open++
	}
	return !c.refused
}

func (c *calls) leave() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.open--
	if c.refused && c.open == 0 {
		close(c.none)
	}
}

// refuse lets no call begin any more.
func (c *calls) refuse() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refused {
		return
	}
	c.refused = true
	if c.open == 0 {
		close(c.none)
	}
}

func (c *calls) refuses() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.refused
}

func (c *calls) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.open
}

// task is something that runs beside Run.
type task struct {
	done chan struct{}
	err  error // once done is closed
}

func start(f func() error) *task {
	t := &task{done: make(chan struct{})}
	go func() {
		defer close(t.done)
		t.err = f()
	}()
	return t
}

// failure is the error of a task that has ended already.
func (t *task) failure() error {
	select {
	case <-t.done:
		return t.err
	default:
		return nil
	}
}

// only reports whether err is nothing besides target. errors.Is would also say
// so of a failure that was joined with it.
func only(err, target error) bool {
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range many.Unwrap() {
			if !only(e, target) {
				return false
			}
		}
		return true
	}
	if in := errors.Unwrap(err); in != nil {
		return only(in, target)
	}
	return err == target
}

// Probe calls the botcore at a URL as a client and as a runner would.
func Probe(ctx context.Context, url, token string) command.Probed { return rpc.Probe(ctx, url, token) }

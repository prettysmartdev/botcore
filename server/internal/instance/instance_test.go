package instance

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	_ "github.com/jackc/pgx/v5/stdlib"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

const testToken = "token-of-the-tests"

// patience is how long a test waits for what has to happen.
const patience = time.Minute

// output is a log that a test reads while it is written.
type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

func (o *output) log() *slog.Logger { return slog.New(slog.NewTextHandler(o, nil)) }

// bridge is one that takes its time to stop.
type bridge struct {
	started chan struct{}
	told    chan struct{} // closed when its context has ended
	release chan struct{} // it returns after this
	last    func()        // what it does before
	ended   atomic.Bool
}

func (b *bridge) Receive(ctx context.Context, _ string, _ driver.OnJob) error {
	close(b.started)
	<-ctx.Done()
	close(b.told)
	<-b.release
	b.last()
	b.ended.Store(true)
	return nil
}
func (*bridge) Send(context.Context, string, driver.Job) error { return nil }
func (*bridge) Info() driver.BridgeInfo                        { return driver.BridgeInfo{Name: "slow"} }

// rig is an instance that runs, with a bridge.
type rig struct {
	*testing.T
	in     *Instance
	db     *dbtest.DB
	out    *output
	bridge *bridge
	url    string
	stop   context.CancelFunc
	ended  chan error // gets what Run returned
	closed chan struct{}
}

// ways are the two that an instance is used in: it listens, or the program that
// embeds it does.
func ways(t *testing.T, test func(t *testing.T, listen bool)) {
	t.Run("with a listener", func(t *testing.T) { test(t, true) })
	t.Run("without one", func(t *testing.T) { test(t, false) })
}

// newRig opens an instance, lets prepare change it and runs it. The instance
// gives open calls so much time that no test passes only because it was up.
func newRig(t *testing.T, listen bool, o command.AppOptions, prepare func(*rig)) *rig {
	t.Helper()
	return newRigWith(t, listen, o, prepare)
}

// newRigWith is newRig with more flags of "botcore serve".
func newRigWith(t *testing.T, listen bool, o command.AppOptions, prepare func(*rig), flags ...string) *rig {
	t.Helper()
	r := &rig{T: t, db: dbtest.Open(t), out: &output{}, ended: make(chan error, 1), closed: make(chan struct{}),
		bridge: &bridge{started: make(chan struct{}), told: make(chan struct{}), release: make(chan struct{}), last: func() {}}}
	// The instances of the tests are on this machine, and each wants a port for the bus.
	cfg, _, err := config.Resolve(append([]string{"--listen=127.0.0.1:0", "--bus-listen=127.0.0.1:0"}, flags...), func(k string) string {
		return map[string]string{"BOTCORE_TOKEN": testToken, "BOTCORE_DATABASE_URL": r.db.URL}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	o.Logger = r.out.log()
	o.Bridges = []command.BridgeOptions{{Bridge: r.bridge, Receive: []string{"in"}}}
	if r.in, err = Open(t.Context(), cfg, Options{App: o, Listen: listen}); err != nil {
		t.Fatal(err)
	}
	r.in.grace, r.in.limit = 10*patience, 100*patience
	closeDB := r.in.close
	r.in.close = func() error {
		if !r.bridge.ended.Load() {
			t.Error("the database closes while a bridge works")
		}
		if n := r.in.calls.count(); n > 0 {
			t.Errorf("the database closes while %d calls are open", n)
		}
		defer close(r.closed)
		return closeDB()
	}
	if prepare != nil {
		prepare(r)
	}
	if listen {
		r.url = "http://" + r.in.ln.Addr().String()
	} else {
		hs := httptest.NewServer(r.in.Handler())
		t.Cleanup(hs.Close)
		r.url = hs.URL
	}
	ctx, stop := context.WithCancel(context.Background())
	r.stop = stop
	go func() { r.ended <- r.in.Run(ctx) }()
	await.Get(t, "the bridge to start", r.bridge.started)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the log is\n%s", r.out)
		}
	})
	return r
}

// free lets the bridge go.
func (r *rig) free() { close(r.bridge.release) }

// result waits for Run. The database has to be closed then.
func (r *rig) result() error {
	r.Helper()
	err := await.Get(r.T, "Run to return", r.ended)
	select {
	case <-r.closed:
	default:
		r.Error("Run has returned and the database is open")
	}
	return err
}

// create sends CreateThread and finishes the request only when it is told to.
func (r *rig) create() (finish func(), status chan string) {
	body, w := io.Pipe()
	req, err := http.NewRequestWithContext(r.Context(), "POST", r.url+botcorev1connect.ClientServiceCreateThreadProcedure, body)
	if err != nil {
		r.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set(rpc.VersionHeader, command.ProtocolVersion)
	status = make(chan string, 1)
	go func() {
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			status <- err.Error()
			return
		}
		defer res.Body.Close()
		_, _ = io.Copy(io.Discard, res.Body)
		status <- res.Status
	}()
	await.Until(r.T, "the call to begin", func() bool { return r.in.calls.count() > 0 })
	return func() {
		_, _ = io.WriteString(w, `{"scope": ["acme"], "runtime": "rt"}`)
		_ = w.Close()
	}, status
}

func (r *rig) refusesCalls() bool {
	r.in.calls.mu.Lock()
	defer r.in.calls.mu.Unlock()
	return r.in.calls.refused
}

func TestDatabaseOutlivesTheBridges(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		r := newRig(t, listen, command.AppOptions{}, nil)
		r.bridge.last = func() {
			if _, e := r.in.app.Commands.CreateThread(context.Background(), command.Local(), []string{"acme"}, nil, "rt", ""); e != nil {
				t.Errorf("a bridge that is stopping can't use the database: %v", e)
			}
		}
		r.stop()
		await.Get(t, "the bridge to be told", r.bridge.told)
		await.Get(t, "the calls to be over", r.in.calls.none)
		select { // nothing may happen now, so this decides nothing that is right
		case <-r.closed:
		case err := <-r.ended:
			t.Fatalf("Run returned %v while a bridge works", err)
		case <-time.After(time.Second):
		}
		r.free()
		if err := r.result(); err != nil {
			t.Error(err)
		}
	})
}

// What an instance has begun when it is told to stop, it finishes.
func TestOpenCallsFinish(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		r := newRig(t, listen, command.AppOptions{}, nil)
		r.free()
		finish, status := r.create()
		r.stop()
		await.Until(t, "calls to be refused", r.refusesCalls)
		w := httptest.NewRecorder()
		r.in.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/", nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("a call that comes now: status %d", w.Code)
		}
		finish()
		if got := await.Get(t, "the answer", status); got != "200 OK" {
			t.Errorf("the open call: %s", got)
		}
		if err := r.result(); err != nil {
			t.Error(err)
		}
		var n int
		if r.db.Row(t, []any{&n}, `SELECT count(*) FROM threads`); n != 1 {
			t.Errorf("%d threads are stored; want that of the open call", n)
		}
	})
}

// Streams end at once, whatever time the other calls have.
// The bus stops with the engine, and what the last calls do comes after that. The
// other instances hear of it all the same.
func TestLastCallsAreAnnounced(t *testing.T) {
	if dbtest.Open(t).Pool() == nil {
		t.Skip("only Postgres has notifications")
	}
	r := newRigWith(t, false, command.AppOptions{}, nil, "--bus=postgres")
	if r.db.Pool() == nil {
		t.Fatal("the database is another one now")
	}
	heard, listening := make(chan string, 100), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.db.Store.Notifier().Listen(ctx, func() { close(listening) }, func(p string) { heard <- p })
	}()
	defer func() { cancel(); <-done }()
	await.Get(t, "the test to listen", listening)
	th, e := r.in.app.Commands.CreateThread(t.Context(), command.Local(), []string{"acme"}, nil, "rt", "")
	if e != nil {
		t.Fatal(e)
	}
	r.bridge.last = func() {
		// Only the test's own connection is left.
		await.Until(t, "the bus to end", func() bool {
			var n int
			r.db.Row(t, []any{&n}, `SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'botcore_' || md5(current_schema()) || '/%'`)
			return n == 1
		})
		if e := r.in.app.Commands.Delete(context.Background(), command.Local(), th, false); e != nil {
			t.Error(e)
		}
	}
	r.stop()
	r.free()
	if err := r.result(); err != nil {
		t.Error(err)
	}
	for {
		if _, kinds, _ := strings.Cut(await.Get(t, "the notice of the delete", heard), ":"); strings.Contains(kinds, "d") {
			return
		}
	}
}

// dial makes calls with the token and the protocol version.
func dial(hc *http.Client, url string) *connect.Client {
	return connect.NewClient(connecthttp.NewTransport(hc, url), func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			info, _ := connect.CallInfoForClientContext(ctx)
			info.RequestHeader().Set("Authorization", "Bearer "+testToken)
			info.RequestHeader().Set(rpc.VersionHeader, command.ProtocolVersion)
			return next(ctx, spec)
		}
	})
}

func TestStreamsEnd(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		r := newRig(t, listen, command.AppOptions{}, nil)
		r.free()
		hello := &botcorev1.WorkRequest{RunnerId: "r", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "rt"}}}
		work, err := botcorev1connect.NewRuntimeServiceClient(dial(http.DefaultClient, r.url)).Work(t.Context(), hello)
		if err != nil {
			t.Fatal(err)
		}
		defer work.Close()
		follow := &botcorev1.SubscribeRequest{Selector: &botcorev1.Selector{
			Rule: &botcorev1.Selector_Under{Under: &botcorev1.ScopePath{Tiers: []string{"acme"}}}}}
		events, err := botcorev1connect.NewClientServiceClient(dial(http.DefaultClient, r.url)).Subscribe(t.Context(), follow)
		if err != nil {
			t.Fatal(err)
		}
		defer events.Close()
		_, werr := work.Receive()
		_, eerr := events.Receive()
		if werr != nil || eerr != nil {
			t.Fatalf("the streams don't begin: %v, %v", werr, eerr)
		}
		r.stop()
		if err := r.result(); err != nil {
			t.Error(err)
		}
		for werr == nil {
			_, werr = work.Receive()
		}
		for eerr == nil {
			_, eerr = events.Receive()
		}
		// It is what the SDKs connect again after.
		if connect.CodeOf(werr) != connect.CodeUnavailable || connect.CodeOf(eerr) != connect.CodeUnavailable {
			t.Errorf("the streams ended with %v and %v; want both unavailable", werr, eerr)
		}
		if strings.Contains(r.out.String(), "cut off") {
			t.Error("the log says that calls were cut off")
		}
	})
}

// What a runner was offered and hasn't accepted goes back before the database
// closes, so that another instance can give the turn to somebody else at once.
func TestStopGivesOffersBack(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		r := newRig(t, listen, command.AppOptions{}, nil)
		r.free()
		hello := &botcorev1.WorkRequest{RunnerId: "r", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "rt"}}}
		work, err := botcorev1connect.NewRuntimeServiceClient(dial(http.DefaultClient, r.url)).Work(t.Context(), hello)
		if err != nil {
			t.Fatal(err)
		}
		defer work.Close()
		client := botcorev1connect.NewClientServiceClient(dial(http.DefaultClient, r.url))
		create := &botcorev1.CreateThreadRequest{Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "rt"}}
		made, err := client.CreateThread(t.Context(), create)
		if err != nil {
			t.Fatal(err)
		}
		thread := made.GetThreadId()
		submit := &botcorev1.SubmitRequest{ThreadId: thread, Input: []*botcorev1.Message{{Role: "user", Text: "hi"}}}
		if _, err := client.Submit(t.Context(), submit); err != nil {
			t.Fatal(err)
		}
		var got *botcorev1.WorkResponse
		for err = nil; err == nil && got.GetOffer() == nil; {
			got, err = work.Receive()
		}
		if got.GetOffer().GetLease().GetThreadId() != thread {
			t.Fatalf("no offer came: %v", err)
		}
		r.stop()
		if err := r.result(); err != nil {
			t.Error(err)
		}
		p, err := r.db.Store.Peek(t.Context(), thread)
		if err != nil {
			t.Fatal(err)
		}
		if p.Owned || !p.Ready || p.Accepted || p.RuntimeVersion != "" {
			t.Errorf("the thread is %+v; want it free, with a turn that waits", p)
		}
	})
}

// A call that doesn't finish in time is cut off, and the database waits for it
// to return. That is no failure of a stop that was asked for.
func TestSlowCallsAreCutOff(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		began := make(chan struct{})
		r := newRig(t, listen, command.AppOptions{}, func(r *rig) {
			r.in.grace = stopTimeout
			r.in.rpc = http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				close(began)
				<-req.Context().Done()
			})
		})
		r.free()
		go func() {
			if res, err := http.Get(r.url); err == nil {
				_ = res.Body.Close()
			}
		}()
		await.Get(t, "the call to begin", began)
		r.stop()
		if err := r.result(); err != nil {
			t.Error(err)
		}
		if log := r.out.String(); !strings.Contains(log, "cut off") || !strings.Contains(log, "calls=1") {
			t.Error("the log doesn't say that one call was cut off")
		}
	})
}

// A call that waits for its caller notices no context, only that the connection
// is closed.
func TestCallersThatHangAreCutOff(t *testing.T) {
	r := newRig(t, true, command.AppOptions{}, func(r *rig) { r.in.grace = stopTimeout })
	r.free()
	finish, _ := r.create()
	defer finish()
	r.stop()
	if err := r.result(); err != nil {
		t.Error(err)
	}
}

// If the listener fails, everything else stops too, and Run says why.
func TestListenerFails(t *testing.T) {
	r := newRig(t, true, command.AppOptions{}, nil)
	finish, status := r.create()
	if err := r.in.ln.Close(); err != nil {
		t.Fatal(err)
	}
	await.Get(t, "the bridge to be told", r.bridge.told)
	finish()
	if got := await.Get(t, "the answer", status); got != "200 OK" {
		t.Errorf("the open call: %s", got)
	}
	r.free()
	if err := r.result(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Run returned %v; want the listener's error", err)
	}
	if log := r.out.String(); !strings.Contains(log, "a part of it failed") || !strings.Contains(log, "botcore has stopped") {
		t.Error("the log doesn't say that a part failed and that botcore has stopped")
	}
}

type badListener struct {
	net.Listener
	err error
}

func (l badListener) Close() error { return errors.Join(l.Listener.Close(), l.err) }

func TestShutdownErrorIsReported(t *testing.T) {
	bad := errors.New("the address stays taken")
	r := newRig(t, true, command.AppOptions{}, func(r *rig) { r.in.ln = badListener{r.in.ln, bad} })
	r.free()
	// Once a call has come through, the server has the listener.
	finish, status := r.create()
	finish()
	await.Get(t, "the answer", status)
	r.stop()
	if err := r.result(); !errors.Is(err, bad) {
		t.Errorf("Run returned %v; want what closing the listener said", err)
	}
}

// queue is a driver that fails when it is told to.
type queue struct {
	fail  chan struct{}
	atEnd error // what it returns when ctx ends
}

var errQueue = errors.New("the queue broke")

func (*queue) Wake(context.Context, driver.Wake) error { return nil }
func (*queue) Info() driver.QueueInfo                  { return driver.QueueInfo{Name: "failing"} }
func (q *queue) Run(ctx context.Context, _ int, _ driver.Next) error {
	select {
	case <-ctx.Done():
		return q.atEnd
	case <-q.fail:
		return errQueue
	}
}

func TestEngineFails(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		q := &queue{fail: make(chan struct{})}
		r := newRig(t, listen, command.AppOptions{Queue: q}, nil)
		close(q.fail)
		await.Get(t, "the bridge to be told", r.bridge.told)
		r.free()
		if err := r.result(); !errors.Is(err, errQueue) {
			t.Errorf("Run returned %v; want the queue's error", err)
		}
	})
}

// An engine that fails while it stops is an error too, unless all it says is
// that it was told to stop.
func TestEngineFailsAtTheEnd(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		for _, c := range []struct{ says, want error }{
			{fmt.Errorf("queue: %w", context.Canceled), nil},
			{errors.Join(context.Canceled, errQueue), errQueue},
		} {
			r := newRig(t, listen, command.AppOptions{Queue: &queue{atEnd: c.says}}, nil)
			r.free()
			r.stop()
			if err := r.result(); !errors.Is(err, c.want) {
				t.Errorf("the engine said %q and Run returned %v; want %v", c.says, err, c.want)
			}
		}
	})
}

// A database that didn't close as it should is an error, also of a stop that was
// asked for.
func TestCloseErrorIsReported(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		broken := errors.New("a connection is still in use")
		r := newRig(t, listen, command.AppOptions{}, func(r *rig) {
			closeDB := r.in.close
			r.in.close = func() error { return errors.Join(closeDB(), broken) }
		})
		r.free()
		r.stop()
		if err := r.result(); !errors.Is(err, broken) {
			t.Errorf("Run returned %v; want the database's error", err)
		}
		if log := r.out.String(); !strings.Contains(log, "level=ERROR") || !strings.Contains(log, broken.Error()) {
			t.Error("the log doesn't say that the database didn't close")
		}
	})
}

// Whatever fails in Open, nothing stays open.
func TestOpenFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	db := dbtest.Open(t)
	cfg, _, err := config.Resolve([]string{"--listen=" + ln.Addr().String()}, func(k string) string { return map[string]string{"BOTCORE_DATABASE_URL": db.URL}[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	if _, err := Open(t.Context(), cfg, Options{Listen: true}); err == nil || !strings.Contains(err.Error(), ln.Addr().String()) {
		t.Errorf("on an address that is taken: %v; want an error that names it", err)
	}
	// Without a listener, the address doesn't matter.
	in, err := Open(t.Context(), cfg, Options{App: command.AppOptions{Logger: slog.New(slog.DiscardHandler)}})
	if err != nil {
		t.Fatal(err)
	}
	ended, stop := context.WithCancel(t.Context())
	stop()
	if err := in.Run(ended); err != nil {
		t.Error(err)
	}
	if err := in.Run(ended); err == nil {
		t.Error("Run ran twice")
	}
}

// A submit that waits for its thread has nothing to finish: nobody here will
// decide it any more. So it is answered at once, and leaves nothing behind.
func TestWaitingSubmitsEndAtTheStop(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		r := newRig(t, listen, command.AppOptions{}, nil)
		r.free()
		if r.db.Pool() == nil {
			r.stop()
			_ = r.result()
			t.Skip("SQLite locks no threads")
		}
		th, e := r.in.app.Commands.CreateThread(t.Context(), command.Local(), []string{"acme"}, nil, "rt", "")
		if e != nil {
			t.Fatal(e)
		}
		answer := make(chan error, 1)
		if err := r.db.InTx(t.Context(), func(tx driver.Tx) error {
			if err := dbtest.ExecTx(t.Context(), tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, th); err != nil {
				return err
			}
			go func() {
				req := &botcorev1.SubmitRequest{ThreadId: th, Input: []*botcorev1.Message{{Role: "user", Text: "hi"}}, Key: "k"}
				_, err := botcorev1connect.NewClientServiceClient(dial(http.DefaultClient, r.url)).Submit(t.Context(), req)
				answer <- err
			}()
			waiting := func(n int) bool {
				var got int
				r.db.Row(t, []any{&got}, `SELECT count(*) FROM inbox WHERE decided_at IS NULL`)
				return got == n
			}
			await.Until(t, "the submit to wait", func() bool { return waiting(1) })
			began := time.Now()
			r.stop()
			if err := await.Get(t, "the answer", answer); connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "stopping") {
				t.Errorf("the submit got %v; want unavailable, because botcore stops", err)
			}
			if err := r.result(); err != nil {
				t.Error(err)
			}
			// Without that, it would wait for 10 seconds.
			if took := time.Since(began); took > 5*time.Second {
				t.Errorf("the stop took %v", took)
			}
			if !waiting(0) {
				t.Error("a row is left in the inbox")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

// locked keeps everybody else from writing to the thread, until the returned function
// is called: another program has the file, or the thread's row.
func (r *rig) locked(thread string) (unlock func()) {
	r.Helper()
	driver, dsn := "pgx", r.db.URL
	if path, ok := strings.CutPrefix(r.db.URL, "sqlite:"); ok {
		driver, dsn = "sqlite", "file:"+path+"?_txlock=immediate&_pragma=busy_timeout(10000)"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		r.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err == nil {
		_, err = tx.Exec(`UPDATE threads SET epoch = epoch WHERE id = $1`, thread)
	}
	if err != nil {
		_ = db.Close()
		r.Fatal(err)
	}
	unlock = sync.OnceFunc(func() { _ = tx.Rollback(); _ = db.Close() })
	r.Cleanup(unlock)
	return unlock
}

// An offer that can't be taken back holds no stop up for long, and the database closes
// as it should. The thread's lease runs out, and then the turn is offered again.
func TestOfferThatCantBeTakenBack(t *testing.T) {
	for _, when := range []string{"the stop ends the stream", "the stream ends before the stop"} {
		t.Run(when, func(t *testing.T) {
			r := newRig(t, true, command.AppOptions{}, func(r *rig) { r.in.grace = stopTimeout })
			r.free()
			c, ctx := r.in.app.Commands, context.Background()
			thread, e := c.CreateThread(ctx, command.Local(), []string{"acme"}, nil, "rt", "")
			if e != nil {
				t.Fatal(e)
			}
			req := &botcorev1.WorkRequest{RunnerId: "r1", MaxTurns: 2, Runtimes: []*botcorev1.RuntimeInfo{{Name: "rt", Version: "v"}}}
			working, leave := context.WithCancel(t.Context())
			defer leave()
			stream, err := botcorev1connect.NewRuntimeServiceClient(dial(http.DefaultClient, r.url)).Work(working, req)
			if err != nil {
				t.Fatal(err)
			}
			if _, e := c.Submit(ctx, command.Local(), thread, []model.Message{{Role: "user", Text: "hi"}}, "", model.SubmitQueue); e != nil {
				t.Fatal(e)
			}
			var offer *botcorev1.TurnOffer
			for err == nil && offer == nil {
				var m *botcorev1.WorkResponse
				m, err = stream.Receive()
				offer = m.GetOffer()
			}
			if offer == nil {
				t.Fatalf("the stream ended without an offer: %v", err)
			}
			unlock := r.locked(thread)
			if when == "the stream ends before the stop" {
				leave()
			}
			began := time.Now()
			r.stop()
			if err := r.result(); err != nil {
				t.Errorf("Run returned %v; want nothing", err)
			}
			// It has 3 seconds for its calls, and 2 seconds are what this one takes.
			if took := time.Since(began); took > 2*stopTimeout {
				t.Errorf("the stop took %v", took)
			}
			unlock()
			var owner, status string
			r.db.Row(t, []any{&owner, &status}, `SELECT t.owner, u.status FROM threads t JOIN turns u ON u.thread_id = t.id WHERE t.id = $1`, thread)
			if owner != "r1" || status != "queued" {
				t.Errorf("the thread belongs to %q and its turn is %s; want r1 until the lease runs out, and queued", owner, status)
			}
		})
	}
}

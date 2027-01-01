package server_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/installation"
	"github.com/prettysmartdev/botcore/server/internal/await"
	_ "modernc.org/sqlite"
)

// key is the installation key of these tests.
var key = installation.NewKey()

func open(t *testing.T, env map[string]string) *server.Server {
	t.Helper()
	o := server.Options{DatabaseURL: "sqlite:" + filepath.Join(t.TempDir(), "botcore.db"),
		InstallationKey: key, Getenv: func(k string) string { return env[k] }}
	if err := server.Migrate(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	s, err := server.New(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// run runs s until the returned function is called, which returns what Run did.
func run(t *testing.T, s *server.Server) (stop func() error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(20 * time.Second):
			t.Fatal("Run didn't return")
			return nil
		}
	}
}

// local is the handler for calls in memory, found the way the SDK finds it.
func local(s *server.Server) http.Handler {
	return s.Handler().(interface{ InMemory() http.Handler }).InMemory()
}

// piped is a client over net.Pipe, as the SDK has one.
func piped(t *testing.T, h http.Handler) *http.Client {
	ln := &pipes{conns: make(chan net.Conn), closed: make(chan struct{})}
	srv := &http.Server{Handler: h}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return &http.Client{Transport: &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		near, far := net.Pipe()
		ln.conns <- far
		return near, nil
	}}}
}

type pipes struct {
	conns  chan net.Conn
	closed chan struct{}
}

func (p *pipes) Accept() (net.Conn, error) {
	select {
	case c := <-p.conns:
		return c, nil
	case <-p.closed:
		return nil, net.ErrClosed
	}
}
func (p *pipes) Close() error   { close(p.closed); return nil }
func (p *pipes) Addr() net.Addr { return &net.UnixAddr{} }

// poser is a TCP listener whose connections say that they are pipes.
type poser struct{ net.Listener }

func (p poser) Accept() (net.Conn, error) {
	c, err := p.Listener.Accept()
	return posing{c}, err
}
func (poser) Addr() net.Addr { return pipeAddr{} }

type posing struct{ net.Conn }

func (posing) LocalAddr() net.Addr { return pipeAddr{} }

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }

// dial makes calls that name the protocol version.
func dial(hc *http.Client, url string) *connect.Client {
	return connect.NewClient(connecthttp.NewTransport(hc, url), func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			info, _ := connect.CallInfoForClientContext(ctx)
			info.RequestHeader().Set("Botcore-Protocol-Version", "2")
			return next(ctx, spec)
		}
	})
}

func create(ctx context.Context, hc *http.Client, url string, header ...string) error {
	req := &botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "rt"}}
	ctx, info := connect.NewClientContext(ctx)
	for i := 0; i < len(header); i += 2 {
		info.RequestHeader().Set(header[i], header[i+1])
	}
	_, err := botcorev1connect.NewClientServiceClient(dial(hc, url)).CreateThread(ctx, req)
	return err
}

// A caller in memory needs no token. The same handler on a port lets nobody in
// without one, whatever the caller says about where it is.
func TestOnlyMemoryNeedsNoToken(t *testing.T) {
	for name, token := range map[string]string{"no token set": "", "a token set": "a secret of the app"} {
		t.Run(name, func(t *testing.T) {
			s := open(t, map[string]string{"BOTCORE_TOKEN": token})
			stop := run(t, s)
			defer stop()
			hc := piped(t, local(s))
			if err := create(t.Context(), hc, "http://botcore", "Authorization", "Bearer "); err != nil {
				t.Errorf("in memory: %v", err)
			}
			// A grant counts there too.
			for grant, want := range map[string]connect.Code{"write;acme": 0, "read;acme": connect.CodePermissionDenied,
				"write;acme/eng": connect.CodePermissionDenied, "acme": connect.CodeInvalidArgument} {
				err := create(t.Context(), hc, "http://botcore", "Botcore-Grant", grant)
				if want == 0 && err != nil || want != 0 && connect.CodeOf(err) != want {
					t.Errorf("in memory with the grant %q: %v; want code %v", grant, err, want)
				}
			}

			// Middleware such as this lets a caller choose its RemoteAddr.
			hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if ip := r.Header.Get("X-Real-IP"); ip != "" {
					r.RemoteAddr = ip
				}
				s.Handler().ServeHTTP(w, r)
			}))
			defer hs.Close()
			for _, header := range [][]string{nil, {"Authorization", "Bearer "}, {"Authorization", "Bearer guess"}, {"X-Real-IP", "pipe"}} {
				if err := create(t.Context(), hs.Client(), hs.URL, header...); connect.CodeOf(err) != connect.CodeUnauthenticated {
					t.Errorf("over the network with %q: %v, want it unauthenticated", header, err)
				}
			}
			err := create(t.Context(), hs.Client(), hs.URL, "Authorization", "Bearer a secret of the app")
			if (err == nil) != (token != "") {
				t.Errorf("over the network with the token: %v", err)
			}

			// Nor does the kind of the connection count, or what it says it is.
			if err := create(t.Context(), piped(t, s.Handler()), "http://botcore"); connect.CodeOf(err) != connect.CodeUnauthenticated {
				t.Errorf("over a pipe that isn't the SDK's: %v, want it unauthenticated", err)
			}
			tcp, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			posing := &http.Server{Handler: s.Handler()}
			defer posing.Close()
			go func() { _ = posing.Serve(poser{tcp}) }()
			if err := create(t.Context(), http.DefaultClient, "http://"+tcp.Addr().String()); connect.CodeOf(err) != connect.CodeUnauthenticated {
				t.Errorf("over a network that calls itself a pipe: %v, want it unauthenticated", err)
			}

			// A server that doesn't say where a request came from isn't trusted.
			w := httptest.NewRecorder()
			r := httptest.NewRequest("POST", botcorev1connect.ClientServiceCreateThreadProcedure, strings.NewReader("{}"))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Botcore-Protocol-Version", "2")
			s.Handler().ServeHTTP(w, r)
			if w.Code != http.StatusUnauthorized || w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Errorf("from nowhere: status %d with %v", w.Code, w.Header())
			}
		})
	}
}

func TestRunEndsOpenCalls(t *testing.T) {
	s := open(t, nil)
	stop := run(t, s)
	hc := piped(t, local(s))
	hello := &botcorev1.WorkRequest{RunnerId: "r", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "rt"}}}
	stream, err := botcorev1connect.NewRuntimeServiceClient(dial(hc, "http://botcore")).Work(t.Context(), hello)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err := stream.Receive(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan bool)
	go func() {
		for err := error(nil); err == nil; { // a ping, perhaps
			_, err = stream.Receive()
		}
		close(ended)
	}()
	if err := stop(); err != nil {
		t.Errorf("Run: %v", err)
	}
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Error("the stream went on after Run")
	}
	// Unavailable is what the SDK takes for a connection that may come back.
	if err := create(t.Context(), hc, "http://botcore"); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("a call after Run: %v", err)
	}
	if err := s.Run(t.Context()); err == nil {
		t.Error("Run ran twice")
	}
}

// The program's log says that its botcore started and stopped, as that of the
// binary does, and what Run failed with isn't lost because it was told to stop.
func TestRunLogs(t *testing.T) {
	o := server.Options{DatabaseURL: "sqlite:" + filepath.Join(t.TempDir(), "botcore.db"), InstallationKey: key, Queue: brokenQueue{}}
	if err := server.Migrate(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer // read once Run has returned
	o.Logger = slog.New(slog.NewTextHandler(&log, nil))
	s, err := server.New(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	if err := run(t, s)(); !errors.Is(err, errBroken) {
		t.Errorf("Run returned %v; want what the queue said when it stopped", err)
	}
	for _, want := range []string{"botcore is serving", "botcore is stopping", "botcore has stopped"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("the log has no %q:\n%s", want, &log)
		}
	}
}

// The lines about a turn name its trace in the program's own log too.
func TestLinesHaveTheTrace(t *testing.T) {
	o := server.Options{DatabaseURL: "sqlite:" + filepath.Join(t.TempDir(), "botcore.db"), InstallationKey: key}
	if err := server.Migrate(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer // read once Run has returned
	o.Logger = slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	s, err := server.New(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, s)
	c := botcorev1connect.NewClientServiceClient(dial(piped(t, local(s)), "http://botcore"))
	const trace, span = "0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331"
	thread, err := c.CreateThread(t.Context(), &botcorev1.CreateThreadRequest{Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "rt"}})
	if err != nil {
		t.Fatal(err)
	}
	id := thread.GetThreadId()
	traced, info := connect.NewClientContext(t.Context())
	info.RequestHeader().Set("traceparent", "00-"+trace+"-"+span+"-01")
	if _, err := c.Submit(traced, &botcorev1.SubmitRequest{ThreadId: id, Input: []*botcorev1.Message{{Role: "user", Text: "x"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Cancel(t.Context(), &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_ThreadId{ThreadId: id}}); err != nil {
		t.Fatal(err)
	}
	await.Until(t, "the turn to end", func() bool {
		turns, err := c.ListTurns(t.Context(), &botcorev1.ListTurnsRequest{ThreadId: id})
		if err != nil {
			t.Fatal(err)
		}
		all := turns.GetTurns()
		return len(all) == 1 && all[0].GetStatus() == botcorev1.TurnStatus_TURN_STATUS_CANCELLED
	})
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if want := "trace_id=" + trace + " span_id=" + span; strings.Count(log.String(), want) != 1 {
		t.Errorf("the log has not one line with %s:\n%s", want, &log)
	}
}

var errBroken = errors.New("the queue lost something")

// brokenQueue fails when it is told to stop.
type brokenQueue struct{}

func (brokenQueue) Wake(context.Context, driver.Wake) error { return nil }
func (brokenQueue) Info() driver.QueueInfo                  { return driver.QueueInfo{Name: "broken"} }
func (brokenQueue) Run(ctx context.Context, _ int, _ driver.Next) error {
	<-ctx.Done()
	return errBroken
}

func TestOptions(t *testing.T) {
	file := "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
	if _, err := server.New(t.Context(), server.Options{}); err == nil || !strings.Contains(err.Error(), "database") {
		t.Errorf("without a database: %v", err)
	}
	if _, err := server.New(t.Context(), server.Options{DatabaseURL: file}); err == nil || !strings.Contains(err.Error(), "server.Migrate") {
		t.Errorf("before Migrate: %v", err)
	}
	bad := func(k string) string { return map[string]string{"BOTCORE_LEASE_TTL": "soon"}[k] }
	err := server.Migrate(t.Context(), server.Options{DatabaseURL: file, Getenv: bad})
	if err == nil || !strings.Contains(err.Error(), "BOTCORE_LEASE_TTL") {
		t.Errorf("with a bad setting: %v", err)
	}
	if _, err := server.New(t.Context(), server.Options{DatabaseURL: file, Getenv: bad}); err == nil || errors.Is(err, context.Canceled) {
		t.Errorf("with a bad setting: %v", err)
	}

	if err := server.Migrate(t.Context(), server.Options{DatabaseURL: file}); err != nil {
		t.Fatal(err)
	}
	o := server.Options{DatabaseURL: file, InstallationKey: key, Bridges: []server.Bridge{{Send: []string{"out"}}}}
	if _, err := server.New(t.Context(), o); err == nil || !strings.Contains(err.Error(), "bridge") {
		t.Errorf("with a bridge that has no driver: %v", err)
	}
}

// A program can tell what is wrong without reading the text, and the text says
// the right thing to do.
func TestStartErrors(t *testing.T) {
	kinds := []error{server.ErrNotMigrated, server.ErrSchemaTooNew, server.ErrOldLayout, server.ErrUnreachable, server.ErrConfig, server.ErrWrongKey}
	check := func(what string, err, want error, says string) {
		t.Helper()
		if err == nil {
			t.Errorf("%s: no error", what)
			return
		}
		for _, kind := range kinds {
			if errors.Is(err, kind) != (kind == want) {
				t.Errorf("%s: %q is %q: %v", what, err, kind, kind != want)
			}
		}
		if !strings.Contains(err.Error(), says) {
			t.Errorf("%s: %q doesn't say %q", what, err, says)
		}
	}
	both := func(what string, o server.Options, want error, says string) {
		t.Helper()
		_, err := server.New(t.Context(), o)
		check("New "+what, err, want, says)
		check("Migrate "+what, server.Migrate(t.Context(), o), want, says)
	}
	setting := func(name, value string) func(string) string {
		return func(k string) string { return map[string]string{name: value}[k] }
	}

	file := filepath.Join(t.TempDir(), "botcore.db")
	o := server.Options{DatabaseURL: "sqlite:" + file}
	_, err := server.New(t.Context(), o)
	check("before Migrate", err, server.ErrNotMigrated, "server.Migrate")
	both("without a database", server.Options{}, server.ErrConfig, "BOTCORE_DATABASE_URL")
	both("with another database", server.Options{DatabaseURL: "mysql://h/db"}, server.ErrConfig, "Postgres URL")
	both("with a bad setting", server.Options{DatabaseURL: o.DatabaseURL, Getenv: setting("BOTCORE_WORKERS", "0")}, server.ErrConfig, "BOTCORE_WORKERS")
	check("CheckEnviron", server.CheckEnviron([]string{"BOTCORE_LEASE_TLL=1s"}), server.ErrConfig, "BOTCORE_LEASE_TTL?")
	both("without a server", server.Options{DatabaseURL: "postgres://u@127.0.0.1:1/db"}, server.ErrUnreachable, "can't reach the database")
	err = server.Migrate(t.Context(), server.Options{DatabaseURL: "sqlite:" + filepath.Join(t.TempDir(), "no", "x.db")})
	check("Migrate without the directory", err, server.ErrUnreachable, "x.db")

	if err := server.Migrate(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	_, err = server.New(t.Context(), server.Options{DatabaseURL: o.DatabaseURL, InstallationKey: key, Getenv: setting("BOTCORE_BUS", "postgres")})
	check("with a bus that the database lacks", err, server.ErrConfig, "bus")
	_, err = server.New(t.Context(), server.Options{DatabaseURL: o.DatabaseURL, InstallationKey: key, Bridges: []server.Bridge{{Send: []string{"out"}}}})
	check("with a bridge that has no driver", err, server.ErrConfig, "bridge")

	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`INSERT INTO botcore_schema (version, applied_at) VALUES (999, 0)`); err != nil {
		t.Fatal(err)
	}
	both("on a newer schema", o, server.ErrSchemaTooNew, "at least as new")
	if _, err := server.New(t.Context(), o); strings.Contains(err.Error(), "botcore migrate") {
		t.Errorf("on a newer schema: %q tells to migrate, which fails", err)
	}
	var version *server.SchemaError
	if _, err := server.New(t.Context(), o); !errors.As(err, &version) || version.Found != 999 {
		t.Errorf("on a newer schema: %v; want a SchemaError that has found 999", err)
	}
	for _, layout := range []int{11, 100, 107} {
		if _, err := db.Exec(`DELETE FROM botcore_schema; INSERT INTO botcore_schema (version, applied_at) VALUES ($1, 0)`, layout); err != nil {
			t.Fatal(err)
		}
		both(fmt.Sprintf("on layout %d, from before the first release", layout), o, server.ErrOldLayout, "use a new, empty database")
	}

	gone, cancel := context.WithCancel(t.Context())
	cancel()
	err = server.Migrate(gone, server.Options{DatabaseURL: "postgres://u@127.0.0.1:1/db"})
	check("Migrate after the context ended", err, context.Canceled, "canceled")
}

// The program brings the key of the installation, as an option or among the settings.
// Every start on a database needs the same one, and Migrate needs none.
func TestInstallationKey(t *testing.T) {
	o := server.Options{DatabaseURL: "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}
	if err := server.Migrate(t.Context(), o); err != nil {
		t.Fatalf("Migrate without a key: %v", err)
	}
	_, err := server.New(t.Context(), o)
	if !errors.Is(err, server.ErrConfig) || errors.Is(err, server.ErrWrongKey) {
		t.Fatalf("without a key: %v; want an ErrConfig", err)
	}
	for _, want := range []string{"botcore init", "botcore key create", "BOTCORE_INSTALLATION_KEY_FILE", "BOTCORE_INSTALLATION_KEY"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("without a key, the error doesn't name %q: %v", want, err)
		}
	}

	mine, other := installation.NewKey(), installation.NewKey()
	file := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(file, []byte(mine.Reveal()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	starts := func(what string, key installation.Key, env map[string]string, want error) {
		t.Helper()
		o := o
		o.InstallationKey, o.Logger = key, slog.New(slog.DiscardHandler)
		if env != nil {
			o.Getenv = func(k string) string { return env[k] }
		}
		s, err := server.New(t.Context(), o)
		if want == nil && err == nil {
			err = run(t, s)()
		}
		if !errors.Is(err, want) || want != nil && s != nil {
			t.Errorf("%s: %v; want %v", what, err, want)
		}
		if err != nil && (strings.Contains(err.Error(), mine.Reveal()[6:20]) || strings.Contains(err.Error(), other.Reveal()[6:20])) {
			t.Errorf("%s: the error shows a key: %v", what, err)
		}
	}
	const text, path = "BOTCORE_INSTALLATION_KEY", "BOTCORE_INSTALLATION_KEY_FILE"
	none := installation.Key{}
	starts("the option", mine, nil, nil)
	starts("the setting", none, map[string]string{text: mine.Reveal()}, nil)
	starts("the setting with a file", none, map[string]string{path: file}, nil)
	starts("both settings", none, map[string]string{text: mine.Reveal(), path: file}, server.ErrConfig)
	starts("a password", none, map[string]string{text: "correct horse battery staple"}, server.ErrConfig)
	starts("another key as the option", other, nil, server.ErrWrongKey)
	starts("another key as the setting", none, map[string]string{text: other.Reveal()}, server.ErrWrongKey)
	// The option wins, so the settings can even be wrong.
	starts("the option besides another key", mine, map[string]string{text: other.Reveal()}, nil)
	starts("the option besides a wrong setting", mine, map[string]string{text: "nonsense", path: file + "x"}, nil)
	starts("another key as the option besides the right setting", other, map[string]string{path: file}, server.ErrWrongKey)
	if err := server.Migrate(t.Context(), o); err != nil {
		t.Errorf("Migrate without a key after the first start: %v", err)
	}

	if back, err := installation.ParseKey(mine.Reveal()); err != nil || back != mine || mine == other || mine.IsZero() || !none.IsZero() {
		t.Errorf("a key doesn't come back from its text: %v", err)
	}
	if shown := fmt.Sprintf("%v %+v %#v %s %q %x %d", mine, server.Options{InstallationKey: mine}, mine, mine, mine, mine, mine); strings.Count(shown, "[installation key]") != 7 {
		t.Errorf("printing a key shows it: %s", shown)
	}
}

// The program gets the two for its own probes. They follow Run, and its handler for
// the API doesn't have them.
func TestHealth(t *testing.T) {
	s := open(t, nil)
	ask := func(h http.Handler) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/livez", nil))
		return w.Code
	}
	if ask(s.Livez()) != 200 || ask(s.Readyz()) != 503 {
		t.Error("before Run it isn't alive, or is ready")
	}
	stop := run(t, s)
	await.Until(t, "it to be ready", func() bool { return ask(s.Readyz()) == 200 })
	if status := ask(s.Handler()); status == 200 {
		t.Error("the handler for the API answers /livez")
	}
	if err := stop(); err != nil {
		t.Error(err)
	}
	if ask(s.Readyz()) != 503 {
		t.Error("after Run it is ready")
	}
}

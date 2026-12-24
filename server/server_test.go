package server_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server"
)

func open(t *testing.T, env map[string]string) *server.Server {
	t.Helper()
	o := server.Options{DatabaseURL: "sqlite:" + filepath.Join(t.TempDir(), "botcore.db"),
		Getenv: func(k string) string { return env[k] }}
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

func create(ctx context.Context, hc *http.Client, url string, header ...string) error {
	req := connect.NewRequest(&botcorev1.CreateThreadRequest{Scope: []string{"acme"},
		Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "rt"}})
	for i := 0; i < len(header); i += 2 {
		req.Header().Set(header[i], header[i+1])
	}
	_, err := botcorev1connect.NewClientServiceClient(hc, url).CreateThread(ctx, req)
	return err
}

// A caller in memory needs no token. The same handler on a port lets nobody in
// without one, whatever the caller says about where it is.
func TestOnlyMemoryNeedsNoToken(t *testing.T) {
	for name, token := range map[string]string{"no token set": "", "a token set": "secret"} {
		t.Run(name, func(t *testing.T) {
			s := open(t, map[string]string{"BOTCORE_TOKEN": token})
			stop := run(t, s)
			defer stop()
			hc := piped(t, s.Handler())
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
				if err := create(t.Context(), hs.Client(), hs.URL, header...); connect.CodeOf(err) != connect.CodePermissionDenied {
					t.Errorf("over the network with %q: %v, want it denied", header, err)
				}
			}
			err := create(t.Context(), hs.Client(), hs.URL, "Authorization", "Bearer secret")
			if (err == nil) != (token != "") {
				t.Errorf("over the network with the token: %v", err)
			}

			// A server that doesn't say where a request came from isn't trusted.
			w := httptest.NewRecorder()
			r := httptest.NewRequest("POST", botcorev1connect.ClientServiceCreateThreadProcedure, strings.NewReader("{}"))
			r.Header.Set("Content-Type", "application/json")
			s.Handler().ServeHTTP(w, r)
			if w.Code != http.StatusForbidden {
				t.Errorf("from nowhere: status %d", w.Code)
			}
		})
	}
}

func TestRunEndsOpenCalls(t *testing.T) {
	s := open(t, nil)
	stop := run(t, s)
	hc := piped(t, s.Handler())
	stream, err := botcorev1connect.NewRuntimeServiceClient(hc, "http://botcore").Work(t.Context(),
		connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "r", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "rt"}}}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() {
		t.Fatal(stream.Err())
	}
	ended := make(chan bool)
	go func() {
		for stream.Receive() { // a ping, perhaps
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
	o := server.Options{DatabaseURL: file, Bridges: []server.Bridge{{Send: []string{"out"}}}}
	if _, err := server.New(t.Context(), o); err == nil || !strings.Contains(err.Error(), "bridge") {
		t.Errorf("with a bridge that has no driver: %v", err)
	}
}

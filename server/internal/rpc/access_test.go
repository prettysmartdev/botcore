package rpc_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

// with sends the headers with every request, and nothing else.
func with(header http.Header) connect.ClientOption {
	return connect.WithInterceptors(versioned{}, connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			for k, vs := range header {
				req.Header()[k] = vs
			}
			return next(ctx, req)
		}
	}))
}

// The headers of a call decide what it may do, on a connection and in memory.
func TestGrantHeader(t *testing.T) {
	s := newServer(t, command.Config{}, command.AppOptions{})
	create := func(header http.Header, scope ...string) botcorev1.ErrorCode {
		t.Helper()
		_, err := botcorev1connect.NewClientServiceClient(http.DefaultClient, s.url, with(header)).CreateThread(t.Context(),
			connect.NewRequest(&botcorev1.CreateThreadRequest{Scope: scope, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "r"}}))
		if err == nil {
			return 0
		}
		return errorCode(t, err)
	}
	bearer := []string{"Bearer " + token}
	const denied, invalid = botcorev1.ErrorCode_ERROR_CODE_DENIED, botcorev1.ErrorCode_ERROR_CODE_INVALID
	for _, tc := range []struct {
		name   string
		header http.Header
		scope  string
		want   botcorev1.ErrorCode
	}{
		{"no grant", http.Header{"Authorization": bearer}, "acme", 0},
		{"no token", http.Header{rpc.GrantHeader: {"write;acme"}}, "acme", denied},
		{"within", http.Header{"Authorization": bearer, rpc.GrantHeader: {"write;acme"}}, "acme", 0},
		{"encoded", http.Header{"Authorization": bearer, rpc.GrantHeader: {"write;%C3%BC"}}, "ü", 0},
		{"outside", http.Header{"Authorization": bearer, rpc.GrantHeader: {"write;acme"}}, "acme2", denied},
		{"without the verb", http.Header{"Authorization": bearer, rpc.GrantHeader: {"read,decide;acme"}}, "acme", denied},
		{"malformed", http.Header{"Authorization": bearer, rpc.GrantHeader: {"acme"}}, "acme", invalid},
		{"empty", http.Header{"Authorization": bearer, rpc.GrantHeader: {""}}, "acme", invalid},
		{"twice", http.Header{"Authorization": bearer, rpc.GrantHeader: {"write;acme", "write;acme"}}, "acme", invalid},
	} {
		if got := create(tc.header, tc.scope); got != tc.want {
			t.Errorf("%s: %v; want %v", tc.name, got, tc.want)
		}
	}
}

func errorCode(t *testing.T, err error) botcorev1.ErrorCode {
	t.Helper()
	ce, ok := err.(*connect.Error)
	if ok {
		for _, d := range ce.Details() {
			if v, err := d.Value(); err == nil {
				if detail, ok := v.(*botcorev1.ErrorDetail); ok {
					return detail.GetCode()
				}
			}
		}
	}
	t.Fatalf("%v has no code", err)
	return 0
}

// A runner with a token from the database works over the wire, on its own
// threads, until the token is revoked.
func TestRunnerTokenOverTheWire(t *testing.T) {
	db := dbtest.Open(t)
	cfg, _, err := command.ResolveConfig(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.DatabaseURL = db.URL
	cfg.SweepInterval = 50 * time.Millisecond
	log := slog.New(slog.DiscardHandler)
	app, err := command.NewApp(db.Store, cfg, command.AppOptions{Logger: log, TokenTTL: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	s := serveApp(t, app)
	tokens, err := command.OpenTokens(t.Context(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	defer tokens.Close()
	stored, runner, cerr := tokens.Create(t.Context(), command.Local(),
		command.NewToken{Kind: "runner", Runtimes: []string{"r"}, Tenants: []string{"acme"}})
	if cerr != nil {
		t.Fatal(cerr)
	}
	thread := func(scope string) string {
		id, e := app.Commands.CreateThread(t.Context(), command.Local(), []string{scope}, nil, "r", "")
		if e != nil {
			t.Fatal(e)
		}
		return id
	}
	mine, other := thread("acme"), thread("other")

	auth := http.Header{"Authorization": {"Bearer " + runner}}
	rt := botcorev1connect.NewRuntimeServiceClient(http.DefaultClient, s, with(auth))
	req := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "r1", MaxTurns: 5, Runtimes: []*botcorev1.RuntimeInfo{{Name: "r",
		Capabilities: &botcorev1.Capabilities{Replay: true, Park: true}}}})
	req.Header().Set("Authorization", "Bearer "+runner)
	stream, err := rt.Work(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	cl := botcorev1connect.NewClientServiceClient(http.DefaultClient, s, with(auth))
	list := func(id string) error {
		_, err := cl.ListEvents(t.Context(), connect.NewRequest(&botcorev1.ListEventsRequest{ThreadId: id}))
		return err
	}
	if err := list(mine); err != nil {
		t.Errorf("its own thread's events: %v", err)
	}
	if err := list(other); err == nil || errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Errorf("another tenant's events: %v", err)
	}

	if _, e := tokens.Revoke(t.Context(), command.Local(), stored.ID); e != nil {
		t.Fatal(e)
	}
	ended := make(chan error, 1)
	go func() {
		for stream.Receive() {
		}
		ended <- stream.Err()
	}()
	select {
	case err := <-ended:
		if err == nil || errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_DENIED {
			t.Errorf("the stream ended with %v; want denied, which stops the runner", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the stream went on with a revoked token")
	}
}

// Wrong tokens slow down the address that they come from, and no other.
func TestWrongTokensOverTheWire(t *testing.T) {
	cfg, _, err := command.ResolveConfig(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.Token = token
	app, err := command.NewApp(dbtest.Open(t).Store, cfg, command.AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	h := rpc.NewHandler(app.Commands, app.Access, rpc.Options{})
	call := func(token, from string) int {
		r := httptest.NewRequest("POST", botcorev1connect.ClientServiceCreateThreadProcedure, strings.NewReader(`{"scope":["acme"],"runtime":"r"}`))
		r.RemoteAddr = from
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set(rpc.VersionHeader, command.ProtocolVersion)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	for n := 0; call("wrong", "10.0.0.1:1") != http.StatusServiceUnavailable; n++ {
		if n > 100000 {
			t.Fatal("the address never has to wait")
		}
	}
	if got := call(token, "10.0.0.2:1"); got != http.StatusOK {
		t.Errorf("the right token from another address: %d", got)
	}
}

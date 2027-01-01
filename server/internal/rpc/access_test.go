package rpc_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

// with sends the headers with every request, and nothing else but the version.
func with(header http.Header) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return versioned(func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			info, _ := connect.CallInfoForClientContext(ctx)
			for k, vs := range header {
				info.RequestHeader().SetValues(k, vs)
			}
			return next(ctx, spec)
		})
	}
}

// dial is what a client of a service at a URL makes its calls with.
func dial(hc *http.Client, url string, with ...connect.ClientInterceptor) *connect.Client {
	return connect.NewClient(connecthttp.NewTransport(hc, url), with...)
}

// The headers of a call decide what it may do, on a connection and in memory.
func TestGrantHeader(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	create := func(header http.Header, scope ...string) botcorev1.ErrorCode {
		t.Helper()
		_, err := botcorev1connect.NewClientServiceClient(dial(http.DefaultClient, s.url, with(header))).CreateThread(t.Context(),
			&botcorev1.CreateThreadRequest{Scope: scope, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "r"}})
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
	var ce *connect.Error
	if errors.As(err, &ce) {
		for _, d := range ce.Details() {
			if v, err := connectproto.UnmarshalErrorDetail(d); err == nil {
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
	cfg, _, err := config.Resolve(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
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
	mine, idle, other := thread("acme"), thread("acme"), thread("other")
	if _, e := app.Commands.Submit(t.Context(), command.Local(), mine, []model.Message{{Role: "user", Text: "hi"}}, "", model.SubmitQueue); e != nil {
		t.Fatal(e)
	}

	auth := http.Header{"Authorization": {"Bearer " + runner}}
	rt := botcorev1connect.NewRuntimeServiceClient(dial(http.DefaultClient, s, with(auth)))
	req := &botcorev1.WorkRequest{RunnerId: "r1", MaxTurns: 5, Runtimes: []*botcorev1.RuntimeInfo{{Name: "r",
		Capabilities: &botcorev1.Capabilities{Replay: true, Park: true}}}}
	// A runner that is refused isn't told first that it is connected.
	refused, err := rt.Work(t.Context(), &botcorev1.WorkRequest{RunnerId: "r0", MaxTurns: 1, Runtimes: []*botcorev1.RuntimeInfo{{Name: "another"}}})
	if err == nil {
		var m *botcorev1.WorkResponse
		if m, err = refused.Receive(); err == nil {
			t.Errorf("a runtime that the token doesn't name: the stream begins with %v", m)
		}
		refused.Close()
	}
	if err != nil && errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_DENIED {
		t.Errorf("a runtime that the token doesn't name: %v", err)
	}
	stream, err := rt.Work(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	cl := botcorev1connect.NewClientServiceClient(dial(http.DefaultClient, s, with(auth)))
	var lease *botcorev1.Lease
	for lease == nil {
		m, err := stream.Receive()
		if err != nil {
			t.Fatalf("the stream ended before the turn came: %v", err)
		}
		lease = m.GetOffer().GetLease()
	}
	list := func(id string, l *botcorev1.Lease) error {
		_, err := cl.ListEvents(t.Context(), &botcorev1.ListEventsRequest{ThreadId: id, Lease: l})
		return err
	}
	if err := list(mine, lease); err != nil {
		t.Errorf("its own thread's events: %v", err)
	}
	if err := list(mine, nil); err == nil || errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_DENIED {
		t.Errorf("its own thread's events without the lease: %v", err)
	}
	for _, id := range []string{idle, other} {
		if err := list(id, lease); err == nil || errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Errorf("another thread's events: %v", err)
		}
	}

	if _, e := tokens.Revoke(t.Context(), command.Local(), stored.ID); e != nil {
		t.Fatal(e)
	}
	ended := make(chan error, 1)
	go func() {
		var streamErr error
		for {
			_, err := stream.Receive()
			if err != nil {
				streamErr = err
				break
			}
		}
		if errors.Is(streamErr, io.EOF) {
			streamErr = nil
		}
		ended <- streamErr
	}()
	if err := await.Get(t, "the stream with a revoked token to end", ended); err == nil || errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_DENIED {
		t.Errorf("the stream ended with %v; want denied, which stops the runner", err)
	}
}

// A flood of wrong tokens keeps no right one out that comes from the same address,
// also none that the instance has not seen yet.
func TestWrongTokensOverTheWire(t *testing.T) {
	cfg, _, err := config.Resolve(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	db := dbtest.Open(t)
	cfg.DatabaseURL, cfg.Token = db.URL, token
	var out bytes.Buffer
	app, err := command.NewApp(db.Store, cfg, command.AppOptions{Logger: slog.New(slog.NewTextHandler(&out, nil))})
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
	tokens, err := command.OpenTokens(t.Context(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer tokens.Close()
	_, unseen, cerr := tokens.Create(t.Context(), command.Local(), command.NewToken{Kind: "admin"})
	if cerr != nil {
		t.Fatal(cerr)
	}
	var flood sync.WaitGroup
	for range 200 {
		flood.Go(func() {
			if got := call("wrong", "10.0.0.1:1"); got != http.StatusUnauthorized {
				t.Errorf("a wrong token: %d", got)
			}
		})
	}
	flood.Wait()
	for name, right := range map[string]string{"the static token": token, "a stored token": unseen} {
		if got := call(right, "10.0.0.1:2"); got != http.StatusOK {
			t.Errorf("%s from the same address: %d", name, got)
		}
	}
	if !strings.Contains(out.String(), "from=10.0.0.1") {
		t.Errorf("the log doesn't have the address:\n%s", &out)
	}
}

// A mistake that panics in a call is an internal error for its caller, over each version of
// HTTP. A call that is only cut off would be repeated without end.
func TestPanicIsAnInternalError(t *testing.T) {
	db := dbtest.Open(t)
	cfg, _, err := config.Resolve(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	cfg.Token = token
	var out bytes.Buffer
	app, err := command.NewApp(db.Store, cfg, command.AppOptions{Logger: slog.New(slog.NewTextHandler(&out, nil))})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	for _, two := range []bool{false, true} {
		// Without the operations, every call that is let in panics.
		srv := httptest.NewUnstartedServer(rpc.NewHandler(nil, app.Access, rpc.Options{}))
		srv.Config.ErrorLog = log.New(io.Discard, "", 0)
		srv.EnableHTTP2 = two
		srv.StartTLS()
		auth := with(http.Header{"Authorization": {"Bearer " + token}})
		calls := dial(srv.Client(), srv.URL, auth)
		_, err := botcorev1connect.NewRuntimeServiceClient(calls).EndTurn(t.Context(), &botcorev1.EndTurnRequest{Lease: &botcorev1.Lease{ThreadId: "th", Epoch: 1, RunnerId: "r"},
			TurnId: "u", Status: botcorev1.TurnStatus_TURN_STATUS_DONE})
		if got := errorCode(t, err); got != botcorev1.ErrorCode_ERROR_CODE_INTERNAL {
			t.Errorf("EndTurn with HTTP/2 %v: %v; want an internal error", two, err)
		}
		stream, err := botcorev1connect.NewClientServiceClient(calls).Subscribe(t.Context(), &botcorev1.SubscribeRequest{})
		if err == nil {
			for err == nil {
				_, err = stream.Receive()
			}
			stream.Close()
		}
		if got := errorCode(t, err); got != botcorev1.ErrorCode_ERROR_CODE_INTERNAL {
			t.Errorf("Subscribe with HTTP/2 %v: %v; want an internal error", two, err)
		}
		srv.Close()
	}
	if log := out.String(); strings.Count(log, "a mistake in botcore was caught") != 4 || !strings.Contains(log, "/EndTurn") || !strings.Contains(log, "runtime.go") {
		t.Errorf("the log doesn't say where the four calls failed: %s", log)
	}
}

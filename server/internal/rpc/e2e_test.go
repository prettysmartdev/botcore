package rpc_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
	"reflect"
)

const token = "token-of-the-tests"

// server is a real botcore instance on a database of its own, behind an
// HTTP test server.
type server struct {
	url     string
	http    *http.Client
	runtime botcorev1connect.RuntimeServiceClient
	client  botcorev1connect.ClientServiceClient
	// stop ends the instance before the test does.
	stop func()
}

func newServer(t *testing.T, cfg config.Config, o command.AppOptions) *server {
	t.Helper()
	return newServerOn(t, dbtest.Open(t), cfg, o)
}

// newServerOn is another instance on a database.
func newServerOn(t *testing.T, db *dbtest.DB, cfg config.Config, o command.AppOptions) *server {
	t.Helper()
	usual, _, err := config.Resolve(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	usual.LeaseTTL, usual.SweepInterval = 5*time.Second, 50*time.Millisecond
	// What the test has set stays.
	for i, v := range reflect.ValueOf(&cfg).Elem().Fields() {
		if v.IsZero() {
			v.Set(reflect.ValueOf(usual).FieldByIndex(i.Index))
		}
	}
	cfg.Token = token
	app, err := command.NewApp(db.Store, cfg, o)
	if err != nil {
		t.Fatal(err)
	}
	url, stop := startApp(t, app)
	auth := connect.WithInterceptors(versioned{}, connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			req.Header().Set("Authorization", "Bearer "+token)
			return next(ctx, req)
		}
	}))
	return &server{
		url:     url,
		stop:    stop,
		http:    http.DefaultClient,
		runtime: botcorev1connect.NewRuntimeServiceClient(http.DefaultClient, url, auth),
		client:  botcorev1connect.NewClientServiceClient(http.DefaultClient, url, auth),
	}
}

// versioned names the protocol version in every call that names none, as the
// SDKs do.
type versioned struct{}

func (versioned) set(h http.Header) {
	if len(h.Values(rpc.VersionHeader)) == 0 {
		h.Set(rpc.VersionHeader, command.ProtocolVersion)
	}
}

func (v versioned) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		v.set(req.Header())
		return next(ctx, req)
	}
}

func (v versioned) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		return versionedConn{next(ctx, spec)}
	}
}

func (versioned) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

// versionedConn sets the header with the message, when the caller's own headers
// are there.
type versionedConn struct{ connect.StreamingClientConn }

func (c versionedConn) Send(m any) error {
	versioned{}.set(c.RequestHeader())
	return c.StreamingClientConn.Send(m)
}

// serveApp runs the instance and returns its URL.
func serveApp(t *testing.T, app *command.App) string {
	t.Helper()
	url, _ := startApp(t, app)
	return url
}

// startApp is serveApp with the way to end the instance early.
func startApp(t *testing.T, app *command.App) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = app.Run(ctx) }()
	// The server doesn't wait for the calls of a connection that was cut off.
	var calls sync.RWMutex
	h := rpc.NewHandler(app.Commands, app.Access, rpc.Options{})
	hs := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.RLock()
		defer calls.RUnlock()
		h.ServeHTTP(w, r)
	}))
	hs.Config.BaseContext = nil
	hs.Config.Protocols = new(http.Protocols) // as an instance has them
	hs.Config.Protocols.SetHTTP1(true)
	hs.Config.Protocols.SetUnencryptedHTTP2(true)
	hs.Start()
	stop := sync.OnceFunc(func() {
		cancel()
		hs.CloseClientConnections()
		hs.Close()
		<-done
		calls.Lock() // and lets none in any more
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return hs.URL, stop
}

// runner is the smallest runner: each turn is one pure step and an end.
func (s *server) runner(ctx context.Context, t *testing.T, id string, slots int) {
	req := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: id, MaxTurns: int32(slots),
		Runtimes: []*botcorev1.RuntimeInfo{{Name: "echo", Version: "1",
			Capabilities: &botcorev1.Capabilities{Replay: true, Park: true}}}})
	req.Header().Set("Authorization", "Bearer "+token)
	stream, err := s.runtime.Work(ctx, req)
	if err != nil {
		if ctx.Err() == nil {
			t.Errorf("work: %v", err)
		}
		return
	}
	defer stream.Close()
	var wg sync.WaitGroup
	defer wg.Wait()
	for stream.Receive() {
		offer := stream.Msg().GetOffer()
		if offer == nil {
			continue
		}
		lease := offer.GetLease()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for offer != nil && ctx.Err() == nil {
				next, err := s.runTurn(ctx, offer)
				if err != nil {
					if ctx.Err() == nil {
						t.Errorf("turn %s: %v", offer.GetTurnId(), err)
					}
					return
				}
				offer = next
			}
			// It keeps nothing warm.
			if _, err := s.runtime.SaveRefs(ctx, connect.NewRequest(&botcorev1.SaveRefsRequest{
				Lease: lease, Release: true})); err != nil && ctx.Err() == nil {
				t.Errorf("release: %v", err)
			}
		}()
	}
}

func (s *server) runTurn(ctx context.Context, o *botcorev1.TurnOffer) (*botcorev1.TurnOffer, error) {
	accepted, err := s.runtime.AcceptTurn(ctx, connect.NewRequest(&botcorev1.AcceptTurnRequest{Lease: o.GetLease(), TurnId: o.GetTurnId(),
		RuntimeVersion: "1", Capabilities: &botcorev1.Capabilities{Replay: true, Park: true}}))
	if err != nil {
		return nil, err
	}
	a := accepted.Msg.GetAssignment()
	if a == nil {
		return accepted.Msg.GetOffer(), nil
	}
	begin, err := s.runtime.BeginStep(ctx, connect.NewRequest(&botcorev1.BeginStepRequest{
		Lease: a.GetLease(), TurnId: a.GetTurn().GetId(), Key: "echo",
		Step: &botcorev1.BeginStepRequest_Effect{Effect: botcorev1.Effect_EFFECT_PURE}}))
	if err != nil {
		return nil, err
	}
	if begin.Msg.GetRun() != nil {
		text := a.GetTurn().GetInput()[0].GetText()
		_, err = s.runtime.CommitStep(ctx, connect.NewRequest(&botcorev1.CommitStepRequest{
			Lease: a.GetLease(), TurnId: a.GetTurn().GetId(), Key: "echo",
			Result: &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: []byte(`"ok"`)}},
			Events: []*botcorev1.NewEvent{{Type: "message", Data: []byte(fmt.Sprintf("%q", text))}}}))
		if err != nil {
			return nil, err
		}
	}
	end, err := s.runtime.EndTurn(ctx, connect.NewRequest(&botcorev1.EndTurnRequest{
		Lease: a.GetLease(), TurnId: a.GetTurn().GetId(), Status: botcorev1.TurnStatus_TURN_STATUS_DONE}))
	if err != nil {
		return nil, err
	}
	return end.Msg.GetOffer(), nil
}

// events reads a thread's whole log and checks its numbers have no gaps.
func (s *server) events(ctx context.Context, t *testing.T, thread string) []*botcorev1.Event {
	t.Helper()
	var all []*botcorev1.Event
	for {
		res, err := s.client.ListEvents(ctx, connect.NewRequest(&botcorev1.ListEventsRequest{
			ThreadId: thread, AfterSeq: int64(len(all))}))
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		all = append(all, res.Msg.GetEvents()...)
		if int64(len(all)) >= res.Msg.GetLastSeq() {
			break
		}
	}
	for i, e := range all {
		if e.GetSeq() != int64(i+1) {
			t.Fatalf("thread %s: event %d has number %d", thread, i+1, e.GetSeq())
		}
	}
	return all
}

func ended(evs []*botcorev1.Event) int {
	n := 0
	for _, e := range evs {
		if e.GetType() == model.EventTurnEnded {
			n++
		}
	}
	return n
}

// With every wake deleted, the sweep over ready threads still finishes
// every turn, in order.
func TestSweepFinishesEveryTurnWithoutWakes(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{
		Queue: queuetest.NewThrowaway(t, queuetest.Mode{Copies: 0})})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for i := range 3 {
		go s.runner(ctx, t, fmt.Sprintf("runner-%d", i), 4)
	}
	const threads, turns = 20, 3
	var ids []string
	for i := range threads {
		th, err := s.client.CreateThread(ctx, connect.NewRequest(&botcorev1.CreateThreadRequest{
			Scope: []string{fmt.Sprintf("tenant-%d", i%4)}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, th.Msg.GetThreadId())
		for n := range turns {
			_, err := s.client.Submit(ctx, connect.NewRequest(&botcorev1.SubmitRequest{
				ThreadId: th.Msg.GetThreadId(), Key: fmt.Sprint(n),
				Input: []*botcorev1.Message{{Role: "user", Text: fmt.Sprint(n)}}}))
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, id := range ids {
		var evs []*botcorev1.Event
		await.Until(t, fmt.Sprintf("%d turns of thread %s to end", turns, id), func() bool {
			evs = s.events(ctx, t, id)
			return ended(evs) == turns
		})
		n := 0
		for _, e := range evs {
			if e.GetType() == "message" {
				if want := fmt.Sprintf("%q", fmt.Sprint(n)); string(e.GetData()) != want {
					t.Fatalf("thread %s: turn %d ran out of order: got %s", id, n, e.GetData())
				}
				n++
			}
		}
	}
}

// Every failure a caller can see carries a code.
func TestErrorsCarryCodes(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	ctx := context.Background()
	code := func(err error) botcorev1.ErrorCode {
		var ce *connect.Error
		if !errors.As(err, &ce) {
			t.Fatalf("not a connect error: %v", err)
		}
		for _, d := range ce.Details() {
			if v, err := d.Value(); err == nil {
				if ed, ok := v.(*botcorev1.ErrorDetail); ok {
					return ed.GetCode()
				}
			}
		}
		return botcorev1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	// No token.
	bare := botcorev1connect.NewClientServiceClient(http.DefaultClient, s.url, connect.WithInterceptors(versioned{}))
	_, err := bare.ListEvents(ctx, connect.NewRequest(&botcorev1.ListEventsRequest{ThreadId: "x"}))
	if got := code(err); got != botcorev1.ErrorCode_ERROR_CODE_DENIED {
		t.Errorf("no token: got %v", got)
	}
	// No protocol version, the previous one, which can't be served, and one
	// from the future.
	for _, version := range []string{"", "1", "99"} {
		req := connect.NewRequest(&botcorev1.ListEventsRequest{ThreadId: "x"})
		req.Header().Set(rpc.VersionHeader, version)
		_, err = s.client.ListEvents(ctx, req)
		if got := code(err); got != botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION {
			t.Errorf("version %q: got %v", version, got)
		}
		dial := connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "old", MaxTurns: 1,
			Runtimes: []*botcorev1.RuntimeInfo{{Name: "echo", Version: "1"}}})
		dial.Header().Set("Authorization", "Bearer "+token)
		dial.Header().Set(rpc.VersionHeader, version)
		stream, err := s.runtime.Work(ctx, dial)
		if err != nil {
			t.Fatal(err)
		}
		if stream.Receive() || code(stream.Err()) != botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION {
			t.Errorf("work with version %q: got %v", version, stream.Err())
		}
		_ = stream.Close()
	}
	_, err = s.client.ListEvents(ctx, connect.NewRequest(&botcorev1.ListEventsRequest{ThreadId: "00000000-0000-0000-0000-000000000000"}))
	if got := code(err); got != botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Errorf("unknown thread: got %v", got)
	}
	_, err = s.client.CreateThread(ctx, connect.NewRequest(&botcorev1.CreateThreadRequest{}))
	if got := code(err); got != botcorev1.ErrorCode_ERROR_CODE_INVALID {
		t.Errorf("no scope: got %v", got)
	}
	// A write under a lease nobody holds.
	th, err := s.client.CreateThread(ctx, connect.NewRequest(&botcorev1.CreateThreadRequest{
		Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.runtime.SaveRefs(ctx, connect.NewRequest(&botcorev1.SaveRefsRequest{
		Lease: &botcorev1.Lease{ThreadId: th.Msg.GetThreadId(), Epoch: 7, RunnerId: "ghost"},
		Refs:  map[string]string{"k": "v"}}))
	if got := code(err); got != botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST {
		t.Errorf("stale lease: got %v", got)
	}
}

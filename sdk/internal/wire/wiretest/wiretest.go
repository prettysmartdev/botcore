// Package wiretest is a scripted stand-in for botcore, for the SDK's own tests.
// It speaks the real protocol, and is scripted in the wire package's plain
// types so that the tests above it need no generated code.
package wiretest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// ErrUnreachable, returned by a hook or given to FailNext, looks like a
// transport error to the SDK.
var ErrUnreachable = errors.New("unreachable")

// ErrPlain looks like an error that carries no botcore detail.
var ErrPlain = errors.New("something odd")

// Hooks replace the default behaviour, one call each. A nil hook leaves it.
type Hooks struct {
	// Accept: by default the runner gets the turn that Assign or another hook
	// gave out.
	Accept func(Accept) (*wire.Assignment, *wire.Offer, error)
	// Begin: by default a step runs, and once committed returns what was
	// stored.
	Begin func(wire.Begin) (wire.Outcome, error)
	// Commit: by default a step is stored.
	Commit func(wire.Commit) error
	// Text: by default text is stored. Early text isn't for this hook.
	Text func(Text) error
	// End: by default there is no next turn. One that it returns is offered.
	End func(wire.End) (*wire.Assignment, error)
	// Heartbeat: by default every lease is renewed.
	Heartbeat func([]wire.Lease) ([]wire.LeaseState, error)
	// Next: by default there is no turn. One that it returns is offered.
	Next func() (*wire.Assignment, error)
	// SaveRefs: by default they are only recorded.
	SaveRefs func(wire.Lease, wire.Save) error
}

// Accept is an AcceptTurn.
type Accept struct {
	Lease   wire.Lease
	Turn    core.TurnID
	Runtime wire.RuntimeInfo
}

// Server is the stand-in. The recorded calls are read through its methods.
type Server struct {
	URL string
	// Handler is what listens at URL.
	Handler http.Handler

	hooks Hooks
	work  chan Notice
	drop  chan struct{}

	mu      sync.Mutex
	given   map[core.TurnID]*wire.Assignment // offered
	stored  map[string]wire.Result
	fail    map[string][]error
	calls   map[string]int
	headers []http.Header
	parents map[string][]string // traceparent, by method
	hellos  []wire.Hello
	leases  []wire.Lease
	reads   []wire.Lease
	accepts []Accept
	begins  []wire.Begin
	commits []wire.Commit
	ends    []wire.End
	texts   []Text
	early   []Text
	threads []wire.NewThread
	submits []wire.Submit
	bots    []wire.Bot
	nexts   []wire.RuntimeInfo
	saves   []wire.Save
	deleted []string
	targets []string
	events  []core.Event
	lists   lists
	names   names
	left    int
}

// New starts a Server that stops with the test.
func New(t testing.TB, hooks Hooks) *Server {
	s := InMemory(hooks)
	s.URL = serve(t, s.Handler)
	return s
}

// InMemory is New without a listener, for a runner or a client that is given the
// Handler. Nothing in it waits for a network, so it works in a synctest bubble.
func InMemory(hooks Hooks) *Server {
	s := &Server{
		hooks:  hooks,
		work:   make(chan Notice, 16),
		drop:   make(chan struct{}),
		given:  make(map[core.TurnID]*wire.Assignment),
		stored: make(map[string]wire.Result),
		fail:   make(map[string][]error),
		calls:  make(map[string]int),

		parents: make(map[string][]string),
	}
	mux := http.NewServeMux()
	mux.Handle(botcorev1connect.NewRuntimeServiceHandler(runtimeService{b: scripted{s}}))
	mux.Handle(botcorev1connect.NewClientServiceHandler(clientService{historyService: historyService{b: scripted{s}}, Server: s}))
	s.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.headers = append(s.headers, r.Header.Clone())
		method := path.Base(r.URL.Path)
		s.parents[method] = append(s.parents[method], r.Header.Get("Traceparent"))
		s.mu.Unlock()
		mux.ServeHTTP(w, r)
	})
	return s
}

// FailNext makes the next calls of a method, such as "Submit", fail with errs.
func (s *Server) FailNext(method string, errs ...error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[method] = append(s.fail[method], errs...)
}

// SetEvents sets the log that ListEvents reads.
func (s *Server) SetEvents(events []core.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = events
}

// Send sends a notice on the work stream.
func (s *Server) Send(n Notice) { s.work <- n }

// Assign offers a turn on the work stream. The runner gets the assignment when it
// accepts.
func (s *Server) Assign(a wire.Assignment) { s.Send(Notice{Offer: s.offer(&a)}) }

// offer notes a turn for when it is accepted. Nil stays nil.
func (s *Server) offer(a *wire.Assignment) *wire.Offer {
	if a == nil {
		return nil
	}
	s.record(func() { s.given[a.Turn.ID] = a })
	return &wire.Offer{Lease: a.Lease, Turn: a.Turn.ID, Runtime: a.Thread.Runtime, TTL: a.TTL}
}

// Cancel sends a cancel notice on the work stream.
func (s *Server) Cancel(th core.ThreadID, turn core.TurnID) {
	s.Send(Notice{Cancel: &Cancel{Thread: th, Turn: turn}})
}

// DropStream ends the work stream that is open now.
func (s *Server) DropStream() { s.drop <- struct{}{} }

// Calls returns how often a method was called, failed calls included.
func (s *Server) Calls(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[method]
}

func recorded[T any](s *Server, list *[]T) []T {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(*list)
}

// These return what was recorded so far, in order.

func (s *Server) Headers() []http.Header { return recorded(s, &s.headers) }

// Parents returns the traceparent of each call of a method, empty for one without.
func (s *Server) Parents(method string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.parents[method])
}

func (s *Server) Hellos() []wire.Hello { return recorded(s, &s.hellos) }
func (s *Server) Leases() []wire.Lease { return recorded(s, &s.leases) }

// Reads returns the leases that ListEvents was called with, zero for a call
// without one.
func (s *Server) Reads() []wire.Lease { return recorded(s, &s.reads) }

func (s *Server) Accepts() []Accept      { return recorded(s, &s.accepts) }
func (s *Server) Begins() []wire.Begin   { return recorded(s, &s.begins) }
func (s *Server) Commits() []wire.Commit { return recorded(s, &s.commits) }
func (s *Server) Ends() []wire.End       { return recorded(s, &s.ends) }
func (s *Server) Texts() []Text          { return recorded(s, &s.texts) }

// Early returns the text that went to live readers.
func (s *Server) Early() []Text             { return recorded(s, &s.early) }
func (s *Server) Threads() []wire.NewThread { return recorded(s, &s.threads) }
func (s *Server) Submits() []wire.Submit    { return recorded(s, &s.submits) }

// Nexts returns the runtimes that asked for a next turn.
func (s *Server) Nexts() []wire.RuntimeInfo { return recorded(s, &s.nexts) }
func (s *Server) Saves() []wire.Save        { return recorded(s, &s.saves) }

// Confirmed returns the ids and takes given to DeletionDone, such as "7/a".
func (s *Server) Confirmed() []string { return recorded(s, &s.deleted) }

// Left returns how many work streams have ended.
func (s *Server) Left() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.left
}

// Targets lists the cancels and deletes, such as "cancel tree x".
func (s *Server) Targets() []string { return recorded(s, &s.targets) }

// enter counts a call and returns the failure scripted for it, if any.
func (s *Server) enter(method string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[method]++
	if q := s.fail[method]; len(q) > 0 {
		s.fail[method] = q[1:]
		return q[0]
	}
	return nil
}

func (s *Server) record(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
}

// scripted is the Backend of a Server.
type scripted struct{ *Server }

func (s scripted) Work(ctx context.Context, h wire.Hello, send func(Notice) error) error {
	if err := s.enter("Work"); err != nil {
		return err
	}
	s.record(func() { s.hellos = append(s.hellos, h) })
	if err := send(Notice{}); err != nil {
		return err
	}
	defer s.record(func() { s.left++ })
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.drop:
			return nil
		case n := <-s.work:
			if err := send(n); err != nil {
				return err
			}
		}
	}
}

func (s scripted) AcceptTurn(l wire.Lease, turn core.TurnID, rt wire.RuntimeInfo) (a *wire.Assignment, next *wire.Offer, err error) {
	if err := s.enter("AcceptTurn"); err != nil {
		return nil, nil, err
	}
	accept := Accept{Lease: l, Turn: turn, Runtime: rt}
	s.record(func() {
		s.accepts = append(s.accepts, accept)
		a = s.given[turn]
	})
	if s.hooks.Accept != nil {
		return s.hooks.Accept(accept)
	}
	return a, nil, nil
}

func (s scripted) BeginStep(l wire.Lease, b wire.Begin) (o wire.Outcome, err error) {
	if err := s.enter("BeginStep"); err != nil {
		return o, err
	}
	s.record(func() {
		s.begins = append(s.begins, b)
		s.leases = append(s.leases, l)
	})
	if s.hooks.Begin != nil {
		return s.hooks.Begin(b)
	}
	s.record(func() {
		o = wire.Outcome{Decision: wire.Run, Attempt: 1}
		if r, ok := s.stored[string(b.Turn)+"/"+b.Key]; ok {
			o = wire.Outcome{Decision: wire.Done, Result: r}
		}
	})
	return o, nil
}

func (s scripted) CommitStep(_ wire.Lease, c wire.Commit) error {
	if err := s.enter("CommitStep"); err != nil {
		return err
	}
	if s.hooks.Commit != nil {
		if err := s.hooks.Commit(c); err != nil {
			return err
		}
	}
	s.record(func() {
		s.commits = append(s.commits, c)
		s.stored[string(c.Turn)+"/"+c.Key] = c.Result
	})
	return nil
}

func (s scripted) StreamText(_ wire.Lease, _ core.TurnID, t Text) error {
	if t.Early {
		s.record(func() { s.early = append(s.early, t) })
		return nil
	}
	if err := s.enter("StreamText"); err != nil {
		return err
	}
	if s.hooks.Text != nil {
		if err := s.hooks.Text(t); err != nil {
			return err
		}
	}
	s.record(func() { s.texts = append(s.texts, t) })
	return nil
}

func (s scripted) EndTurn(_ wire.Lease, e wire.End) (*wire.Offer, error) {
	if err := s.enter("EndTurn"); err != nil {
		return nil, err
	}
	s.record(func() { s.ends = append(s.ends, e) })
	if s.hooks.End != nil {
		a, err := s.hooks.End(e)
		return s.offer(a), err
	}
	return nil, nil
}

func (s scripted) NextTurn(_ wire.Lease, rt wire.RuntimeInfo) (*wire.Offer, error) {
	if err := s.enter("NextTurn"); err != nil {
		return nil, err
	}
	s.record(func() { s.nexts = append(s.nexts, rt) })
	if s.hooks.Next != nil {
		a, err := s.hooks.Next()
		return s.offer(a), err
	}
	return nil, nil
}

func (s scripted) SaveRefs(l wire.Lease, save wire.Save) error {
	if err := s.enter("SaveRefs"); err != nil {
		return err
	}
	s.record(func() { s.saves = append(s.saves, save) })
	if s.hooks.SaveRefs != nil {
		return s.hooks.SaveRefs(l, save)
	}
	return nil
}

func (s scripted) Heartbeat(leases []wire.Lease) ([]wire.LeaseState, error) {
	if err := s.enter("Heartbeat"); err != nil {
		return nil, err
	}
	if s.hooks.Heartbeat != nil {
		return s.hooks.Heartbeat(leases)
	}
	var states []wire.LeaseState
	for _, l := range leases {
		states = append(states, wire.LeaseState{Thread: l.Thread})
	}
	return states, nil
}

func (s scripted) DeletionDone(_ string, id int64, take string) error {
	if err := s.enter("DeletionDone"); err != nil {
		return err
	}
	s.record(func() { s.deleted = append(s.deleted, fmt.Sprint(id, "/", take)) })
	return nil
}

// ListEvents gives two events at a time unless asked for fewer.
func (s scripted) ListEvents(l wire.Lease, _ core.ThreadID, after int64, limit int) (events []core.Event, last int64, err error) {
	if err := s.enter("ListEvents"); err != nil {
		return nil, 0, err
	}
	if limit != 1 {
		limit = 2
	}
	s.record(func() {
		s.reads = append(s.reads, l)
		for _, e := range s.events {
			last = e.Seq
			if e.Seq > after && len(events) < limit {
				events = append(events, e)
			}
		}
	})
	return events, last, nil
}

// ThreadID is the id of the nth thread that somebody creates, in the form that
// botcore's have.
func ThreadID(n int) core.ThreadID {
	return core.ThreadID(fmt.Sprintf("0000007d-0000-4000-8000-%012d", n))
}

// TurnID is the id of the turn of the nth submit.
func TurnID(n int) core.TurnID { return core.TurnID(fmt.Sprintf("00000070-0000-4000-8000-%012d", n)) }

// clientService scripts the client calls. ListEvents comes from historyService.
type clientService struct {
	historyService
	*Server
}

func (s clientService) CreateThread(_ context.Context, req *connect.Request[botcorev1.CreateThreadRequest]) (*connect.Response[botcorev1.CreateThreadResponse], error) {
	if err := s.enter("CreateThread"); err != nil {
		return nil, toError(err)
	}
	var id string
	s.record(func() {
		s.threads = append(s.threads, wire.NewThread{
			Scope: req.Msg.GetScope(), Labels: req.Msg.GetLabels(), Runtime: req.Msg.GetRuntime(), Bot: req.Msg.GetBot(),
		})
		id = string(ThreadID(len(s.threads)))
	})
	return connect.NewResponse(&botcorev1.CreateThreadResponse{ThreadId: id}), nil
}

// Subscribe says that all has come, and nothing else for as long as the reader stays.
func (s clientService) Subscribe(ctx context.Context, _ *connect.Request[botcorev1.SubscribeRequest], to *connect.ServerStream[botcorev1.SubscribeResponse]) error {
	if err := s.enter("Subscribe"); err != nil {
		return toError(err)
	}
	live := &botcorev1.SubscribeResponse_Checkpoint{Checkpoint: &botcorev1.Checkpoint{Live: true}}
	if err := to.Send(&botcorev1.SubscribeResponse{Cursor: "1.1", Message: live}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s clientService) Submit(_ context.Context, req *connect.Request[botcorev1.SubmitRequest]) (*connect.Response[botcorev1.SubmitResponse], error) {
	if err := s.enter("Submit"); err != nil {
		return nil, toError(err)
	}
	res := &botcorev1.SubmitResponse{}
	s.record(func() {
		for i, old := range s.submits {
			if old.Key != "" && old.Key == req.Msg.GetKey() {
				res.TurnId, res.Steered = string(TurnID(i+1)), old.Steer
				return
			}
		}
		sub := wire.Submit{
			Thread: core.ThreadID(req.Msg.GetThreadId()), Input: fromMessages(req.Msg.GetInput()), Key: req.Msg.GetKey(),
			Steer: req.Msg.GetMode() == botcorev1.SubmitMode_SUBMIT_MODE_STEER,
		}
		s.submits = append(s.submits, sub)
		res.TurnId, res.Created, res.Steered = string(TurnID(len(s.submits))), true, sub.Steer
	})
	return connect.NewResponse(res), nil
}

func (s clientService) Answer(_ context.Context, req *connect.Request[botcorev1.AnswerRequest]) (*connect.Response[botcorev1.AnswerResponse], error) {
	if err := s.enter("Answer"); err != nil {
		return nil, toError(err)
	}
	res := &botcorev1.AnswerResponse{Refusal: botcorev1.AnswerRefusal_ANSWER_REFUSAL_ANSWERED}
	s.record(func() {
		k := req.Msg.GetThreadId() + "/" + req.Msg.GetTurnId() + "/" + req.Msg.GetKey()
		if _, answered := s.stored[k]; !answered {
			s.stored[k] = wire.Result{Value: req.Msg.GetAnswer()}
			s.targets = append(s.targets, "answer "+k+" "+string(req.Msg.GetAnswer()))
			res.Accepted, res.Refusal = true, botcorev1.AnswerRefusal_ANSWER_REFUSAL_UNSPECIFIED
		}
	})
	return connect.NewResponse(res), nil
}

func (s clientService) Cancel(_ context.Context, req *connect.Request[botcorev1.CancelRequest]) (*connect.Response[botcorev1.CancelResponse], error) {
	if err := s.enter("Cancel"); err != nil {
		return nil, toError(err)
	}
	var target string
	switch t := req.Msg.GetTarget().(type) {
	case *botcorev1.CancelRequest_TurnId:
		target = "turn " + t.TurnId
	case *botcorev1.CancelRequest_ThreadId:
		target = "thread " + t.ThreadId
	case *botcorev1.CancelRequest_TreeId:
		target = "tree " + t.TreeId
	}
	s.record(func() { s.targets = append(s.targets, "cancel "+target) })
	return connect.NewResponse(&botcorev1.CancelResponse{}), nil
}

func (s clientService) Delete(_ context.Context, req *connect.Request[botcorev1.DeleteRequest]) (*connect.Response[botcorev1.DeleteResponse], error) {
	if err := s.enter("Delete"); err != nil {
		return nil, toError(err)
	}
	what := "delete thread "
	if req.Msg.GetTree() {
		what = "delete tree "
	}
	s.record(func() { s.targets = append(s.targets, what+req.Msg.GetThreadId()) })
	return connect.NewResponse(&botcorev1.DeleteResponse{}), nil
}

// PutBot keeps every version, as botcore does.
func (s clientService) PutBot(_ context.Context, req *connect.Request[botcorev1.PutBotRequest]) (*connect.Response[botcorev1.PutBotResponse], error) {
	if err := s.enter("PutBot"); err != nil {
		return nil, toError(err)
	}
	b := wire.Bot{Name: req.Msg.GetName(), Runtime: req.Msg.GetRuntime(), Refs: req.Msg.GetRefs()}
	created := true
	s.record(func() {
		if old, ok := s.bot(b.Name, 0); ok {
			b.Version = old.Version
			created = b.Runtime != old.Runtime || !maps.Equal(b.Refs, old.Refs)
		}
		if created {
			b.Version++
			s.bots = append(s.bots, b)
		}
	})
	return connect.NewResponse(&botcorev1.PutBotResponse{Bot: toBot(b), Created: created}), nil
}

func (s clientService) GetBot(_ context.Context, req *connect.Request[botcorev1.GetBotRequest]) (*connect.Response[botcorev1.GetBotResponse], error) {
	if err := s.enter("GetBot"); err != nil {
		return nil, toError(err)
	}
	var b wire.Bot
	var ok bool
	s.record(func() { b, ok = s.bot(req.Msg.GetName(), int(req.Msg.GetVersion())) })
	if !ok {
		return nil, toError(core.ErrNotFound)
	}
	return connect.NewResponse(&botcorev1.GetBotResponse{Bot: toBot(b)}), nil
}

// bot finds a version, or the newest for 0. The caller holds the lock.
func (s *Server) bot(name string, version int) (found wire.Bot, ok bool) {
	for _, b := range s.bots {
		if b.Name == name && (version == 0 || version == b.Version) {
			found, ok = b, true
		}
	}
	return found, ok
}

func toBot(b wire.Bot) *botcorev1.Bot {
	return &botcorev1.Bot{Name: b.Name, Version: int32(b.Version), Runtime: b.Runtime, Refs: b.Refs}
}

// Wait waits until ok is true. The limit is far more than anything here takes. It
// only ends a test that would hang.
func Wait(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

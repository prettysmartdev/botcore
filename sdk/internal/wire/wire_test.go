package wire_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

func dial(s *wiretest.Server) *wire.Conn {
	return wire.New(wire.Options{URL: s.URL, Token: "secret"})
}

func TestErrorMapping(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	c := dial(s)
	for _, want := range []*core.Error{
		core.ErrLeaseLost, core.ErrParked, core.ErrBusy, core.ErrDenied, core.ErrNotFound,
		core.ErrUnsupportedVersion, core.ErrOutcomeUnknown, core.ErrInvalid, core.ErrLimitExceeded,
		core.ErrHasChildren, core.ErrInternal,
	} {
		t.Run(string(want.Code), func(t *testing.T) {
			s.FailNext("ListEvents", &core.Error{Code: want.Code, Message: "what", Fix: "how"})
			before := s.Calls("ListEvents")
			_, _, err := c.ListEvents(t.Context(), "th", 0, 0)
			var got *core.Error
			if !errors.As(err, &got) || *got != (core.Error{Code: want.Code, Message: "what", Fix: "how"}) {
				t.Fatalf("got %#v", err)
			}
			if !errors.Is(err, want) {
				t.Errorf("%v doesn't match its sentinel", err)
			}
			if n := s.Calls("ListEvents") - before; n != 1 {
				t.Errorf("an error botcore reported was tried %d times", n)
			}
		})
	}
	t.Run("unknown code", func(t *testing.T) {
		s.FailNext("ListEvents", &core.Error{Code: "from the future", Message: "what"})
		if _, _, err := c.ListEvents(t.Context(), "th", 0, 0); !errors.Is(err, core.ErrInternal) || err.Error() != "what" {
			t.Errorf("got %v", err)
		}
	})
	t.Run("no detail", func(t *testing.T) {
		s.FailNext("ListEvents", wiretest.ErrPlain)
		if _, _, err := c.ListEvents(t.Context(), "th", 0, 0); !errors.Is(err, core.ErrInternal) || err.Error() != wiretest.ErrPlain.Error() {
			t.Errorf("got %v", err)
		}
	})
}

func TestHeadersOnEveryRequest(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	c := dial(s)
	ctx, cancel := context.WithCancel(t.Context())
	err := c.Work(ctx, wire.Hello{RunnerID: "r"}, wire.Notices{Opened: cancel})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Work returned %v", err)
	}
	if _, err := c.Heartbeat(t.Context(), time.Second, "r", nil); err != nil {
		t.Fatal(err)
	}
	if err := c.CancelTurn(t.Context(), "turn"); err != nil {
		t.Fatal(err)
	}
	headers := s.Headers()
	if len(headers) != 3 {
		t.Fatalf("got %d requests", len(headers))
	}
	for i, h := range headers {
		if h.Get("Authorization") != "Bearer secret" || h.Get("Botcore-Protocol-Version") != "2" {
			t.Errorf("request %d: headers %v", i, h)
		}
	}
}

func TestRepeatsOnTransportErrors(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	h := dial(s).Held(wire.Lease{Thread: "th", Epoch: 3, RunnerID: "r"}, 5*time.Second)
	s.FailNext("BeginStep", wiretest.ErrUnreachable, core.ErrUnavailable)
	o, err := h.BeginStep(t.Context(), wire.Begin{Turn: "turn", Key: "k", Effect: wire.Pure})
	if err != nil || o.Decision != wire.Run {
		t.Fatalf("got %v, %v", o, err)
	}
	if n := s.Calls("BeginStep"); n != 3 {
		t.Errorf("BeginStep was called %d times", n)
	}
	if got := s.Leases()[0]; got != (wire.Lease{Thread: "th", Epoch: 3, RunnerID: "r"}) {
		t.Errorf("lease = %v", got)
	}
}

func TestRepeatIsBounded(t *testing.T) {
	c := wire.New(wire.Options{URL: "http://127.0.0.1:1"})
	h := c.Held(wire.Lease{}, 300*time.Millisecond)
	start := time.Now()
	err := h.CommitStep(t.Context(), wire.Commit{}, false)
	if !wire.IsTransport(err) {
		t.Errorf("got %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("gave up only after %v", d)
	}

	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(core.ErrCancelled)
	if err := h.CommitStep(ctx, wire.Commit{}, false); !errors.Is(err, core.ErrCancelled) {
		t.Errorf("after ctx ended: got %v, want its cause", err)
	}
}

// brokenOnce breaks the first response in the middle of its body.
type brokenOnce struct{ calls int }

func (b *brokenOnce) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(r)
	if b.calls++; b.calls == 1 && err == nil {
		_ = res.Body.Close()
		res.Body = io.NopCloser(io.MultiReader(strings.NewReader("\x0a"), brokenReader{}))
	}
	return res, err
}

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestBrokenResponseIsATransportError(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	rt := &brokenOnce{}
	c := wire.New(wire.Options{URL: s.URL, HTTPClient: &http.Client{Transport: rt}})
	if err := c.CancelTurn(t.Context(), "turn"); err != nil {
		t.Fatal(err)
	}
	if rt.calls != 2 {
		t.Errorf("tried %d times", rt.calls)
	}
}

func TestNotices(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	refs := map[string]wire.Ref{"box": {Value: "b1", Seq: 5}}
	assignment := wire.Assignment{
		Lease: wire.Lease{Thread: "th", Epoch: 2, RunnerID: "r"}, TTL: time.Minute,
		Thread: wire.ThreadInfo{ID: "th", Scope: core.Scope{"acme"}, Runtime: "rt", Refs: refs, LastSeq: 9},
		Turn:   wire.TurnInfo{ID: "turn", Input: []core.Message{{Role: "user", Text: "hi"}}},
	}
	deletion := wire.Deletion{ID: 7, Take: "a", Thread: "th", Runtime: "rt", Scope: core.Scope{"acme"}, Refs: refs}
	s.Assign(assignment)
	s.Cancel("th", "turn")
	s.Send(wiretest.Notice{Wake: "th"})
	s.Send(wiretest.Notice{Deleted: &deletion})

	ctx, cancel := context.WithCancel(t.Context())
	var got []any
	_ = dial(s).Work(ctx, wire.Hello{RunnerID: "r"}, wire.Notices{
		Opened:  func() { got = append(got, "opened") },
		Offer:   func(o wire.Offer) { got = append(got, o) },
		Cancel:  func(th core.ThreadID, turn core.TurnID) { got = append(got, wiretest.Cancel{Thread: th, Turn: turn}) },
		Wake:    func(th core.ThreadID) { got = append(got, th) },
		Deleted: func(d wire.Deletion) { got = append(got, d); cancel() },
	})
	offer := wire.Offer{Lease: assignment.Lease, Turn: "turn", Runtime: "rt", TTL: time.Minute}
	want := []any{"opened", offer, wiretest.Cancel{Thread: "th", Turn: "turn"}, core.ThreadID("th"), deletion}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestCallsBetweenTurns(t *testing.T) {
	next := wire.Assignment{
		Lease: wire.Lease{Thread: "th", Epoch: 3, RunnerID: "r"}, TTL: time.Minute,
		Thread: wire.ThreadInfo{ID: "th", Refs: map[string]wire.Ref{}},
		Turn:   wire.TurnInfo{ID: "t2", Input: []core.Message{}},
	}
	offer := wire.Offer{Lease: next.Lease, Turn: "t2", TTL: time.Minute}
	var saved wire.Lease
	s := wiretest.New(t, wiretest.Hooks{
		Next:     func() (*wire.Assignment, error) { return &next, nil },
		SaveRefs: func(l wire.Lease, _ wire.Save) error { saved = l; return nil },
		Heartbeat: func([]wire.Lease) ([]wire.LeaseState, error) {
			return []wire.LeaseState{{Thread: "th", Waiting: true, NotRenewed: true}}, nil
		},
	})
	c := dial(s)
	h := c.Held(next.Lease, 5*time.Second)

	// All of these are repeated after a transport error.
	for _, method := range []string{"NextTurn", "AcceptTurn", "SaveRefs", "DeletionDone"} {
		s.FailNext(method, wiretest.ErrUnreachable)
	}
	rt := wire.RuntimeInfo{Name: "rt", Version: "v1", Park: true}
	sentRT := wire.RuntimeInfo{Version: "v1", Park: true}
	o, err := h.NextTurn(t.Context(), rt)
	if err != nil || *o != offer {
		t.Errorf("NextTurn: got %+v, %v", o, err)
	}
	if got := s.Nexts(); len(got) != 1 || got[0] != sentRT {
		t.Errorf("NextTurn sent %v", got)
	}
	began := time.Now()
	a, instead, sent, err := h.AcceptTurn(t.Context(), "t2", rt)
	if err != nil || instead != nil || !reflect.DeepEqual(*a, next) || sent.Before(began) || sent.After(time.Now()) {
		t.Errorf("AcceptTurn: got %+v, %v, %v, %v", a, instead, sent, err)
	}
	if got := s.Accepts(); len(got) != 1 || got[0] != (wiretest.Accept{Lease: next.Lease, Turn: "t2", Runtime: sentRT}) {
		t.Errorf("AcceptTurn sent %v", got)
	}
	want := wire.Save{Refs: map[string]string{"a": "1"}, Release: true, Unstarted: "t2"}
	if err := h.SaveRefs(t.Context(), want); err != nil {
		t.Error(err)
	}
	if got := s.Saves(); !reflect.DeepEqual(got, []wire.Save{want}) || saved != next.Lease {
		t.Errorf("SaveRefs sent %v under %v", got, saved)
	}
	if err := c.DeletionDone(t.Context(), "r", 7, "a"); err != nil {
		t.Error(err)
	}
	if got := s.Confirmed(); !reflect.DeepEqual(got, []string{"7/a"}) {
		t.Errorf("DeletionDone sent %v", got)
	}
	states, err := c.Heartbeat(t.Context(), time.Second, "r", []wire.Lease{next.Lease})
	if err != nil || !reflect.DeepEqual(states, []wire.LeaseState{{Thread: "th", Waiting: true, NotRenewed: true}}) {
		t.Errorf("Heartbeat: got %v, %v", states, err)
	}
}

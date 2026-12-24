package wire_test

import (
	"context"
	"errors"
	"io"
	"net/http"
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
	err := c.Work(ctx, wire.Hello{RunnerID: "r"}, cancel, nil, nil)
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
		if h.Get("Authorization") != "Bearer secret" || h.Get("Botcore-Protocol-Version") != "1" {
			t.Errorf("request %d: headers %v", i, h)
		}
	}
}

func TestRepeatsOnTransportErrors(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	h := dial(s).Held(wire.Lease{Thread: "th", Epoch: 3, RunnerID: "r"}, 5*time.Second)
	s.FailNext("BeginStep", wiretest.ErrUnreachable, wiretest.ErrUnreachable)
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
	err := h.CommitStep(t.Context(), wire.Commit{})
	if !wire.IsTransport(err) {
		t.Errorf("got %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("gave up only after %v", d)
	}

	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(core.ErrCancelled)
	if err := h.CommitStep(ctx, wire.Commit{}); !errors.Is(err, core.ErrCancelled) {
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

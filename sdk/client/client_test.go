package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

func setup(t *testing.T) (*client.Client, *wiretest.Server) {
	s := wiretest.New(t, wiretest.Hooks{})
	return client.New(client.Config{URL: s.URL, Token: "secret"}), s
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %#v\nwant %#v", what, got, want)
	}
}

func TestCreate(t *testing.T) {
	c, s := setup(t)
	n := client.NewThread{Scope: core.Scope{"acme", "team"}, Labels: map[string]string{"a": "b"}, Runtime: "echo"}
	id, err := c.Create(t.Context(), n)
	if err != nil || id != wiretest.ThreadID(1) {
		t.Fatalf("got %q, %v", id, err)
	}
	if _, err := c.Create(t.Context(), client.NewThread{Bot: "helper"}); err != nil {
		t.Fatal(err)
	}
	equal(t, "threads", s.Threads(), []wire.NewThread{wire.NewThread(n), {Bot: "helper"}})

	if _, err := c.Create(t.Context(), client.NewThread{Runtime: "a", Bot: "b"}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("both runtime and bot: got %v", err)
	}
}

func TestSubmit(t *testing.T) {
	c, s := setup(t)
	system := core.Message{Role: "system", Text: "be brief"}
	in := client.Input{Text: "hi", Messages: []core.Message{system}, Key: "k"}
	for i, created := range []bool{true, false} {
		got, err := c.Submit(t.Context(), "th", in)
		if err != nil || got != (client.Submitted{Turn: wiretest.TurnID(1), Created: created}) {
			t.Errorf("submit %d: got %v, %v", i, got, err)
		}
	}
	equal(t, "submits", s.Submits(), []wire.Submit{
		{Thread: "th", Key: "k", Input: []core.Message{system, {Role: "user", Text: "hi"}}},
	})
}

func TestSubmitAsSteer(t *testing.T) {
	c, s := setup(t)
	in := client.Input{Text: "left", Key: "k", Mode: client.Steer}
	for i, created := range []bool{true, false} {
		got, err := c.Submit(t.Context(), "th", in)
		if err != nil || got != (client.Submitted{Turn: wiretest.TurnID(1), Created: created, Steered: true}) {
			t.Errorf("submit %d: got %v, %v", i, got, err)
		}
	}
	equal(t, "submits", s.Submits(), []wire.Submit{
		{Thread: "th", Key: "k", Input: []core.Message{{Role: "user", Text: "left"}}, Steer: true},
	})
	if _, err := c.Submit(t.Context(), "th", client.Input{Text: "x", Mode: 7}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("unknown mode: got %v", err)
	}
}

func TestBots(t *testing.T) {
	c, s := setup(t)
	n := client.NewBot{Name: "helper", Runtime: "echo", Refs: map[string]string{"prompt": "p1"}}
	v1 := client.Bot{Name: "helper", Version: 1, Runtime: "echo", Refs: map[string]string{"prompt": "p1"}}

	s.FailNext("PutBot", wiretest.ErrUnreachable) // repeating it is safe
	got, created, err := c.PutBot(t.Context(), n)
	if err != nil || !created {
		t.Fatalf("first: created %v, %v", created, err)
	}
	equal(t, "first", got, v1)
	if got, created, err = c.PutBot(t.Context(), n); err != nil || created {
		t.Errorf("same again: created %v, %v", created, err)
	}
	equal(t, "same again", got, v1)

	n.Refs = map[string]string{"prompt": "p2"}
	v2 := client.Bot{Name: "helper", Version: 2, Runtime: "echo", Refs: n.Refs}
	if got, created, err = c.PutBot(t.Context(), n); err != nil || !created {
		t.Errorf("changed: created %v, %v", created, err)
	}
	equal(t, "changed", got, v2)

	for version, want := range map[int]client.Bot{0: v2, 1: v1, 2: v2} {
		got, err := c.GetBot(t.Context(), "helper", version)
		if err != nil {
			t.Fatal(err)
		}
		equal(t, "GetBot", got, want)
	}
	for _, version := range []int{3, 1 << 40} {
		if got, err := c.GetBot(t.Context(), "helper", version); !errors.Is(err, core.ErrNotFound) || got.Name != "" {
			t.Errorf("version %d: got %v, %v", version, got, err)
		}
	}
	s.FailNext("PutBot", core.ErrInvalid)
	if _, _, err := c.PutBot(t.Context(), n); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("got %v", err)
	}
}

func TestSubmitIsRepeatedOnlyWithAKey(t *testing.T) {
	c, s := setup(t)
	s.FailNext("Submit", wiretest.ErrUnreachable)
	if _, err := c.Submit(t.Context(), "th", client.Input{Text: "hi"}); err == nil {
		t.Error("a submit without a key hid the connection error")
	}
	if n := s.Calls("Submit"); n != 1 {
		t.Errorf("a submit without a key was tried %d times", n)
	}
	s.FailNext("Submit", wiretest.ErrUnreachable)
	if _, err := c.Submit(t.Context(), "th", client.Input{Text: "hi", Key: "k"}); err != nil {
		t.Error(err)
	}
	if n := s.Calls("Submit"); n != 3 {
		t.Errorf("Submit was called %d times in all, want 3", n)
	}
}

func TestCallsThatCannotBeRepeated(t *testing.T) {
	c, s := setup(t)
	for method, call := range map[string]func() error{
		"CreateThread": func() error { _, err := c.Create(t.Context(), client.NewThread{}); return err },
		"Answer":       func() error { _, err := c.Answer(t.Context(), "th", "turn", "k", 1); return err },
		"Delete":       func() error { return c.Delete(t.Context(), "th") },
	} {
		s.FailNext(method, wiretest.ErrUnreachable)
		if err := call(); err == nil || s.Calls(method) != 1 {
			t.Errorf("%s: got %v after %d tries", method, err, s.Calls(method))
		}
	}
}

func TestAnswerCancelDelete(t *testing.T) {
	c, s := setup(t)
	for i, want := range []client.Answered{{Accepted: true}, {Refusal: client.RefusedAnswered}} {
		got, err := c.Answer(t.Context(), "th", "turn", "k", map[string]bool{"ok": true})
		if err != nil || got != want {
			t.Errorf("answer %d: got %v, %v", i, got, err)
		}
	}
	for _, err := range []error{
		c.CancelTurn(t.Context(), "a"), c.CancelThread(t.Context(), "b"), c.CancelTree(t.Context(), "c"),
		c.Delete(t.Context(), "d"), c.DeleteTree(t.Context(), "e"),
	} {
		if err != nil {
			t.Error(err)
		}
	}
	equal(t, "targets", s.Targets(), []string{
		`answer th/turn/k {"ok":true}`,
		"cancel turn a", "cancel thread b", "cancel tree c", "delete thread d", "delete tree e",
	})

	s.FailNext("Delete", core.ErrHasChildren)
	if err := c.Delete(t.Context(), "th"); !errors.Is(err, core.ErrHasChildren) {
		t.Errorf("got %v", err)
	}
}

func TestEvents(t *testing.T) {
	c, s := setup(t)
	now := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	events := []core.Event{
		{Thread: "th", Seq: 1, Type: "turn.started", Turn: "turn", Time: now},
		{Thread: "th", Seq: 2, Type: "note", Turn: "turn", StepKey: "s", ID: "m1", Data: json.RawMessage(`{"a":1}`), Time: now},
		{Thread: "th", Seq: 3, Type: "x.unknown", Time: now},
	}
	s.SetEvents(events)
	page, err := c.Events(t.Context(), "th", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "first page", page, client.Page{Events: events[:2], LastSeq: 3})
	page, err = c.Events(t.Context(), "th", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "limited page", page, client.Page{Events: events[1:2], LastSeq: 3})
}

func TestGrant(t *testing.T) {
	c, s := setup(t)
	eng := core.Grant{Scope: core.Scope{"acme", "eng"}, Verbs: []core.Verb{core.Read, core.Write}}
	narrow := c.WithGrant(eng)
	all := client.New(client.Config{URL: s.URL, Token: "secret", Grant: &eng})
	for _, c := range []*client.Client{c, narrow, all, all.WithGrant(core.Grant{Scope: core.Scope{"ü"}, Verbs: []core.Verb{core.Decide}}), c} {
		if _, err := c.Create(t.Context(), client.NewThread{Runtime: "echo"}); err != nil {
			t.Fatal(err)
		}
	}
	var got [][]string
	for _, h := range s.Headers() {
		got = append(got, h.Values(wire.GrantHeader))
		if h.Get("Authorization") != "Bearer secret" {
			t.Errorf("the token is %q", h.Get("Authorization"))
		}
	}
	equal(t, "grants", got, [][]string{nil, {"read,write;acme/eng"}, {"read,write;acme/eng"}, {"decide;%C3%BC"}, nil})
}

// The same table is in the test of the SDK for TypeScript.
func TestRetryable(t *testing.T) {
	c, s := setup(t)
	call := func(err error) error {
		s.FailNext("Submit", err)
		_, got := c.Submit(t.Context(), "th", client.Input{Text: "hi"})
		return got
	}
	ended, end := context.WithCancel(t.Context())
	end()
	_, given := c.Submit(ended, "th", client.Input{Text: "hi"})
	// Nobody listens there.
	_, refused := client.New(client.Config{URL: "http://127.0.0.1:1"}).Submit(t.Context(), "th", client.Input{Text: "hi"})
	if !errors.Is(refused, syscall.ECONNREFUSED) {
		t.Errorf("got %v, want a refused connection", refused)
	}
	tests := []struct {
		name                   string
		err                    error
		retryable, unreachable bool
	}{
		{"no error", nil, false, false},
		{"another error", errors.New("x"), false, false},
		{"the caller's own end", given, false, false},
		{"unreachable", call(wiretest.ErrUnreachable), true, true},
		{"connection refused", refused, true, true},
		{"unavailable", call(core.ErrUnavailable), true, false},
		{"busy", call(core.ErrBusy), true, false},
		{"lease lost", call(core.ErrLeaseLost), false, false},
		{"parked", call(core.ErrParked), false, false},
		{"denied", call(core.ErrDenied), false, false},
		{"not found", call(core.ErrNotFound), false, false},
		{"unsupported version", call(core.ErrUnsupportedVersion), false, false},
		{"outcome unknown", call(core.ErrOutcomeUnknown), false, false},
		{"invalid", call(core.ErrInvalid), false, false},
		{"limit exceeded", call(core.ErrLimitExceeded), false, false},
		{"has children", call(core.ErrHasChildren), false, false},
		{"internal", call(&core.Error{Code: core.CodeInternal}), false, false},
	}
	for _, tt := range tests {
		wrapped := tt.err
		if wrapped != nil {
			wrapped = fmt.Errorf("ordering: %w", tt.err)
		}
		for _, err := range []error{tt.err, wrapped} {
			if got := client.IsRetryable(err); got != tt.retryable {
				t.Errorf("%s: IsRetryable(%v) = %v", tt.name, err, got)
			}
			if got := client.IsUnreachable(err); got != tt.unreachable {
				t.Errorf("%s: IsUnreachable(%v) = %v", tt.name, err, got)
			}
		}
	}
}

package client_test

import (
	"encoding/json"
	"errors"
	"reflect"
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
	if err != nil || id != "thread-1" {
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
		if err != nil || got != (client.Submitted{Turn: "turn-1", Created: created}) {
			t.Errorf("submit %d: got %v, %v", i, got, err)
		}
	}
	equal(t, "submits", s.Submits(), []wiretest.Submit{
		{Thread: "th", Key: "k", Input: []core.Message{system, {Role: "user", Text: "hi"}}},
	})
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
	for i, want := range []bool{true, false} {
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

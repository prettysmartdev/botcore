package client_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

// Ids of the form that botcore's have. A span has no others.
var th, tn = wiretest.ThreadID(9), wiretest.TurnID(9)

// calls are all calls of a client, by the method they use. The words in them must
// not be in a span.
var calls = []struct {
	name, method string
	call         func(context.Context, *client.Client) error
	attrs        map[string]any
}{
	{"client.create", "CreateThread", func(ctx context.Context, c *client.Client) error {
		_, err := c.Create(ctx, client.NewThread{Scope: core.Scope{"secret", "secret"}, Runtime: "secret", Labels: map[string]string{"secret": "secret"}})
		return err
	}, map[string]any{"botcore.thread.id": string(wiretest.ThreadID(1))}},
	{"client.submit", "Submit", func(ctx context.Context, c *client.Client) error {
		_, err := c.Submit(ctx, th, client.Input{Text: "secret", Key: "secret", Mode: client.Steer})
		return err
	}, map[string]any{"botcore.thread.id": string(th), "botcore.turn.id": string(wiretest.TurnID(1)), "botcore.submit.mode": "steer", "botcore.outcome": "steered"}},
	{"client.submit", "Submit", func(ctx context.Context, c *client.Client) error {
		_, err := c.Submit(ctx, th, client.Input{Text: "secret", Key: "secret"})
		return err
	}, map[string]any{"botcore.thread.id": string(th), "botcore.turn.id": string(wiretest.TurnID(1)), "botcore.submit.mode": "queue", "botcore.outcome": "repeated"}},
	{"client.answer", "Answer", func(ctx context.Context, c *client.Client) error {
		_, err := c.Answer(ctx, th, tn, "secret", "secret")
		return err
	}, map[string]any{"botcore.thread.id": string(th), "botcore.turn.id": string(tn), "botcore.outcome": "accepted"}},
	{"client.answer", "Answer", func(ctx context.Context, c *client.Client) error {
		_, err := c.Answer(ctx, th, tn, "secret", "secret")
		return err
	}, map[string]any{"botcore.thread.id": string(th), "botcore.turn.id": string(tn), "botcore.outcome": "answered"}},
	{"client.cancel", "Cancel", func(ctx context.Context, c *client.Client) error { return c.CancelTurn(ctx, tn) },
		map[string]any{"botcore.turn.id": string(tn)}},
	{"client.cancel", "Cancel", func(ctx context.Context, c *client.Client) error { return c.CancelThread(ctx, th) },
		map[string]any{"botcore.thread.id": string(th)}},
	{"client.cancel", "Cancel", func(ctx context.Context, c *client.Client) error { return c.CancelTree(ctx, th) },
		map[string]any{"botcore.thread.id": string(th)}},
	{"client.delete", "Delete", func(ctx context.Context, c *client.Client) error { return c.Delete(ctx, th) },
		map[string]any{"botcore.thread.id": string(th)}},
	{"client.delete", "Delete", func(ctx context.Context, c *client.Client) error { return c.DeleteTree(ctx, th) },
		map[string]any{"botcore.thread.id": string(th)}},
	{"client.events", "ListEvents", func(ctx context.Context, c *client.Client) error {
		// Whoever calls the app chose this, so it can be anything.
		_, err := c.Events(ctx, "a secret", 0, 0)
		return err
	}, map[string]any{}},
	{"client.put_bot", "PutBot", func(ctx context.Context, c *client.Client) error {
		_, _, err := c.PutBot(ctx, client.NewBot{Name: "secret", Runtime: "secret", Refs: map[string]string{"secret": "secret"}})
		return err
	}, map[string]any{}},
	{"client.get_bot", "GetBot", func(ctx context.Context, c *client.Client) error {
		_, err := c.GetBot(ctx, "secret", 0)
		return err
	}, map[string]any{}},
	{"client.list_threads", "ListThreads", func(ctx context.Context, c *client.Client) error {
		_, err := c.ListThreads(ctx, client.ThreadFilter{Under: core.Scope{"secret"}, Runtime: "secret"}, client.PageOptions{})
		return err
	}, map[string]any{}},
	{"client.list_turns", "ListTurns", func(ctx context.Context, c *client.Client) error {
		_, err := c.ListTurns(ctx, th, client.PageOptions{})
		return err
	}, map[string]any{"botcore.thread.id": string(th)}},
	{"client.list_runners", "ListRunners", func(ctx context.Context, c *client.Client) error {
		_, err := c.ListRunners(ctx, client.PageOptions{Page: "secret"})
		return err
	}, map[string]any{}},
	{"client.list_tenants", "ListTenants", func(ctx context.Context, c *client.Client) error {
		_, err := c.ListTenants(ctx, client.TenantFilter{IDs: []string{"secret"}}, client.PageOptions{})
		return err
	}, map[string]any{}},
	{"client.list_runtimes", "ListRuntimes", func(ctx context.Context, c *client.Client) error {
		_, err := c.ListRuntimes(ctx, client.RuntimeFilter{IDs: []string{"secret"}}, client.PageOptions{})
		return err
	}, map[string]any{}},
}

func remote(ctx context.Context) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": wiretest.Remote})
}

func TestSpanOfEachCall(t *testing.T) {
	tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
	c := client.New(client.Config{URL: s.URL, Token: "secret", TracerProvider: tel}).WithGrant(core.Grant{Scope: core.Scope{"acme"}, Verbs: []core.Verb{core.Read}})
	s.SetLists([]wire.ThreadSummary{{ID: th}}, nil)
	for i, call := range calls {
		_ = call.call(remote(t.Context()), c) // the stand-in doesn't have all of them
		spans := tel.Spans()
		if len(spans) != i+1 {
			t.Fatalf("after %s there are %d spans", call.name, len(spans))
		}
		sp := spans[i]
		if sp.Name != call.name || !sp.Ended || sp.Kind != trace.SpanKindClient || sp.Parent.TraceID().String() != wiretest.RemoteTrace {
			t.Errorf("%s: %+v", call.name, sp)
		}
		delete(sp.Attrs, "error.type")
		equal(t, "attributes of "+call.name, sp.Attrs, call.attrs)
		if sent := s.Parents(call.method); len(sent) == 0 || sent[len(sent)-1] != sp.Traceparent() {
			t.Errorf("%s was sent with %q, want %s", call.method, sent, sp.Traceparent())
		}
	}
	if all := fmt.Sprintf("%+v", tel.Spans()); strings.Contains(all, "secret") {
		t.Errorf("a span has what a call sent: %s", all)
	}
}

func TestSpanOfACallThatFails(t *testing.T) {
	tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
	c := client.New(client.Config{URL: s.URL, TracerProvider: tel})
	s.FailNext("Submit", &core.Error{Code: core.CodeBusy, Message: "secret"}, wiretest.ErrUnreachable)
	for range 2 {
		if _, err := c.Submit(t.Context(), th, client.Input{Text: "x"}); err == nil {
			t.Fatal("it did not fail")
		}
	}
	for i, want := range []string{"busy", "unreachable"} {
		if sp := tel.Spans()[i]; sp.Error != want || sp.Attrs["error.type"] != want || sp.Parent.IsValid() {
			t.Errorf("%+v, want the error %s", sp, want)
		}
	}
}

// The names in a call are in no span, whether botcore takes the call or not.
func TestSpansOfCallsHaveNoNames(t *testing.T) {
	tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
	c := client.New(client.Config{URL: s.URL, TracerProvider: tel})
	denied := &core.Error{Code: core.CodeDenied, Message: "x"}
	for _, method := range []string{"CreateThread", "PutBot", "ListThreads", "Subscribe"} {
		s.FailNext(method, denied)
	}
	names := core.Scope{"victim", "secret"}
	s.SetLists([]wire.ThreadSummary{{ID: th, Scope: names, Runtime: "secret"}}, nil)
	for range 2 { // the first time, each call is refused
		_, _ = c.Create(t.Context(), client.NewThread{Scope: names, Runtime: "secret"})
		_, _, _ = c.PutBot(t.Context(), client.NewBot{Name: "secret", Runtime: "secret"})
		_, _ = c.ListThreads(t.Context(), client.ThreadFilter{Under: names, Runtime: "secret"}, client.PageOptions{})
		for range c.Subscribe(client.Under(names...), client.Now()).Updates(t.Context()) {
			break
		}
	}
	spans := tel.Spans()
	if len(spans) != 8 {
		t.Fatalf("there are %d spans", len(spans))
	}
	for i, sp := range spans {
		if refused := i < 4; refused != (sp.Error == "denied") {
			t.Errorf("%s, number %d, has the error %q", sp.Name, i, sp.Error)
		}
	}
	if all := fmt.Sprintf("%+v", spans); strings.Contains(all, "victim") || strings.Contains(all, "secret") {
		t.Errorf("a span has a name: %s", all)
	}
}

// A call that the caller gives up is no failure, and one that took too long is.
func TestSpanOfACallThatIsGivenUp(t *testing.T) {
	why := errors.New("the user has left")
	for name, c := range map[string]struct {
		end          func(context.Context) (context.Context, func())
		kind, failed string
	}{
		"cancelled": {func(ctx context.Context) (context.Context, func()) { return context.WithCancel(ctx) }, "cancelled", ""},
		"with a reason": {func(ctx context.Context) (context.Context, func()) {
			ctx, cancel := context.WithCancelCause(ctx)
			return ctx, func() { cancel(why) }
		}, "cancelled", ""},
		"too late": {func(ctx context.Context) (context.Context, func()) {
			ctx, cancel := context.WithTimeout(ctx, 0)
			return ctx, cancel
		}, "deadline_exceeded", "deadline_exceeded"},
	} {
		t.Run(name, func(t *testing.T) {
			tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
			ctx, end := c.end(t.Context())
			end()
			if err := client.New(client.Config{URL: s.URL, TracerProvider: tel}).CancelTurn(ctx, tn); err == nil {
				t.Fatal("it did not fail")
			}
			if sp := tel.Spans()[0]; sp.Error != c.failed || sp.Attrs["error.type"] != c.kind || !sp.Ended {
				t.Errorf("%+v, want %q and the error %q", sp, c.kind, c.failed)
			}
		})
	}
}

// Whatever a provider does, the calls are made and say what they would without it.
func TestCallsWithAProviderThatPanics(t *testing.T) {
	for _, at := range wiretest.Hostile {
		t.Run(at, func(t *testing.T) {
			tel, s := &wiretest.Telemetry{Panics: at}, wiretest.New(t, wiretest.Hooks{})
			c := client.New(client.Config{URL: s.URL, TracerProvider: tel, MeterProvider: tel.Meters()})
			got, err := c.Submit(t.Context(), th, client.Input{Text: "x"})
			if err != nil || got.Turn != wiretest.TurnID(1) || len(s.Submits()) != 1 {
				t.Errorf("Submit: %v, %v", got, err)
			}
			s.FailNext("Submit", &core.Error{Code: core.CodeBusy})
			if _, err := c.Submit(t.Context(), th, client.Input{Text: "x"}); !errors.Is(err, core.ErrBusy) {
				t.Errorf("a call that fails: %v", err)
			}
			for u, err := range c.Subscribe(client.Thread(th), client.Now()).Updates(t.Context()) {
				if err != nil || !u.Live {
					t.Errorf("Updates: %v, %v", u, err)
				}
				break
			}
		})
	}
}

// instrumented is a transport that makes a span for each request, below the one in
// its context, and names its own in the header, as the usual instrumentations do.
type instrumented struct{ tel *wiretest.Telemetry }

func (i instrumented) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx, span := i.tel.Tracer("http").Start(r.Context(), "HTTP")
	defer span.End()
	r = r.Clone(ctx)
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(r.Header))
	return http.DefaultTransport.RoundTrip(r)
}

func TestCallsOverAnInstrumentedTransport(t *testing.T) {
	tel, s := &wiretest.Telemetry{}, wiretest.New(t, wiretest.Hooks{})
	c := client.New(client.Config{URL: s.URL, TracerProvider: tel, HTTPClient: &http.Client{Transport: instrumented{tel}}})
	if err := c.CancelTurn(remote(t.Context()), tn); err != nil {
		t.Fatal(err)
	}
	for range c.Subscribe(client.Thread(th), client.Now()).Updates(remote(t.Context())) {
		break
	}
	calls, requests := tel.Spans("client.cancel", "client.subscribe"), tel.Spans("HTTP")
	if len(calls) != 2 || len(requests) != 2 {
		t.Fatalf("%+v", tel.Spans())
	}
	for i, method := range []string{"Cancel", "Subscribe"} {
		if !requests[i].Parent.Equal(calls[i].Context) || calls[i].Parent.SpanID().String() != "0102030405060708" {
			t.Errorf("%s: the request is below %v, and the call below %v", method, requests[i].Parent, calls[i].Parent)
		}
		equal(t, method, s.Parents(method), []string{requests[i].Traceparent()})
	}
}

// Without a tracer, botcore gets the caller's own span, or nothing.
func TestCallsWithoutATracer(t *testing.T) {
	c, s := setup(t)
	for _, ctx := range []context.Context{t.Context(), remote(t.Context())} {
		if err := c.CancelTurn(ctx, tn); err != nil {
			t.Fatal(err)
		}
	}
	equal(t, "traceparent", s.Parents("Cancel"), []string{"", wiretest.Remote})
}

// A program can set the global provider after it has made its client. This is the
// last test, because the provider stays.
func TestGlobalProvider(t *testing.T) {
	c, _ := setup(t)
	tel := &wiretest.Telemetry{}
	otel.SetTracerProvider(tel)
	if err := c.CancelTurn(t.Context(), tn); err != nil {
		t.Fatal(err)
	}
	if got := tel.Spans(); len(got) != 1 || got[0].Name != "client.cancel" {
		t.Errorf("%+v", got)
	}
}

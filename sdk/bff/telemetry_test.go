package bff_test

import (
	"context"
	"net/http"
	"testing"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/bff"
	"github.com/prettysmartdev/botcore/sdk/client"
)

type traces struct {
	botcore
	got []string
}

func (b *traces) Cancel(_ context.Context, r *connect.Request[botcorev1.CancelRequest]) (*connect.Response[botcorev1.CancelResponse], error) {
	b.got = append(b.got, r.Header().Get("Traceparent")+" "+r.Header().Get("Tracestate"))
	return connect.NewResponse(&botcorev1.CancelResponse{}), nil
}

// Whoever has a login can send any header, so by default none begins a trace.
func TestTraceparentOfABrowser(t *testing.T) {
	const theirs, own = "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01", "00-1102030405060708090a0b0c0d0e0f10-1102030405060708-01"
	middleware := func(r *http.Request) *http.Request {
		return r.WithContext(propagation.TraceContext{}.Extract(r.Context(), propagation.MapCarrier{"traceparent": own}))
	}
	for name, c := range map[string]struct {
		trust  bool
		parent string
		change func(*http.Request) *http.Request
		want   string
	}{
		"by default":                    {parent: theirs, want: " "},
		"trusted":                       {trust: true, parent: theirs, want: theirs + " "},
		"trusted and wrong":             {trust: true, parent: "00-1", want: " "},
		"middleware":                    {parent: theirs, change: middleware, want: own + " "},
		"middleware goes before trust":  {trust: true, parent: theirs, change: middleware, want: own + " "},
		"trusted, and there is nothing": {trust: true, want: " "},
	} {
		t.Run(name, func(t *testing.T) {
			b := &traces{}
			_, service := botcorev1connect.NewClientServiceHandler(b)
			h := newHandler(t, &botcore{}, func(cfg *bff.Config) {
				cfg.Client, cfg.TrustTraceparent = client.New(client.Config{Handler: service}), c.trust
			})
			r := request("POST", "/turns/u/cancel", `{}`, "Tracestate", "a=1")
			if c.parent != "" {
				r.Header.Set("Traceparent", c.parent)
			}
			if c.change != nil {
				r = c.change(r)
			}
			want(t, send(h, r), 200, `{}`)
			equal(t, "headers", b.got, []string{c.want})
		})
	}
}

// badSpan is one of a tracer that the app's middleware uses.
type badSpan struct{ tracenoop.Span }

func (badSpan) SpanContext() trace.SpanContext { panic("bad provider") }

func TestRequestInASpanThatPanics(t *testing.T) {
	for _, trust := range []bool{false, true} {
		b := &traces{}
		_, service := botcorev1connect.NewClientServiceHandler(b)
		h := newHandler(t, &botcore{}, func(cfg *bff.Config) {
			cfg.Client, cfg.TrustTraceparent = client.New(client.Config{Handler: service}), trust
		})
		r := request("POST", "/turns/u/cancel", `{}`, "Traceparent", "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01")
		want(t, send(h, r.WithContext(trace.ContextWithSpan(r.Context(), badSpan{}))), 200, `{}`)
		if len(b.got) != 1 {
			t.Errorf("trust %t: %d calls", trust, len(b.got))
		}
	}
}

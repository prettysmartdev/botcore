package openresponses

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
)

// naming is a tracer provider whose spans know only their name.
type naming struct{ noop.TracerProvider }

type namingTracer struct{ noop.Tracer }

type namedSpan struct {
	noop.Span
	name string
}

func (naming) Tracer(string, ...trace.TracerOption) trace.Tracer { return namingTracer{} }

func (namingTracer) Start(ctx context.Context, name string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	s := namedSpan{name: name}
	return trace.ContextWithSpan(ctx, s), s
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// An instrumented HTTP client begins its span below the one in the request's
// context, which has to be that of the step.
func TestModelIsCalledInTheSpanOfItsStep(t *testing.T) {
	before := otel.GetTracerProvider()
	otel.SetTracerProvider(naming{})
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	var during atomic.Value
	_, rt := serve(t, openresponsestest.Rounds(openresponsestest.Reply{Text: "ok"}), func(c *Config) {
		send := c.HTTPClient.Transport
		c.HTTPClient = &http.Client{Transport: roundTripper(func(req *http.Request) (*http.Response, error) {
			s, _ := trace.SpanFromContext(req.Context()).(namedSpan)
			during.Store(s.name)
			return send.RoundTrip(req)
		})}
	})
	run(t, start(t, rt), "hi", "done")
	if got := during.Load(); got != "step" {
		t.Errorf("the model was called in the span %q, want the step's", got)
	}
}

package telemetry

import (
	"context"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// maxTraceState is how long a tracestate may be. The standard asks everybody to
// pass on that much. A longer one is left out, and the trace goes on without it.
const maxTraceState = 512

// Stored is the span in ctx as text, to be stored with a turn: the traceparent of
// the W3C, and after a space the tracestate if there is one. It is empty if ctx
// has none. It works without a Tracer, so a trace that a caller has begun goes on
// at the runner even if botcore itself records nothing.
func Stored(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	parent, state := pair(ctx)
	if state == "" {
		return parent
	}
	return parent + " " + state
}

// Split takes apart what Stored has made. Both are empty for what is none.
func Split(stored string) (traceparent, tracestate string) {
	if stored == "" {
		return "", ""
	}
	return pair(Resume(context.Background(), stored))
}

func pair(ctx context.Context) (traceparent, tracestate string) {
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, c)
	if traceparent, tracestate = c["traceparent"], c["tracestate"]; len(tracestate) > maxTraceState {
		tracestate = ""
	}
	return traceparent, tracestate
}

// Resume is ctx with the span that Stored has stored, for work on that turn. It
// takes the place of one that ctx has. What is no such text gives a context without
// a span: the work goes on, and only its spans are missing.
func Resume(ctx context.Context, stored string) context.Context {
	if trace.SpanContextFromContext(ctx).IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	}
	if stored == "" {
		return ctx
	}
	parent, state, _ := strings.Cut(stored, " ")
	return extract(ctx, parent, state)
}

// FromHeaders is ctx with the span that the headers of a request name. A context
// that has one keeps it: then the program around botcore has seen the headers
// already. Headers that are wrong are ignored. The caller must have been let in
// before, and nothing is decided by what they say.
func FromHeaders(ctx context.Context, h http.Header) context.Context {
	parent := h["Traceparent"]
	if len(parent) != 1 || trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	return extract(ctx, parent[0], strings.Join(h["Tracestate"], ","))
}

func extract(ctx context.Context, parent, state string) context.Context {
	c := propagation.MapCarrier{"traceparent": parent}
	if len(state) <= maxTraceState {
		c["tracestate"] = state
	}
	return propagation.TraceContext{}.Extract(ctx, c)
}

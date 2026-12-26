package telemetry

import (
	"context"
	"log/slog"
	"slices"

	"go.opentelemetry.io/otel/trace"
)

// LogHandler adds the trace_id and the span_id to each line that is logged with a
// context that has a span, outside of any group that the logger has open. A handler that
// does so already is returned as it is.
func LogHandler(next slog.Handler) slog.Handler {
	if h, ok := next.(logHandler); ok {
		return h
	}
	return logHandler{Handler: next}
}

type logHandler struct {
	slog.Handler
	// top is the handler from before the first group, and since is what it became this one
	// by. Without a group, since is empty.
	top   slog.Handler
	since []func(slog.Handler) slog.Handler
}

func (h logHandler) Handle(ctx context.Context, r slog.Record) error {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return h.Handler.Handle(ctx, r)
	}
	ids := []slog.Attr{slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String())}
	if len(h.since) == 0 {
		r = r.Clone()
		r.AddAttrs(ids...)
		return h.Handler.Handle(ctx, r)
	}
	// What a record has goes into the group. So they have to come before that is open.
	next := h.top.WithAttrs(ids)
	for _, do := range h.since {
		next = do(next)
	}
	return next.Handle(ctx, r)
}

func (h logHandler) WithAttrs(as []slog.Attr) slog.Handler {
	if len(as) == 0 {
		return h
	}
	return h.with(len(h.since) > 0, func(next slog.Handler) slog.Handler { return next.WithAttrs(as) })
}

func (h logHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h // as slog.Handler says
	}
	return h.with(true, func(next slog.Handler) slog.Handler { return next.WithGroup(name) })
}

// with returns the handler after one more step, and remembers it if that is in a group.
func (h logHandler) with(inGroup bool, do func(slog.Handler) slog.Handler) logHandler {
	out := logHandler{Handler: do(h.Handler)}
	if inGroup {
		if out.top = h.top; out.top == nil {
			out.top = h.Handler
		}
		out.since = append(slices.Clip(h.since), do)
	}
	return out
}

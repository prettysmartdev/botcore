package cli

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// devLog writes the log for a person: one line for each turn that starts or ends,
// and the other lines as sentences with what they are about behind them.
type devLog struct {
	out   io.Writer
	attrs []slog.Attr
	group string
}

func (h *devLog) Enabled(context.Context, slog.Level) bool { return true }

func (h *devLog) WithAttrs(as []slog.Attr) slog.Handler {
	next := *h
	next.attrs = slices.Clip(h.attrs)
	for _, a := range as {
		next.attrs = append(next.attrs, h.named(a))
	}
	return &next
}

func (h *devLog) WithGroup(name string) slog.Handler {
	next := *h
	next.group += name + "."
	return &next
}

func (h *devLog) named(a slog.Attr) slog.Attr {
	a.Key = h.group + a.Key
	return a
}

func (h *devLog) Handle(_ context.Context, r slog.Record) error {
	attrs := slices.Clone(h.attrs)
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, h.named(a))
		return true
	})
	// take removes an attribute and returns its text.
	take := func(key string) string {
		i := slices.IndexFunc(attrs, func(a slog.Attr) bool { return a.Key == key })
		if i < 0 {
			return ""
		}
		v := attrs[i].Value.Resolve()
		attrs = slices.Delete(attrs, i, i+1)
		return clean(v.String())
	}
	var line, fix string
	switch r.Message {
	case model.LogTurnStarted:
		line = turnLine("started", take)
		if n := take("attempt"); n != "1" {
			line += "  attempt " + n
		}
	case model.LogTurnParked:
		line = turnLine("waits", take) + "  for an answer or for its children"
	case model.LogTurnEnded:
		status := take("status")
		line = turnLine(status, take)
		if d := take("duration"); d != "" {
			line += "  after " + d
		}
		// botcore logs no error of a turn, because it can have anything in it.
		if status == "failed" {
			line += "  see the thread or its runner's log for the error"
		}
	default:
		if r.Level >= slog.LevelError {
			line = "error: "
		} else if r.Level >= slog.LevelWarn {
			line = "warning: "
		}
		fix = take("fix")
		// Those are for a program that reads the log, which gets it as JSON.
		take("trace_id")
		take("span_id")
		line += clean(r.Message)
		for _, a := range attrs {
			if v := clean(a.Value.Resolve().String()); v != "" {
				line += "  " + a.Key + "=" + v
			}
		}
	}
	at := r.Time
	if at.IsZero() {
		at = time.Now()
	}
	line = at.Format(time.TimeOnly) + "  " + line + "\n"
	if fix != "" {
		line += "          Fix: " + fix + "\n"
	}
	_, err := io.WriteString(h.out, line)
	return err
}

func turnLine(what string, take func(string) string) string {
	return fmt.Sprintf("turn %-9s %s  thread %s", what, take("runtime"), take("thread"))
}

// clean keeps text of others on its line, and from giving orders to the terminal.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 0x202a && r <= 0x202e, r >= 0x2066 && r <= 0x2069, r == 0x200e, r == 0x200f, r == 0x061c:
			return -1 // it would turn around the text beside it
		case unicode.IsControl(r), r == 0x2028, r == 0x2029:
			return ' '
		}
		return r
	}, s)
}

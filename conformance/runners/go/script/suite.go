package script

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// Suite is the suite's side of a runner: where it reports what it does, waits
// for gates, and has the work of its tools done.
type Suite struct{ URL string }

// Ran is the report that the work of a step is about to be done. The suite
// counts these outside the runner, so the count survives a kill.
type Ran struct {
	Thread         string `json:"thread"`
	Turn           string `json:"turn"`
	Key            string `json:"key"`
	Attempt        int    `json:"attempt"`
	IdempotencyKey string `json:"idempotency_key"`
	Span           string `json:"span,omitempty"`
}

// Note is the report that the runner called the runtime.
type Note struct {
	What    string         `json:"what"`
	Thread  string         `json:"thread"`
	Turn    string         `json:"turn,omitempty"`
	Scope   []string       `json:"scope,omitempty"`
	Refs    map[string]Ref `json:"refs,omitempty"`
	LastSeq int64          `json:"last_seq,omitempty"`
	Epoch   int64          `json:"epoch,omitempty"`
	Code    string         `json:"code,omitempty"`
}

// Ref is a ref in a Note.
type Ref struct {
	Value string `json:"value"`
	Seq   int64  `json:"seq"`
}

// ToolCall asks the suite to do the work of a tool of the Open Responses
// runtime.
type ToolCall struct {
	Tool           string          `json:"tool"`
	CallID         string          `json:"call_id"`
	Arguments      json.RawMessage `json:"arguments"`
	IdempotencyKey string          `json:"idempotency_key"`
	Unknown        bool            `json:"unknown"`
}

// post sends a report and returns the answer. An answer other than 2xx is an
// error whose message is the answer's text: that is how a scenario makes a
// runtime fail.
func (s Suite) post(ctx context.Context, path string, in any) ([]byte, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("the suite can't be reached: %w", err)
	}
	defer res.Body.Close()
	out, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode/100 != 2 {
		return nil, errors.New(strings.TrimSpace(string(out)))
	}
	return out, nil
}

func (s Suite) ran(ctx context.Context, r Ran) error {
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		r.Span = span.SpanID().String()
	}
	_, err := s.post(ctx, "/ran", r)
	return err
}

func (s Suite) note(ctx context.Context, n Note) error {
	_, err := s.post(ctx, "/note", n)
	return err
}

// pass waits until a gate is open.
func (s Suite) pass(ctx context.Context, gate string) error {
	_, err := s.post(ctx, "/gate", map[string]string{"name": gate})
	return err
}

// Tool has a tool's work done and returns its result.
func (s Suite) Tool(ctx context.Context, c ToolCall) (any, error) {
	raw, err := s.post(ctx, "/tool", c)
	if err != nil {
		return nil, err
	}
	var v any
	return v, json.Unmarshal(raw, &v)
}

func refs(in map[string]runtime.Ref) map[string]Ref {
	out := make(map[string]Ref, len(in))
	for k, r := range in {
		out[k] = Ref(r)
	}
	return out
}

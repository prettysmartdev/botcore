package openresponses

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	// maxResponse bounds what one model call may send, so that a broken
	// endpoint can't fill the runner's memory.
	maxResponse  = 256 << 20
	maxErrorBody = 64 << 10
)

// Error is a failure the endpoint reported, or a response it didn't finish.
type Error struct {
	// Status is the HTTP status, or 0 if the failure came in the stream.
	Status int
	// Type, Code and Param are the endpoint's own, and empty if it sent none.
	// For a response that stopped early, Code is "incomplete".
	Type, Code, Param string
	Message           string
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("openresponses: the model call failed")
	if e.Status != 0 {
		fmt.Fprintf(&b, " with status %d", e.Status)
	}
	if c := cmp.Or(e.Code, e.Type); c != "" {
		fmt.Fprintf(&b, " (%s)", c)
	}
	if e.Message != "" {
		b.WriteString(": " + e.Message)
	}
	return b.String()
}

// response is a finished response object, and what came with it.
type response struct {
	ID                string            `json:"id"`
	Model             string            `json:"model"`
	Status            string            `json:"status"`
	Output            []json.RawMessage `json:"output"`
	Usage             json.RawMessage   `json:"usage"`
	Error             json.RawMessage   `json:"error"`
	IncompleteDetails struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`

	extensions []extension
}

// extension is a stream event the protocol doesn't define.
type extension struct {
	typ  string
	data json.RawMessage
}

// body builds the request for a conversation.
func (r *Runtime) body(items []json.RawMessage) ([]byte, error) {
	if items == nil {
		items = []json.RawMessage{}
	}
	input, err := json.Marshal(items)
	if err != nil {
		return nil, fmt.Errorf("openresponses: encoding the input: %w", err)
	}
	b := maps.Clone(r.base)
	b["input"] = input
	return json.Marshal(b)
}

// request makes one model call. It passes text on as it arrives, and returns
// only a response that is complete.
func (r *Runtime) request(ctx context.Context, items []json.RawMessage, text func(string)) (*response, error) {
	body, err := r.body(items)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var alive func()
	stalled := fmt.Errorf("openresponses: the endpoint sent nothing for %s", r.cfg.StallTimeout)
	if r.cfg.StallTimeout > 0 {
		timer := time.AfterFunc(r.cfg.StallTimeout, func() { cancel(stalled) })
		defer timer.Stop()
		alive = func() { timer.Reset(r.cfg.StallTimeout) }
	}
	resp, err := r.exchange(ctx, body, alive, text)
	if err != nil && errors.Is(context.Cause(ctx), stalled) {
		return nil, stalled
	}
	return resp, err
}

func (r *Runtime) exchange(ctx context.Context, body []byte, alive func(), text func(string)) (*response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("openresponses: %w", err)
	}
	for k, v := range r.cfg.Header {
		req.Header[k] = slices.Clone(v)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	if r.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.APIKey)
	}
	res, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("openresponses: calling the model: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, readHTTPError(res)
	}
	in := &limitedReader{r: res.Body, left: maxResponse, alive: alive}
	if typ, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type")); typ == "application/json" {
		// An endpoint that can't stream may answer with the response itself.
		raw, err := io.ReadAll(in)
		if err != nil {
			return nil, fmt.Errorf("openresponses: reading the response: %w", err)
		}
		return finish(raw, nil, nil)
	}
	return readStream(in, text)
}

// limitedReader reports each sign of life, and fails when too much arrives.
type limitedReader struct {
	r     io.Reader
	left  int64
	alive func()
}

func (l *limitedReader) Read(p []byte) (int, error) {
	n, err := l.r.Read(p)
	if n > 0 && l.alive != nil {
		l.alive()
	}
	if l.left -= int64(n); l.left < 0 {
		return 0, fmt.Errorf("the response has more than %d bytes", maxResponse)
	}
	return n, err
}

func readHTTPError(res *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(res.Body, maxErrorBody)) // a part of it is better than nothing
	e := parseError(raw)
	if e.Message == "" {
		e.Message = strings.ToValidUTF8(strings.TrimSpace(string(raw)), "\uFFFD")
	}
	e.Status = res.StatusCode
	return e
}

// parseError reads an error object, which may be wrapped in {"error": ...}. It
// takes any type for the fields, because providers differ.
func parseError(raw json.RawMessage) *Error {
	var v struct {
		Error                      json.RawMessage
		Type, Code, Param, Message json.RawMessage
	}
	_ = json.Unmarshal(raw, &v) // what can't be read stays empty
	if len(v.Error) > 0 && v.Error[0] == '{' {
		return parseError(v.Error)
	}
	str := func(raw json.RawMessage) string {
		var s string
		if len(raw) == 0 || json.Unmarshal(raw, &s) == nil { // null is empty too
			return s
		}
		var b bytes.Buffer
		_ = json.Compact(&b, raw) // it was read as JSON just now
		return b.String()
	}
	e := &Error{Type: str(v.Type), Code: str(v.Code), Param: str(v.Param), Message: str(v.Message)}
	if e.Message == "" {
		_ = json.Unmarshal(v.Error, &e.Message) // {"error":"text"}
	}
	if e.Message == "" {
		_ = json.Unmarshal(raw, &e.Message) // "text"
	}
	return e
}

type doneItem struct {
	index int
	raw   json.RawMessage
}

// readStream reads server-sent events up to the one that ends the response.
func readStream(in io.Reader, text func(string)) (*response, error) {
	var (
		items      []doneItem
		extensions []extension
		events     = newEventReader(in)
	)
	for {
		name, data, err := events.next()
		if err == nil && string(data) == "[DONE]" {
			err = io.EOF
		}
		if err == io.EOF {
			return nil, errors.New("openresponses: the stream ended before the response was finished")
		}
		if err != nil {
			return nil, fmt.Errorf("openresponses: reading the stream: %w", err)
		}
		var head struct{ Type string }
		if err := json.Unmarshal(data, &head); err != nil {
			return nil, fmt.Errorf("openresponses: a stream event is not a JSON object: %w", err)
		}
		typ := cmp.Or(head.Type, name)
		malformed := func(err error) error {
			return fmt.Errorf("openresponses: reading a %s event: %w", typ, err)
		}
		switch typ {
		case "response.output_text.delta":
			var v struct{ Delta string }
			if err := json.Unmarshal(data, &v); err != nil {
				return nil, malformed(err)
			}
			text(clean(v.Delta))
		case "response.output_item.done":
			var v struct {
				OutputIndex int             `json:"output_index"`
				Item        json.RawMessage `json:"item"`
			}
			if err := json.Unmarshal(data, &v); err != nil {
				return nil, malformed(err)
			}
			if len(v.Item) == 0 {
				return nil, malformed(errors.New("it has no item"))
			}
			items = append(items, doneItem{v.OutputIndex, v.Item})
		case "response.completed", "response.failed", "response.incomplete":
			var v struct{ Response json.RawMessage }
			if err := json.Unmarshal(data, &v); err != nil {
				return nil, malformed(err)
			}
			if len(v.Response) == 0 {
				return nil, malformed(errors.New("it has no response"))
			}
			resp, err := finish(v.Response, items, extensions)
			if err == nil && typ != "response.completed" {
				err = &Error{Code: strings.TrimPrefix(typ, "response.")}
			}
			if err != nil {
				return nil, err
			}
			return resp, nil
		case "error":
			e := parseError(data)
			if e.Type == "error" {
				e.Type = "" // the type of the event, not of the error
			}
			return nil, e
		default:
			if !known(typ) {
				extensions = append(extensions, extension{typ, data})
			}
		}
	}
}

// known reports whether typ is an event of the protocol that needs no handling:
// what it says is repeated in the finished item or response.
func known(typ string) bool {
	switch typ {
	case "response.created", "response.queued", "response.in_progress",
		"response.output_item.added",
		"response.content_part.added", "response.content_part.done",
		"response.output_text.done", "response.output_text.annotation.added",
		"response.refusal.delta", "response.refusal.done",
		"response.function_call_arguments.delta", "response.function_call_arguments.done",
		"response.reasoning.delta", "response.reasoning.done",
		"response.reasoning_text.delta", "response.reasoning_text.done",
		"response.reasoning_summary_part.added", "response.reasoning_summary_part.done",
		"response.reasoning_summary_text.delta", "response.reasoning_summary_text.done",
		"keepalive":
		return true
	}
	return false
}

// finish checks the final response object. If it has no output of its own, the
// items that were streamed are its output.
func finish(raw json.RawMessage, streamed []doneItem, extensions []extension) (*response, error) {
	var resp response
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("openresponses: reading the response: %w", err)
	}
	switch resp.Status {
	case "completed", "": // some endpoints leave it out
	case "incomplete":
		return nil, &Error{Code: "incomplete", Message: "the model stopped early: " + cmp.Or(resp.IncompleteDetails.Reason, "no reason given")}
	default:
		e := parseError(resp.Error)
		e.Code = cmp.Or(e.Code, resp.Status)
		return nil, e
	}
	if len(resp.Error) > 0 && string(resp.Error) != "null" {
		return nil, parseError(resp.Error)
	}
	if len(resp.Output) == 0 {
		slices.SortStableFunc(streamed, func(a, b doneItem) int { return cmp.Compare(a.index, b.index) })
		for _, it := range streamed {
			resp.Output = append(resp.Output, it.raw)
		}
	}
	if resp.Output == nil {
		resp.Output = []json.RawMessage{}
	}
	resp.extensions = extensions
	return &resp, nil
}

// eventReader reads server-sent events.
type eventReader struct{ r *bufio.Reader }

func newEventReader(r io.Reader) *eventReader { return &eventReader{bufio.NewReaderSize(r, 32<<10)} }

// next returns the next event that has data. An event cut off by the end of the
// stream is dropped, as the format asks, and next returns io.EOF.
func (e *eventReader) next() (name string, data []byte, err error) {
	has := false
	for {
		line, err := e.r.ReadBytes('\n')
		if err != nil {
			return "", nil, err
		}
		line = bytes.TrimSuffix(line[:len(line)-1], []byte("\r"))
		if len(line) == 0 {
			if has {
				return name, data, nil
			}
			name = ""
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(field) { // a comment has an empty field name
		case "event":
			name = string(value)
		case "data":
			if has {
				data = append(data, '\n')
			}
			data, has = append(data, value...), true
		}
	}
}

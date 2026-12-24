// Package openresponsestest is a scripted Open Responses endpoint for tests. It
// stands in for a model: a script decides each reply from the request alone, so
// a runner that was killed and makes the same request again gets the same
// reply, down to the ids.
//
// It is stricter than it has to be. A request that a real endpoint would
// refuse, or one that shows a conversation was rebuilt wrongly, gets status 400
// and is kept in Server.Problems.
//
//	srv := openresponsestest.New(openresponsestest.Rounds(
//		openresponsestest.Reply{Calls: []openresponsestest.Call{{Name: "pay", Arguments: `{"amount":42}`}}},
//		openresponsestest.Reply{Text: "Paid."},
//	))
//	hs := httptest.NewServer(srv)
//
// Use hs.URL as the runtime's BaseURL.
package openresponsestest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
)

// Script decides what the model replies. It must depend on nothing but the
// request, and may be called concurrently.
type Script func(Request) Reply

// Request is one model call.
type Request struct {
	Model string
	// Input is the conversation, as it was sent.
	Input []json.RawMessage
	// Tools is the names of the function tools, in order.
	Tools  []string
	Header http.Header
	// Body is the whole request.
	Body json.RawMessage

	items []item
}

type item struct {
	Type             string          `json:"type"`
	ID               string          `json:"id"`
	Role             string          `json:"role"`
	Content          json.RawMessage `json:"content"`
	CallID           string          `json:"call_id"`
	Output           string          `json:"output"`
	EncryptedContent string          `json:"encrypted_content"`
}

func (it item) text() string {
	var parts []struct{ Text string }
	_ = json.Unmarshal(it.Content, &parts) // checked when the request came in
	var b strings.Builder
	for _, p := range parts {
		b.WriteString(p.Text)
	}
	return b.String()
}

// User returns the text of the last message from the user.
func (r Request) User() string {
	if i := r.lastUser(); i >= 0 {
		return r.items[i].text()
	}
	return ""
}

func (r Request) lastUser() int {
	for i, it := range slices.Backward(r.items) {
		if it.Type == "message" && it.Role == "user" {
			return i
		}
	}
	return -1
}

// Round says how many times the model has already replied since the last message
// from the user. Steered input is such a message, so it starts again at 0.
func (r Request) Round() int {
	n, model := 0, false
	for _, it := range r.items[r.lastUser()+1:] {
		output := it.Type == "function_call_output"
		if !output && !model {
			n++
		}
		model = !output
	}
	return n
}

// Outputs returns the outputs of the tool calls since the last message from the
// user, in order.
func (r Request) Outputs() []string {
	var out []string
	for _, it := range r.items[r.lastUser()+1:] {
		if it.Type == "function_call_output" {
			out = append(out, it.Output)
		}
	}
	return out
}

// Transcript is the conversation in short, one line per item, for comparing.
func (r Request) Transcript() []string {
	var out []string
	for _, it := range r.items {
		switch it.Type {
		case "message":
			out = append(out, it.Role+": "+it.text())
		case "function_call_output":
			out = append(out, "output: "+it.Output)
		default:
			out = append(out, it.Type)
		}
	}
	return out
}

// Reply is what the model answers. The items come in the order of the fields.
type Reply struct {
	// Reasoning is the summary of a reasoning item with encrypted content.
	Reasoning string
	// Items are added as they are. They need an id of their own if any.
	Items []json.RawMessage
	Text  string
	Calls []Call

	// Events are stream events sent before the items.
	Events []json.RawMessage
	// Bare leaves the output out of the final response, as some endpoints do.
	Bare bool
	// Cut closes the connection in the middle of the stream.
	Cut bool
	// Status, if it is set, refuses the request with it, and with Text as the
	// message.
	Status int
	// Fail ends the stream with response.failed and this message.
	Fail string
	// Incomplete ends the stream with response.incomplete and this reason.
	Incomplete string
}

// Call is a tool call.
type Call struct {
	Name string
	// Arguments is sent as it is. The default is {}.
	Arguments string
	// ID is the call_id. The default is derived from the request.
	ID string
}

// Rounds replies with one of the given replies after the other, by
// Request.Round.
func Rounds(replies ...Reply) Script {
	return func(r Request) Reply {
		n := r.Round()
		if n >= len(replies) {
			return Reply{Status: http.StatusTeapot, Text: fmt.Sprintf("the script has no reply for round %d", n)}
		}
		return replies[n]
	}
}

// Server is the endpoint. It serves POST /responses, and POST /ran for Report.
type Server struct {
	script Script

	mu       sync.Mutex
	requests []Request
	problems []string
	ran      map[string]map[string]int
}

// New builds an endpoint. Serve it with httptest.NewServer.
func New(script Script) *Server {
	return &Server{script: script, ran: make(map[string]map[string]int)}
}

// Requests returns the model calls it was sent so far, without the ones it
// refused as wrong.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// Problems says what was wrong with the requests it refused by itself. A test
// should check that there are none.
func (s *Server) Problems() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.problems)
}

// Ran returns how often each key was reported for a tool with Report. It counts
// outside the runner, so it survives one that is killed.
func (s *Server) Ran(tool string) map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.ran[tool])
}

type report struct{ Tool, Key string }

// Report tells the endpoint at baseURL that a tool ran. Call it from the tool,
// with Call.IdempotencyKey as the key.
func Report(ctx context.Context, baseURL, tool, key string) error {
	body, err := json.Marshal(report{tool, key})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(baseURL, "/")+"/ran", bytes.NewReader(body))
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		return fmt.Errorf("reporting a tool: status %d", res.StatusCode)
	}
	return nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "use POST")
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return // the client is gone
	}
	switch {
	case strings.HasSuffix(r.URL.Path, "/ran"):
		var v report
		if err := json.Unmarshal(body, &v); err != nil || v.Tool == "" {
			writeError(w, http.StatusBadRequest, "not a report")
			return
		}
		s.mu.Lock()
		if s.ran[v.Tool] == nil {
			s.ran[v.Tool] = make(map[string]int)
		}
		s.ran[v.Tool][v.Key]++
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case strings.HasSuffix(r.URL.Path, "/responses"):
		req, err := parse(body)
		if err != nil {
			s.mu.Lock()
			s.problems = append(s.problems, err.Error())
			s.mu.Unlock()
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		req.Header = r.Header.Clone()
		s.mu.Lock()
		s.requests = append(s.requests, req)
		s.mu.Unlock()
		s.script(req).write(w, req)
	default:
		writeError(w, http.StatusNotFound, "no such path")
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
		"type": "invalid_request_error", "code": nil, "param": nil, "message": msg,
	}})
}

// parse reads a request and checks what an endpoint would.
func parse(body []byte) (Request, error) {
	var v struct {
		Model  string
		Input  []json.RawMessage
		Tools  []struct{ Type, Name string }
		Stream bool
		Store  *bool
	}
	if err := json.Unmarshal(body, &v); err != nil {
		return Request{}, fmt.Errorf("the request can't be read: %w", err)
	}
	switch {
	case v.Model == "":
		return Request{}, fmt.Errorf("the request has no model")
	case !v.Stream:
		return Request{}, fmt.Errorf("stream is not true")
	case v.Store == nil || *v.Store:
		return Request{}, fmt.Errorf("store is not false")
	case len(v.Input) == 0:
		return Request{}, fmt.Errorf("the input is empty")
	}
	req := Request{Model: v.Model, Input: v.Input, Body: body}
	for _, t := range v.Tools {
		if t.Type == "function" {
			req.Tools = append(req.Tools, t.Name)
		}
	}
	ids, calls := make(map[string]bool), make(map[string]bool) // calls: whether it has its output
	for i, raw := range v.Input {
		var it item
		if err := json.Unmarshal(raw, &it); err != nil {
			return Request{}, fmt.Errorf("input item %d can't be read: %w", i, err)
		}
		if it.ID != "" && ids[it.ID] {
			return Request{}, fmt.Errorf("input item %d repeats the id %q", i, it.ID)
		}
		ids[it.ID] = true
		done, called := calls[it.CallID]
		switch it.Type {
		case "message":
			var parts []struct{ Type string }
			if err := json.Unmarshal(it.Content, &parts); err != nil {
				return Request{}, fmt.Errorf("the content of input item %d can't be read: %w", i, err)
			}
			for _, p := range parts {
				if (it.Role == "assistant") != (p.Type == "output_text" || p.Type == "refusal") {
					return Request{}, fmt.Errorf("input item %d from the %s has content of type %q", i, it.Role, p.Type)
				}
			}
			for id, done := range calls {
				if !done {
					return Request{}, fmt.Errorf("a message follows call %q, which has no output", id)
				}
			}
		case "function_call":
			if called {
				return Request{}, fmt.Errorf("input item %d repeats call %q", i, it.CallID)
			}
			calls[it.CallID] = false
		case "function_call_output":
			if !called {
				return Request{}, fmt.Errorf("input item %d is the output of call %q, which isn't there", i, it.CallID)
			}
			if done {
				return Request{}, fmt.Errorf("input item %d is a second output of call %q", i, it.CallID)
			}
			calls[it.CallID] = true
		case "reasoning":
			if it.EncryptedContent != encrypted(it.ID) {
				return Request{}, fmt.Errorf("input item %d has lost its encrypted content", i)
			}
		case "":
			return Request{}, fmt.Errorf("input item %d has no type", i)
		}
		req.items = append(req.items, it)
	}
	for id, done := range calls {
		if !done {
			return Request{}, fmt.Errorf("call %q has no output", id)
		}
	}
	return req, nil
}

func encrypted(id string) string { return "encrypted/" + id }

// hash is the same for the same conversation, however the JSON is written:
// botcore's database keeps what JSON means, but not the order of its fields.
func hash(input []json.RawMessage) string {
	var v []any
	raw, err := json.Marshal(input)
	if err == nil {
		err = json.Unmarshal(raw, &v)
	}
	if err == nil {
		raw, err = json.Marshal(v)
	}
	if err != nil {
		return "unreadable" // the request was parsed before, so this can't be
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func (r Reply) write(w http.ResponseWriter, req Request) {
	if r.Status != 0 {
		writeError(w, r.Status, r.Text)
		return
	}
	h := hash(req.Input)
	items := r.output(h)

	w.Header().Set("Content-Type", "text/event-stream")
	seq := 0
	send := func(typ string, fields map[string]any) {
		fields["type"], fields["sequence_number"] = typ, seq
		seq++
		raw, err := json.Marshal(fields)
		if err != nil {
			panic(http.ErrAbortHandler) // a script gave an item that is no JSON
		}
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", typ, raw)
	}
	response := func(status string) map[string]any {
		return map[string]any{"id": "resp_" + h, "object": "response", "model": req.Model, "status": status, "output": []any{}}
	}
	send("response.created", map[string]any{"response": response("in_progress")})
	for _, e := range r.Events {
		fmt.Fprintf(w, "data: %s\n\n", e)
	}
	for i, it := range items {
		send("response.output_item.added", map[string]any{"output_index": i, "item": it})
		var v item
		_ = json.Unmarshal(it, &v) // an unusual item from the script just has no text
		if v.Type == "message" {
			for _, chunk := range strings.SplitAfter(v.text(), " ") {
				send("response.output_text.delta", map[string]any{"output_index": i, "content_index": 0, "item_id": v.ID, "delta": chunk})
			}
		}
		if r.Cut {
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		}
		send("response.output_item.done", map[string]any{"output_index": i, "item": it})
	}
	if r.Cut {
		panic(http.ErrAbortHandler)
	}
	switch {
	case r.Fail != "":
		v := response("failed")
		v["error"] = map[string]string{"code": "server_error", "message": r.Fail}
		send("response.failed", map[string]any{"response": v})
	case r.Incomplete != "":
		v := response("incomplete")
		v["output"], v["incomplete_details"] = items, map[string]string{"reason": r.Incomplete}
		send("response.incomplete", map[string]any{"response": v})
	default:
		v := response("completed")
		if !r.Bare {
			v["output"] = items
		}
		v["usage"] = map[string]int{"input_tokens": len(req.Input), "output_tokens": len(items), "total_tokens": len(req.Input) + len(items)}
		send("response.completed", map[string]any{"response": v})
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
}

func (r Reply) output(h string) []json.RawMessage {
	var out []json.RawMessage
	add := func(v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		out = append(out, raw)
	}
	if r.Reasoning != "" {
		id := "rs_" + h
		add(map[string]any{
			"type": "reasoning", "id": id, "encrypted_content": encrypted(id),
			"summary": []any{map[string]string{"type": "summary_text", "text": r.Reasoning}},
		})
	}
	out = append(out, r.Items...)
	if r.Text != "" {
		add(map[string]any{
			"type": "message", "id": "msg_" + h, "role": "assistant", "status": "completed",
			"content": []any{map[string]any{"type": "output_text", "text": r.Text, "annotations": []any{}}},
		})
	}
	for i, c := range r.Calls {
		if c.ID == "" {
			c.ID = fmt.Sprintf("call_%s_%d", h, i)
		}
		if c.Arguments == "" {
			c.Arguments = "{}"
		}
		add(map[string]any{
			"type": "function_call", "id": fmt.Sprintf("fc_%s_%d", h, i), "status": "completed",
			"call_id": c.ID, "name": c.Name, "arguments": c.Arguments,
		})
	}
	return out
}

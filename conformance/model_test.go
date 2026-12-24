package conformance

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
)

// model is a scripted Open Responses endpoint. Its replies depend on nothing
// but the request, down to the ids, so a runner that was killed and asks again
// gets the same reply. The ids are made from the conversation: if two runners
// send different ones, what is stored differs too.
//
// It refuses a request that shows a conversation was rebuilt wrongly.
type model struct {
	w     *world
	reply func(prompt) reply

	mu   sync.Mutex
	last prompt
}

// prompt is one model call.
type prompt struct {
	items []modelItem
	hash  string
}

type modelItem struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
	CallID    string          `json:"call_id"`
	Output    string          `json:"output"`
	Encrypted string          `json:"encrypted_content"`
}

func (it modelItem) text() string {
	var parts []struct{ Text string }
	_ = json.Unmarshal(it.Content, &parts) // checked when the request came in
	var b strings.Builder
	for _, p := range parts {
		b.WriteString(p.Text)
	}
	return b.String()
}

// reply is what the model answers: items in the order of the fields.
type reply struct {
	reasoning, text string
	calls           []modelCall
	raw             func(http.ResponseWriter) // if set, answers instead
}

type modelCall struct{ id, name, arguments string }

func (p prompt) lastUser() int {
	for i, it := range slices.Backward(p.items) {
		if it.Type == "message" && it.Role == "user" {
			return i
		}
	}
	return -1
}

// user is the last message from the user.
func (p prompt) user() string {
	if i := p.lastUser(); i >= 0 {
		return p.items[i].text()
	}
	return ""
}

// answered says whether the model has replied since that message.
func (p prompt) answered() bool { return p.lastUser() < len(p.items)-1 }

// transcript is the conversation in short.
func (p prompt) transcript() string {
	var out []string
	for _, it := range p.items {
		switch it.Type {
		case "message":
			out = append(out, it.Role+": "+it.text())
		case "function_call_output":
			out = append(out, "output: "+it.Output)
		default:
			out = append(out, it.Type)
		}
	}
	return strings.Join(out, " | ")
}

func (m *model) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return
	}
	p, err := readPrompt(body)
	if err != nil {
		m.w.complain("the endpoint refused a request: %v\n%s", err, body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(encode(map[string]any{"error": map[string]any{"type": "invalid_request_error", "message": err.Error()}}))
		return
	}
	m.mu.Lock()
	m.last = p
	m.mu.Unlock()
	r := m.reply(p)
	if r.raw != nil {
		r.raw(w)
		return
	}
	r.write(w, p)
}

func readPrompt(body []byte) (prompt, error) {
	var v struct {
		Model  string            `json:"model"`
		Input  []json.RawMessage `json:"input"`
		Stream bool              `json:"stream"`
		Store  *bool             `json:"store"`
	}
	if err := json.Unmarshal(body, &v); err != nil {
		return prompt{}, err
	}
	if v.Model != "scripted" || !v.Stream || v.Store == nil || *v.Store || len(v.Input) == 0 {
		return prompt{}, fmt.Errorf("the request needs the model \"scripted\", stream true, store false and an input")
	}
	var p prompt
	open := map[string]bool{} // calls without an output
	for i, raw := range v.Input {
		var it modelItem
		if err := json.Unmarshal(raw, &it); err != nil {
			return prompt{}, fmt.Errorf("input item %d: %w", i, err)
		}
		switch it.Type {
		case "message":
			var parts []struct{ Type string }
			if err := json.Unmarshal(it.Content, &parts); err != nil {
				return prompt{}, fmt.Errorf("the content of input item %d: %w", i, err)
			}
			for _, part := range parts {
				if (it.Role == "assistant") != (part.Type == "output_text" || part.Type == "refusal") {
					return prompt{}, fmt.Errorf("input item %d from the %s has content of type %q", i, it.Role, part.Type)
				}
			}
			if it.Role == "user" && len(open) > 0 {
				return prompt{}, fmt.Errorf("a message follows calls without an output: %v", open)
			}
		case "function_call":
			open[it.CallID] = true
		case "function_call_output":
			if !open[it.CallID] {
				return prompt{}, fmt.Errorf("input item %d is an output for %q, which isn't open", i, it.CallID)
			}
			delete(open, it.CallID)
		case "reasoning":
			if it.Encrypted != "encrypted/"+it.ID {
				return prompt{}, fmt.Errorf("input item %d has lost its encrypted content", i)
			}
		case "acme:note": // an item of the endpoint's own
		default:
			return prompt{}, fmt.Errorf("input item %d has type %q", i, it.Type)
		}
		p.items = append(p.items, it)
	}
	if len(open) > 0 {
		return prompt{}, fmt.Errorf("calls without an output: %v", open)
	}
	// What the JSON means counts, not how it is written.
	input, err := parse(encode(v.Input))
	if err != nil {
		return prompt{}, err
	}
	sum := sha256.Sum256(encode(numbers(input)))
	p.hash = hex.EncodeToString(sum[:6])
	return p, nil
}

// numbers writes the numbers in a JSON value as records have them: 1.50 and 1.5
// are the same.
func numbers(v any) any {
	switch v := v.(type) {
	case json.Number:
		return json.RawMessage(number(v.String()))
	case []any:
		for i := range v {
			v[i] = numbers(v[i])
		}
	case map[string]any:
		for k := range v {
			v[k] = numbers(v[k])
		}
	}
	return v
}

func (r reply) write(w http.ResponseWriter, p prompt) {
	var items []map[string]any
	if r.reasoning != "" {
		id := "rs_" + p.hash
		items = append(items, map[string]any{"type": "reasoning", "id": id, "encrypted_content": "encrypted/" + id,
			"summary": []any{map[string]string{"type": "summary_text", "text": r.reasoning}}})
	}
	if r.text != "" {
		items = append(items, map[string]any{"type": "message", "id": "msg_" + p.hash, "role": "assistant", "status": "completed",
			"content": []any{map[string]any{"type": "output_text", "text": r.text, "annotations": []any{}}}})
	}
	for i, c := range r.calls {
		items = append(items, map[string]any{"type": "function_call", "id": fmt.Sprintf("fc_%s_%d", p.hash, i), "status": "completed",
			"call_id": c.id, "name": c.name, "arguments": c.arguments})
	}

	w.Header().Set("Content-Type", "text/event-stream")
	seq := 0
	send := func(typ string, fields map[string]any) {
		fields["type"], fields["sequence_number"] = typ, seq
		seq++
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", typ, encode(fields))
	}
	response := map[string]any{"id": "resp_" + p.hash, "object": "response", "model": "scripted", "status": "in_progress", "output": []any{}}
	send("response.created", map[string]any{"response": response})
	for i, it := range items {
		send("response.output_item.added", map[string]any{"output_index": i, "item": it})
		if it["type"] == "message" {
			for _, piece := range strings.SplitAfter(r.text, " ") {
				send("response.output_text.delta", map[string]any{"output_index": i, "content_index": 0, "item_id": it["id"], "delta": piece})
			}
		}
		send("response.output_item.done", map[string]any{"output_index": i, "item": it})
	}
	response["status"], response["output"] = "completed", items
	response["usage"] = map[string]int{"input_tokens": len(p.items), "output_tokens": len(items), "total_tokens": len(p.items) + len(items)}
	send("response.completed", map[string]any{"response": response})
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
}

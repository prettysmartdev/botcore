package fakeaw

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

// journal is a small service that checks all that the protocol says of a
// request, with code of its own: it hashes the bytes that it gets, and never
// writes them anew. It forgets nothing of a run, but can be told to.
type journal struct {
	t   *testing.T
	url string

	mu      sync.Mutex
	calls   map[string]*recorded
	order   int
	known   map[string]conversation // by their chain
	values  map[string]bool         // the hashes of each system and tools
	history []byte
	log     []string // each request in short: what, key and answer
	bodies  map[string][]byte
	// answer, if set, can take the place of the service. It returns 0 if not.
	answer func(path, key string) (int, string)
}

type conversation []json.RawMessage

type recorded struct {
	asked  map[string]bool // the conversations, or the input of a tool call
	effect string
	began  int
	stored int
	output []byte
	answer string // the conversation that the output answers
	lost   bool   // answered with unknown
}

func startJournal(t *testing.T) *journal {
	j := &journal{t: t, calls: map[string]*recorded{}, bodies: map[string][]byte{}}
	j.forget()
	s := httptest.NewServer(j)
	t.Cleanup(s.Close)
	j.url = s.URL
	return j
}

// forget drops what the service may drop at any time.
func (j *journal) forget() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.known, j.values = map[string]conversation{strings.Repeat("0", 64): {}}, map[string]bool{}
}

func (j *journal) did() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.log)
}

func sum(b []byte) []byte { h := sha256.Sum256(b); return h[:] }

func (j *journal) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return // the client went away
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer "+testToken || r.Header.Get("Accept") != "application/json" {
		j.t.Errorf("%s has the headers %v", r.URL.Path, r.Header)
	}
	var in struct {
		Kind, Key string
		Name      *string
		Effect    *string
		Input     json.RawMessage
		Hash      string `json:"input_sha256"`
		Messages  string `json:"messages_sha256"`
		Output    json.RawMessage
	}
	if r.Method == "POST" {
		if err := json.Unmarshal(body, &in); err != nil || r.Header.Get("Content-Type") != "application/json" {
			j.t.Errorf("%s got %s", r.URL.Path, body)
		}
	}
	status, answer := 0, ""
	if j.answer != nil {
		status, answer = j.answer(r.URL.Path, in.Key)
	}
	what := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	if status == 0 {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/history":
			status, answer = 200, string(j.history)
		case "POST /v1/calls/begin":
			j.bodies[in.Key] = body
			if got := hex.EncodeToString(sum(in.Input)); got != in.Hash {
				j.t.Errorf("the input of %s has the hash %s, not %s", in.Key, got, in.Hash)
			}
			if in.Kind == "model" {
				if in.Effect != nil {
					j.t.Errorf("%s has an effect", in.Key)
				}
				status, answer = j.beginModel(in.Key, in.Input)
			} else {
				status, answer = j.beginTool(in.Key, *in.Name, *in.Effect, in.Input)
			}
		case "POST /v1/calls/end":
			status, answer = j.end(in.Key, in.Kind, in.Messages, in.Output)
		default:
			j.t.Errorf("a request for %s %s", r.Method, r.URL.Path)
		}
	}
	said := fmt.Sprint(status)
	var a struct{ Action string }
	if what == "begin" && status == 200 && json.Unmarshal([]byte(answer), &a) == nil {
		said = a.Action
	}
	j.log = append(j.log, strings.TrimSpace(what+" "+in.Key)+" "+said)
	w.WriteHeader(status)
	_, _ = io.WriteString(w, answer)
}

func action(name string) (int, string) { return 200, `{"action":"` + name + `","more":1}` }
func refusal(status int, format string, args ...any) (int, string) {
	b, _ := json.Marshal(map[string]string{"error": fmt.Sprintf(format, args...)})
	return status, string(b)
}

// check hashes messages, one after another, and returns the chain.
func check(t *testing.T, from string, messages []json.RawMessage) string {
	c, err := hex.DecodeString(from)
	if err != nil || len(c) != 32 {
		t.Fatalf("the chain %q", from)
	}
	for _, m := range messages {
		c = sum(append(slices.Clone(c), sum(m)...))
	}
	return hex.EncodeToString(c)
}

func (j *journal) beginModel(key string, input []byte) (int, string) {
	var in struct {
		System     json.RawMessage
		SystemHash string `json:"system_sha256"`
		Tools      json.RawMessage
		ToolsHash  string `json:"tools_sha256"`
		Messages   struct {
			Base *struct {
				Count  int
				Sha256 string
			}
			New    []json.RawMessage
			Sha256 string
		}
		Params, Meta [][2]string
	}
	d := json.NewDecoder(bytes.NewReader(input))
	d.DisallowUnknownFields()
	if err := d.Decode(&in); err != nil {
		return refusal(400, "%s: %v", key, err)
	}
	missing := false
	for hashed, value := range map[string]json.RawMessage{in.SystemHash: in.System, in.ToolsHash: in.Tools} {
		if value != nil {
			if hex.EncodeToString(sum(value)) != hashed {
				return refusal(400, "%s has a system or tools of another hash", key)
			}
			continue
		}
		missing = missing || !j.values[hashed]
	}
	from, base := strings.Repeat("0", 64), conversation{}
	if b := in.Messages.Base; b != nil {
		var ok bool
		base, ok = j.known[b.Sha256]
		missing, from = missing || !ok || len(base) != b.Count, b.Sha256
	}
	if missing {
		return action("whole")
	}
	if got := check(j.t, from, in.Messages.New); got != in.Messages.Sha256 {
		return refusal(400, "%s comes to another conversation", key)
	}
	for _, m := range in.Messages.New {
		if status, answer := j.references(key, m); status != 0 {
			return status, answer
		}
	}
	c := j.calls[key]
	if c != nil && c.output != nil && c.answer != in.Messages.Sha256 {
		return refusal(409, "the conversation of call %s differs", key)
	}
	j.values[in.SystemHash], j.values[in.ToolsHash] = true, true
	all := slices.Clone(base)
	for _, m := range in.Messages.New {
		all = append(all, m)
		from = check(j.t, from, []json.RawMessage{m})
		j.known[from] = slices.Clone(all)
	}
	if c == nil {
		c = &recorded{asked: map[string]bool{}}
		j.calls[key] = c
	}
	c.asked[in.Messages.Sha256] = true
	if c.output != nil {
		return 200, `{"action":"replay","output":` + string(c.output) + `}`
	}
	return action("run")
}

// references checks the results that a message names.
func (j *journal) references(key string, message []byte) (int, string) {
	var m struct{ Parts []map[string]json.RawMessage }
	if err := json.Unmarshal(message, &m); err != nil {
		return refusal(400, "%s: %v", key, err)
	}
	for _, p := range m.Parts {
		raw, ok := p["stored"]
		if !ok {
			continue
		}
		var stored, id string
		_, _ = json.Unmarshal(raw, &stored), json.Unmarshal(p["call-id"], &id)
		if c := j.calls[stored]; c == nil || c.output == nil || !strings.HasPrefix(stored, id) {
			return refusal(409, "%s names the result %s", key, stored)
		}
	}
	return 0, ""
}

func (j *journal) beginTool(key, name, effect string, input []byte) (int, string) {
	c := j.calls[key]
	switch {
	case c == nil:
		j.order++
		j.calls[key] = &recorded{asked: map[string]bool{string(input): true}, effect: effect, began: j.order}
		return action("run")
	case !c.asked[string(input)]:
		return refusal(409, "the call %s of %s differs", key, name)
	case c.output != nil:
		return 200, `{"action":"replay","output":` + string(c.output) + `}`
	case !c.lost && (c.effect == "pure" || c.effect == "idempotent" && !j.storedAfter(c.began)):
		return action("run")
	}
	c.lost = true
	return action("unknown")
}

func (j *journal) storedAfter(began int) bool {
	for _, c := range j.calls {
		if c.stored > began {
			return true
		}
	}
	return false
}

func (j *journal) end(key, kind, messages string, output []byte) (int, string) {
	c := j.calls[key]
	switch {
	case c == nil, c.lost, kind == "model" && !c.asked[messages], (kind == "model") != (messages != ""):
		return refusal(409, "nobody asked for %s", key)
	case c.output != nil && (string(c.output) != string(output) || c.answer != messages):
		return refusal(409, "%s has another output", key)
	case c.output == nil:
		c.output, c.answer = output, messages
		if kind == "tool" {
			j.order++
			c.stored = j.order
		}
	}
	return 204, ""
}

const testToken = "run-token-1"

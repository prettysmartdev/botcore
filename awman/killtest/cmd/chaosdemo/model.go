//go:build unix

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
)

// The job with the journal has the agent aw, which asks a model what to do next.
// This is that model: a few lines that answer as a server of OpenAI's Chat
// Completions does, and always in the same way. It is a part of the ledger's
// process, so that the guests need only the one port. No other model is called.

// actLine begins a line of the prompt that names an action.
const actLine = "act "

// modelPrompt is what the user of the thread writes.
func modelPrompt(name string, acts []string) string {
	lines := []string{"Do these actions of " + name + " one after the other, and none twice:"}
	for _, act := range acts {
		lines = append(lines, actLine+act)
	}
	return strings.Join(lines, "\n")
}

type message struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// text is what a message says. Its content is a string or a list of parts.
func (m message) text() string {
	var s string
	if json.Unmarshal(m.Content, &s) == nil {
		return s
	}
	var parts []struct{ Text string }
	_ = json.Unmarshal(m.Content, &parts)
	for _, p := range parts {
		s += p.Text
	}
	return s
}

// What the model puts into a shell command: the names of the demo's actions, and
// the address by which it was asked.
var (
	actForm  = regexp.MustCompile(`^[a-z0-9-]+/[0-9]+$`)
	hostForm = regexp.MustCompile(`^[A-Za-z0-9.-]+(:[0-9]+)?$`)
)

// next is the model's whole mind: the actions of the last prompt in their order,
// one for each answer. It takes a result for what it is told, also that a call was
// cut off, and goes on with the next action. It never asks for one again, because
// nobody knows whether that one has happened. Without an action, it is done.
func next(messages []message) (act string) {
	var acts []string
	results := 0
	for _, m := range messages {
		switch m.Role {
		case "user":
			acts, results = nil, 0
			for line := range strings.Lines(m.text()) {
				if act, ok := strings.CutPrefix(strings.TrimSpace(line), actLine); ok && actForm.MatchString(act) {
					acts = append(acts, act)
				}
			}
		case "tool":
			results++
		}
	}
	if results < len(acts) {
		return acts[results]
	}
	return ""
}

// shellAct is the command of one action. It is one request to the ledger, which is
// never tried again.
func shellAct(act, ledger string) string {
	return fmt.Sprintf("echo 'act %s'; wget -q -T 300 -O /dev/null --post-data 'id=%s' http://%s/act || exit 1; echo done > %s.txt",
		act, act, ledger, strings.ReplaceAll(act, "/", "-"))
}

// answer is the model's server: POST /v1/chat/completions, with the answer as a
// stream of events.
func answer(w http.ResponseWriter, r *http.Request) {
	var asked struct {
		Messages []message `json:"messages"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20)).Decode(&asked); err != nil {
		http.Error(w, "the request can't be read: "+err.Error(), http.StatusBadRequest)
		return
	}
	if !hostForm.MatchString(r.Host) || !slices.ContainsFunc(asked.Messages, func(m message) bool { return m.Role == "user" }) {
		http.Error(w, "the request has no prompt", http.StatusBadRequest)
		return
	}
	delta, reason := map[string]any{"role": "assistant", "content": "All actions are through."}, "stop"
	if act := next(asked.Messages); act != "" {
		arguments, _ := json.Marshal(map[string]string{"command": shellAct(act, r.Host)})
		// The action's name is the call's id, so the thread's log tells which call was which action.
		delta, reason = map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{"index": 0, "id": act, "type": "function",
			"function": map[string]any{"name": "shell", "arguments": string(arguments)}}}}, "tool_calls"
	}
	w.Header().Set("Content-Type", "text/event-stream")
	event := func(delta any, reason any) {
		b, _ := json.Marshal(map[string]any{"id": "chaos-demo", "object": "chat.completion.chunk", "model": modelName,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": reason}}})
		fmt.Fprintf(w, "data: %s\n\n", b)
	}
	event(delta, nil)
	event(map[string]any{}, reason)
	fmt.Fprint(w, "data: [DONE]\n\n")
}

const modelName = "chaos-demo-script"

// awManifest is the manifest of aw for the job with the journal. The journal is the
// runner, at a port of the guest's host, and the model is this file, at the ledger's.
//
// Each component has its checksum, those of the release aw 0.3.0. With that, aw takes
// it from the image of the guests. Without it, aw asks the registry at each start,
// and the guests of the demo reach none.
func awManifest(host string, ledger, journal int) string {
	return fmt.Sprintf(`[aw]
manifest = 1

# The first hook, so that no other one changes a call after it.
[[hook]]
name = "journal"
source = "aw:journal@0.3.0"
sha256 = "d035142c681b419abbc561beff58258a9938daa0c756d3a0f0271fecc6d5a695"
config = { url = "http://%[1]s:%[3]d", plain_http_host = "%[1]s:%[3]d", token = { env = "AW_JOURNAL_TOKEN" }, history = true }
permissions = { http = ["%[1]s:%[3]d"], schemes = ["http"] }

[[hook]]
name = "model"
source = "aw:model-openai@0.3.0"
sha256 = "e3070d1636bfcabf802d88adb79afc33b37f8372550a64b6f47f8224bd885492"
config = { model = "%[4]s", base_url = "http://%[1]s:%[2]d/v1" }
permissions = { http = ["%[1]s:%[2]d"], schemes = ["http"] }

[[hook]]
name = "shell"
source = "aw:tools-shell@0.3.0"
sha256 = "97c1edc4cd73ef8d756ec257539216d4bcaf4e225ad827b5c6b63fcd85ca0ec8"
permissions = { process = ["sh"], env = ["PATH", "HOME"], fs = [{ host = "{cwd}", mode = "rw" }, { host = "{add-dir}", mode = "rw" }] }
limits = { call_timeout_ms = 310000 }
`, host, ledger, journal, modelName)
}

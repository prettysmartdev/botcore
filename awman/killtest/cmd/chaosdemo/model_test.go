//go:build unix

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// ask asks the model as aw does, and returns the call that it answers with, or what
// it says.
func ask(t *testing.T, url string, messages []map[string]any) (id, command, text string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"model": modelName, "stream": true, "messages": messages})
	res, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var all strings.Builder
	if _, err := io.Copy(&all, res.Body); err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK || !strings.HasSuffix(all.String(), "data: [DONE]\n\n") {
		t.Fatalf("the model answers %s: %s", res.Status, all.String())
	}
	for line := range strings.Lines(all.String()) {
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content   string
					ToolCalls []struct {
						ID       string
						Function struct{ Name, Arguments string }
					} `json:"tool_calls"`
				}
			}
		}
		data, _ := strings.CutPrefix(strings.TrimSpace(line), "data: ")
		if json.Unmarshal([]byte(data), &chunk) != nil {
			continue
		}
		for _, c := range chunk.Choices {
			text += c.Delta.Content
			for _, call := range c.Delta.ToolCalls {
				var in struct{ Command string }
				if err := json.Unmarshal([]byte(call.Function.Arguments), &in); err != nil || call.Function.Name != "shell" {
					t.Fatalf("the call is %+v: %v", call, err)
				}
				id, command = call.ID, in.Command
			}
		}
	}
	return id, command, text
}

// TestModel follows the model through two turns: one call for each action, in order, the
// same again if it is asked again, and none twice, also not one that was cut off.
func TestModel(t *testing.T) {
	srv := httptest.NewServer(newLedger().handler())
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	var talk []map[string]any
	for _, name := range []string{"aw-first", "aw-runner"} {
		acts := []string{name + "/1", name + "/2"}
		// Some clients send the text as a list of parts.
		talk = append(talk, map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": modelPrompt(name, acts)}}})
		for _, act := range acts {
			for range 2 {
				id, command, _ := ask(t, srv.URL, talk)
				if id != act || !strings.Contains(command, "'id="+act+"' http://"+host+"/act") {
					t.Fatalf("the model calls %q with %q, and the next action is %s", id, command, act)
				}
			}
			talk = append(talk, map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{"id": act}}},
				map[string]any{"role": "tool", "tool_call_id": act, "content": "This call was cut off before its result was stored."})
		}
		id, _, text := ask(t, srv.URL, talk)
		if id != "" || text == "" {
			t.Fatalf("after all actions the model calls %q and says %q", id, text)
		}
		talk = append(talk, map[string]any{"role": "assistant", "content": text})
	}
}

// Nothing but an action's name and an address gets into a shell command.
func TestModelTakesNoCommand(t *testing.T) {
	if act := next([]message{{Role: "user", Content: json.RawMessage(`"act x/1'; rm -r ~; '\nact ok/1"`)}}); act != "ok/1" {
		t.Errorf("the model takes %q for an action", act)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"messages":[{"role":"user","content":"act ok/1"}]}`))
	req.Host = "a;b"
	w := httptest.NewRecorder()
	answer(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("a host that is none gets %d: %s", w.Code, w.Body)
	}
}

// Each hook of the manifest has a checksum: without one, aw asks a registry at each
// start, and no guest of the demo reaches one.
func TestManifestIsPinned(t *testing.T) {
	text := awManifest(guestHost, 9000, 7071)
	hooks := strings.Split(text, "[[hook]]")[1:]
	if len(hooks) != 3 {
		t.Fatalf("the manifest has %d hooks", len(hooks))
	}
	for _, hook := range hooks {
		if strings.Contains(hook, "aw:") && !strings.Contains(hook, "sha256 = \"") {
			t.Errorf("a component has no checksum: %s", hook)
		}
	}
	// What the chart looks for.
	for _, want := range []string{guestHost + ":7071", "plain_http_host", "AW_JOURNAL_TOKEN", "history = true"} {
		if !strings.Contains(text, want) {
			t.Errorf("the manifest lacks %q", want)
		}
	}
}

package openresponses

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	ort "github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

func TestEventReader(t *testing.T) {
	in := ": hello\r\n\r\nevent: a\r\ndata: 1\r\ndata:2\r\n\r\nid: 5\nevent: lost\n\ndata\n\ndata: 3\n\ndata: cut off"
	r := newEventReader(iotest.OneByteReader(strings.NewReader(in)))
	var got []string
	for {
		name, data, err := r.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, name+"="+string(data))
	}
	if want := []string{"a=1\n2", "=", "=3"}; !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestRequestBody(t *testing.T) {
	var header http.Header
	var path string
	srv := ort.New(ort.Rounds(ort.Reply{Text: "ok"}))
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header, path = r.Header.Clone(), r.URL.String()
		srv.ServeHTTP(w, r)
	}))
	defer hs.Close()
	r, err := New(Config{
		Name: "a", BaseURL: hs.URL + "/v1/?api-version=3", Model: "m", APIKey: "secret", Instructions: "be kind",
		Header:      http.Header{"X-Org": {"acme"}},
		Tools:       []Tool{{Name: "f", Description: "does f", Effect: runtime.Pure, Func: echo}},
		HostedTools: []json.RawMessage{json.RawMessage(`{"type":"web_search"}`)},
		Extra:       map[string]any{"reasoning": map[string]string{"effort": "low"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run(t, start(t, r), "a <b>", runtimetest.Done)
	if path != "/v1/responses?api-version=3" {
		t.Errorf("path = %s", path)
	}
	if header.Get("Authorization") != "Bearer secret" || header.Get("X-Org") != "acme" {
		t.Errorf("header = %v", header)
	}
	want := `{"include":["reasoning.encrypted_content"],"input":[{"content":[{"text":"a <b>","type":"input_text"}],"role":"user","type":"message"}],` +
		`"instructions":"be kind","model":"m","reasoning":{"effort":"low"},"store":false,"stream":true,` +
		`"tools":[{"description":"does f","name":"f","parameters":{"additionalProperties":false,"properties":{},"type":"object"},"strict":false,"type":"function"},{"type":"web_search"}]}`
	if got := normal(srv.Requests()[0].Body); got != normal(json.RawMessage(want)) {
		t.Errorf("body = %s\nwant   %s", got, want)
	}
}

func TestNewRefuses(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"no name":        func(c *Config) { c.Name = "" },
		"no model":       func(c *Config) { c.Model = "" },
		"no URL":         func(c *Config) { c.BaseURL = "" },
		"other scheme":   func(c *Config) { c.BaseURL = "ftp://x" },
		"negative limit": func(c *Config) { c.MaxModelCalls = -1 },
		"stored state":   func(c *Config) { c.Extra = map[string]any{"previous_response_id": "r"} },
		"store":          func(c *Config) { c.Extra = map[string]any{"store": true} },
		"not JSON":       func(c *Config) { c.Extra = map[string]any{"x": func() {}} },
		"no effect":      func(c *Config) { c.Tools = []Tool{{Name: "f", Func: echo}} },
		"no func":        func(c *Config) { c.Tools = []Tool{{Name: "f", Effect: runtime.Pure}} },
		"same tool twice": func(c *Config) {
			f := Tool{Name: "f", Effect: runtime.Pure, Func: echo}
			c.Tools = []Tool{f, f}
		},
		"bad schema": func(c *Config) {
			c.Tools = []Tool{{Name: "f", Effect: runtime.Pure, Func: echo, Parameters: json.RawMessage(`{`)}}
		},
		"bad hosted tool": func(c *Config) { c.HostedTools = []json.RawMessage{json.RawMessage(`{`)} },
	} {
		cfg := Config{Name: "a", BaseURL: "http://localhost/v1", Model: "m"}
		change(&cfg)
		if _, err := New(cfg); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestRuntimeDeclares(t *testing.T) {
	_, r := serve(t, nil, func(c *Config) { c.Version = "7" })
	if got := r.Capabilities(); got != (runtime.Capabilities{Replay: true, Steer: true, Park: true}) {
		t.Errorf("capabilities = %+v", got)
	}
	if r.Name() != "agent" || r.Version() != "7" {
		t.Errorf("name %q, version %q", r.Name(), r.Version())
	}
}

// Every way a model call can fail fails the turn, and stores nothing of it.
func TestFailedModelCalls(t *testing.T) {
	for name, c := range map[string]struct {
		reply ort.Reply
		want  string
	}{
		"refused":    {ort.Reply{Status: 429, Text: "slow down"}, "openresponses: the model call failed with status 429 (invalid_request_error): slow down"},
		"failed":     {ort.Reply{Text: "half", Fail: "overloaded"}, "openresponses: the model call failed (server_error): overloaded"},
		"incomplete": {ort.Reply{Text: "half", Incomplete: "max_output_tokens"}, "openresponses: the model call failed (incomplete): the model stopped early: max_output_tokens"},
		"cut":        {ort.Reply{Text: "half", Cut: true}, "openresponses: reading the stream: unexpected EOF"},
		"error event": {ort.Reply{Events: []json.RawMessage{json.RawMessage(`{"type":"error","code":"rate_limit","message":"later"}`)}},
			"openresponses: the model call failed (rate_limit): later"},
		"nested error event": {ort.Reply{Events: []json.RawMessage{json.RawMessage(`{"type":"error","error":{"type":"too_many","code":null,"message":"later"}}`)}},
			"openresponses: the model call failed (too_many): later"},
		"call without id": {ort.Reply{Items: []json.RawMessage{json.RawMessage(`{"type":"function_call","name":"f"}`)}},
			"openresponses: a function_call item has no call_id or no name"},
	} {
		t.Run(name, func(t *testing.T) {
			srv, r := serve(t, ort.Rounds(c.reply), nil)
			th := start(t, r)
			if _, end := run(t, th, "go", runtimetest.Failed); end.Error != c.want {
				t.Errorf("error = %s, want %s", end.Error, c.want)
			}
			if got := own(th); got != nil {
				t.Errorf("stored %q", got)
			}
			if n := len(srv.Requests()); n != 1 {
				t.Errorf("%d requests, want no silent retry", n)
			}
		})
	}
}

// raw runs one turn against an endpoint that answers with a fixed body.
func raw(t *testing.T, contentType, body string) (*runtimetest.Thread, runtimetest.End) {
	t.Helper()
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		_, _ = io.WriteString(w, body)
	}))
	defer hs.Close()
	r, err := New(Config{Name: "a", BaseURL: hs.URL, Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	th := start(t, r)
	return th, th.Wait(th.Submit("go"))
}

func TestLiberalReading(t *testing.T) {
	message := `{"type":"message","id":"m","role":"assistant","content":[{"type":"output_text","text":"hi"}],"phase":"final"}`
	for name, c := range map[string]struct{ typ, body string }{
		"plain JSON":     {"application/json; charset=utf-8", `{"id":"r","status":"completed","output":[` + message + `]}`},
		"items streamed": {"text/event-stream", "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":" + message + "}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\",\"output\":[]}}\n\n"},
		"type in event":  {"text/event-stream", "event: response.completed\ndata: {\"response\":{\"output\":[" + message + "]}}\n\n"},
	} {
		t.Run(name, func(t *testing.T) {
			th, end := raw(t, c.typ, c.body)
			if string(end.Result) != `"hi"` {
				t.Errorf("the turn %s: %s, %s", end.Status, end.Result, end.Error)
			}
			if got := ofType(th, eventItems); len(got) != 1 || !strings.Contains(got[0], `"phase":"final"`) {
				t.Errorf("items = %s: an unknown field was lost", got)
			}
		})
	}
	for name, body := range map[string]string{
		"nothing":        "",
		"only done":      "data: [DONE]\n\n",
		"not JSON":       "data: hello\n\n",
		"no response":    "data: {\"type\":\"response.completed\"}\n\n",
		"failed, silent": "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"completed\"}}\n\n",
	} {
		if _, end := raw(t, "text/event-stream", body); end.Status != runtimetest.Failed {
			t.Errorf("%s: the turn %s", name, end.Status)
		}
	}
}

// Providers differ in what an error looks like.
func TestErrorAsText(t *testing.T) {
	const want = "openresponses: the model call failed (failed): overloaded"
	for _, e := range []string{`"overloaded"`, `{"message":"overloaded"}`, `{"error":"overloaded"}`} {
		body := `data: {"type":"response.failed","response":{"status":"failed","error":` + e + "}}\n\n"
		if _, end := raw(t, "text/event-stream", body); end.Error != want {
			t.Errorf("%s: error = %s, want %s", e, end.Error, want)
		}
	}
}

func TestExtensionsAndRefusal(t *testing.T) {
	_, r := serve(t, ort.Rounds(ort.Reply{
		Events: []json.RawMessage{json.RawMessage(`{"type":"acme:trace","n":1}`), json.RawMessage(`{"type":"response.in_progress"}`)},
		Items: []json.RawMessage{
			json.RawMessage(`{"type":"web_search_call","id":"ws","status":"completed"}`),
			json.RawMessage(`{"type":"message","id":"m","role":"assistant","content":[{"type":"refusal","refusal":"no"}]}`),
		},
	}), nil)
	th := start(t, r)
	_, end := run(t, th, "go", runtimetest.Done)
	if got := ofType(th, "x.acme:trace"); !slices.Equal(got, []string{`{"n":1,"type":"acme:trace"}`}) {
		t.Errorf("stream event = %s", got)
	}
	if got := ofType(th, "x.web_search_call"); !slices.Equal(got, []string{`{"id":"ws","status":"completed","type":"web_search_call"}`}) {
		t.Errorf("item = %s", got)
	}
	if got := ofType(th, "x.response.in_progress"); got != nil {
		t.Errorf("a known event was passed on: %s", got)
	}
	if got := ofType(th, eventMessage); !slices.Equal(got, []string{`{"refusal":"no","role":"assistant","text":""}`}) {
		t.Errorf("message = %s", got)
	}
	if string(end.Result) != `"no"` {
		t.Errorf("result = %s", end.Result)
	}
}

func TestStreamsText(t *testing.T) {
	for _, bare := range []bool{false, true} {
		_, r := serve(t, ort.Rounds(ort.Reply{Text: "one two three", Bare: bare}), nil)
		var chunks []string
		resp, err := r.request(t.Context(), messageItems([]core.Message{{Role: "user", Text: "go"}}), func(s string) { chunks = append(chunks, s) })
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"one ", "two ", "three"}; !slices.Equal(chunks, want) {
			t.Errorf("chunks = %q", chunks)
		}
		if len(resp.Output) != 1 {
			t.Errorf("output = %s", resp.Output)
		}
	}
}

func TestStall(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // or the server won't notice the client leaving
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": here\n\n")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	defer hs.Close()
	r, err := New(Config{Name: "a", BaseURL: hs.URL, Model: "m", StallTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.request(t.Context(), nil, func(string) {})
	if err == nil || err.Error() != "openresponses: the endpoint sent nothing for 50ms" {
		t.Errorf("err = %v", err)
	}
}

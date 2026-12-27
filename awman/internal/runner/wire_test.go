package runner

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// raw sends one request to the journal, as the agent of a run.
func (x *hosted) raw(run *daemontest.Run, method, path, body string) (status int, answer string) {
	x.t.Helper()
	req, err := http.NewRequest(method, "http://"+x.h.Addr().String()+path, strings.NewReader(body))
	if err != nil {
		x.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+run.Env[TokenSecret])
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		x.t.Error(err)
		return 0, ""
	}
	defer res.Body.Close()
	text, err := io.ReadAll(res.Body)
	if err != nil {
		x.t.Error(err)
	}
	return res.StatusCode, string(text)
}

// ask has a model call begin, with the conversation of messages, and returns its
// name. Like aw, the agent has asked for the conversation before the turn then.
func (x *hosted) ask(run *daemontest.Run, key string, messages ...string) (name journal.Hash, status int, answer string) {
	x.t.Helper()
	x.raw(run, "GET", "/v1/history", "")
	return x.askOnly(run, key, messages...)
}

func (x *hosted) askOnly(run *daemontest.Run, key string, messages ...string) (name journal.Hash, status int, answer string) {
	x.t.Helper()
	for _, m := range messages {
		name = journal.Chain(name, []byte(m))
	}
	empty := sha256.Sum256([]byte("[]"))
	in := fmt.Sprintf(`{"system":[],"system_sha256":"%x","messages":{"base":null,"new":[%s],"sha256":"%s"},"tools":[],"tools_sha256":"%[1]x","params":[],"meta":[]}`,
		empty, strings.Join(messages, ","), name)
	status, answer = x.raw(run, "POST", "/v1/calls/begin",
		fmt.Sprintf(`{"kind":"model","key":%q,"name":null,"effect":null,"input":%s,"input_sha256":"%x"}`, key, in, sha256.Sum256([]byte(in))))
	return name, status, answer
}

// model has a model call begin and end with output. It returns the answer to the
// end.
func (x *hosted) model(run *daemontest.Run, key, output string, messages ...string) (status int, answer string) {
	x.t.Helper()
	name, status, answer := x.ask(run, key, messages...)
	if status != http.StatusOK {
		x.t.Errorf("the begin of %s got %d, %s", key, status, answer)
	}
	return x.raw(run, "POST", "/v1/calls/end", fmt.Sprintf(`{"kind":"model","key":%q,"messages_sha256":"%s","output":%s}`, key, name, output))
}

const (
	userHi  = `{"role":"user","parts":[{"type":"text","text":"hi"}]}`
	oneCall = `[{"type":"tool-call","id":"c","name":"act","arguments":"{}"},{"type":"stop","reason":"tool-use"}]`
)

// Nobody could go on from an output that aw can't read, and it would be in the
// thread for good.
func TestAnOutputThatIsNoneIsRefused(t *testing.T) {
	x := startHosted(t, setup{})
	first := true
	x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		if !first {
			return x.aw(ctx, run)
		}
		first = false
		for i, bad := range []string{
			`"boo"`, `{}`, `[]`, `[{"type":"text-delta","text":"half"}]`,
			`["stop"]`, `[{"type":"text-delta"},{"type":"stop","reason":"end-turn"}]`, `[{"type":"stop"}]`,
			`[{"type":"tool-call","id":1,"name":"act","arguments":"{}"},{"type":"stop","reason":"tool-use"}]`,
			`[{"type":"usage","input-tokens":-1,"output-tokens":1},{"type":"stop","reason":"end-turn"}]`,
		} {
			key := fmt.Sprintf("model/%d", i+1)
			if status, answer := x.model(run, key, bad, userHi); status != http.StatusConflict || !strings.Contains(answer, "is not that of a model") {
				t.Errorf("the model's output %s got %d, %s", bad, status, answer)
			}
		}
		if status, answer := x.model(run, "model/20", oneCall, userHi); status != http.StatusNoContent {
			t.Errorf("a good answer got %d, %s", status, answer)
		}
		for i, bad := range []string{
			`"boo"`, `[]`, `{}`,
			`{"content":[],"is-error":false,"status":null}`,
			`{"call-id":1,"content":[],"is-error":false,"status":null}`,
			`{"call-id":"c","content":"x","is-error":false,"status":null}`,
			`{"call-id":"c","content":[],"is-error":"no","status":null}`,
			`{"call-id":"c","content":[],"is-error":false,"status":1}`,
			`{"call-id":"c","content":[],"is-error":false,"status":null,"ext":[["a"]]}`,
			`{"call-id":"c","content":[{"type":"text"}],"is-error":false,"status":null}`,
			`{"call-id":"c","content":[{"type":"blob","mime":"image/png","data":"?"}],"is-error":false,"status":null}`,
		} {
			key := "c"
			if i > 0 {
				key = fmt.Sprintf("c#%d", i+1)
			}
			if status, answer := x.begin(run, key, "pure", "x"); status != http.StatusOK {
				t.Errorf("the begin of %s got %d, %s", key, status, answer)
			}
			status, answer := x.raw(run, "POST", "/v1/calls/end", fmt.Sprintf(`{"kind":"tool","key":%q,"output":%s}`, key, bad))
			if status != http.StatusConflict || !strings.Contains(answer, "is not that of a tool") {
				t.Errorf("the tool's output %s got %d, %s", bad, status, answer)
			}
		}
		return nil
	})
	x.must("one")
	x.must("two")
	if got := x.lastAsked(); !strings.Contains(got, cutOff) {
		t.Errorf("the next turn was not told that the call was cut off: %s", got)
	}
}

// What a later aw adds is no reason to refuse an output.
func TestAnOutputWithSomethingNewIsTaken(t *testing.T) {
	x := startHosted(t, setup{})
	first := true
	x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		if !first {
			return x.aw(ctx, run)
		}
		first = false
		if status, answer := x.model(run, "model/1", `[{"type":"mood","is":1},`+oneCall[1:], userHi); status != http.StatusNoContent {
			t.Errorf("the model's output got %d, %s", status, answer)
		}
		if status, answer := x.begin(run, "c", "pure", "x"); status != http.StatusOK {
			t.Errorf("the begin got %d, %s", status, answer)
		}
		status, answer := x.raw(run, "POST", "/v1/calls/end", `{"kind":"tool","key":"c","output":`+
			`{"call-id":"c","content":[{"type":"text","text":"seen","bold":true},{"type":"smell"}],"is-error":false,"status":null,"took":3}}`)
		if status != http.StatusNoContent {
			t.Errorf("the tool's output got %d, %s", status, answer)
		}
		return nil
	})
	x.must("one")
	// The stand-in for aw reads its history as strictly as aw.
	if end := x.Wait(x.Submit("two")); end.Status != runtimetest.Done {
		t.Fatalf("the next turn ended as %+v", end)
	}
	if got := x.lastAsked(); !strings.Contains(got, "seen") || !strings.Contains(got, unread) {
		t.Errorf("the next turn was told %s", got)
	}
}

// Whatever a turn has stored, the next ones are given a history that aw takes.
func TestAMessageThatAwDoesNotKnowStopsNoLaterTurn(t *testing.T) {
	x := startHosted(t, setup{})
	first := true
	x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		if !first {
			return x.aw(ctx, run) // which reads its history as strictly as aw
		}
		first = false
		status, answer := x.model(run, "model/1", `[{"type":"text-delta","text":"ok"},{"type":"stop","reason":"end-turn"}]`,
			userHi, `{"role":"evil","video":1}`, `{"role":"assistant","parts":[`+strings.Join(bad[:len(bad)-1], ",")+`]}`) // no result of another turn can be named
		if status != http.StatusNoContent {
			t.Errorf("the end got %d, %s", status, answer)
		}
		return nil
	})
	x.must("one")
	for _, prompt := range []string{"two", "three"} {
		x.must(prompt)
		if got := x.lastAsked(); !strings.Contains(got, `"hi"`) || !strings.Contains(got, unread) || !strings.Contains(got, `"ok"`) {
			t.Errorf("turn %s was told %s", prompt, got)
		}
	}
}

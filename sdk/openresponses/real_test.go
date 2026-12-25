package openresponses

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// realTimeout bounds each turn. A small model without a GPU is slow.
const realTimeout = 10 * time.Minute

// realEndpoint returns the endpoint to test, or why there is none.
func realEndpoint(getenv func(string) string) (base, skip string) {
	if getenv("BOTCORE_TEST_REAL") != "1" {
		return "", "BOTCORE_TEST_REAL isn't 1; \"make test-real\" runs the tests that use a real endpoint"
	}
	if base = getenv("BOTCORE_TEST_REAL_OPENRESPONSES"); base == "" {
		return "", "BOTCORE_TEST_REAL_OPENRESPONSES names no endpoint"
	}
	return base, ""
}

// An endpoint that is named somewhere in a shell's profile isn't called, and
// paid for, with every "go test". Only the switch does that.
func TestOnlyTheSwitchCallsARealEndpoint(t *testing.T) {
	for _, tc := range []struct{ on, url, want string }{
		{"", "", ""}, {"", "http://m", ""}, {"0", "http://m", ""}, {"1", "", ""}, {"1", "http://m", "http://m"}} {
		env := map[string]string{"BOTCORE_TEST_REAL": tc.on, "BOTCORE_TEST_REAL_OPENRESPONSES": tc.url}
		if base, skip := realEndpoint(func(k string) string { return env[k] }); base != tc.want || (skip == "") != (tc.want != "") {
			t.Errorf("switch %q, endpoint %q: %q, skipped because %q; want %q", tc.on, tc.url, base, skip, tc.want)
		}
	}
}

// TestRealEndpoint runs the runtime against a real Open Responses endpoint, on
// the stand-in for botcore. ts/src/openresponses/real.test.ts does the same with
// the TypeScript SDK. It needs a model that can call tools, and is skipped
// unless these are set. The first one is the switch, which only "make test-real"
// sets, so that the others can stay in a shell without a cost:
//
//	BOTCORE_TEST_REAL                      1
//	BOTCORE_TEST_REAL_OPENRESPONSES        the endpoint without its last part, /responses
//	BOTCORE_TEST_REAL_OPENRESPONSES_MODEL  the model
//	BOTCORE_TEST_REAL_OPENRESPONSES_KEY    the key, for an endpoint that needs one
//
// With Ollama, for example, from sdk/:
//
//	ollama pull qwen3:1.7b
//	BOTCORE_TEST_REAL=1 BOTCORE_TEST_REAL_OPENRESPONSES=http://127.0.0.1:11434/v1 BOTCORE_TEST_REAL_OPENRESPONSES_MODEL=qwen3:1.7b \
//	  go test ./openresponses -run TestRealEndpoint -count=1 -v -timeout 60m
//
// A failure can also be the model's: the log has every event of the thread.
func TestRealEndpoint(t *testing.T) {
	base, skip := realEndpoint(os.Getenv)
	if skip != "" {
		t.Skip(skip)
	}
	model := os.Getenv("BOTCORE_TEST_REAL_OPENRESPONSES_MODEL")
	var lookups, payments atomic.Int32
	object := json.RawMessage(`{"type":"object","properties":{"order":{"type":"string"}},"required":["order"],"additionalProperties":false}`)
	// Each runner gets a runtime of its own, so nothing survives in memory.
	fresh := func(t *testing.T) *Runtime {
		r, err := New(Config{
			Name: "agent", BaseURL: base, Model: model, APIKey: os.Getenv("BOTCORE_TEST_REAL_OPENRESPONSES_KEY"),
			Instructions: "Use a tool when the user asks for something a tool can do. Never make up what a tool would say. Answer in one short sentence.",
			Tools: []Tool{
				{Name: "order_status", Description: "Looks up where an order is.", Parameters: object, Effect: runtime.Pure,
					Func: func(context.Context, Call) (any, error) {
						lookups.Add(1)
						return map[string]string{"city": "Tromsø", "shelf": "K-7319"}, nil
					}},
				{Name: "refund", Description: "Refunds an order.", Parameters: object, Effect: runtime.Once, Approval: true,
					Func: func(context.Context, Call) (any, error) {
						payments.Add(1)
						return "Refunded. The receipt is R-5582.", nil
					}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	begin := func(t *testing.T) *runtimetest.Thread {
		lookups.Store(0)
		payments.Store(0)
		th := start(t, fresh(t))
		t.Cleanup(func() {
			for _, e := range th.Events() {
				if e.Type != "step.text" {
					t.Logf("%s %s %s", e.StepKey, e.Type, e.Data)
				}
			}
		})
		return th
	}

	t.Run("a conversation is carried on by another runner", func(t *testing.T) {
		th := begin(t)
		first := th.Submit("The code word is heron-4417. Just say that you noted it.")
		realWait(t, th, first, runtimetest.Done)
		realStreamed(t, th, first)
		th.Kill()
		th.StartRunner(fresh(t))
		_, result := realRun(t, th, "What is the code word?")
		if !strings.Contains(result, "heron-4417") {
			t.Errorf("the model answered %q", result)
		}
	})

	t.Run("a tool is called and its result used", func(t *testing.T) {
		th := begin(t)
		turn, result := realRun(t, th, "On which shelf is order 81? Look it up.")
		if lookups.Load() == 0 || !strings.Contains(result, "7319") {
			t.Errorf("%d look-ups, and the model answered %q", lookups.Load(), result)
		}
		realStreamed(t, th, turn)
		// The call, its result and the reasoning are sent again from the log.
		th.Kill()
		th.StartRunner(fresh(t))
		_, result = realRun(t, th, "In which city was that order? You looked it up already, so don't do it again.")
		if !strings.Contains(result, "Troms") {
			t.Errorf("the model answered %q", result)
		}
	})

	t.Run("a tool waits for an approval", func(t *testing.T) {
		th := begin(t)
		turn := th.Submit("Refund order 81.")
		realUntil(t, th, turn, "question")
		q := th.Question(turn)
		th.WaitReleased()
		if payments.Load() != 0 {
			t.Error("the refund was made before it was approved")
		}
		th.Answer(turn, q.Key, map[string]any{"approve": true})
		result := realWait(t, th, turn, runtimetest.Done)
		if payments.Load() != 1 || !strings.Contains(result, "5582") {
			t.Errorf("%d refunds, and the model answered %q", payments.Load(), result)
		}

		turn = th.Submit("Now refund order 82.")
		realUntil(t, th, turn, "question")
		th.Answer(turn, th.Question(turn).Key, map[string]any{"approve": false, "reason": "it was never paid"})
		realWait(t, th, turn, runtimetest.Done)
		if payments.Load() != 1 {
			t.Error("a refund was made that was refused")
		}
	})

	t.Run("a turn that loses its runner goes on after the last step", func(t *testing.T) {
		th := begin(t)
		turn := th.Submit("On which shelf is order 81? Look it up.")
		realUntil(t, th, turn, "tool.result")
		th.Kill()
		calls := lookups.Load()
		th.StartRunner(fresh(t))
		result := realWait(t, th, turn, runtimetest.Done)
		if !strings.Contains(result, "7319") {
			t.Errorf("the model answered %q", result)
		}
		if n := lookups.Load(); n < calls || len(ofType(th, "tool.result")) != int(n) {
			t.Errorf("%d look-ups and %d results", n, len(ofType(th, "tool.result")))
		}
		for _, s := range th.Steps(turn) {
			if s.Key == "model/0" && s.Attempts != 1 {
				t.Errorf("the first model call was made %d times", s.Attempts)
			}
		}
	})

	t.Run("a turn is cancelled while the model writes", func(t *testing.T) {
		th := begin(t)
		turn := th.Submit("Without a tool: write a story of a thousand words about a heron.")
		realUntil(t, th, turn, "step.text")
		cancelled := time.Now()
		th.Cancel(turn)
		realWait(t, th, turn, runtimetest.Cancelled)
		if took := time.Since(cancelled); took > 5*time.Second {
			t.Errorf("the turn ended %s after the cancel", took)
		}
		if _, result := realRun(t, th, "Forget the story. What is 2 plus 3?"); !strings.Contains(result, "5") && !strings.Contains(result, "five") {
			t.Errorf("the model answered %q", result)
		}
	})

	t.Run("an error of the endpoint is told", func(t *testing.T) {
		r, err := New(Config{Name: "agent", BaseURL: base, Model: "no-such-model", APIKey: os.Getenv("BOTCORE_TEST_REAL_OPENRESPONSES_KEY")})
		if err != nil {
			t.Fatal(err)
		}
		_, end := run(t, start(t, r), "hello", runtimetest.Failed)
		t.Log(end.Error)
		if !strings.Contains(end.Error, "the model call failed with status 4") || !strings.Contains(end.Error, "no-such-model") {
			t.Errorf("the turn failed with %q", end.Error)
		}
	})
}

// realUntil waits for an event of a turn for longer than Thread.WaitEvent does.
func realUntil(t *testing.T, th *runtimetest.Thread, turn core.TurnID, typ string) core.Event {
	t.Helper()
	for deadline := time.Now().Add(realTimeout); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for _, e := range th.Events() {
			if e.Turn != turn {
				continue
			}
			if e.Type == typ {
				return e
			}
			if e.Type == "turn.ended" {
				t.Fatalf("the turn ended without %s: %s", typ, e.Data)
			}
		}
	}
	t.Fatalf("no %s after %s", typ, realTimeout)
	panic("unreachable")
}

// realWait waits until a turn has ended, checks how, and returns its result.
func realWait(t *testing.T, th *runtimetest.Thread, turn core.TurnID, want string) string {
	t.Helper()
	realUntil(t, th, turn, "turn.ended")
	end := th.Wait(turn)
	if end.Status != want {
		t.Fatalf("the turn ended as %s (%s), want %s", end.Status, end.Error, want)
	}
	var result string
	_ = json.Unmarshal(end.Result, &result) // a cancelled turn has none
	return result
}

func realRun(t *testing.T, th *runtimetest.Thread, text string) (core.TurnID, string) {
	t.Helper()
	turn := th.Submit(text)
	return turn, realWait(t, th, turn, runtimetest.Done)
}

// realStreamed checks that the text that went out while the model wrote is what
// its messages say, and that the usage is there.
func realStreamed(t *testing.T, th *runtimetest.Thread, turn core.TurnID) {
	t.Helper()
	var streamed, said strings.Builder
	usage := 0
	for _, e := range th.Events() {
		if e.Turn != turn {
			continue
		}
		var data struct{ Text string }
		switch e.Type {
		case "step.text", "message":
			if err := json.Unmarshal(e.Data, &data); err != nil {
				t.Fatal(err)
			}
			to := &streamed
			if e.Type == "message" {
				to = &said
			}
			fmt.Fprint(to, data.Text)
		case "usage":
			usage++
		}
	}
	if said.Len() == 0 || streamed.String() != said.String() {
		t.Errorf("streamed %q, and the messages say %q", streamed.String(), said.String())
	}
	if usage == 0 {
		t.Error("the endpoint sent no usage")
	}
}

package openresponses

import (
	"context"
	"encoding/json"
	"iter"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// logged is a turn that only has a log to read.
type logged struct {
	runtime.Turn
	events []core.Event
}

func (logged) ID() core.TurnID { return "now" }

func (l logged) History(_ context.Context, after int64) iter.Seq2[core.Event, error] {
	return func(yield func(core.Event, error) bool) {
		for i, e := range l.events[after:] {
			e.Seq = after + int64(i) + 1
			if !yield(e, nil) {
				return
			}
		}
	}
}

func historyOf(t *testing.T, events []core.Event) (*conversation, error) {
	t.Helper()
	c := &conversation{}
	return c, c.read(t.Context(), logged{events: events})
}

func event(turn core.TurnID, typ, data string) core.Event {
	return core.Event{Turn: turn, Type: typ, Data: json.RawMessage(data)}
}

func TestRebuild(t *testing.T) {
	call := `{"items":[{"type":"function_call","call_id":"call_0","name":"f","arguments":"{}"}]}`
	out := `{"items":[{"type":"function_call_output","call_id":"call_0","output":"1"}]}`
	c, err := historyOf(t, []core.Event{
		event("A", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"hi"}]}`),
		event("A", eventItems, call),
		event("A", "turn.started", `{"attempt":2,"input":[{"role":"user","text":"hi"}]}`),
		event("Q", "turn.ended", `{"status":"cancelled"}`), // cancelled while it was queued
		event("A", eventItems, out),
		event("A", eventItems, call), // the provider uses the same id again
		event("A", "turn.ended", `{"status":"failed"}`),
		event("B", "turn.started", `{"attempt":1,"input":[{"role":"child","text":"{}"}]}`),
		event("B", "turn.steered", `{"key":"steer/0","input":[{"role":"user","text":"also"}]}`),
		event("B", "message", `{"text":"for readers only"}`),
		event("B", eventItems, `{"items":[{"type":"acme:thing","id":7,"content":{"deep":[1.50]}}]}`),
		event("now", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"now"}]}`),
		event("now", eventItems, call),
	})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, raw := range c.items {
		got = append(got, normal(raw))
	}
	user := func(s string) string {
		return `{"content":[{"text":"` + s + `","type":"input_text"}],"role":"user","type":"message"}`
	}
	want := []string{
		user("hi"),
		`{"arguments":"{}","call_id":"call_0","name":"f","type":"function_call"}`,
		`{"call_id":"call_0","output":"1","type":"function_call_output"}`,
		`{"arguments":"{}","call_id":"call_0","name":"f","type":"function_call"}`,
		`{"call_id":"call_0","output":"` + noResult + `","type":"function_call_output"}`,
		user("{}"), user("also"),
		`{"content":{"deep":[1.5]},"id":7,"type":"acme:thing"}`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestRebuildRefusesALogItCantRead(t *testing.T) {
	for _, e := range []core.Event{
		event("A", "turn.started", `{"attempt":1}`),
		event("A", eventItems, `{"items":"x"}`),
		event("A", eventItems, `{"items":[1]}`),
	} {
		if _, err := historyOf(t, []core.Event{e}); err == nil {
			t.Errorf("%s %s: no error", e.Type, e.Data)
		}
	}
}

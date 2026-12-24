package openresponses

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
)

func historyOf(t *testing.T, events []core.Event) (*conversation, error) {
	t.Helper()
	w := newWorld()
	for _, e := range events {
		w.append(e.Turn, "", e.Type, "", e.Data)
	}
	c := &conversation{}
	return c, c.read(t.Context(), &fakeTurn{w: w, id: "now"})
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
		got = append(got, string(stored(raw)))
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

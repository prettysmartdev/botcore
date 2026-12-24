package client_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// The documentation of an alias of an internal type doesn't say what is in it.
func TestEarlyTextIsPublic(t *testing.T) {
	if got := reflect.TypeFor[client.EarlyText]().PkgPath(); got != "github.com/prettysmartdev/botcore/sdk/client" {
		t.Errorf("client.EarlyText is from %s", got)
	}
}

func TestTexts(t *testing.T) {
	early := func(attempt int, offset int64, text string) client.Update {
		return client.Update{Text: &client.EarlyText{Thread: "th", Turn: "u", StepKey: "k", Attempt: attempt, Offset: offset, Text: text}}
	}
	event := func(typ, data string) client.Update {
		return client.Update{Event: &core.Event{Thread: "th", Turn: "u", StepKey: "k", Type: typ, Data: json.RawMessage(data)}}
	}
	stored := func(attempt int, offset int64, text string) client.Update {
		return event("step.text", fmt.Sprintf(`{"attempt":%d,"offset":%d,"text":%q}`, attempt, offset, text))
	}
	var texts client.Texts
	for i, step := range []struct {
		u    client.Update
		want string // "" if nothing changes
	}{
		{early(1, 2, "l"), ""}, // the beginning is missing
		{early(1, 0, "Hel"), "Hel"},
		{early(1, 3, "lo"), "Hello"},
		{early(1, 3, "lo"), ""},
		{early(1, 7, "wor"), ""}, // a piece is missing
		{stored(1, 0, "Hello, w"), "Hello, w"},
		{early(1, 7, "world"), "Hello, world"},
		{stored(1, 8, "orld"), ""},
		{early(2, 0, "By"), "By"}, // the step runs again
		{early(1, 12, "!"), ""},
		{event("step.retried", `{"attempt":2}`), ""},
		{early(2, 2, "e"), "Bye"},
		{stored(3, 0, "So"), "So"},
	} {
		got, changed := texts.Add(step.u)
		if changed != (step.want != "") || changed && got.Text != step.want {
			t.Fatalf("update %d: %q, %v; want %q", i, got.Text, changed, step.want)
		}
	}
	if got, changed := texts.Add(event("step.retried", `{"attempt":4}`)); !changed || got.Text != "" || got.Attempt != 4 {
		t.Errorf("a retry: %+v, %v; want the text gone", got, changed)
	}
	for _, end := range []client.Update{event("turn.ended", `{}`), {Reload: true}} {
		texts.Add(stored(4, 0, "x"))
		texts.Add(end)
		// It knows nothing of the step any more, so this is as if joined in the
		// middle.
		if got, changed := texts.Add(stored(4, 5, "y")); !changed || got.Text != "y" || got.Offset != 5 {
			t.Errorf("after the end: %+v, %v", got, changed)
		}
	}
}

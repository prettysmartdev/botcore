package model_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestChecks(t *testing.T) {
	long, most := strings.Repeat("x", model.MaxRefBytes+1), strings.Repeat("x", model.MaxRefBytes)
	bad := json.RawMessage(`{`)
	agent := "a thread needs a runtime or a bot, and not both"
	target := "cancel names one turn, one thread or one tree"
	bot := "a bot needs a name and a runtime"
	for _, tc := range []struct {
		name string
		err  error
		text string // empty if the input is right
	}{
		{"cancel of a turn", model.CancelTarget{Turn: "a"}.Check(), ""},
		{"cancel of a thread", model.CancelTarget{Thread: "a"}.Check(), ""},
		{"cancel of a tree", model.CancelTarget{Tree: "a"}.Check(), ""},
		{"cancel of nothing", model.CancelTarget{}.Check(), target},
		{"cancel of a turn and a thread", model.CancelTarget{Turn: "a", Thread: "a"}.Check(), target},
		{"cancel of a thread and a tree", model.CancelTarget{Thread: "a", Tree: "a"}.Check(), target},
		{"cancel of all three", model.CancelTarget{Turn: "a", Thread: "a", Tree: "a"}.Check(), target},
		{"a runtime", model.CheckAgent("r", ""), ""},
		{"a bot", model.CheckAgent("", "b"), ""},
		{"no runtime and no bot", model.CheckAgent("", ""), agent},
		{"a runtime and a bot", model.CheckAgent("r", "b"), agent},
		{"a bot with both", model.CheckBot("b", "r"), ""},
		{"a bot without a name", model.CheckBot("", "r"), bot},
		{"a bot without a runtime", model.CheckBot("b", ""), bot},
		{"no refs", model.CheckRefs(nil), ""},
		{"the longest ref", model.CheckRefs(map[string]string{"a": most}), ""},
		{"long refs", model.CheckRefs(map[string]string{"d": long, "b": long, "a": "", "c": long + "x", "e": long}),
			`invalid: ref "b" has 4097 bytes, and the most is 4096`},
		{"an answer", model.CheckAnswer(json.RawMessage(`null`)), ""},
		{"an empty answer", model.CheckAnswer(nil), "the answer is not JSON"},
		{"a wrong answer", model.CheckAnswer(bad), "the answer is not JSON"},
		{"an owner", model.CheckOwner("w"), ""},
		{"no owner", model.CheckOwner(""), "invalid: a claim needs an owner"},
		{"jobs", model.CheckJobs([]model.OutboxJob{{Queue: "q"}, {Queue: "q", Data: json.RawMessage(`1`)}}), ""},
		{"a job without a queue", model.CheckJobs([]model.OutboxJob{{Queue: "q"}, {}}), "invalid: an outbox job names no queue"},
		{"a wrong job", model.CheckJobs([]model.OutboxJob{{Queue: "q", Data: bad}}), `invalid: the data of an outbox job for queue "q" is not JSON`},
		{"events", model.CheckEvents([]model.NewEvent{{Type: "a"}, {Type: "turns", Data: json.RawMessage(`1`)}}), ""},
		{"an event without a type", model.CheckEvents([]model.NewEvent{{Type: "a"}, {}}), `invalid: event type "" is empty or one of botcore's own`},
		{"botcore's prefix", model.CheckEvents([]model.NewEvent{{Type: "step.x"}}), `invalid: event type "step.x" is empty or one of botcore's own`},
		{"botcore's question", model.CheckEvents([]model.NewEvent{{Type: model.EventQuestion}}), `invalid: event type "question" is empty or one of botcore's own`},
		{"a wrong event", model.CheckEvents([]model.NewEvent{{Type: "a", Data: bad}}), `invalid: the data of event "a" is not JSON`},
	} {
		if tc.text == "" {
			if tc.err != nil {
				t.Errorf("%s: %v", tc.name, tc.err)
			}
			continue
		}
		if !errors.Is(tc.err, model.ErrInvalid) || tc.err.Error() != tc.text {
			t.Errorf("%s: got %v; want %s", tc.name, tc.err, tc.text)
		}
	}
}

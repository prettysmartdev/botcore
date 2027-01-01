package storetest

import (
	"encoding/json"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// JSON that one database can't hold is refused by all, wherever it comes in,
// and what is stored means the same when it is read.
func testValues(t *suite) {
	l, turn := t.running("acme", "w1")
	step := func(value string) error {
		return t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			return f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "v", State: model.StepDone, Value: json.RawMessage(value)})
		})
	}
	floats := "[" + strings.Repeat("1e-10, -2.5e+20, ", 1000) + "5e-324]"
	for _, good := range []string{floats, `{"bb": [1, -2.50, 1e3], "a": "\ud83d\ude00 \u00e9 \\u0000"}`, `{"a": 1, "a": 2}`, `null`} {
		t.ok(step(good))
		t.fenced(l, func(f store.Fenced) {
			s, err := f.Step(t.ctx, turn, "v")
			t.ok(err)
			t.sameJSON(s.Value, good)
		})
	}
	for _, extreme := range []string{`1e131071`, `1e-16383`, `0e400000`} {
		t.ok(step(extreme))
	}
	for _, bad := range []string{`{`, `"\u0000"`, `"\ud83d"`, "\"\xff\"", `1e131072`, `{"n": [1e400000]}`, `1e-16384`, `0e-400000`, `[1e131071, 1e131071]`} {
		t.is(step(bad), model.ErrInvalid)
		data := json.RawMessage(bad)
		for _, write := range []func(store.Fenced) error{
			func(f store.Fenced) error {
				_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "e", Data: data})
				return err
			},
			func(f store.Fenced) error { return f.Outbox(t.ctx, turn, []model.OutboxJob{{Queue: "q", Data: data}}) },
			func(f store.Fenced) error { return f.EndTurn(t.ctx, turn, model.TurnDone, data, "") },
		} {
			// The transaction fails even if its function goes on.
			if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error { t.is(write(f), model.ErrInvalid); return nil }); err == nil {
				t.Fatalf("a transaction that was given %s was committed", bad)
			}
		}
	}
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
	})
	_, _, err := t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`1e400000`))
	t.is(err, model.ErrInvalid)
}

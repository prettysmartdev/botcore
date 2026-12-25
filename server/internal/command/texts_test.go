package command

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// What a caller reads about each wrong input, wherever the check is. People and
// their logs know these texts, so a check that moves keeps its text.
func TestTextsForWrongInput(t *testing.T) {
	r := newAccessRig(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if err := r.db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id, c := testIdentity(t), r.app.Commands
	thread := r.thread("agent", "acme")
	input := []model.Message{{Role: "user", Text: "hi"}}
	if _, e := c.Submit(ctx, id, thread, input, "", model.SubmitQueue); e != nil {
		t.Fatal(e)
	}
	got, err := r.st.Claim(ctx, thread, "r", time.Minute)
	if err != nil || got == nil {
		t.Fatalf("claim: %v, %v", got, err)
	}
	l := *got
	rt := RuntimeInfo{Version: "1", Caps: model.Capabilities{Replay: true, Park: true}}
	of, err := r.app.eng.Turns.Offer(ctx, l, &rt)
	if err != nil {
		t.Fatal(err)
	}
	head := of.Turn
	if _, _, e := c.AcceptTurn(ctx, id, l, head, rt); e != nil {
		t.Fatal(e)
	}
	if _, e := c.BeginStep(ctx, id, l, head, "s", turn.Spec{Effect: model.EffectPure}); e != nil {
		t.Fatal(e)
	}
	// Texts that differ from one run to the next have these in place of the ids.
	names := strings.NewReplacer(thread, "THREAD", head, "TURN")

	const none = "00000000-0000-4000-8000-000000000000"
	long := strings.Repeat("x", model.MaxRefBytes+1)
	bad := json.RawMessage(`{`)
	create := func(scope []string, runtime, bot string) func() *Error {
		return func() *Error { _, e := c.CreateThread(ctx, id, scope, nil, runtime, bot); return e }
	}
	bot := func(name, runtime string, refs map[string]string) func() *Error {
		return func() *Error { _, _, e := c.PutBot(ctx, id, name, runtime, refs); return e }
	}
	getBot := func(name string, version int) func() *Error {
		return func() *Error { _, e := c.GetBot(ctx, id, name, version); return e }
	}
	submit := func(thread string, input []model.Message, key string, mode model.SubmitMode) func() *Error {
		return func() *Error { _, e := c.Submit(ctx, id, thread, input, key, mode); return e }
	}
	answer := func(thread, turn, key string, answer json.RawMessage) func() *Error {
		return func() *Error { _, e := c.Answer(ctx, id, thread, turn, key, answer); return e }
	}
	stop := func(target store.CancelTarget) func() *Error {
		return func() *Error { return c.Cancel(ctx, id, target) }
	}
	begin := func(key string, spec turn.Spec) func() *Error {
		return func() *Error { _, e := c.BeginStep(ctx, id, l, head, key, spec); return e }
	}
	spawn := func(s turn.Spawn) func() *Error { return begin("spawn", turn.Spec{Spawn: &s}) }
	commit := func(sc StepCommit) func() *Error {
		return func() *Error { _, e := c.CommitStep(ctx, id, l, head, "s", sc); return e }
	}
	one := json.RawMessage(`1`)
	end := func(te TurnEnd) func() *Error {
		return func() *Error { _, e := c.EndTurn(ctx, id, l, head, te); return e }
	}
	events := func(thread string, after int64, limit int) func() *Error {
		return func() *Error { _, _, e := c.ListEvents(ctx, id, thread, after, limit, nil); return e }
	}
	refs := func(refs map[string]string, release bool, unstarted string) func() *Error {
		return func() *Error { _, e := c.SaveRefs(ctx, id, l, refs, release, unstarted); return e }
	}
	for _, tc := range []struct {
		name string
		do   func() *Error
		code Code
		text string
	}{
		{"create without a scope", create(nil, "agent", ""), CodeInvalid, "invalid: a scope needs at least one tier, the tenant"},
		{"create with a bad scope", create([]string{"a/b"}, "agent", ""), CodeInvalid, `invalid: scope tier "a/b" must be 1 to 128 bytes without '/'`},
		{"create without a runtime or a bot", create([]string{"a"}, "", ""), CodeInvalid, "a thread needs a runtime or a bot, and not both"},
		{"create with both", create([]string{"a"}, "agent", "helper"), CodeInvalid, "a thread needs a runtime or a bot, and not both"},
		{"create with an unknown bot", create([]string{"a"}, "", "nobody"), CodeNotFound, `not found: there is no bot "nobody"`},
		{"create with a zero byte", create([]string{"a"}, "a\x00", ""), CodeInvalid, "invalid: a value contains a zero byte or text that is not UTF-8"},

		{"bot without a name", bot("", "agent", nil), CodeInvalid, "a bot needs a name and a runtime"},
		{"bot without a runtime", bot("helper", "", nil), CodeInvalid, "a bot needs a name and a runtime"},
		{"bot with a long ref", bot("helper", "agent", map[string]string{"dir": long}), CodeInvalid, `invalid: ref "dir" has 4097 bytes, and the most is 4096`},
		{"get bot without a name", getBot("", 0), CodeInvalid, "reading a bot needs its name and a version, or 0 for the newest"},
		{"get bot of version -1", getBot("helper", -1), CodeInvalid, "reading a bot needs its name and a version, or 0 for the newest"},
		{"get bot that is unknown", getBot("nobody", 0), CodeNotFound, `not found: there is no bot "nobody"`},

		{"submit without a thread", submit("", input, "", model.SubmitQueue), CodeInvalid, "submit needs a thread"},
		{"submit without a message", submit(thread, nil, "", model.SubmitQueue), CodeInvalid, "submit needs at least one message"},
		{"submit with a mode", submit(thread, input, "", "interrupt"), CodeInvalid, `submit mode "interrupt" is not one botcore knows`},
		{"submit with botcore's key", submit(thread, input, "child/x", model.SubmitQueue), CodeInvalid, `submit key "child/x" starts with "child/", which is botcore's own`},
		{"submit to an unknown thread", submit(none, input, "", model.SubmitQueue), CodeNotFound, `not found: there is no thread "00000000-0000-4000-8000-000000000000"`},
		{"submit to a malformed thread", submit("nope", input, "", model.SubmitQueue), CodeNotFound, `not found: there is no thread "nope"`},
		{"submit with a zero byte", submit(thread, input, "k\x00", model.SubmitQueue), CodeInvalid, "invalid: a value contains a zero byte or text that is not UTF-8"},

		{"answer without a thread", answer("", head, "q", one), CodeInvalid, "an answer names the thread, the turn and the key of its question"},
		{"answer without a turn", answer(thread, "", "q", one), CodeInvalid, "an answer names the thread, the turn and the key of its question"},
		{"answer without a key", answer(thread, head, "", one), CodeInvalid, "an answer names the thread, the turn and the key of its question"},
		{"answer that is empty", answer(thread, head, "q", nil), CodeInvalid, "the answer is not JSON"},
		{"answer that is not JSON", answer(thread, head, "q", bad), CodeInvalid, "the answer is not JSON"},
		{"answer to no question", answer(thread, head, "q", one), CodeNotFound, `not found: turn TURN of thread THREAD has not asked a question "q"`},
		{"answer to an unknown thread", answer(none, head, "q", one), CodeNotFound, `not found: there is no thread "00000000-0000-4000-8000-000000000000"`},
		{"answer to an unknown turn", answer(thread, none, "q", one), CodeNotFound, `not found: turn 00000000-0000-4000-8000-000000000000 of thread THREAD has not asked a question "q"`},
		{"answer to a malformed turn", answer(thread, "nope", "q", one), CodeNotFound, `not found: turn nope of thread THREAD has not asked a question "q"`},

		{"cancel of nothing", stop(store.CancelTarget{}), CodeInvalid, "cancel names one turn, one thread or one tree"},
		{"cancel of two", stop(store.CancelTarget{Turn: head, Thread: thread}), CodeInvalid, "cancel names one turn, one thread or one tree"},
		{"cancel of three", stop(store.CancelTarget{Turn: head, Thread: thread, Tree: thread}), CodeInvalid, "cancel names one turn, one thread or one tree"},
		{"cancel of an unknown turn", stop(store.CancelTarget{Turn: none}), CodeNotFound, `not found: there is no turn "00000000-0000-4000-8000-000000000000"`},
		{"cancel of an unknown thread", stop(store.CancelTarget{Thread: none}), CodeNotFound, `not found: there is no thread "00000000-0000-4000-8000-000000000000"`},
		{"cancel of a malformed tree", stop(store.CancelTarget{Tree: "nope"}), CodeNotFound, `not found: there is no thread "nope"`},
		{"delete of nothing", func() *Error { return c.Delete(ctx, id, "", false) }, CodeInvalid, "delete needs a thread"},
		{"delete of an unknown thread", func() *Error { return c.Delete(ctx, id, none, false) }, CodeNotFound, `not found: there is no thread "00000000-0000-4000-8000-000000000000"`},

		{"events of nothing", events("", 0, 0), CodeInvalid, "reading events needs a thread"},
		{"events after -1", events(thread, -1, 0), CodeInvalid, "after_seq and limit can't be negative"},
		{"events up to -1", events(thread, 0, -1), CodeInvalid, "after_seq and limit can't be negative"},

		{"step without a key", begin("", turn.Spec{Effect: model.EffectPure}), CodeInvalid, "invalid: a step needs a key"},
		{"step without an effect", begin("x", turn.Spec{}), CodeInvalid, `invalid: step "x" needs an effect: pure, idempotent or once`},
		{"step of another kind", begin("s", turn.Spec{Steer: &turn.Steer{}}), CodeInvalid, `invalid: step "s" was a step step before and is a steer step now; a rerun must ask for the same steps`},
		{"step with another effect", begin("s", turn.Spec{Effect: model.EffectOnce}), CodeInvalid, `invalid: step "s" changed its effect between runs`},
		{"question that is empty", begin("ask", turn.Spec{Ask: &turn.Ask{}}), CodeInvalid, `invalid: the question of step "ask" is not JSON`},
		{"question that is not JSON", begin("ask", turn.Spec{Ask: &turn.Ask{Question: bad}}), CodeInvalid, `invalid: the question of step "ask" is not JSON`},
		{"join of a stranger", begin("join", turn.Spec{Join: &turn.Join{Threads: []string{thread}}}), CodeInvalid, `invalid: "THREAD" is not a child of thread THREAD`},
		{"spawn without a runtime or a bot", spawn(turn.Spawn{}), CodeInvalid, `invalid: spawn "spawn" needs a runtime or a bot, and not both`},
		{"spawn with both", spawn(turn.Spawn{Runtime: "agent", Bot: "helper"}), CodeInvalid, `invalid: spawn "spawn" needs a runtime or a bot, and not both`},
		{"spawn with an unknown bot", spawn(turn.Spawn{Bot: "nobody"}), CodeNotFound, `not found: there is no bot "nobody"`},
		{"spawn with a long ref", spawn(turn.Spawn{Runtime: "agent", Refs: map[string]string{"dir": long}}), CodeInvalid, `invalid: ref "dir" is 4097 bytes; the limit is 4096`},

		{"commit that is empty", commit(StepCommit{}), CodeInvalid, `invalid: the result of step "s" is not JSON`},
		{"commit that is not JSON", commit(StepCommit{Value: bad}), CodeInvalid, `invalid: the result of step "s" is not JSON`},
		{"commit of an event without a type", commit(StepCommit{Value: one, Events: []model.NewEvent{{}}}), CodeInvalid, `invalid: event type "" is empty or one of botcore's own`},
		{"commit of botcore's event", commit(StepCommit{Value: one, Events: []model.NewEvent{{Type: model.EventTurnEnded}}}), CodeInvalid, `invalid: event type "turn.ended" is empty or one of botcore's own`},
		{"commit of an event that is not JSON", commit(StepCommit{Value: one, Events: []model.NewEvent{{Type: "a", Data: bad}}}), CodeInvalid, `invalid: the data of event "a" is not JSON`},
		{"commit of a job without a queue", commit(StepCommit{Value: one, Outbox: []model.OutboxJob{{}}}), CodeInvalid, "invalid: an outbox job names no queue"},
		{"commit of a job that is not JSON", commit(StepCommit{Value: one, Outbox: []model.OutboxJob{{Queue: "mail", Data: bad}}}), CodeInvalid, `invalid: the data of an outbox job for queue "mail" is not JSON`},
		{"commit of a long ref", commit(StepCommit{Value: one, Refs: map[string]string{"dir": long}}), CodeInvalid, `invalid: ref "dir" has 4097 bytes, and the most is 4096`},
		{"commit of a step that has not begun", func() *Error {
			_, e := c.CommitStep(ctx, id, l, head, "other", StepCommit{Value: one})
			return e
		}, CodeInvalid, `invalid: step "other" of turn TURN has not begun`},
		{"text at -1", func() *Error { _, e := c.StreamText(ctx, id, l, head, "s", -1, "x", false); return e }, CodeInvalid, "a text offset can't be negative"},

		{"end with no status", end(TurnEnd{}), CodeInvalid, `invalid: a turn ends as done, failed or cancelled, not ""`},
		{"end with a status that goes on", end(TurnEnd{Status: model.TurnParked}), CodeInvalid, `invalid: a turn ends as done, failed or cancelled, not "parked"`},
		{"end that is not JSON", end(TurnEnd{Status: model.TurnDone, Result: bad}), CodeInvalid, "invalid: the turn's result is not JSON"},
		{"end with a job without a queue", end(TurnEnd{Status: model.TurnDone, Outbox: []model.OutboxJob{{}}}), CodeInvalid, "invalid: an outbox job names no queue"},
		{"end with a job that is not JSON", end(TurnEnd{Status: model.TurnDone, Outbox: []model.OutboxJob{{Queue: "mail", Data: bad}}}), CodeInvalid, `invalid: the data of an outbox job for queue "mail" is not JSON`},

		{"accept of no turn", func() *Error { _, _, e := c.AcceptTurn(ctx, id, l, "", rt); return e }, CodeInvalid, "invalid: accepting names the turn that was offered"},
		{"refs with a long one", refs(map[string]string{"dir": long}, false, ""), CodeInvalid, `invalid: ref "dir" has 4097 bytes, and the most is 4096`},
		{"refs that hand a turn back without release", refs(nil, false, head), CodeInvalid, "an unstarted turn can only be handed back with release"},
	} {
		e := tc.do()
		if e == nil {
			t.Errorf("%s was accepted", tc.name)
			continue
		}
		if text := names.Replace(e.Message); e.Code != tc.code || text != tc.text {
			t.Errorf("%s: code %d\n\t%q\nwant code %d\n\t%q", tc.name, e.Code, text, tc.code, tc.text)
		}
	}
}

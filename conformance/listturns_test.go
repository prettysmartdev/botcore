package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// listedTurn is a turn of botcore's list as an SDK's client writes it.
func listedTurn(s *botcorev1.TurnSummary) op {
	maybe := func(t *timestamppb.Timestamp) any {
		if t == nil {
			return nil
		}
		return stampOf(t)
	}
	steps := []op{}
	for _, st := range s.GetSteps() {
		effect := enumName(st.GetEffect().String())
		if effect == "unspecified" {
			effect = ""
		}
		steps = append(steps, op{"key": st.GetKey(), "effect": effect, "status": enumName(st.GetStatus().String()),
			"attempts": st.GetAttempts(), "began": stampOf(st.GetBeganAt())})
	}
	return op{"id": s.GetId(), "status": enumName(s.GetStatus().String()), "attempts": s.GetAttempts(), "runtime_version": s.GetRuntimeVersion(),
		"question_open": s.GetQuestionOpen(), "created": stampOf(s.GetCreatedAt()), "started": maybe(s.GetStartedAt()), "ended": maybe(s.GetEndedAt()),
		"steps": steps, "more_steps": s.GetMoreSteps()}
}

// An SDK's list of a thread's turns is botcore's, with the steps, their effects and
// what became of them. It has nothing of what was said, and only who may read the
// thread gets it.
func TestConformanceListTurns(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{runtimes: []runtimeSpec{{Kind: "script", Name: "script", Version: "v7", Capabilities: capabilities{Replay: true, Park: true}}}})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")

		// The SDKs store no failure of a step that may be repeated.
		many := []op{
			{"op": "step", "key": "b", "effect": "pure", "value": "secret"},
			{"op": "step", "key": "a", "effect": "idempotent", "fail": "secret", "catch": true},
			{"op": "step", "key": "c", "effect": "once", "fail": "secret", "catch": true},
		}
		for i := range 110 { // more than come with a turn
			many = append(many, op{"op": "step", "key": fmt.Sprintf("n%03d", i), "effect": "pure"})
		}
		ended := th.run(many...)
		th.end(ended, "done")
		lost := th.run(op{"op": "step", "key": "pay", "effect": "once", "gate": "pay"})
		w.awaitRun(lost, "pay", 1)
		must(call(w.ctx, w.api.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TurnId{TurnId: lost}}))(t)
		th.end(lost, "cancelled")
		w.open("pay")
		parked := th.run(work("one"), ask("q"))
		th.await(parked, "turn.parked", 1)
		th.released()
		waiting := th.submit("[]")

		got := must(call(w.ctx, w.api.ListTurns, &botcorev1.ListTurnsRequest{ThreadId: th.id}))(t).GetTurns()
		var short []string
		for _, turn := range got {
			text := enumName(turn.GetStatus().String())
			for i, st := range turn.GetSteps() {
				if i < 3 {
					text += " " + st.GetKey() + ":" + enumName(st.GetEffect().String()) + ":" + enumName(st.GetStatus().String())
				}
			}
			short = append(short, text)
		}
		if want := []string{"queued", "parked one:pure:done q:unspecified:running", "cancelled pay:once:unknown",
			"done a:idempotent:unfinished b:pure:done c:once:failed"}; !slices.Equal(short, want) {
			t.Fatalf("botcore lists\n%s\nwant\n%s", strings.Join(short, "\n"), strings.Join(want, "\n"))
		}
		if q := got[0]; q.GetId() != waiting || q.GetStartedAt() != nil || q.GetEndedAt() != nil || q.GetRuntimeVersion() != "" {
			t.Errorf("the turn that waits is %v", q)
		}
		if p := got[1]; !p.GetQuestionOpen() || p.GetStartedAt() == nil || p.GetRuntimeVersion() != "v7" {
			t.Errorf("the turn that asks is %v", p)
		}
		if got[3].GetMoreSteps() == "" || len(got[3].GetSteps()) != 100 {
			t.Fatalf("the turn with 113 steps lists %d and goes on with %q", len(got[3].GetSteps()), got[3].GetMoreSteps())
		}

		want := []op{}
		for _, turn := range got {
			want = append(want, listedTurn(turn))
		}
		list := c.do("list_turns", op{"thread": th.id})
		// Each answer has a page token of its own, also for the same place. The SDK's
		// has to lead to the rest of the steps below.
		more := ""
		if turns := read[struct {
			Turns []struct {
				More string `json:"more_steps"`
			}
		}](t, list).Turns; len(turns) == len(want) {
			more = turns[3].More
		}
		if more == "" {
			t.Fatalf("the SDK has no token for the rest of the steps: %s", list)
		}
		want[3]["more_steps"] = more
		same(t, "the list of turns", list, op{"turns": want, "next": ""})
		if strings.Contains(string(list), "secret") || strings.Contains(string(list), "Go on?") {
			t.Errorf("the list has what was said: %s", list)
		}
		type listed struct {
			Turns []struct{ ID string }
			Next  string
		}
		var ids []string
		for page := ""; ; {
			p := read[listed](t, c.do("list_turns", op{"thread": th.id, "limit": 1, "page": page}))
			if len(p.Turns) != 1 {
				t.Fatalf("a page of 1 has %d turns", len(p.Turns))
			}
			ids = append(ids, p.Turns[0].ID)
			if page = p.Next; page == "" {
				break
			}
		}
		if want := []string{waiting, parked, lost, ended}; !slices.Equal(ids, want) {
			t.Errorf("the pages have %v; want %v", ids, want)
		}
		// The rest of the steps, by hand and with the walk.
		rest := must(call(w.ctx, w.api.ListTurns, &botcorev1.ListTurnsRequest{ThreadId: th.id, PageToken: got[3].GetMoreSteps()}))(t).GetTurns()
		if len(rest) != 1 || len(rest[0].GetSteps()) != 13 || rest[0].GetMoreSteps() != "" {
			t.Fatalf("the rest of the steps is %v", rest)
		}
		same(t, "the rest of the steps", c.do("list_turns", op{"thread": th.id, "page": more}), op{"turns": []op{listedTurn(rest[0])}, "next": ""})
		whole := listedTurn(got[3])
		whole["steps"], whole["more_steps"] = append(whole["steps"].([]op), listedTurn(rest[0])["steps"].([]op)...), ""
		same(t, "all turns", c.do("all_turns", op{"thread": th.id}), []op{want[0], want[1], want[2], whole})

		reads := func(verb string, scope ...string) *grant { return &grant{Scope: scope, Verbs: []string{verb}} }
		const unknown = "00000000-0000-4000-8000-000000000000"
		for what, tc := range map[string]struct {
			g      *grant
			fields op
			want   string
		}{
			"the scope's own":     {reads("read", "acme"), op{"thread": th.id}, "ok"},
			"another scope":       {reads("read", "globex"), op{"thread": th.id}, "not_found"},
			"no such thread":      {reads("read", "acme"), op{"thread": unknown}, "not_found"},
			"no verb read":        {reads("write", "acme"), op{"thread": th.id}, "denied"},
			"no thread":           {nil, op{"thread": ""}, "invalid"},
			"not a page token":    {nil, op{"thread": th.id, "page": "x"}, "invalid"},
			"a limit below zero":  {nil, op{"thread": th.id, "limit": -1}, "invalid"},
			"another thread's":    {nil, op{"thread": unknown, "page": got[3].GetMoreSteps()}, "invalid"},
			"the walk of nothing": {nil, op{"thread": unknown}, "not_found"},
		} {
			name := "list_turns"
			if what == "the walk of nothing" {
				name = "all_turns"
			}
			if got := c.ask(tc.g, name, tc.fields).outcome(); got != tc.want {
				t.Errorf("%s: %s, want %s", what, got, tc.want)
			}
		}
		c.stop()
	})
}

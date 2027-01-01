package command

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// telling is a store that keeps what its instance would tell the others.
type telling struct {
	store.Store
	sent []string
}

func (s *telling) Notifier() store.Notifier { return s }

func (s *telling) Listen(ctx context.Context, _ func(), _ func(string)) error {
	<-ctx.Done()
	return ctx.Err()
}

func (s *telling) Sender(context.Context) (store.Sender, error) { return s, nil }

func (s *telling) Send(_ context.Context, message string) error {
	s.sent = append(s.sent, message)
	return nil
}

func (*telling) Close() {}

// What each operation tells the other instances. Package engine has the same for its
// own, with more of the cases that lie below. The first word of a row is the
// operation, and one without a row fails.
func TestOperationsAnnounce(t *testing.T) {
	db := dbtest.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := config.Resolve(nil, func(k string) string {
		return map[string]string{"BOTCORE_TOKEN": testToken, "BOTCORE_LEASE_TTL": "10m", "BOTCORE_BUS": "postgres"}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	st := &telling{Store: db.Store}
	app, err := NewApp(st, cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeApp(t, app) })
	id, c := testIdentity(t), app.Commands
	seen := map[string]bool{
		"Work":      true, // it lasts for as long as a runner is connected
		"Subscribe": true, // it only reads
	}
	// Nothing runs, so Flush sends all that was published, in one message.
	does := func(what, want string, do func() *Error) {
		t.Helper()
		name, _, _ := strings.Cut(what, " ")
		seen[name] = true
		if e := do(); e != nil {
			t.Fatalf("%s: %v", what, e)
		}
		app.eng.Flush(ctx)
		names := map[rune]string{'s': "stored", 'w': "work", 'd': "deleted", 'c': "cancelled", 'f': "freed", 'i': "decided"}
		var kinds []string
		for _, message := range st.sent {
			_, letters, _ := strings.Cut(message, ":")
			for _, l := range letters {
				kinds = append(kinds, names[l])
			}
		}
		st.sent = nil
		if got := strings.Join(kinds, " "); got != want {
			t.Errorf("%s told of %q; want %q", what, got, want)
		}
	}
	input := []model.Message{{Role: "user", Text: "hi"}}
	rt := model.RuntimeInfo{Version: "1", Caps: model.Capabilities{Replay: true, Steer: true, Park: true}}
	var thread, head string
	var l model.Lease
	create := func() (e *Error) {
		thread, e = c.CreateThread(ctx, id, []string{"acme"}, nil, "agent", "")
		return e
	}
	submit := func() *Error { _, e := c.Submit(ctx, id, thread, input, "", model.SubmitQueue); return e }
	// offer does what the queue does for a runner.
	offer := func() {
		t.Helper()
		got, err := st.Claim(ctx, thread, "r", 10*time.Minute)
		if err != nil || got == nil {
			t.Fatalf("claim: %v, %v", got, err)
		}
		o, err := app.eng.Turns.Offer(ctx, *got, &rt)
		if err != nil || o == nil {
			t.Fatalf("offer: %v, %v", o, err)
		}
		l, head = o.Lease, o.Turn
	}
	accept := func() *Error { _, _, e := c.AcceptTurn(ctx, id, l, head, rt); return e }
	begin := func(key string, spec model.StepSpec) func() *Error {
		return func() *Error { _, e := c.BeginStep(ctx, id, l, head, key, spec); return e }
	}
	pure := model.StepSpec{Effect: model.EffectPure}
	jobs := []model.OutboxJob{{Queue: "mail"}}

	does("PutBot", "", func() *Error { _, _, e := c.PutBot(ctx, id, "b", "agent", nil); return e })
	does("GetBot", "", func() *Error { _, e := c.GetBot(ctx, id, "b", 0); return e })
	does("CreateThread", "", create)
	does("Submit", "work", submit)
	offer()
	does("AcceptTurn", "stored", accept)
	does("BeginStep", "", begin("s", pure))
	does("StreamText early", "", func() *Error { _, e := c.StreamText(ctx, id, l, head, "s", 0, "hi", true); return e })
	does("StreamText", "stored", func() *Error { _, e := c.StreamText(ctx, id, l, head, "s", 0, "hi", false); return e })
	does("CommitStep", "", func() *Error {
		_, e := c.CommitStep(ctx, id, l, head, "s", StepCommit{Value: json.RawMessage(`1`), Outbox: jobs})
		return e
	})
	does("BeginStep", "", begin("e", pure))
	does("CommitStep with events", "stored", func() *Error {
		_, e := c.CommitStep(ctx, id, l, head, "e", StepCommit{Value: json.RawMessage(`1`), Events: []model.NewEvent{{Type: "a"}}})
		return e
	})
	does("ListEvents", "", func() *Error { _, _, e := c.ListEvents(ctx, id, thread, 0, 0, nil); return e })
	does("ListThreads", "", func() *Error { _, e := c.ListThreads(ctx, id, model.ThreadFilter{}, 0, ""); return e })
	does("ListTurns", "", func() *Error { _, e := c.ListTurns(ctx, id, thread, 0, ""); return e })
	does("ListTenants", "", func() *Error { _, e := c.ListTenants(ctx, id, nil, 0, ""); return e })
	does("ListRuntimes", "", func() *Error { _, e := c.ListRuntimes(ctx, id, nil, 0, ""); return e })
	does("ListRunners", "", func() *Error { _, e := c.ListRunners(ctx, id, 0, ""); return e })
	does("Heartbeat", "", func() *Error { _, e := c.Heartbeat(ctx, id, "r", []model.Lease{l}); return e })
	does("SaveRefs", "", func() *Error { _, e := c.SaveRefs(ctx, id, l, map[string]string{"dir": "x"}, false, ""); return e })
	does("BeginStep of a spawn", "stored work", begin("c", model.StepSpec{Spawn: &model.Spawn{Runtime: "agent"}}))
	does("EndTurn", "stored work", func() *Error {
		_, e := c.EndTurn(ctx, id, l, head, TurnEnd{Status: model.TurnDone, Outbox: jobs})
		return e
	})
	does("NextTurn", "", func() *Error { _, e := c.NextTurn(ctx, id, l, rt); return e })
	does("SaveRefs with release", "freed", func() *Error { _, e := c.SaveRefs(ctx, id, l, nil, true, ""); return e })
	does("Delete", "deleted", func() *Error { return c.Delete(ctx, id, thread, true) })
	does("DeletionDone", "", func() *Error { return c.DeletionDone(ctx, id, "r", 1, "t") })

	does("CreateThread", "", create)
	does("Submit", "work", submit)
	offer()
	does("WithdrawOffer", "", func() *Error { return c.WithdrawOffer(ctx, id, l) })
	does("AcceptTurn", "stored", accept)
	// The turn gives its runner's slot back while it waits.
	does("BeginStep that parks", "stored freed", begin("q", model.StepSpec{Ask: &model.Ask{Question: json.RawMessage(`"?"`)}}))
	answer := func() *Error {
		refused, e := c.Answer(ctx, id, thread, head, "q", json.RawMessage(`1`))
		if e == nil && refused != "" {
			t.Errorf("the answer was refused: %s", refused)
		}
		return e
	}
	does("Answer", "work", answer)
	offer()
	does("AcceptTurn", "stored", accept)
	does("Cancel of a running turn", "work cancelled", func() *Error { return c.Cancel(ctx, id, model.CancelTarget{Thread: thread}) })

	// The turn is there for another runner at once, whether its attempt counts or not.
	does("CreateThread", "", create)
	does("Submit", "work", submit)
	offer()
	does("AcceptTurn", "stored", accept)
	does("GiveUp", "work freed", func() *Error { _, e := c.GiveUp(ctx, id, l, nil, head); return e })
	offer()
	does("AcceptTurn", "stored", accept)
	does("SaveRefs with release during a turn", "work freed", func() *Error { _, e := c.SaveRefs(ctx, id, l, nil, true, ""); return e })

	// An app that submits with its own transaction commits after the call, so all
	// that others can hear of is the move from the inbox.
	does("CreateThread", "", create)
	does("SubmitIn", "", func() (e *Error) {
		err := db.InTx(ctx, func(tx driver.Tx) error {
			_, e = c.SubmitIn(ctx, id, tx, thread, input, "", model.SubmitQueue)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return e
	})

	for i, typ := 0, reflect.TypeOf(c); i < typ.NumMethod(); i++ {
		if name := typ.Method(i).Name; !seen[name] {
			t.Errorf("nothing says what %s tells the other instances", name)
		}
	}
}

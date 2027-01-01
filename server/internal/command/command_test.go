package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/inbox"
)

const testToken = "the right admin token"

func testIdentity(t *testing.T) Identity {
	t.Helper()
	id, e := newAccess(nil, testToken, nil).Identify(t.Context(), Credentials{Token: testToken, Version: ProtocolVersion})
	if e != nil {
		t.Fatal(e)
	}
	return id
}

func code(t *testing.T, what string, e *Error, want Code) {
	t.Helper()
	if e == nil {
		t.Errorf("%s was accepted; want code %d", what, want)
	} else if e.Code != want || e.Message == "" {
		t.Errorf("%s: code %d, message %q; want code %d", what, e.Code, e.Message, want)
	}
}

func TestErrorFrom(t *testing.T) {
	ctx := context.Background()
	var out bytes.Buffer
	log := slog.New(slog.NewTextHandler(&out, nil))
	if e := errorFrom(ctx, log, "op", nil); e != nil {
		t.Errorf("no error became %v", e)
	}
	for _, tc := range []struct {
		err  error
		want Code
	}{
		{model.ErrLeaseLost, CodeLeaseLost},
		{model.ErrNotFound, CodeNotFound},
		{model.ErrBusy, CodeBusy},
		{model.ErrInvalid, CodeInvalid},
		{model.ErrLimit, CodeLimitExceeded},
		{model.ErrHasChildren, CodeHasChildren},
		{model.ErrUnavailable, CodeUnavailable},
		{context.Canceled, CodeUnavailable},
		{context.DeadlineExceeded, CodeUnavailable},
		{Unauthenticated("no"), CodeUnauthenticated},
	} {
		code(t, tc.err.Error(), errorFrom(ctx, log, "op", tc.err), tc.want)
		code(t, "wrapped "+tc.err.Error(), errorFrom(ctx, log, "op", fmt.Errorf("why: %w", tc.err)), tc.want)
	}
	// The caller is told what was wrong with what it sent.
	if e := errorFrom(ctx, log, "op", fmt.Errorf("%w: the thing", model.ErrInvalid)); !strings.Contains(e.Message, "the thing") {
		t.Errorf("message %q lost the detail", e.Message)
	}

	// Trouble inside botcore is logged and not shown.
	const secret = "password=hunter2"
	for err, want := range map[error]Code{
		errors.New(secret): CodeInternal,
		fmt.Errorf("%w: %s", model.ErrUnavailable, secret): CodeUnavailable,
	} {
		out.Reset()
		e := errorFrom(ctx, log, "submit", err)
		code(t, err.Error(), e, want)
		if strings.Contains(e.Message+e.Fix, "hunter2") {
			t.Errorf("the caller sees %q", e.Message+e.Fix)
		}
		if s := out.String(); !strings.Contains(s, "hunter2") || !strings.Contains(s, "op=submit") {
			t.Errorf("the log says %q; want the operation and the full error", s)
		}
	}
}

// A write that had to wait for too long is no outage. Its caller learns that it is
// safe to repeat, and the log says which thread it was.
func TestErrorsOfWaitingWrites(t *testing.T) {
	for _, tc := range []struct {
		err  error
		says string
	}{
		{store.ErrThreadsLocked, "busy with other writes, so nothing was stored"},
		{store.ErrNoConnection, "connections to its database, so nothing was stored"},
	} {
		var out bytes.Buffer
		e := errorFrom(t.Context(), slog.New(slog.NewTextHandler(&out, nil)), "cancel", fmt.Errorf("%w (thread t1)", tc.err))
		code(t, tc.err.Error(), e, CodeUnavailable)
		if !strings.Contains(e.Message, tc.says) || e.Fix != "try again" {
			t.Errorf("%v became %q, %q", tc.err, e.Message, e.Fix)
		}
		if log := out.String(); !strings.Contains(log, "had to wait for too long") || !strings.Contains(log, "thread t1") ||
			!strings.Contains(log, "op=cancel") || strings.Contains(log, "not available") {
			t.Errorf("%v: the log says %q", tc.err, log)
		}
	}
}

// Whoever submitted learns whether something can be stored, and what to do.
func TestErrorsOfWaitingSubmits(t *testing.T) {
	for _, tc := range []struct {
		err       error
		says, fix string
		logged    bool
	}{
		{inbox.ErrNotInTime, "nothing was stored", "submit it again", false},
		{inbox.ErrStopping, "stopping", "submit it again", false},
		{fmt.Errorf("%w: password=hunter2", inbox.ErrUnknown), "can't tell", "with the same key", true},
	} {
		var out bytes.Buffer
		e := errorFrom(t.Context(), slog.New(slog.NewTextHandler(&out, nil)), "submit", tc.err)
		code(t, tc.err.Error(), e, CodeUnavailable)
		if !strings.Contains(e.Message, tc.says) || !strings.Contains(e.Fix, tc.fix) || strings.Contains(e.Message+e.Fix, "hunter2") {
			t.Errorf("%v became %q, %q", tc.err, e.Message, e.Fix)
		}
		if got := strings.Contains(out.String(), "hunter2"); got != tc.logged {
			t.Errorf("%v: the log says %q", tc.err, out.String())
		}
	}
}

func TestNewChecksOptions(t *testing.T) {
	usual := Options{MaxQueued: 1, MaxTenant: 1, PageSize: 500, Logger: slog.New(slog.DiscardHandler)}
	if _, err := newCommands(nil, nil, usual); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Options){
		"a queue limit of 0":  func(o *Options) { o.MaxQueued = 0 },
		"a tenant limit of 0": func(o *Options) { o.MaxTenant = 0 },
		"a page size of 0":    func(o *Options) { o.PageSize = 0 },
		"no logger":           func(o *Options) { o.Logger = nil },
	} {
		o := usual
		change(&o)
		if _, err := newCommands(nil, nil, o); err == nil || strings.HasPrefix(err.Error(), "command:") { // operators read it
			t.Errorf("New with %s: %v", name, err)
		}
	}
}

// These calls are refused before the store or the engine is used, which
// are nil here.
func TestCallsRefusedUpFront(t *testing.T) {
	ctx := t.Context()
	c, err := newCommands(nil, nil, Options{MaxQueued: 1, MaxTenant: 1, PageSize: 500, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	calls := func(id Identity) map[string]*Error {
		msg := []model.Message{{Text: "hi"}}
		lease := model.Lease{Thread: "t", Epoch: 1, Owner: "r"}
		runtimes := map[string]model.RuntimeInfo{"agent": {}}
		work := func(h RunnerHello) *Error { return c.Work(ctx, id, h, nil) }
		out := map[string]*Error{
			"cancel of nothing": c.Cancel(ctx, id, model.CancelTarget{}),
			"cancel of two":     c.Cancel(ctx, id, model.CancelTarget{Turn: "a", Thread: "b"}),
			"delete of nothing": c.Delete(ctx, id, "", true),

			"work without an id":        work(RunnerHello{Runtimes: runtimes, MaxTurns: 1}),
			"work with a long id":       work(RunnerHello{RunnerID: strings.Repeat("x", 201), Runtimes: runtimes, MaxTurns: 1}),
			"work with a zero byte":     work(RunnerHello{RunnerID: "r\x00", Runtimes: runtimes, MaxTurns: 1}),
			"work: zero in a name":      work(RunnerHello{RunnerID: "r", Runtimes: map[string]model.RuntimeInfo{"a\x00": {}}, MaxTurns: 1}),
			"work: zero in a version":   work(RunnerHello{RunnerID: "r", Runtimes: map[string]model.RuntimeInfo{"a": {Version: "1\x00"}}, MaxTurns: 1}),
			"work without runtimes":     work(RunnerHello{RunnerID: "r", MaxTurns: 1}),
			"work with a nameless one":  work(RunnerHello{RunnerID: "r", Runtimes: map[string]model.RuntimeInfo{"": {}}, MaxTurns: 1}),
			"work without slots":        work(RunnerHello{RunnerID: "r", Runtimes: runtimes}),
			"work: park without replay": work(RunnerHello{RunnerID: "r", Runtimes: map[string]model.RuntimeInfo{"a": {Caps: model.Capabilities{Park: true}}}, MaxTurns: 1}),
		}
		add := func(name string, e *Error) { out[name] = e }
		create := func(name string, scope []string, runtime, bot string) {
			_, e := c.CreateThread(ctx, id, scope, nil, runtime, bot)
			add("create "+name, e)
		}
		create("without a scope", nil, "agent", "")
		create("with a bad scope", []string{"a/b"}, "agent", "")
		create("without a runtime", []string{"a"}, "", "")
		create("with runtime and bot", []string{"a"}, "agent", "bot")
		_, e := c.Submit(ctx, id, "t", nil, "", model.SubmitQueue)
		add("submit without messages", e)
		_, e = c.Submit(ctx, id, "", msg, "", model.SubmitQueue)
		add("submit without a thread", e)
		for _, mode := range []model.SubmitMode{"", "interrupt"} {
			_, e = c.Submit(ctx, id, "t", msg, "", mode)
			add("submit with mode "+string(mode), e)
		}
		for _, key := range []string{"child/x", "job/b/q/1"} {
			_, e = c.Submit(ctx, id, "t", msg, key, model.SubmitQueue)
			if e != nil && e.Code == CodeInvalid && (e.Fix == "" || !strings.Contains(e.Message, "botcore's own")) {
				t.Errorf("a key of botcore's: %+v; want the reason and a fix", e)
			}
			add("submit with the key "+key, e)
		}
		_, _, e = c.PutBot(ctx, id, "", "agent", nil)
		add("a bot without a name", e)
		_, _, e = c.PutBot(ctx, id, "b", "", nil)
		add("a bot without a runtime", e)
		_, e = c.GetBot(ctx, id, "", 0)
		add("reading a bot without a name", e)
		_, e = c.GetBot(ctx, id, "b", -1)
		add("version -1 of a bot", e)
		add("deletion done without a runner", c.DeletionDone(ctx, id, "", 1, "t"))
		add("deletion done without an id", c.DeletionDone(ctx, id, "r", 0, "t"))
		add("deletion done without a take", c.DeletionDone(ctx, id, "r", 1, ""))
		_, e = c.NextTurn(ctx, id, lease, model.RuntimeInfo{Caps: model.Capabilities{Park: true}})
		add("next turn: park without replay", e)
		_, _, e = c.AcceptTurn(ctx, id, lease, "u", model.RuntimeInfo{Caps: model.Capabilities{Park: true}})
		add("accept: park without replay", e)
		_, e = c.SaveRefs(ctx, id, lease, nil, false, "t")
		add("a turn handed back without release", e)
		_, e = c.Answer(ctx, id, "t", "u", "k", json.RawMessage(`{`))
		add("answer that is not JSON", e)
		_, e = c.Answer(ctx, id, "t", "u", "", json.RawMessage(`1`))
		add("answer without a key", e)
		_, _, e = c.ListEvents(ctx, id, "", 0, 0, nil)
		add("events of nothing", e)
		_, _, e = c.ListEvents(ctx, id, "t", -1, 0, nil)
		add("events after -1", e)
		_, _, e = c.ListEvents(ctx, id, "t", 0, -1, nil)
		add("-1 events", e)
		_, e = c.StreamText(ctx, id, lease, "u", "k", -1, "x", false)
		add("text at -1", e)
		_, e = c.Heartbeat(ctx, id, "other", []model.Lease{lease})
		add("heartbeat for another runner", e)
		for name, l := range map[string]model.Lease{
			"no lease": {}, "no epoch": {Thread: "t", Owner: "r"}, "no owner": {Thread: "t", Epoch: 1}, "no thread": {Owner: "r", Epoch: 1},
		} {
			_, e = c.BeginStep(ctx, id, l, "u", "k", model.StepSpec{Effect: model.EffectPure})
			add("begin with "+name, e)
			_, e = c.CommitStep(ctx, id, l, "u", "k", StepCommit{})
			add("commit with "+name, e)
			_, e = c.StreamText(ctx, id, l, "u", "k", 0, "x", false)
			add("text with "+name, e)
			_, e = c.EndTurn(ctx, id, l, "u", TurnEnd{Status: model.TurnDone})
			add("end with "+name, e)
			_, e = c.SaveRefs(ctx, id, l, nil, true, "")
			add("refs with "+name, e)
			_, e = c.GiveUp(ctx, id, l, nil, "u")
			add("give up with "+name, e)
			_, _, e = c.ListEvents(ctx, id, "t", 0, 0, &l)
			add("events with "+name, e)
			_, e = c.NextTurn(ctx, id, l, model.RuntimeInfo{})
			add("next turn with "+name, e)
			_, _, e = c.AcceptTurn(ctx, id, l, "u", model.RuntimeInfo{})
			add("accept with "+name, e)
			add("withdraw with "+name, c.WithdrawOffer(ctx, id, l))
			_, e = c.Heartbeat(ctx, id, l.Owner, []model.Lease{l})
			add("heartbeat with "+name, e)
		}
		return out
	}
	for name, e := range calls(testIdentity(t)) {
		code(t, name, e, CodeInvalid)
	}
	// Without an identity, every operation says so and nothing else.
	for name, e := range calls(Identity{}) {
		code(t, name+", no identity", e, CodeDenied)
	}
}

func testApp(t *testing.T) *App {
	t.Helper()
	cfg, _, err := config.Resolve([]string{"--max-queued=2"}, func(k string) string { return map[string]string{"BOTCORE_TOKEN": testToken}[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	app, err := NewApp(dbtest.Open(t).Store, cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeApp(t, app) })
	return app
}

func TestClientOperations(t *testing.T) {
	ctx, id := t.Context(), testIdentity(t)
	c := testApp(t).Commands
	thread, e := c.CreateThread(ctx, id, []string{"acme"}, nil, "agent", "")
	if e != nil {
		t.Fatal(e)
	}
	msg := []model.Message{{Role: "user", Text: "hi"}}
	first, e := c.Submit(ctx, id, thread, msg, "k", model.SubmitQueue)
	if e != nil || !first.Created || first.Steered {
		t.Fatalf("submit: %+v, %v", first, e)
	}
	again, e := c.Submit(ctx, id, thread, msg, "k", model.SubmitSteer)
	if e != nil || again != (Submitted{Turn: first.Turn}) {
		t.Fatalf("a repeated submit gave %+v, %v; want turn %s and nothing created", again, e, first.Turn)
	}
	// Nothing runs, so there is nothing to steer.
	second, e := c.Submit(ctx, id, thread, msg, "", model.SubmitSteer)
	if e != nil || !second.Created || second.Steered || second.Turn == first.Turn {
		t.Fatalf("a steer with no running turn gave %+v, %v; want a new turn", second, e)
	}
	_, e = c.Submit(ctx, id, thread, msg, "", model.SubmitQueue)
	code(t, "a submit over the queue limit", e, CodeBusy)

	_, e = c.CreateThread(ctx, id, []string{"acme"}, nil, "", "nobody")
	code(t, "a thread for an unknown bot", e, CodeNotFound)
	for _, unknown := range []string{"nope", "00000000-0000-0000-0000-000000000000"} {
		_, e = c.Submit(ctx, id, unknown, msg, "", model.SubmitSteer)
		code(t, "a submit to an unknown thread", e, CodeNotFound)
		_, _, e = c.ListEvents(ctx, id, unknown, 0, 0, nil)
		code(t, "events of an unknown thread", e, CodeNotFound)
		code(t, "cancel of an unknown tree", c.Cancel(ctx, id, model.CancelTarget{Tree: unknown}), CodeNotFound)
		code(t, "delete of an unknown thread", c.Delete(ctx, id, unknown, false), CodeNotFound)
	}
	if e := c.Delete(ctx, id, thread, false); e != nil {
		t.Fatal(e)
	}
	_, _, e = c.ListEvents(ctx, id, thread, 0, 0, nil)
	code(t, "events of a deleted thread", e, CodeNotFound)
}

func TestBots(t *testing.T) {
	ctx, id := t.Context(), testIdentity(t)
	c := testApp(t).Commands
	refs := map[string]string{"model": "m"}
	for n := range 2 { // the second changes nothing
		b, created, e := c.PutBot(ctx, id, "helper", "agent", refs)
		if e != nil || b.Version != 1 || created != (n == 0) {
			t.Fatalf("put bot gave %+v, created %v, %v", b, created, e)
		}
	}
	if b, created, e := c.PutBot(ctx, id, "helper", "agent", nil); e != nil || b.Version != 2 || !created {
		t.Fatalf("a changed bot gave %+v, created %v, %v; want version 2", b, created, e)
	}
	b, e := c.GetBot(ctx, id, "helper", 1)
	if e != nil || b.Runtime != "agent" || b.Refs["model"] != "m" {
		t.Fatalf("version 1 is %+v, %v", b, e)
	}
	_, e = c.GetBot(ctx, id, "helper", 3)
	code(t, "an unknown version", e, CodeNotFound)
	_, _, e = c.PutBot(ctx, id, "helper", "agent", map[string]string{"big": strings.Repeat("x", model.MaxRefBytes+1)})
	code(t, "a ref over the limit", e, CodeInvalid)
	if _, e := c.CreateThread(ctx, id, []string{"acme"}, nil, "", "helper"); e != nil {
		t.Fatal(e)
	}
}

// An error that has a fix keeps it on the way up.
func TestFix(t *testing.T) {
	err := fmt.Errorf("begin: %w", &model.FixError{Err: fmt.Errorf("%w: no", model.ErrInvalid), Fix: "do that"})
	if e := errorFrom(t.Context(), slog.New(slog.DiscardHandler), "op", err); e.Code != CodeInvalid || e.Fix != "do that" {
		t.Fatalf("got %+v; want an invalid error with its fix", e)
	}
}

// A cancel that comes too late for steer input says what is left to cancel.
func TestFixOfTakenSteer(t *testing.T) {
	err := fmt.Errorf("cancel: %w", &store.SteerTakenError{Turn: "a", To: "b"})
	e := errorFrom(t.Context(), slog.New(slog.DiscardHandler), "op", err)
	if e.Code != CodeInvalid || !strings.Contains(e.Message, "a running turn has already taken the input: that of turn a went to turn b") ||
		e.Fix != "cancel turn b to stop the work" {
		t.Fatalf("got %+v", e)
	}
}

type sink struct{}

func (sink) Send(context.Context, model.Work) error { return nil }

func TestWorkRegistersUntilItEnds(t *testing.T) {
	app, id := testApp(t), testIdentity(t)
	hello := RunnerHello{RunnerID: "r", Runtimes: map[string]model.RuntimeInfo{"agent": {Version: "v1"}}, MaxTurns: 1}
	start := func(ctx context.Context) chan *Error {
		done := make(chan *Error, 1)
		go func() { done <- app.Commands.Work(ctx, id, hello, sink{}) }()
		return done
	}
	returned := func(done chan *Error) {
		t.Helper()
		if e := await.Get(t, "Work to return", done); e != nil {
			t.Fatal(e)
		}
	}
	registered := func(not *dispatch.Runner) *dispatch.Runner {
		t.Helper()
		var rn *dispatch.Runner
		await.Until(t, "the runner to be registered", func() bool { rn = app.eng.Runners.ByID("r"); return rn != nil && rn != not })
		return rn
	}
	first := start(t.Context())
	old := registered(nil)
	ctx, cancel := context.WithCancel(t.Context())
	second := start(ctx) // the same runner dials in again
	registered(old)
	returned(first)
	if app.eng.Runners.ByID("r") == nil {
		t.Fatal("the end of the old stream removed the new one")
	}
	cancel()
	returned(second)
	if app.eng.Runners.ByID("r") != nil {
		t.Fatal("the runner is still registered")
	}
}

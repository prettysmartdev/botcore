package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	tokenform "github.com/prettysmartdev/botcore/server/token"
)

// accessRig is an instance and the tokens of its database.
type accessRig struct {
	*testing.T
	app *App
	db  *dbtest.DB
	st  store.Store
	tok *Tokens

	looks *looks         // what the app asks st
	calls sync.WaitGroup // those that go on until the test ends
}

// closeApp closes an App whose calls have ended.
func closeApp(t testing.TB, app *App) {
	t.Helper()
	if err := app.Close(); err != nil {
		t.Error(err)
	}
}

// looks counts what tells a test that something had its chance.
type looks struct {
	store.Store
	ready, tokens atomic.Int64 // calls of Ready and of GoodTokens that are over
}

func (l *looks) Ready(ctx context.Context, rts []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	defer l.ready.Add(1)
	return l.Store.Ready(ctx, rts, runners, limit, perTenant)
}

func (l *looks) GoodTokens(ctx context.Context, ids []string) ([]string, error) {
	defer l.tokens.Add(1)
	return l.Store.GoodTokens(ctx, ids)
}

// more waits until n has grown by so many.
func more(t testing.TB, what string, n *atomic.Int64, by int64) {
	t.Helper()
	from := n.Load()
	await.Until(t, what, func() bool { return n.Load() >= from+by })
}

func newAccessRig(t *testing.T) *accessRig {
	t.Helper()
	return newLeasingRig(t, "30s")
}

// newLeasingRig is newAccessRig with a length for the leases.
func newLeasingRig(t *testing.T, lease string) *accessRig {
	t.Helper()
	return newRigOf(t, lease, dbtest.Key)
}

// newRigOf is newLeasingRig for the installation that has this key.
func newRigOf(t *testing.T, lease string, key instkey.Key) *accessRig {
	t.Helper()
	cfg, _, err := config.Resolve(nil, func(k string) string {
		return map[string]string{"BOTCORE_TOKEN": testToken, "BOTCORE_SWEEP_INTERVAL": "50ms", "BOTCORE_LEASE_TTL": lease}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = key
	db := dbtest.Open(t)
	st := db.Store
	counts := &looks{Store: st}
	log := slog.New(slog.DiscardHandler)
	app, err := NewApp(counts, cfg, AppOptions{Logger: log, TokenTTL: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	r := &accessRig{T: t, app: app, db: db, st: st, tok: &Tokens{st: st, log: log}, looks: counts}
	t.Cleanup(func() {
		r.calls.Wait() // the test's context has ended
		closeApp(t, app)
	})
	return r
}

func (r *accessRig) create(n NewToken) (id, token string) {
	r.Helper()
	tok, token, e := r.tok.Create(r.Context(), Local(), n)
	if e != nil {
		r.Fatal(e)
	}
	return tok.ID, token
}

func (r *accessRig) identify(token string, grants ...string) Identity {
	r.Helper()
	id, e := r.app.Access.Identify(r.Context(), Credentials{Token: token, Grants: grants, Version: ProtocolVersion})
	if e != nil {
		r.Fatal(e)
	}
	return id
}

func (r *accessRig) thread(runtime string, scope ...string) string {
	r.Helper()
	th, e := r.app.Commands.CreateThread(r.Context(), Local(), scope, nil, runtime, "")
	if e != nil {
		r.Fatal(e)
	}
	return th
}

func (r *accessRig) submit(thread string) string {
	r.Helper()
	sent, e := r.app.Commands.Submit(r.Context(), Local(), thread, hi, "", model.SubmitQueue)
	if e != nil {
		r.Fatal(e)
	}
	return sent.Turn
}

var hi = []model.Message{{Role: "user", Text: "hi"}}

func TestIdentify(t *testing.T) {
	r := newAccessRig(t)
	a := r.app.Access
	id, service := r.create(NewToken{Kind: "service", Scope: []string{"acme"}, Verbs: []string{"read"}})
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"r"}, Tenants: []string{"acme"}})
	_, admin := r.create(NewToken{Kind: "admin"})
	_, other := r.create(NewToken{Kind: "admin"})
	for token, want := range map[string]model.TokenKind{testToken: model.TokenAdmin, admin: model.TokenAdmin,
		service: model.TokenService, runner: model.TokenRunner} {
		got, e := a.Identify(t.Context(), Credentials{Token: token, Version: ProtocolVersion})
		if e != nil || got.kind != want {
			t.Errorf("a %s token: kind %q, %v", want, got.kind, e)
		}
	}
	wrong := []string{"", "wrong", testToken + " ", testToken[:len(testToken)-1], service + "x", service[:len(service)-1], strings.ToUpper(service),
		"bct_" + id + "_", "bct_" + id, "bct__x", "bct_" + strings.Repeat("a", 12) + "_x", strings.TrimPrefix(service, "bct_"),
		// The id of one with the secret of another.
		"bct_" + id + other[len("bct_")+12:], "bct_%%%%%%%%%%%%_x", "bct_\x00aaaaaaaaaaa_x"}
	for _, token := range wrong {
		got, e := a.Identify(t.Context(), Credentials{Token: token, Version: ProtocolVersion})
		code(t, fmt.Sprintf("token %q", token), e, CodeUnauthenticated)
		if got.kind != "" {
			t.Errorf("token %q gave an identity", token)
		}
		if e != nil && len(token) > 5 && strings.Contains(e.Message+e.Fix, token) {
			t.Errorf("the error shows the token: %v", e)
		}
	}
	for _, version := range []string{"", "0", "1", "3", "2.0"} {
		for name, identify := range map[string]func(Credentials) (Identity, *Error){
			"network": func(c Credentials) (Identity, *Error) { return a.Identify(t.Context(), c) }, "local": a.Local} {
			got, e := identify(Credentials{Token: testToken, Version: version})
			code(t, name+" version "+version, e, CodeUnsupportedVersion)
			if got.kind != "" || e != nil && !strings.Contains(e.Message, version) {
				t.Errorf("version %s: identity %v, error %v; want none and the version named", version, got, e)
			}
		}
	}

	// Without BOTCORE_TOKEN, nothing but a stored token gets in.
	bare := newAccess(r.st, "", slog.New(slog.DiscardHandler))
	for _, token := range []string{"", testToken} {
		_, e := bare.Identify(t.Context(), Credentials{Token: token, Version: ProtocolVersion})
		code(t, "no bootstrap token", e, CodeUnauthenticated)
	}
	if _, e := bare.Identify(t.Context(), Credentials{Token: admin, Version: ProtocolVersion}); e != nil {
		t.Error(e)
	}
}

func TestOnlyTheHashIsStored(t *testing.T) {
	r := newAccessRig(t)
	id, token := r.create(NewToken{Kind: "admin", Name: "ops"})
	stored, err := r.st.Token(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	all, _ := json.Marshal(stored)
	secret := token[strings.LastIndex(token, "_")+1:]
	if len(secret) < 26 || strings.Contains(string(all), secret) || len(stored.Hash) != 64 {
		t.Errorf("the store has %s for a token with the secret %q", all, secret)
	}
}

func TestNarrow(t *testing.T) {
	r := newAccessRig(t)
	_, token := r.create(NewToken{Kind: "service", Scope: []string{"acme", "eng"}, Verbs: []string{"read", "write"}})
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"r"}, Tenants: []string{"acme"}})
	a := r.app.Access
	for _, tc := range []struct {
		token, grant string
		want         Code // 0 if it is accepted
	}{
		{token, "read,write;acme/eng", 0},
		{token, "read;acme/eng/u1", 0},
		{token, "read;acme", CodeDenied},
		{token, "read;acme/engineering", CodeDenied},
		{token, "read;acme/sales", CodeDenied},
		{token, "read,decide;acme/eng", CodeDenied},
		{token, "decide;acme/eng/u1", CodeDenied},
		{token, "nonsense", CodeInvalid},
		{token, "", CodeInvalid}, // an empty header is not no header
		{token, ";acme/eng", CodeInvalid},
		{testToken, "decide;other", 0},
		{testToken, "read;", CodeInvalid},
		{runner, "read;acme", CodeDenied},
	} {
		id, e := a.Identify(t.Context(), Credentials{Token: tc.token, Grants: []string{tc.grant}, Version: ProtocolVersion})
		if tc.want == 0 {
			if e != nil || id.grant.String() != tc.grant || id.kind != model.TokenService {
				t.Errorf("%q: %+v, %v", tc.grant, id, e)
			}
			continue
		}
		code(t, tc.grant, e, tc.want)
		if id.kind != "" {
			t.Errorf("%q was refused and gave an identity", tc.grant)
		}
	}
	_, e := a.Identify(t.Context(), Credentials{Token: token, Grants: []string{"read;acme/eng", "read;acme/eng"}, Version: ProtocolVersion})
	code(t, "two grants", e, CodeInvalid)
	// A grant that was narrowed can't be widened again, whoever had it first.
	id, e := a.Local(Credentials{Grants: []string{"read;acme/eng"}, Version: ProtocolVersion})
	if e != nil {
		t.Fatal(e)
	}
	_, e = id.Narrow(Grant{Scope: model.Scope{"acme"}, Verbs: []Verb{VerbRead}})
	code(t, "a wider scope", e, CodeDenied)
	_, e = id.Narrow(Grant{Scope: model.Scope{"acme", "eng"}, Verbs: []Verb{VerbRead, VerbWrite}})
	code(t, "another verb", e, CodeDenied)
	_, e = Identity{}.Narrow(Grant{Scope: model.Scope{"acme"}, Verbs: []Verb{VerbRead}})
	code(t, "nobody", e, CodeDenied)
	if !id.Allows(VerbRead, model.Scope{"acme", "eng"}) || id.Allows(VerbRead, model.Scope{"acme"}) || (Identity{}).Allows(VerbRead, nil) ||
		!Local().Allows(VerbDecide, model.Scope{"x"}) {
		t.Error("Allows is wrong")
	}
}

// clientOps is every client operation, with the verb it needs. Each names what
// it works on.
var clientOps = []struct {
	name string
	verb Verb
	run  func(ctx context.Context, c *Commands, id Identity, thread, turn string) *Error
}{
	{"submit", VerbWrite, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		_, e := c.Submit(ctx, id, thread, hi, "", model.SubmitQueue)
		return e
	}},
	{"steer", VerbWrite, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		_, e := c.Submit(ctx, id, thread, hi, "", model.SubmitSteer)
		return e
	}},
	{"list events", VerbRead, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		_, _, e := c.ListEvents(ctx, id, thread, 0, 0, nil)
		return e
	}},
	{"list turns", VerbRead, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		_, e := c.ListTurns(ctx, id, thread, 0, "")
		return e
	}},
	{"subscribe to a thread", VerbRead, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		return begins(ctx, c, id, model.Selector{Thread: thread})
	}},
	{"subscribe to a tree", VerbRead, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		return begins(ctx, c, id, model.Selector{Tree: thread})
	}},
	{"answer", VerbDecide, func(ctx context.Context, c *Commands, id Identity, thread, turn string) *Error {
		_, e := c.Answer(ctx, id, thread, turn, "q", json.RawMessage(`1`))
		return e
	}},
	{"cancel a turn", VerbWrite, func(ctx context.Context, c *Commands, id Identity, _, turn string) *Error {
		return c.Cancel(ctx, id, model.CancelTarget{Turn: turn})
	}},
	{"cancel a thread", VerbWrite, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		return c.Cancel(ctx, id, model.CancelTarget{Thread: thread})
	}},
	{"cancel a tree", VerbWrite, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		return c.Cancel(ctx, id, model.CancelTarget{Tree: thread})
	}},
	{"delete a tree", VerbWrite, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		return c.Delete(ctx, id, thread, true)
	}},
	{"delete", VerbWrite, func(ctx context.Context, c *Commands, id Identity, thread, _ string) *Error {
		return c.Delete(ctx, id, thread, false)
	}},
}

func grantOf(scope model.Scope, verbs ...Verb) string {
	return Grant{Scope: scope, Verbs: verbs}.String()
}

func without(v Verb) (out []Verb) {
	for _, o := range model.Verbs {
		if o != v {
			out = append(out, o)
		}
	}
	return out
}

func TestEveryClientOperationIsChecked(t *testing.T) {
	r := newAccessRig(t)
	c := r.app.Commands
	thread := r.thread("agent", "acme", "eng")
	turn := r.submit(thread)
	const unknown = "00000000-0000-4000-8000-000000000000"
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	before, last, e := c.ListEvents(t.Context(), Local(), thread, 0, 0, nil)
	if e != nil {
		t.Fatal(e)
	}
	for _, op := range clientOps {
		// The verb is missing: denied, and the same for a thread that isn't there.
		id := r.identify(testToken, grantOf(model.Scope{"acme"}, without(op.verb)...))
		here := op.run(t.Context(), c, id, thread, turn)
		code(t, op.name+" without the verb", here, CodeDenied)
		there := op.run(t.Context(), c, id, unknown, unknown)
		if here != nil && (there == nil || *here != *there || !strings.Contains(here.Message, string(op.verb))) {
			t.Errorf("%s: %v and for an unknown thread %v; want the same, with the verb", op.name, here, there)
		}
		code(t, op.name+" by nobody", op.run(t.Context(), c, Identity{}, thread, turn), CodeDenied)
		code(t, op.name+" by a runner", op.run(t.Context(), c, r.identify(runner), thread, turn), CodeDenied)
		// The scope is just outside: as if there were no such thread.
		for _, scope := range []model.Scope{{"other"}, {"acme", "sales"}, {"acme", "engineering"}, {"acme", "en"}, {"acme", "eng", "u1"}, {"acm"}, {"%"}} {
			id := r.identify(testToken, grantOf(scope, model.Verbs...))
			here := op.run(t.Context(), c, id, thread, turn)
			code(t, fmt.Sprintf("%s from %q", op.name, scope), here, CodeNotFound)
			there := op.run(t.Context(), c, id, unknown, unknown)
			if here == nil || there == nil {
				continue
			}
			same := strings.NewReplacer(thread, unknown, turn, unknown)
			if there.Code != here.Code || same.Replace(here.Message) != there.Message || here.Fix != there.Fix {
				t.Errorf("%s from %q tells that the thread exists: %v; for an unknown one %v", op.name, scope, here, there)
			}
		}
	}
	// Nothing of that did anything.
	after, now, e := c.ListEvents(t.Context(), Local(), thread, 0, 0, nil)
	if e != nil || now != last || len(after) != len(before) {
		t.Fatalf("the refused calls left %d events, %v; want %d", len(after), e, len(before))
	}

	// With the verb alone, at the scope or above it, each works.
	for _, scope := range []model.Scope{{"acme"}, {"acme", "eng"}} {
		for _, op := range clientOps {
			thread := r.thread("agent", "acme", "eng")
			turn := r.submit(thread)
			e := op.run(t.Context(), c, r.identify(testToken, grantOf(scope, op.verb)), thread, turn)
			if op.verb == VerbDecide && e != nil && strings.Contains(e.Message, "has not asked") {
				e = nil // the answer got to the thread
			}
			if e != nil {
				t.Errorf("%s with %q on %q: %v", op.name, op.verb, scope, e)
			}
		}
	}
}

func TestCreateWithinTheGrant(t *testing.T) {
	r := newAccessRig(t)
	create := func(id Identity, scope ...string) *Error {
		_, e := r.app.Commands.CreateThread(t.Context(), id, scope, nil, "agent", "")
		return e
	}
	id := r.identify(testToken, "write;acme/eng")
	for _, scope := range [][]string{{"acme", "eng"}, {"acme", "eng", "u1"}} {
		if e := create(id, scope...); e != nil {
			t.Errorf("%q: %v", scope, e)
		}
	}
	for _, scope := range [][]string{{"acme"}, {"acme", "sales"}, {"acme", "engineering"}, {"other"}} {
		code(t, fmt.Sprintf("create in %q", scope), create(id, scope...), CodeDenied)
	}
	code(t, "create without write", create(r.identify(testToken, "read,decide;acme/eng"), "acme", "eng"), CodeDenied)
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	code(t, "create by a runner", create(r.identify(runner), "acme"), CodeDenied)
}

func TestBotAccess(t *testing.T) {
	r := newAccessRig(t)
	c := r.app.Commands
	put := func(id Identity) *Error {
		_, _, e := c.PutBot(t.Context(), id, "helper", "agent", map[string]string{"model": "m"})
		return e
	}
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	for name, id := range map[string]Identity{"a service": r.identify(testToken, "read,write,decide;acme"), "a runner": r.identify(runner), "nobody": {}} {
		code(t, "put by "+name, put(id), CodeDenied)
	}
	if e := put(Local()); e != nil {
		t.Fatal(e)
	}
	if b, e := c.GetBot(t.Context(), Local(), "helper", 0); e != nil || b.Refs["model"] != "m" {
		t.Errorf("an admin gets %+v, %v", b, e)
	}
	if b, e := c.GetBot(t.Context(), r.identify(testToken, "read;acme"), "helper", 0); e != nil || b.Runtime != "agent" || len(b.Refs) != 0 {
		t.Errorf("a service gets %+v, %v; want the bot without its refs", b, e)
	}
	_, e := c.GetBot(t.Context(), r.identify(testToken, "write,decide;acme"), "helper", 0)
	code(t, "get without read", e, CodeDenied)
	_, e = c.GetBot(t.Context(), r.identify(runner), "helper", 0)
	code(t, "get by a runner", e, CodeDenied)
}

func TestTokenOperationsNeedAnAdmin(t *testing.T) {
	r := newAccessRig(t)
	for name, id := range map[string]Identity{"nobody": {}, "a grant": r.identify(testToken, "read,write,decide;acme")} {
		_, _, e := r.tok.Create(t.Context(), id, NewToken{Kind: "admin"})
		code(t, "create by "+name, e, CodeDenied)
		made, token := tokenform.New()
		_, _, e = r.tok.Add(t.Context(), id, NewToken{Kind: "admin"}, made, tokenform.Hash(token))
		code(t, "add by "+name, e, CodeDenied)
		_, e = r.tok.RuntimeIDs(t.Context(), id, []string{"agent"})
		code(t, "the identifiers of runtimes for "+name, e, CodeDenied)
		_, e = r.tok.List(t.Context(), id)
		code(t, "list by "+name, e, CodeDenied)
		_, e = r.tok.Revoke(t.Context(), id, "x")
		code(t, "revoke by "+name, e, CodeDenied)
	}
	_, _, e := r.tok.Create(t.Context(), Local(), NewToken{Kind: "service", Verbs: []string{"read"}})
	code(t, "a service token without a scope", e, CodeInvalid)
	_, e = r.tok.Revoke(t.Context(), Local(), "bct_secret")
	code(t, "an unknown id", e, CodeNotFound)
	if strings.Contains(e.Message, "secret") {
		t.Errorf("the error shows what may be a token: %v", e)
	}
}

// A token that botcore only knows the hash of lets its owner in, with what it was
// stored with and no more.
func TestAddedToken(t *testing.T) {
	r := newAccessRig(t)
	made, token := tokenform.New()
	if _, added, e := r.tok.Add(t.Context(), Local(), NewToken{Kind: "service", Scope: []string{"acme"}, Verbs: []string{"read"}}, made, tokenform.Hash(token)); e != nil || added != TokenAdded {
		t.Fatalf("%s, %v", added, e)
	}
	id := r.identify(token)
	if !id.Allows(VerbRead, model.Scope{"acme", "a"}) || id.Allows(VerbWrite, model.Scope{"acme"}) || id.Allows(VerbRead, model.Scope{"other"}) {
		t.Errorf("the token gives %+v", id)
	}
	_, e := r.app.Access.Identify(t.Context(), Credentials{Token: token + "A", Version: ProtocolVersion})
	code(t, "another secret", e, CodeUnauthenticated)
	// Two that add the same at once are both right.
	made, token = tokenform.New()
	var all [8]Added
	var wg sync.WaitGroup
	for i := range all {
		wg.Go(func() {
			_, all[i], _ = r.tok.Add(t.Context(), Local(), NewToken{Kind: "admin"}, made, tokenform.Hash(token))
		})
	}
	wg.Wait()
	slices.Sort(all[:])
	if all[0] != TokenAdded || all[1] != TokenExists || all[7] != TokenExists {
		t.Errorf("eight at once came to %q", all)
	}
}

// mail takes what a runner is sent.
type mail chan model.Work

func (b mail) Send(_ context.Context, w model.Work) error { b <- w; return nil }

func (r *accessRig) work(id Identity, name string, slots int, runtimes ...string) (mail, chan *Error) {
	in, done := make(mail, 100), make(chan *Error, 1)
	h := RunnerHello{RunnerID: name, MaxTurns: slots, Runtimes: map[string]model.RuntimeInfo{}}
	for _, rt := range runtimes {
		h.Runtimes[rt] = model.RuntimeInfo{Version: "v1", Caps: model.Capabilities{Replay: true, Park: true}}
	}
	r.calls.Go(func() { done <- r.app.Commands.Work(r.Context(), id, h, in) })
	return in, done
}

func (r *accessRig) run() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = r.app.Run(ctx) }()
	r.Cleanup(func() { cancel(); <-done })
}

func (r *accessRig) got(in mail) model.Work {
	r.Helper()
	return await.Get(r, "something for the runner", in)
}

// accept accepts a turn for the runner that was offered it.
func (r *accessRig) accept(id Identity, o *model.Offer) *model.Assignment {
	r.Helper()
	if o == nil {
		r.Fatal("the runner was offered nothing")
	}
	a, next, e := r.app.Commands.AcceptTurn(r.Context(), id, o.Lease, o.Turn, testRuntime)
	if e != nil || a == nil || next != nil || a.Lease != o.Lease || a.Turn.ID != o.Turn {
		r.Fatalf("accepting %+v gave %+v, %+v, %v", o, a, next, e)
	}
	return a
}

var testRuntime = model.RuntimeInfo{Version: "v1", Caps: model.Capabilities{Replay: true, Park: true}}

func (r *accessRig) nothing(what string, in mail) {
	r.Helper()
	// Each look for work comes after what the one before it found was handed out.
	more(r, "the app to look for work ten times", &r.looks.ready, 10)
	select {
	case w := <-in:
		r.Errorf("%s: the runner was sent %+v", what, w)
	default:
	}
}

func TestRunnerTokenAtWork(t *testing.T) {
	r := newAccessRig(t)
	_, token := r.create(NewToken{Kind: "runner", Runtimes: []string{"a", "b"}, Tenants: []string{"acme"}})
	id := r.identify(token)
	refused := func(id Identity, runtimes ...string) *Error {
		_, done := r.work(id, "r", 1, runtimes...)
		select {
		case e := <-done:
			return e
		case <-time.After(10 * time.Second):
			return nil
		}
	}
	code(t, "a runtime that the token doesn't name", refused(id, "a", "c"), CodeDenied)
	code(t, "a service at Work", refused(r.identify(testToken, "read,write,decide;acme"), "a"), CodeDenied)
	code(t, "nobody at Work", refused(Identity{}, "a"), CodeDenied)
}

// A runner gets the turns, wakes, cancels, deletions and events of the threads
// that its token names, and none of any other.
func TestRunnerTokenGetsOnlyItsOwn(t *testing.T) {
	r := newAccessRig(t)
	_, acmeToken := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	_, otherToken := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"other"}})
	acme, other := r.identify(acmeToken), r.identify(otherToken)
	c, ctx := r.app.Commands, t.Context()

	foreign := r.thread("agent", "other")
	foreignTurn := r.submit(foreign)
	similar := r.thread("agent", "acme2")
	r.submit(similar)
	r.submit(r.thread("agent2", "acme")) // its tenant, on another runtime
	gone := r.thread("agent", "other")
	if e := c.Delete(ctx, Local(), gone, false); e != nil {
		t.Fatal(e)
	}
	in, _ := r.work(acme, "same", 5, "agent")
	r.run()
	r.nothing("work of others", in)

	mine := r.thread("agent", "acme", "eng")
	r.submit(mine)
	o := r.got(in).Offer
	if o == nil || o.Lease.Thread != mine || o.Lease.Owner != "same" {
		t.Fatalf("the runner was sent %+v; want its thread, and its own id in the lease", o)
	}
	r.accept(acme, o)

	// Another token's runner under the same id is another runner.
	otherIn, _ := r.work(other, "same", 5, "agent")
	var theirs *model.Offer
	var deletion *model.Deletion
	for theirs == nil || deletion == nil {
		w := r.got(otherIn)
		if w.Offer != nil {
			theirs = w.Offer
		}
		if w.Deleted != nil {
			deletion = w.Deleted
		}
	}
	if theirs.Lease.Thread != foreign || deletion.Thread != gone {
		t.Fatalf("the other runner has %+v and %+v", theirs, deletion)
	}
	if r.app.eng.Runners.ByID(acme.owner("same")) == nil {
		t.Error("a runner with another token took the connection over")
	}

	// It has the other's lease, word for word, and can do nothing with it.
	calls := func(id Identity, l model.Lease, turnID string) map[string]*Error {
		out := map[string]*Error{}
		_, _, out["accept"] = c.AcceptTurn(ctx, id, l, turnID, testRuntime)
		_, out["begin"] = c.BeginStep(ctx, id, l, turnID, "k", model.StepSpec{Effect: model.EffectPure})
		_, out["text"] = c.StreamText(ctx, id, l, turnID, "k", 0, "x", false)
		_, out["early text"] = c.StreamText(ctx, id, l, turnID, "k", 1, "y", true)
		_, out["commit"] = c.CommitStep(ctx, id, l, turnID, "k", StepCommit{Value: json.RawMessage(`1`)})
		_, out["refs"] = c.SaveRefs(ctx, id, l, map[string]string{"x": "y"}, false, "")
		_, _, out["events"] = c.ListEvents(ctx, id, l.Thread, 0, 0, &l)
		_, out["next"] = c.NextTurn(ctx, id, l, testRuntime)
		_, out["end"] = c.EndTurn(ctx, id, l, turnID, TurnEnd{Status: model.TurnDone})
		return out
	}
	for name, e := range calls(acme, theirs.Lease, foreignTurn) {
		code(t, name+" with another token's lease", e, CodeLeaseLost)
	}
	service := r.identify(testToken, "read,write,decide;other")
	for name, e := range calls(service, theirs.Lease, foreignTurn) {
		code(t, name+" by a service", e, CodeDenied)
	}
	_, e := c.GiveUp(ctx, acme, theirs.Lease, nil, foreignTurn)
	code(t, "give up with another token's lease", e, CodeLeaseLost)
	_, e = c.GiveUp(ctx, service, theirs.Lease, nil, foreignTurn)
	code(t, "give up by a service", e, CodeDenied)
	// Neither can it have the offer taken back.
	if e := c.WithdrawOffer(ctx, acme, theirs.Lease); e != nil {
		t.Error(e)
	}
	code(t, "withdraw by a service", c.WithdrawOffer(ctx, service, theirs.Lease), CodeDenied)
	if p, err := r.st.Peek(ctx, foreign); err != nil || p.Owner != other.owner("same") || p.Accepted {
		t.Errorf("the thread is %+v, %v; want it still offered to the other runner", p, err)
	}
	states, e := c.Heartbeat(ctx, acme, "same", []model.Lease{theirs.Lease})
	if e != nil || len(states) != 1 || !states[0].Lost {
		t.Errorf("a heartbeat with another token's lease: %+v, %v; want it lost", states, e)
	}
	forged := theirs.Lease
	forged.Owner = other.owner("same")
	_, e = c.SaveRefs(ctx, acme, forged, nil, true, "")
	code(t, "the owner's full name", e, CodeLeaseLost)

	// Neither can it confirm the deletion.
	if e := c.DeletionDone(ctx, acme, "same", deletion.ID, deletion.Take); e != nil {
		t.Error(e)
	}
	left := func() (n int) {
		r.db.Row(t, []any{&n}, `SELECT count(*) FROM deletions`)
		return n
	}
	if n := left(); n != 1 {
		t.Errorf("%d deletions are left; want the one", n)
	}
	if e := c.DeletionDone(ctx, other, "same", deletion.ID, deletion.Take); e != nil || left() != 0 {
		t.Errorf("the right runner's confirmation: %v, and %d are left", e, left())
	}

	// It reads the events of its own thread alone.
	if _, _, e := c.ListEvents(ctx, acme, mine, 0, 0, &o.Lease); e != nil {
		t.Error(e)
	}
	for _, th := range []string{foreign, similar} {
		_, _, e = c.ListEvents(ctx, acme, th, 0, 0, &o.Lease)
		code(t, "another tenant's events", e, CodeNotFound)
	}

	// The owner itself works as ever, and holds the thread after the turn.
	states, e = c.Heartbeat(ctx, other, "same", []model.Lease{theirs.Lease})
	if e != nil || len(states) != 1 || states[0].Lost {
		t.Errorf("the owner's heartbeat: %+v, %v", states, e)
	}
	for name, e := range calls(other, theirs.Lease, foreignTurn) {
		if e != nil {
			t.Errorf("the owner's %s: %v", name, e)
		}
	}
	// A wake for the thread it holds goes to it, and to nobody else.
	r.submit(foreign)
	for {
		if w := r.got(otherIn); w.Wake != nil && w.Wake.Thread == foreign {
			break
		}
	}
	r.nothing("the other's wake", in)
	next, e := c.NextTurn(ctx, other, theirs.Lease, testRuntime)
	if e != nil || next == nil || next.Lease != theirs.Lease {
		t.Fatalf("the owner's next turn: %+v, %v; want its own lease back", next, e)
	}
	r.accept(other, next)
	// Every answer that offers a turn names the owner as the owner knows itself.
	after := r.submit(foreign)
	ended, e := c.EndTurn(ctx, other, next.Lease, next.Turn, TurnEnd{Status: model.TurnDone})
	if e != nil || ended == nil || ended.Turn != after || ended.Lease != theirs.Lease {
		t.Errorf("the end of the owner's turn: %+v, %v; want the next one under its own lease", ended, e)
	}
	_, instead, e := c.AcceptTurn(ctx, other, next.Lease, next.Turn, testRuntime)
	if e != nil || instead == nil || instead.Turn != after || instead.Lease != theirs.Lease {
		t.Errorf("accepting a turn that has ended: %+v, %v; want the next one under its own lease", instead, e)
	}
}

// heldBy makes a thread with a turn that a runner is running, on the runtime
// "agent" for the tenant acme.
func (r *accessRig) heldBy(id Identity, runner string) (l model.Lease, turnID string) {
	r.Helper()
	thread := r.thread("agent", "acme")
	turnID = r.submit(thread)
	l, _ = r.take(id, thread, runner)
	return l, turnID
}

// take gives a runner a thread, and starts the turn that waits or was cut off
// there. The lease is as the runner knows it.
func (r *accessRig) take(id Identity, thread, runner string) (_ model.Lease, turnID string) {
	r.Helper()
	l, err := r.st.Claim(r.Context(), thread, id.owner(runner), time.Minute)
	if err != nil || l == nil {
		r.Fatalf("claim: %v, %v", l, err)
	}
	if err := r.st.Fenced(r.Context(), *l, func(f store.Fenced) error {
		head, err := f.HeadTurn(r.Context())
		if err != nil {
			return err
		}
		turnID = head.ID
		_, err = f.StartTurn(r.Context(), head.ID, "v1", model.Capabilities{Replay: true, Park: true})
		return err
	}); err != nil {
		r.Fatal(err)
	}
	l.Owner = runner
	return *l, turnID
}

func spawned(t *testing.T, out model.Outcome, e *Error) string {
	t.Helper()
	if e != nil || out.Done == nil {
		t.Fatalf("spawn: %+v, %v", out, e)
	}
	var v struct {
		ID string `json:"thread_id"`
	}
	if err := json.Unmarshal(out.Done.Value, &v); err != nil || v.ID == "" {
		t.Fatalf("spawn gave %s, %v", out.Done.Value, err)
	}
	return v.ID
}

// A runner reads the thread that it holds, its parent and its children. That
// its token names the runtime and the tenant of another thread is not enough.
func TestRunnerReadsOnlyWhatItHolds(t *testing.T) {
	r := newAccessRig(t)
	c, ctx := r.app.Commands, t.Context()
	_, token := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	_, twin := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	id := r.identify(token)
	spawn := func(l model.Lease, turnID, key string) string {
		out, e := c.BeginStep(ctx, id, l, turnID, key, model.StepSpec{Spawn: &model.Spawn{Runtime: "agent", Input: hi}})
		return spawned(t, out, e)
	}
	parent, parentTurn := r.heldBy(id, "r1")
	middle, sibling := spawn(parent, parentTurn, "middle"), spawn(parent, parentTurn, "sibling")
	l, middleTurn := r.take(id, middle, "r2")
	child := spawn(l, middleTurn, "child")
	stranger, _ := r.heldBy(id, "r3")

	list := func(id Identity, thread string, l *model.Lease) *Error {
		_, _, e := c.ListEvents(ctx, id, thread, 0, 0, l)
		return e
	}
	for name, thread := range map[string]string{"its thread": middle, "the parent": parent.Thread, "the child": child} {
		if e := list(id, thread, &l); e != nil {
			t.Errorf("%s: %v", name, e)
		}
		// The program that holds the database gets the same answer.
		admin := l
		admin.Owner = id.owner(l.Owner)
		if e := list(Local(), thread, &admin); e != nil {
			t.Errorf("%s, for an admin: %v", name, e)
		}
		e := list(id, thread, nil)
		code(t, name+" without a lease", e, CodeDenied)
		if e != nil && !strings.Contains(e.Fix, "lease") {
			t.Errorf("the fix is %q", e.Fix)
		}
		code(t, name+" with another token", list(r.identify(twin), thread, &l), CodeLeaseLost)
		code(t, name+" for a service", list(r.identify(testToken, "read,write,decide;acme"), thread, &l), CodeDenied)
	}
	for name, thread := range map[string]string{"a sibling": sibling, "another thread that it holds": stranger.Thread, "no thread": "00000000-0000-4000-8000-000000000000"} {
		code(t, name, list(id, thread, &l), CodeNotFound)
	}
	late := l
	late.Epoch++
	code(t, "another epoch", list(id, middle, &late), CodeLeaseLost)
	if _, e := c.SaveRefs(ctx, id, l, nil, true, ""); e != nil {
		t.Fatal(e)
	}
	code(t, "a thread that was given up", list(id, middle, &l), CodeLeaseLost)
}

// A runner's turn starts children on the runtimes that the token names and on
// those that it lists for this. For any other, the step is refused, nothing of
// the child is stored, and the turn goes on.
func TestSpawnWithinTheToken(t *testing.T) {
	r := newAccessRig(t)
	c, ctx := r.app.Commands, t.Context()
	var out output
	c.log = out.log()
	for name, runtime := range map[string]string{"own-bot": "agent", "listed-bot": "listed", "other-bot": "secret-runtime"} {
		if _, _, e := c.PutBot(ctx, Local(), name, runtime, nil); e != nil {
			t.Fatal(e)
		}
	}
	_, plain := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	_, more := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}, Spawns: []string{"listed"}})
	runtimes := map[string]string{"listed-bot": "listed", "other-bot": "secret-runtime"}
	stored := func() (n [3]int) {
		r.db.Row(t, []any{&n[0], &n[1], &n[2]}, `SELECT (SELECT count(*) FROM threads), (SELECT count(*) FROM steps), (SELECT count(*) FROM events)`)
		return n
	}
	for _, tc := range []struct {
		who, token string
		child      model.Spawn
		ok         bool
	}{
		{"plain", plain, model.Spawn{Runtime: "agent"}, true},
		{"plain", plain, model.Spawn{Bot: "own-bot"}, true},
		{"plain", plain, model.Spawn{Runtime: "listed"}, false},
		{"plain", plain, model.Spawn{Bot: "listed-bot"}, false},
		{"plain", plain, model.Spawn{Bot: "other-bot"}, false},
		{"listing", more, model.Spawn{Runtime: "agent"}, true},
		{"listing", more, model.Spawn{Runtime: "listed"}, true},
		{"listing", more, model.Spawn{Bot: "listed-bot"}, true},
		{"listing", more, model.Spawn{Runtime: "secret-runtime"}, false},
		{"listing", more, model.Spawn{Runtime: "Listed"}, false},
		{"listing", more, model.Spawn{Bot: "other-bot"}, false},
		{"admin", testToken, model.Spawn{Runtime: "secret-runtime"}, true},
	} {
		t.Run(tc.who+" "+tc.child.Runtime+tc.child.Bot, func(t *testing.T) {
			id := r.identify(tc.token)
			l, turnID := r.heldBy(id, "r")
			before, logged := stored(), len(out.String())
			tc.child.Input = hi
			begun, e := c.BeginStep(ctx, id, l, turnID, "s", model.StepSpec{Spawn: &tc.child})
			if tc.ok {
				spawned(t, begun, e)
				if line := out.String()[logged:]; line != "" {
					t.Errorf("it logged %q", line)
				}
				return
			}
			code(t, "the spawn", e, CodeDenied)
			if after := stored(); after != before {
				t.Errorf("it left %v threads, steps and events; want %v", after, before)
			}
			if e == nil {
				return
			}
			// The turn may fail with this, and then everyone who reads the thread
			// gets it. What to do about it, and the bot's runtime, are for the
			// operator.
			what, runtime := fmt.Sprintf("the runtime %q", tc.child.Runtime), tc.child.Runtime
			if tc.child.Bot != "" {
				what, runtime = fmt.Sprintf("the runtime of the bot %q", tc.child.Bot), runtimes[tc.child.Bot]
			}
			if want := "denied: spawn \"s\": " + what + " may not be spawned by this runner"; e.Message != want || e.Fix != "" {
				t.Errorf("it says %q, with the fix %q; want %q and no fix", e.Message, e.Fix, want)
			}
			line := out.String()[logged:]
			for _, want := range []string{"level=WARN", "a spawn was refused", "--spawn", "runtime=" + runtime + " ", "thread=" + l.Thread, "turn=" + turnID, "runner=r ", "token=" + id.tokenName()} {
				if !strings.Contains(line, want) {
					t.Errorf("the log has no %q: %s", want, line)
				}
			}
			// The runner has the thread and the turn as before.
			if _, e := c.BeginStep(ctx, id, l, turnID, "s", model.StepSpec{Spawn: &model.Spawn{Runtime: "agent", Input: hi}}); e != nil {
				t.Errorf("another spawn after the refusal: %v", e)
			}
			if _, e := c.EndTurn(ctx, id, l, turnID, TurnEnd{Status: model.TurnDone}); e != nil {
				t.Errorf("the end of the turn after the refusal: %v", e)
			}
		})
	}
}

// A spawn that is stored is replayed as it was, also for a runner whose token
// doesn't allow it.
func TestStoredSpawnIsNotCheckedAgain(t *testing.T) {
	r := newAccessRig(t)
	c, ctx := r.app.Commands, t.Context()
	_, more := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}, Spawns: []string{"listed"}})
	_, plain := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	first, second := r.identify(more), r.identify(plain)
	l, turnID := r.heldBy(first, "r")
	spec := model.StepSpec{Spawn: &model.Spawn{Runtime: "listed", Input: hi}}
	out, e := c.BeginStep(ctx, first, l, turnID, "s", spec)
	child := spawned(t, out, e)
	if _, e := c.SaveRefs(ctx, first, l, nil, true, ""); e != nil {
		t.Fatal(e)
	}
	l, _ = r.take(second, l.Thread, "r")
	out, e = c.BeginStep(ctx, second, l, turnID, "s", spec)
	if again := spawned(t, out, e); again != child {
		t.Errorf("the rerun got child %s; want %s", again, child)
	}
	_, e = c.BeginStep(ctx, second, l, turnID, "another", spec)
	code(t, "a new spawn under that token", e, CodeDenied)
}

// Another tenant's thread whose runner died goes to a runner that may have it,
// though another one waits with free slots.
func TestTakeoverStaysWithinTheToken(t *testing.T) {
	// Nothing is taken over for one lease after the start, or for 15 seconds if that
	// is shorter. The test waits for 15 seconds, so the lease is far below that.
	r := newLeasingRig(t, "5s")
	_, acmeToken := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	_, bothToken := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme", "other"}})
	ctx := t.Context()
	thread := r.thread("agent", "other")
	r.submit(thread)
	idle := r.thread("agent", "other")
	for _, th := range []string{thread, idle} {
		if th == idle {
			r.submit(idle)
		}
		l, err := r.st.Claim(ctx, th, "dead", 50*time.Millisecond)
		if err != nil || l == nil {
			t.Fatalf("claim: %v, %v", l, err)
		}
		if err := r.st.Fenced(ctx, *l, func(f store.Fenced) error {
			head, err := f.HeadTurn(ctx)
			if err != nil {
				return err
			}
			if _, err = f.StartTurn(ctx, head.ID, "v1", model.Capabilities{Replay: true, Park: true}); err != nil || th == thread {
				return err
			}
			if err := f.EndTurn(ctx, head.ID, model.TurnDone, nil, ""); err != nil {
				return err
			}
			return f.KeepIdle(ctx, false)
		}); err != nil {
			t.Fatal(err)
		}
	}
	r.submit(idle) // for the runner that held it and died
	in, _ := r.work(r.identify(acmeToken), "acme", 5, "agent")
	r.run()
	r.nothing("a dead runner's threads", in)

	bothIn, _ := r.work(r.identify(bothToken), "both", 5, "agent")
	got := map[string]bool{}
	for len(got) < 2 {
		if o := r.got(bothIn).Offer; o != nil {
			got[o.Lease.Thread] = true
		}
	}
	if !got[thread] || !got[idle] {
		t.Errorf("the runner took %v; want %s and %s", got, thread, idle)
	}
	r.nothing("a dead runner's threads", in)
}

func TestRevokedToken(t *testing.T) {
	r := newAccessRig(t)
	ctx := t.Context()
	serviceID, service := r.create(NewToken{Kind: "service", Scope: []string{"acme"}, Verbs: []string{"read"}})
	runnerID, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	adminID, admin := r.create(NewToken{Kind: "admin"})
	_, stays := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	var ended []chan *Error
	for _, token := range []string{runner, admin} {
		_, done := r.work(r.identify(token), "r", 1, "agent")
		ended = append(ended, done)
	}
	_, going := r.work(r.identify(stays), "r", 1, "agent")
	r.identify(service) // now it is in the cache

	// Another instance on the database revokes them.
	for _, id := range []string{serviceID, runnerID, adminID} {
		if tok, e := r.tok.Revoke(ctx, Local(), id); e != nil || tok.RevokedAt.IsZero() {
			t.Fatalf("revoke: %+v, %v", tok, e)
		}
	}
	for _, done := range ended {
		e := await.Get(t, "a runner with a revoked token to be ended", done)
		code(t, "a connected runner", e, CodeUnauthenticated)
		if e != nil && !strings.Contains(e.Message, "revoked") {
			t.Errorf("it was told %v", e)
		}
	}
	time.Sleep(2 * r.app.Access.ttl) // as long as the cache may still know the service's token
	more(t, "the tokens to be read twice", &r.looks.tokens, 2)
	for _, token := range []string{service, runner, admin} {
		_, e := r.app.Access.Identify(ctx, Credentials{Token: token, Version: ProtocolVersion})
		code(t, "a revoked token", e, CodeUnauthenticated)
	}
	select {
	case e := <-going:
		t.Errorf("a runner with a good token was ended: %v", e)
	default:
	}
}

// failing is a store whose tokens can't be read.
type failing struct {
	store.Store
	err error
}

func (f failing) Token(context.Context, string) (model.Token, error) { return model.Token{}, f.err }
func (f failing) GoodTokens(context.Context, []string) ([]string, error) {
	if errors.Is(f.err, model.ErrNotFound) {
		return nil, nil
	}
	return nil, f.err
}

// While the database is away, nobody new gets in, that is no refusal, and a
// call that lasts goes on.
func TestTokensDuringAnOutage(t *testing.T) {
	r := newAccessRig(t)
	_, token := r.create(NewToken{Kind: "admin"})
	id := r.identify(token)
	a := r.app.Access
	down := &looks{Store: failing{r.st, model.ErrUnavailable}}
	a.st = down
	ctx, cancel := id.Watch(t.Context())
	defer cancel()
	more(t, "the tokens to be read three times", &down.tokens, 3)
	if ctx.Err() != nil {
		t.Errorf("the call ended: %v", context.Cause(ctx))
	}
	_, e := a.Identify(t.Context(), Credentials{Token: token, Version: ProtocolVersion})
	code(t, "a stored token", e, CodeUnavailable)
	r.identify(testToken) // which isn't in the database

	// A token whose row is gone is no good either.
	without := failing{r.st, fmt.Errorf("%w: gone", model.ErrNotFound)}
	b := newAccess(without, "", slog.Default())
	defer b.beside.Close()
	gone, cancelGone := (Identity{token: "x", access: b}).Watch(t.Context())
	defer cancelGone()
	await.Get(t, "the call without its token to end", gone.Done())
}

// asked counts the reads of tokens.
type asked struct {
	store.Store
	one, many atomic.Int64
}

func (s *asked) Token(ctx context.Context, id string) (model.Token, error) {
	s.one.Add(1)
	return s.Store.Token(ctx, id)
}

func (s *asked) GoodTokens(ctx context.Context, ids []string) ([]string, error) {
	s.many.Add(1)
	return s.Store.GoodTokens(ctx, ids)
}

// However many calls last, one read per TTL finds the revoked tokens of all.
func TestWatchesShareTheirReads(t *testing.T) {
	r := newAccessRig(t)
	st := &asked{Store: r.st}
	a := newAccess(st, "", slog.New(slog.DiscardHandler))
	t.Cleanup(a.beside.Close)
	a.ttl = 200 * time.Millisecond
	watch := func(token string, n int) (calls []context.Context) {
		id, e := a.Identify(t.Context(), Credentials{Token: token, Version: ProtocolVersion})
		if e != nil {
			t.Fatal(e)
		}
		for range n {
			ctx, cancel := id.Watch(t.Context())
			t.Cleanup(cancel)
			calls = append(calls, ctx)
		}
		return calls
	}
	bad, badToken := r.create(NewToken{Kind: "admin"})
	_, goodToken := r.create(NewToken{Kind: "admin"})
	ends, stays := watch(badToken, 200), watch(goodToken, 200)
	more(t, "a first read", &st.many, 1)
	one, many, began := st.one.Load(), st.many.Load(), time.Now()
	more(t, "five reads", &st.many, 5)
	if n, most := st.many.Load()-many, int64(time.Since(began)/a.ttl)+2; n == 0 || n > most || st.one.Load() != one {
		t.Errorf("%d reads of all tokens and %d of one while 400 calls went on; want at most %d and none", n, st.one.Load()-one, most)
	}
	if _, e := r.tok.Revoke(t.Context(), Local(), bad); e != nil {
		t.Fatal(e)
	}
	for _, ctx := range ends {
		await.Get(t, "a call with a revoked token to end", ctx.Done())
		var e *Error
		if !errors.As(context.Cause(ctx), &e) || e.Code != CodeUnauthenticated {
			t.Fatalf("the call ended with %v", context.Cause(ctx))
		}
	}
	for _, ctx := range stays {
		if ctx.Err() != nil {
			t.Fatal("a call with a good token ended")
		}
	}
}

func TestTenantLimit(t *testing.T) {
	cfg, _, err := config.Resolve([]string{"--max-tenant-turns=2"}, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	app, err := NewApp(dbtest.Open(t).Store, cfg, AppOptions{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeApp(t, app) })
	submit := func(scope ...string) *Error {
		th, e := app.Commands.CreateThread(t.Context(), Local(), scope, nil, "agent", "")
		if e != nil {
			t.Fatal(e)
		}
		_, e = app.Commands.Submit(t.Context(), Local(), th, hi, "", model.SubmitQueue)
		return e
	}
	for _, scope := range [][]string{{"acme", "a"}, {"acme", "b"}, {"other"}} {
		if e := submit(scope...); e != nil {
			t.Fatal(e)
		}
	}
	e := submit("acme", "c")
	code(t, "a turn over the tenant's limit", e, CodeBusy)
	if e != nil && !strings.Contains(e.Message, "tenant") {
		t.Errorf("the message %q doesn't say whose limit", e.Message)
	}
}

func bridgeJob(id, thread string) driver.Job {
	return driver.Job{ID: id, Data: json.RawMessage(`{"thread_id":"` + thread + `","input":[{"role":"user","text":"hi"}]}`)}
}

// A bridge submits under its grant.
func TestBridgeGrant(t *testing.T) {
	r := newAccessRig(t)
	in, out := r.thread("agent", "acme"), r.thread("agent", "other")
	ids, err := identities([]BridgeOptions{{Bridge: make(brittle), Receive: []string{"q"},
		Grant: &Grant{Scope: model.Scope{"acme"}, Verbs: []Verb{VerbWrite}}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &bridges{cmds: r.app.Commands}
	if err := b.submit(t.Context(), ids[0], nil, "b", "q", bridgeJob("1", in)); err != nil {
		t.Errorf("within the grant: %v", err)
	}
	var e *Error
	if err := b.submit(t.Context(), ids[0], nil, "b", "q", bridgeJob("2", out)); !errors.As(err, &e) || e.Code != CodeNotFound {
		t.Errorf("outside of the grant: %v; want not found", err)
	}
}

// Runners and readers of one token share a limit, and nobody else's count.
func TestStreamsPerToken(t *testing.T) {
	r := newAccessRig(t)
	a := r.app.Access
	a.limits.Streams = 2
	_, one := r.create(NewToken{Kind: "admin"})
	_, two := r.create(NewToken{Kind: "admin"})
	all := model.Selector{Under: []string{"acme"}}
	open := func(name string) int {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.streams[name]
	}
	until := func(name string, want int) {
		t.Helper()
		await.Until(t, fmt.Sprintf("%d open streams of %q", want, name), func() bool { return open(name) == want })
	}
	for _, token := range []string{one, testToken} {
		id := r.identify(token)
		_, done := r.work(id, "r", 1, "agent")
		ctx, leave := context.WithCancel(t.Context())
		read := make(chan *Error, 1)
		go func() {
			read <- r.app.Commands.Subscribe(ctx, id, all, SubscribeFrom{}, noSink{make(chan struct{}, 1), false})
		}()
		until(id.token, 2)
		// Both kinds are refused, also with a narrower grant.
		e := begins(t.Context(), r.app.Commands, r.identify(token, "read;acme"), all)
		code(t, "a reader too many", e, CodeBusy)
		if e != nil && (!strings.Contains(e.Message, "2") || !strings.Contains(e.Fix, "BOTCORE_MAX_STREAMS")) {
			t.Errorf("the error is %v, and its fix %q", e, e.Fix)
		}
		_, refused := r.work(id, "s", 1, "agent")
		code(t, "a runner too many", <-refused, CodeBusy)
		// Others are let in, and so is the program itself.
		if e := begins(t.Context(), r.app.Commands, r.identify(two), all); e != nil {
			t.Errorf("another token: %v", e)
		}
		for range 3 {
			r.work(Local(), "local", 1, "agent")
		}
		// One that ends makes room.
		leave()
		<-read
		until(id.token, 1)
		if e := begins(t.Context(), r.app.Commands, id, all); e != nil {
			t.Errorf("after one had ended: %v", e)
		}
		select {
		case e := <-done:
			t.Errorf("the first runner was ended: %v", e)
		default:
		}
	}
}

// flaky is a store whose tokens can't be read while down is set.
type flaky struct {
	store.Store
	down  atomic.Bool
	looks atomic.Int64
}

func (s *flaky) GoodTokens(ctx context.Context, ids []string) ([]string, error) {
	s.looks.Add(1)
	if s.down.Load() {
		return nil, fmt.Errorf("%w: it is down", model.ErrUnavailable)
	}
	return s.Store.GoodTokens(ctx, ids)
}

// Nobody hears of a revocation while tokens can't be read, so the log says when
// that starts and when it is over.
func TestLogOfTokensThatCantBeChecked(t *testing.T) {
	r := newAccessRig(t)
	st, out := &flaky{Store: r.st}, &output{}
	a := newAccess(st, "", out.log())
	t.Cleanup(a.beside.Close)
	a.ttl = 20 * time.Millisecond
	_, token := r.create(NewToken{Kind: "admin"})
	id, e := a.Identify(t.Context(), Credentials{Token: token, Version: ProtocolVersion})
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := id.Watch(t.Context())
	defer cancel()
	looks := func(n int64) {
		t.Helper()
		more(t, "somebody to look after the token", &st.looks, n)
	}
	for n := 1; n <= 2; n++ {
		st.down.Store(true)
		out.await(t, "can't be checked")
		looks(5)
		st.down.Store(false)
		looks(5)
		log := out.String()
		if a, b := strings.Count(log, "can't be checked"), strings.Count(log, "are checked again"); a != n || b != n {
			t.Fatalf("after %d outages, the log is\n%s", n, log)
		}
	}
	if ctx.Err() != nil {
		t.Errorf("the stream ended: %v", context.Cause(ctx))
	}
}

// What looks after the streams ends with the instance, also if a stream of it
// hangs on.
func TestWatchEndsWithTheInstance(t *testing.T) {
	r := newAccessRig(t)
	st := &flaky{Store: r.st}
	a := r.app.Access
	a.st = st
	_, token := r.create(NewToken{Kind: "admin"})
	ctx, cancel := r.identify(token).Watch(t.Context())
	defer cancel()
	run, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = r.app.Run(run) }()
	await.Until(t, "somebody to look after the token", func() bool { return st.looks.Load() >= 2 })
	stop()
	<-done
	// One look can be on its way. Then there are no more, however long it takes.
	quiet := 0
	for began, last := time.Now(), st.looks.Load(); quiet < 20; time.Sleep(a.ttl / 2) {
		if now := st.looks.Load(); now != last {
			last, quiet = now, 0
		}
		if quiet++; time.Since(began) > 30*time.Second {
			t.Fatal("it goes on after the instance has ended")
		}
	}
	if ctx.Err() != nil {
		t.Errorf("the stream was ended with %v", context.Cause(ctx))
	}
}

// A list shows what the grant covers and nothing else, whatever is asked for.
func TestListThreadsWithinTheGrant(t *testing.T) {
	r := newAccessRig(t)
	c := r.app.Commands
	eng, below := r.thread("agent", "acme", "eng"), r.thread("agent", "acme", "eng", "u1")
	others := []string{r.thread("agent", "acme"), r.thread("agent", "acme", "engineering"), r.thread("agent", "other")}
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	list := func(id Identity, f model.ThreadFilter) (out []string, _ *Error) {
		t.Helper()
		for page := ""; ; {
			got, e := c.ListThreads(t.Context(), id, f, 1, page)
			if e != nil {
				return nil, e
			}
			for _, s := range got.Threads {
				out = append(out, s.ID)
			}
			if page = got.Next; page == "" {
				slices.Sort(out)
				return out, nil
			}
		}
	}
	for what, id := range map[string]Identity{"nobody": {}, "a runner": r.identify(runner), "a grant without read": r.identify(testToken, "write,decide;acme/eng")} {
		_, e := list(id, model.ThreadFilter{})
		code(t, "a list for "+what, e, CodeDenied)
	}
	id := r.identify(testToken, "read;acme/eng")
	mine := []string{eng, below}
	slices.Sort(mine)
	for _, tc := range []struct {
		id   Identity
		f    model.ThreadFilter
		want []string
	}{
		{id, model.ThreadFilter{}, mine},
		{id, model.ThreadFilter{Under: model.Scope{"acme", "eng"}, Runtime: "agent", Status: model.ThreadIdle}, mine},
		{id, model.ThreadFilter{Under: model.Scope{"acme", "eng", "u1"}}, []string{below}},
		{id, model.ThreadFilter{IDPrefix: eng[:8]}, []string{eng}},
		{id, model.ThreadFilter{IDPrefix: others[0]}, nil}, // as for one that isn't there
		{id, model.ThreadFilter{IDPrefix: others[2][:3]}, nil},
		{r.identify(testToken, "read;other"), model.ThreadFilter{}, others[2:]},
	} {
		got, e := list(tc.id, tc.f)
		if e != nil {
			t.Fatal(e)
		}
		if tc.f.IDPrefix != "" && len(tc.want) == 0 {
			// Few digits can be those of a thread of the grant too.
			got = slices.DeleteFunc(got, func(id string) bool { return slices.Contains(mine, id) })
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%+v lists %v; want %v", tc.f, got, tc.want)
		}
	}
	if got, e := list(Local(), model.ThreadFilter{}); e != nil || len(got) != 5 {
		t.Errorf("an admin sees %v, %v; want all five", got, e)
	}
	for _, scope := range []model.Scope{{"acme"}, {"acme", "engineering"}, {"acme", "en"}, {"other"}} {
		_, e := list(id, model.ThreadFilter{Under: scope})
		code(t, fmt.Sprintf("a list under %q", scope), e, CodeDenied)
	}

	// A page token gives nothing away and lets nobody in.
	first, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, "")
	if e != nil || first.Next == "" {
		t.Fatalf("%+v, %v; want a page with a next one", first, e)
	}
	odd := pagePlace{Of: listOf("threads", model.Scope{"acme", "eng"}, "", model.ThreadStatus(""), ""), Key: []byte("a"), ID: "00000000-0000-0000-0000-000000000000"}
	if got, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 100, sealed(t, c, odd)); e != nil || len(got.Threads) != 2 {
		t.Errorf("a token that names a place outside of the grant gives %+v, %v", got, e)
	}
	odd.ID = "x"
	for what, do := range map[string]func() *Error{
		"a token for other filters": func() *Error {
			_, e := c.ListThreads(t.Context(), id, model.ThreadFilter{Runtime: "agent"}, 1, first.Next)
			return e
		},
		"a token of another grant": func() *Error {
			_, e := c.ListThreads(t.Context(), r.identify(testToken, "read;acme"), model.ThreadFilter{}, 1, first.Next)
			return e
		},
		"a token of the other list": func() *Error { _, e := c.ListRunners(t.Context(), Local(), 1, first.Next); return e },
		"no token":                  func() *Error { _, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, "%"); return e },
		"no id": func() *Error {
			_, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, sealed(t, c, odd))
			return e
		},
		"a limit below zero": func() *Error { _, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, -1, ""); return e },
		"an empty scope":     func() *Error { _, e := list(id, model.ThreadFilter{Under: model.Scope{}}); return e },
		"an unknown status":  func() *Error { _, e := list(id, model.ThreadFilter{Status: "done"}); return e },
		"a zero byte":        func() *Error { _, e := list(id, model.ThreadFilter{Runtime: "a\x00"}); return e },
	} {
		code(t, what, do(), CodeInvalid)
	}
}

// The names behind the identifiers of the metrics: a grant has its own tenant, and the
// runtimes that a thread of this tenant has or had.
func TestListNamesWithinTheGrant(t *testing.T) {
	r := newAccessRig(t)
	c := r.app.Commands
	for _, tenant := range []string{"acme", "acme corp", "other"} {
		r.thread("agent", tenant, "eng")
	}
	r.thread("writer", "other")
	_, runner := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	type list func(ctx context.Context, id Identity, ids []string, limit int, page string) (NameList, *Error)
	lists := map[string]list{"tenants": c.ListTenants, "runtimes": c.ListRuntimes}
	all := func(do list, id Identity, ids ...string) (names, found []string) {
		t.Helper()
		for page := ""; ; {
			got, e := do(t.Context(), id, ids, 1, page)
			if e != nil || len(got.Names) > 1 {
				t.Fatal(got, e)
			}
			for _, n := range got.Names {
				names, found = append(names, n.Name), append(found, n.ID)
			}
			if page = got.Next; page == "" {
				return names, found
			}
		}
	}
	for what, do := range lists {
		for who, id := range map[string]Identity{"nobody": {}, "a runner": r.identify(runner), "a grant without read": r.identify(testToken, "write,decide;acme")} {
			_, e := do(t.Context(), id, nil, 0, "")
			code(t, "the "+what+" for "+who, e, CodeDenied)
		}
	}
	tenants, tenantIDs := all(c.ListTenants, Local())
	runtimes, runtimeIDs := all(c.ListRuntimes, Local())
	if !slices.Equal(tenants, []string{"acme", "acme corp", "other"}) || !slices.Equal(runtimes, []string{"agent", "writer"}) {
		t.Fatalf("an administrator gets the tenants %q and the runtimes %q", tenants, runtimes)
	}
	some := append(slices.Clone(tenantIDs), runtimeIDs[1], "t_0000000000000000", "other", "")
	theirs := func(id Identity, who string, want []string) {
		t.Helper()
		if got, _ := all(c.ListRuntimes, id); !slices.Equal(got, want) {
			t.Errorf("%s gets the runtimes %q; want %q", who, got, want)
		}
		for i, name := range runtimes {
			got, e := c.ListRuntimes(t.Context(), id, runtimeIDs[i:i+1], 0, "")
			if e != nil || got.Next != "" || (len(got.Names) == 1) != slices.Contains(want, name) {
				t.Errorf("%s asks for %s and gets %+v, %v", who, name, got, e)
			}
		}
	}
	for _, grant := range []string{"read;acme", "read;acme/eng", "read,write;acme/nobody"} {
		id := r.identify(testToken, grant)
		for _, ids := range [][]string{nil, some} {
			if got, _ := all(c.ListTenants, id, ids...); !slices.Equal(got, []string{"acme"}) {
				t.Errorf("with the grant %q and the identifiers %q, the tenants are %q", grant, ids, got)
			}
		}
		// Not a word that there is such a tenant.
		if got, e := c.ListTenants(t.Context(), id, tenantIDs[1:], 0, ""); e != nil || len(got.Names) != 0 || got.Next != "" {
			t.Errorf("with the grant %q, other tenants are %+v, %v", grant, got, e)
		}
		theirs(id, "the grant "+grant, []string{"agent"})
	}
	_, service := r.create(NewToken{Kind: "service", Scope: []string{"acme"}, Verbs: []string{"read"}})
	theirs(r.identify(service), "a service token", []string{"agent"})
	theirs(r.identify(testToken, "read;other"), "the grant of the other tenant", []string{"agent", "writer"})
	theirs(r.identify(testToken, "read;nobody"), "a grant of a tenant without a thread", nil)
	theirs(r.identify(testToken), "an admin token", runtimes)
	if got, e := c.ListTenants(t.Context(), r.identify(testToken, "read;nobody"), nil, 0, ""); e != nil || len(got.Names) != 0 {
		t.Errorf("a tenant without a thread is in the list: %+v, %v", got, e)
	}
	if got, _ := all(c.ListTenants, Local(), some...); !slices.Equal(got, tenants) {
		t.Errorf("the tenants with these identifiers are %q", got)
	}
	if got, _ := all(c.ListRuntimes, Local(), some...); !slices.Equal(got, []string{"writer"}) {
		t.Errorf("the runtimes with these identifiers are %q", got)
	}

	firstRuntime := func(id Identity) string {
		t.Helper()
		got, e := c.ListRuntimes(t.Context(), id, nil, 1, "")
		if e != nil || got.Next == "" {
			t.Fatalf("%+v, %v; want a page with a next one", got, e)
		}
		return got.Next
	}
	first, e := c.ListTenants(t.Context(), Local(), nil, 1, "")
	if e != nil || first.Next == "" {
		t.Fatalf("%+v, %v; want a page with a next one", first, e)
	}
	for what, do := range map[string]func() *Error{
		"a token for other identifiers": func() *Error { _, e := c.ListTenants(t.Context(), Local(), some, 1, first.Next); return e },
		"a token of another grant": func() *Error {
			_, e := c.ListTenants(t.Context(), r.identify(testToken, "read;acme"), nil, 1, first.Next)
			return e
		},
		"a token of an administrator's runtimes": func() *Error {
			_, e := c.ListRuntimes(t.Context(), r.identify(testToken, "read;other"), nil, 1, firstRuntime(Local()))
			return e
		},
		"a token of another tenant's runtimes": func() *Error {
			_, e := c.ListRuntimes(t.Context(), r.identify(testToken, "read;acme"), nil, 1, firstRuntime(r.identify(testToken, "read;other")))
			return e
		},
		"a token of the other list": func() *Error { _, e := c.ListRuntimes(t.Context(), Local(), nil, 1, first.Next); return e },
		"no token":                  func() *Error { _, e := c.ListTenants(t.Context(), Local(), nil, 1, "%"); return e },
		"a limit below zero":        func() *Error { _, e := c.ListRuntimes(t.Context(), Local(), nil, -1, ""); return e },
		"too many identifiers":      func() *Error { _, e := c.ListRuntimes(t.Context(), Local(), make([]string, 101), 0, ""); return e },
		"a zero byte":               func() *Error { _, e := c.ListTenants(t.Context(), Local(), []string{"a\x00"}, 0, ""); return e },
	} {
		code(t, what, do(), CodeInvalid)
	}
	if _, e := c.ListRuntimes(t.Context(), Local(), make([]string, 100), 0, ""); e != nil {
		t.Errorf("100 identifiers: %v", e)
	}
}

func TestListRunnersNeedsAnAdmin(t *testing.T) {
	r := newAccessRig(t)
	r.run()
	c := r.app.Commands
	token, secret := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	for what, id := range map[string]Identity{"nobody": {}, "a grant": r.identify(testToken, "read,write,decide;acme"), "a runner": r.identify(secret)} {
		_, e := c.ListRunners(t.Context(), id, 0, "")
		code(t, "the runners for "+what, e, CodeDenied)
	}
	_, e := c.ListRunners(t.Context(), Local(), -1, "")
	code(t, "a limit below zero", e, CodeInvalid)

	in, _ := r.work(r.identify(secret), "one", 2, "agent")
	r.work(Local(), "two", 1, "other", "third") // which can't take the turn below
	var all []model.ConnectedRunner
	for deadline := time.Now().Add(15 * time.Second); len(all) < 2; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the list has %+v; want two runners", all)
		}
		all = nil
		for page := ""; ; {
			got, e := c.ListRunners(t.Context(), Local(), 1, page)
			if e != nil || len(got.Runners) > 1 {
				t.Fatal(got, e)
			}
			all = append(all, got.Runners...)
			if page = got.Next; page == "" {
				break
			}
		}
	}
	slices.SortFunc(all, func(a, b model.ConnectedRunner) int { return strings.Compare(a.Name, b.Name) })
	if one := all[0]; one.Name != "one" || one.Token != token || !slices.Equal(one.Tenants, []string{"acme"}) || one.MaxTurns != 2 || one.Protocol != ProtocolVersion || one.Instance == "" {
		t.Errorf("the runner with a token is %+v", one)
	}
	if two := all[1]; two.Name != "two" || two.Token != "" || two.Tenants != nil || len(two.Runtimes) != 2 || two.Runtimes[0] != (model.OfferedRuntime{Name: "other", Version: "v1", Replay: true, Park: true}) {
		t.Errorf("the runner without one is %+v", two)
	}

	// A thread names its runner by the id that the runner chose, and not the token.
	thread := r.thread("agent", "acme")
	r.submit(thread)
	r.accept(r.identify(secret), r.got(in).Offer)
	got, e := c.ListThreads(t.Context(), r.identify(testToken, "read;acme"), model.ThreadFilter{Status: model.ThreadRunning}, 0, "")
	if e != nil || len(got.Threads) != 1 || got.Threads[0].Owner != "one" || got.Threads[0].LeaseExpired {
		t.Errorf("the running threads are %+v, %v", got, e)
	}
}

func TestOwnName(t *testing.T) {
	for owner, want := range map[string]string{"": "", "r": "r", "a/b": "a/b", "abcdefghij12/r": "r", "abcdefghij12/a/b": "a/b", "ABCDEFGHIJ12/r": "ABCDEFGHIJ12/r"} {
		if got := ownName(owner); got != want {
			t.Errorf("%q is %q; want %q", owner, got, want)
		}
	}
}

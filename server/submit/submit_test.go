package submit_test

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	_ "modernc.org/sqlite"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/submit"
)

// app is a program that shares the database and runs no instance.
type app struct {
	*testing.T
	db *dbtest.DB
	s  *submit.Submitter
	// begin starts one of the program's transactions.
	begin func() (tx driver.Tx, commit, rollback func() error)
}

func newApp(t *testing.T, db *dbtest.DB, o submit.Options) *app {
	t.Helper()
	s, err := submit.New(o)
	if err != nil {
		t.Fatal(err)
	}
	a := &app{T: t, db: db, s: s}
	if pool := db.Pool(); pool != nil {
		a.begin = func() (driver.Tx, func() error, func() error) {
			tx, err := pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			return submit.Postgres(tx), func() error { return tx.Commit(t.Context()) }, func() error { return tx.Rollback(t.Context()) }
		}
		return a
	}
	a.begin = a.sqlite("?_txlock=immediate&_pragma=busy_timeout(10000)")
	return a
}

func (a *app) sqlite(settings string) func() (driver.Tx, func() error, func() error) {
	own, err := sql.Open("sqlite", "file:"+strings.TrimPrefix(a.db.URL, "sqlite:")+settings)
	if err != nil {
		a.Fatal(err)
	}
	a.Cleanup(func() { _ = own.Close() })
	return func() (driver.Tx, func() error, func() error) {
		tx, err := own.BeginTx(a.Context(), nil)
		if err != nil {
			a.Fatal(err)
		}
		return submit.SQLite(tx), tx.Commit, tx.Rollback
	}
}

func (a *app) ok(err error) {
	a.Helper()
	if err != nil {
		a.Fatal(err)
	}
}

func (a *app) thread() string {
	a.Helper()
	th, err := a.db.Store.CreateThread(a.Context(), store.NewThread{Scope: model.Scope{"acme"}, Runtime: "agent"})
	a.ok(err)
	return th.ID
}

func (a *app) turns(thread string) (n int) {
	a.Helper()
	a.db.Row(a, []any{&n}, `SELECT count(*) FROM turns WHERE thread_id = $1`, thread)
	return n
}

// queue does what an instance does with the inbox after a commit.
func (a *app) queue(threads ...string) {
	a.Helper()
	for _, thread := range threads {
		_, err := a.db.Store.MoveInbox(a.Context(), thread, 100)
		a.ok(err)
	}
}

// read reads a turn in a transaction of its own.
func (a *app) read(id string) (submit.Turn, error) {
	a.Helper()
	tx, commit, _ := a.begin()
	out, err := a.s.Turn(a.Context(), tx, id)
	a.ok(commit())
	return out, err
}

func hello(thread, key string) submit.Input {
	return submit.Input{Thread: thread, Messages: []submit.Message{{Role: "user", Text: "hello"}}, Key: key}
}

func (a *app) code(what string, err error, want submit.Code) {
	a.Helper()
	var e *submit.Error
	if !errors.As(err, &e) || e.Code != want || e.Message == "" {
		a.Errorf("%s: %v; want code %d", what, err, want)
	}
}

func TestSubmit(t *testing.T) {
	a := newApp(t, dbtest.Open(t), submit.Options{})
	thread := a.thread()

	tx, _, rollback := a.begin()
	first, err := a.s.Submit(t.Context(), tx, hello(thread, "job-1"))
	a.ok(err)
	if !first.Created || first.Steered || first.Turn == "" {
		t.Fatalf("got %+v; want a new turn", first)
	}
	a.ok(rollback())
	a.queue(thread)
	if n := a.turns(thread); n != 0 {
		t.Fatalf("%d turns after a rollback; want none", n)
	}
	_, err = a.read(first.Turn)
	a.code("a turn that was rolled back", err, submit.CodeNotFound)

	tx, commit, _ := a.begin()
	first, err = a.s.Submit(t.Context(), tx, hello(thread, "job-1"))
	a.ok(err)
	seen, err := a.s.Turn(t.Context(), tx, first.Turn)
	a.ok(err)
	a.ok(commit())
	want := submit.Turn{ID: first.Turn, Thread: thread, Status: submit.Pending, Created: true}
	if later, err := a.read(first.Turn); err != nil || !reflect.DeepEqual(later, want) || !reflect.DeepEqual(seen, want) {
		t.Fatalf("read %+v in the transaction and %+v, %v after it; want %+v", seen, later, err, want)
	}
	tx, commit, _ = a.begin()
	again, err := a.s.Submit(t.Context(), tx, hello(thread, "job-1"))
	a.ok(err)
	a.ok(commit())
	a.queue(thread)
	want.Status = submit.Queued
	if got, err := a.read(first.Turn); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("read %+v, %v; want %+v", got, err, want)
	}
	if again.Created || again.Turn != first.Turn || a.turns(thread) != 1 {
		t.Fatalf("a repeat gave %+v and %d turns; want turn %s alone", again, a.turns(thread), first.Turn)
	}
	// The turn is an ordinary one: an instance would find it now.
	ready, err := a.db.Store.Ready(t.Context(), []store.RuntimeVersion{{Name: "agent"}}, nil, 10, 10)
	a.ok(err)
	if len(ready) != 1 || ready[0].Thread != thread {
		t.Fatalf("ready threads are %v; want %s", ready, thread)
	}
}

// The errors are those of the API, and the transaction goes on after them.
func TestErrors(t *testing.T) {
	a := newApp(t, dbtest.Open(t), submit.Options{MaxQueued: 1})
	thread, other := a.thread(), a.thread()
	tx, commit, _ := a.begin()
	try := func(what string, in submit.Input, want submit.Code) {
		t.Helper()
		_, err := a.s.Submit(t.Context(), tx, in)
		a.code(what, err, want)
	}
	try("no thread", hello("", ""), submit.CodeInvalid)
	try("no messages", submit.Input{Thread: thread}, submit.CodeInvalid)
	try("botcore's own key", hello(thread, "child/x"), submit.CodeInvalid)
	try("the key of a bridge's job", hello(thread, "job/b/q/1"), submit.CodeInvalid)
	try("an unknown thread", hello("00000000-0000-4000-8000-000000000000", ""), submit.CodeNotFound)
	_, err := a.s.Submit(t.Context(), tx, hello(thread, "a"))
	a.ok(err)
	try("a full thread", hello(thread, "b"), submit.CodeBusy)
	try("text that can't be stored", hello(other, "zero\x00"), submit.CodeInvalid)
	_, err = a.s.Submit(t.Context(), tx, hello(other, "a"))
	a.ok(err)
	a.ok(commit())
	a.queue(thread, other)
	if a.turns(thread) != 1 || a.turns(other) != 1 {
		t.Fatalf("%d and %d turns; want one each", a.turns(thread), a.turns(other))
	}
	for what, tx := range map[string]driver.Tx{"no transaction": nil, "a nil pgx.Tx": submit.Postgres(nil), "a nil sql.Tx": submit.SQLite(nil)} {
		_, err := a.s.Submit(t.Context(), tx, hello(thread, ""))
		a.code(what, err, submit.CodeInvalid)
		_, err = a.s.Turn(t.Context(), tx, "x")
		a.code("reading with "+what, err, submit.CodeInvalid)
	}
	_, err = a.read("nonsense")
	a.code("an unknown turn", err, submit.CodeNotFound)
	if _, err := submit.New(submit.Options{MaxQueued: -1}); err == nil {
		t.Error("New accepted a negative limit")
	}
}

func TestOtherSchemaVersion(t *testing.T) {
	db := dbtest.Open(t)
	db.Exec(t, `INSERT INTO botcore_schema (version, applied_at) SELECT 999, max(applied_at) FROM botcore_schema`)
	a := newApp(t, db, submit.Options{})
	thread := a.thread()
	tx, _, rollback := a.begin()
	_, err := a.s.Submit(t.Context(), tx, hello(thread, ""))
	a.ok(rollback())
	a.code("tables of another version", err, submit.CodeUnsupportedVersion)
}

// A program whose search_path has tables of its own with the same names says
// which schema is botcore's, and keeps its search_path.
func TestSchema(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	a := newApp(t, db, submit.Options{})
	thread := a.thread()
	u, err := url.Parse(db.URL)
	a.ok(err)
	schema := u.Query().Get("search_path")
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, os.Getenv("BOTCORE_TEST_DATABASE_URL"))
	a.ok(err)
	defer conn.Close(context.WithoutCancel(ctx))
	_, err = conn.Exec(ctx, `CREATE TEMP TABLE orders (id text)`)
	a.ok(err)
	_, err = conn.Exec(ctx, `SET search_path = pg_catalog, pg_temp`)
	a.ok(err)

	for name, want := range map[string]submit.Code{"": submit.CodeUnsupportedVersion, "not \"there": submit.CodeUnsupportedVersion, schema: -1} {
		s, err := submit.New(submit.Options{Schema: name})
		a.ok(err)
		tx, err := conn.Begin(ctx)
		a.ok(err)
		for _, key := range []string{"zero\x00", "k"} { // one that fails, too
			_, err = s.Submit(ctx, submit.Postgres(tx), hello(thread, key))
		}
		if want < 0 {
			a.ok(err)
		} else {
			a.code("schema "+name, err, want)
		}
		var path string
		a.ok(tx.QueryRow(ctx, `SELECT current_setting('search_path')`).Scan(&path))
		if path != "pg_catalog, pg_temp" {
			t.Errorf("the search_path is %q after a submit; want the program's", path)
		}
		_, err = tx.Exec(ctx, `INSERT INTO orders VALUES ('o')`)
		a.ok(err)
		a.ok(tx.Commit(ctx))
	}
	a.queue(thread)
	if n := a.turns(thread); n != 1 {
		t.Fatalf("%d turns; want 1", n)
	}
}

// Above read committed, a write that the transaction's snapshot doesn't have
// never leads to a second turn with its key, or to a turn that is lost.
func TestRepeatableRead(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	a := newApp(t, db, submit.Options{MaxQueued: 2})
	snapshot := func() pgx.Tx {
		tx, err := db.Pool().BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		a.ok(err)
		// Closing the pool waits for it, also after a test that failed.
		t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })
		var n int
		a.ok(tx.QueryRow(t.Context(), `SELECT count(*) FROM turns`).Scan(&n)) // takes the snapshot
		return tx
	}
	for name, mode := range map[string]model.SubmitMode{"a turn": model.SubmitQueue, "a steer signal": model.SubmitSteer} {
		thread := a.thread()
		if mode == model.SubmitSteer { // which needs a turn that runs
			sent, _, err := db.Store.Submit(t.Context(), thread, store.Submission{})
			a.ok(err)
			l, err := db.Store.Claim(t.Context(), thread, "r", time.Minute)
			a.ok(err)
			a.ok(db.Store.Fenced(t.Context(), *l, func(f store.Fenced) error {
				_, err := f.StartTurn(t.Context(), sent.Turn.ID, "", model.Capabilities{Steer: true})
				return err
			}))
		}
		tx, other := snapshot(), snapshot()
		first, _, err := db.Store.Submit(t.Context(), thread, store.Submission{Key: "k", Mode: mode})
		a.ok(err)
		same, err := a.s.Submit(t.Context(), submit.Postgres(tx), hello(thread, "k"))
		a.ok(err)
		_, _, err = db.Store.Submit(t.Context(), thread, store.Submission{Key: "k2", Mode: mode})
		a.ok(err)
		over, err := a.s.Submit(t.Context(), submit.Postgres(other), hello(thread, "new"))
		a.ok(err)
		a.ok(tx.Commit(t.Context()))
		a.ok(other.Commit(t.Context()))
		a.queue(thread)
		if got, err := a.read(same.Turn); err != nil || got.ID != first.Turn.ID || got.Created || got.Steered != (mode == model.SubmitSteer) {
			t.Errorf("%s: the repeat reads as %+v, %v; want turn %s", name, got, err, first.Turn.ID)
		}
		got, err := a.read(over.Turn)
		a.ok(err)
		if got.ID != over.Turn || got.Status != submit.Queued || got.Refused != nil {
			t.Fatalf("%s: the one past the limit reads as %+v; want it queued", name, got)
		}
	}

	// The inbox itself may have the key.
	thread := a.thread()
	old := snapshot()
	tx, commit, _ := a.begin()
	first, err := a.s.Submit(t.Context(), tx, hello(thread, "k"))
	a.ok(err)
	a.ok(commit())
	same, err := a.s.Submit(t.Context(), submit.Postgres(old), hello(thread, "k"))
	a.ok(err)
	a.ok(old.Commit(t.Context()))
	a.queue(thread)
	if got, err := a.read(same.Turn); err != nil || got.ID != first.Turn || got.Created || got.Refused != nil || a.turns(thread) != 1 {
		t.Errorf("the repeat reads as %+v, %v; want turn %s", got, err, first.Turn)
	}

	// The thread is the one thing that a commit can't bring back.
	tx, commit, _ = a.begin()
	gone, err := a.s.Submit(t.Context(), tx, hello(thread, "gone"))
	a.ok(err)
	a.ok(db.Store.Delete(t.Context(), thread, false))
	a.ok(commit())
	a.queue(thread)
	got, err := a.read(gone.Turn)
	a.ok(err)
	if got.Status != submit.Failed || got.Refused == nil {
		t.Fatalf("a submit to a deleted thread reads as %+v; want it refused", got)
	}
	a.code("a submit to a deleted thread", got.Refused, submit.CodeNotFound)
}

// Without the settings the documentation asks for, a transaction that
// submits first still works, and one that reads first and then meets another
// writer is told to run again.
func TestSQLiteDefaults(t *testing.T) {
	db := dbtest.SQLite(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	a := newApp(t, db, submit.Options{})
	thread := a.thread()
	begin := a.sqlite("")
	tx, commit, _ := begin()
	_, err := a.s.Submit(t.Context(), tx, hello(thread, "a"))
	a.ok(err)
	a.ok(commit())

	tx, _, rollback := begin()
	var n int
	a.ok(dbtest.RowTx(t.Context(), tx, []any{&n}, `SELECT count(*) FROM turns`))
	_, _, err = db.Store.Submit(t.Context(), thread, store.Submission{})
	a.ok(err)
	_, err = a.s.Submit(t.Context(), tx, hello(thread, "b"))
	a.code("a transaction that read first", err, submit.CodeUnavailable)
	var e *submit.Error
	if !errors.As(err, &e) || !strings.Contains(e.Message, "write lock") || !strings.Contains(e.Fix, "_txlock=immediate") {
		t.Errorf("a transaction that read first: %v; want it to name the setting", e)
	}
	a.ok(rollback())

	s, err := submit.New(submit.Options{Schema: "botcore"})
	a.ok(err)
	tx, _, rollback = begin()
	_, err = s.Submit(t.Context(), tx, hello(thread, "c"))
	a.code("a schema on SQLite", err, submit.CodeInvalid)
	a.ok(rollback())
}

func TestGrant(t *testing.T) {
	db := dbtest.Open(t)
	for name, g := range map[string]submit.Grant{"no scope": {Verbs: []submit.Verb{submit.Write}}, "no verb": {Scope: []string{"acme"}}} {
		if _, err := submit.New(submit.Options{Grant: &g}); err == nil {
			t.Errorf("New accepted a grant with %s", name)
		}
	}
	for _, tc := range []struct {
		g    submit.Grant
		want submit.Code
		ok   bool
	}{
		{submit.Grant{Scope: []string{"acme"}, Verbs: []submit.Verb{submit.Write}}, 0, true},
		{submit.Grant{Scope: []string{"acme"}, Verbs: []submit.Verb{"read", "decide"}}, submit.CodeDenied, false},
		{submit.Grant{Scope: []string{"acme", "eng"}, Verbs: []submit.Verb{submit.Write}}, submit.CodeNotFound, false},
		{submit.Grant{Scope: []string{"acm"}, Verbs: []submit.Verb{submit.Write}}, submit.CodeNotFound, false},
	} {
		a := newApp(t, db, submit.Options{Grant: &tc.g})
		thread := a.thread()
		tx, commit, _ := a.begin()
		_, err := a.s.Submit(t.Context(), tx, hello(thread, ""))
		a.ok(commit())
		if tc.ok {
			a.ok(err)
		} else {
			a.code(tc.g.String(), err, tc.want)
		}
		a.queue(thread)
		if n := a.turns(thread); (n == 1) != tc.ok {
			t.Errorf("%s left %d turns", tc.g, n)
		}
	}
}

func TestTenantLimit(t *testing.T) {
	a := newApp(t, dbtest.Open(t), submit.Options{MaxTenant: 1})
	first, second := a.thread(), a.thread()
	tx, commit, _ := a.begin()
	_, err := a.s.Submit(t.Context(), tx, hello(first, ""))
	a.ok(err)
	_, err = a.s.Submit(t.Context(), tx, hello(second, ""))
	a.code("over the tenant's limit", err, submit.CodeBusy)
	a.ok(commit())
	if _, err := submit.New(submit.Options{MaxTenant: -1}); err == nil {
		t.Error("New accepted a negative limit")
	}
}

func TestTurnNeedsTheGrant(t *testing.T) {
	db := dbtest.Open(t)
	turn := func() string {
		a := newApp(t, db, submit.Options{})
		thread := a.thread()
		tx, commit, _ := a.begin()
		sent, err := a.s.Submit(t.Context(), tx, hello(thread, ""))
		a.ok(err)
		a.ok(commit())
		return sent.Turn
	}()
	for _, tc := range []struct {
		g    submit.Grant
		want submit.Code
		ok   bool
	}{
		{submit.Grant{Scope: []string{"acme"}, Verbs: []submit.Verb{submit.Read}}, 0, true},
		{submit.Grant{Scope: []string{"acme"}, Verbs: []submit.Verb{submit.Write}}, submit.CodeDenied, false},
		{submit.Grant{Scope: []string{"other"}, Verbs: []submit.Verb{submit.Read}}, submit.CodeNotFound, false},
	} {
		a := newApp(t, db, submit.Options{Grant: &tc.g})
		_, err := a.read(turn)
		if tc.ok {
			a.ok(err)
		} else {
			a.code(tc.g.String(), err, tc.want)
		}
	}
}

// The trace of the program goes on in the turn, with a span for the submit or
// without one.
func TestTrace(t *testing.T) {
	db := dbtest.Open(t)
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	for _, o := range []submit.Options{{TracerProvider: provider}, {}} {
		a := newApp(t, db, o)
		thread := a.thread()
		ctx, request := provider.Tracer("the program").Start(t.Context(), "request")
		tx, commit, _ := a.begin()
		sent, err := a.s.Submit(ctx, tx, hello(thread, ""))
		a.ok(err)
		a.ok(commit())
		request.End()
		a.queue(thread)
		var stored string
		db.Row(t, []any{&stored}, `SELECT trace_context FROM turns WHERE id = $1`, sent.Turn)
		below := request.SpanContext().SpanID()
		if o.TracerProvider != nil {
			first := spans.Ended()[0]
			if first.Name() != "submit" || first.Parent().SpanID() != below {
				t.Errorf("the first span is %s below %v", first.Name(), first.Parent())
			}
			below = first.SpanContext().SpanID()
		}
		if want := "00-" + request.SpanContext().TraceID().String() + "-" + below.String() + "-01"; stored != want {
			t.Errorf("the turn has %q; want %q", stored, want)
		}
	}
}

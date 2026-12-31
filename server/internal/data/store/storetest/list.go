package storetest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// list reads a list to its end, a page of the given size at a time. No thread may
// be in it twice, and no page may have more than asked for.
func (t *suite) list(f model.ThreadFilter, limit int) (out []model.ThreadSummary) {
	t.Helper()
	seen := map[string]bool{}
	var after store.ThreadPlace
	for {
		page, err := t.s.ListThreads(t.ctx, f, after, limit)
		t.ok(err)
		if len(page.Threads) > limit {
			t.Fatalf("%d threads on a page of %d", len(page.Threads), limit)
		}
		for _, s := range page.Threads {
			if seen[s.ID] {
				t.Fatalf("%+v lists the thread %s twice", f, s.ID)
			}
			seen[s.ID] = true
			out = append(out, s)
		}
		if page.Next == nil {
			return out
		}
		if *page.Next == after {
			t.Fatalf("%+v doesn't get past %+v", f, after)
		}
		after = *page.Next
	}
}

func (t *suite) summary(thread string) model.ThreadSummary {
	t.Helper()
	found := t.list(model.ThreadFilter{IDPrefix: thread}, 10)
	if len(found) != 1 || found[0].ID != thread {
		t.Fatalf("the list for the id %s has %+v", thread, found)
	}
	return found[0]
}

func idsOf(threads []model.ThreadSummary) []string {
	out := make([]string, len(threads))
	for i, s := range threads {
		out[i] = s.ID
	}
	slices.Sort(out)
	return out
}

// What a list says of a thread follows it through its life.
func testListStatus(t *suite) {
	bot := t.bot("helper", "r1", nil)
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme", "eng"}, Bot: "helper"})
	t.ok(err)
	id := th.ID
	last := time.Time{}
	is := func(what string, want model.ThreadSummary) {
		t.Helper()
		got := t.summary(id)
		if got.CreatedAt.IsZero() || got.ActiveAt.Before(got.CreatedAt) || got.ActiveAt.Before(last) {
			t.Fatalf("%s: created at %v and active at %v, after %v", what, got.CreatedAt, got.ActiveAt, last)
		}
		last = got.ActiveAt
		want.ID, want.Scope, want.Runtime, want.Bot, want.BotVersion = id, model.Scope{"acme", "eng"}, "r1", "helper", bot.Version
		want.CreatedAt, want.ActiveAt = got.CreatedAt, got.ActiveAt
		if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) {
			t.Fatalf("%s:\n got %+v\nwant %+v", what, got, want)
		}
		// The filter goes by the same status.
		for _, s := range []model.ThreadStatus{model.ThreadIdle, model.ThreadQueued, model.ThreadRunning, model.ThreadParked} {
			for _, f := range []model.ThreadFilter{{Status: s}, {Status: s, Under: model.Scope{"acme"}}, {Status: s, Under: th.Scope}, {Status: s, IDPrefix: id[:6]}} {
				if n := len(t.list(f, 10)); (n == 1) != (s == want.Status) {
					t.Fatalf("%s: the list for %+v has %d threads", what, f, n)
				}
			}
		}
	}
	is("new", model.ThreadSummary{Status: model.ThreadIdle})
	if s := t.summary(id); !s.ActiveAt.Equal(s.CreatedAt) {
		t.Errorf("a new thread was active at %v; want %v", s.ActiveAt, s.CreatedAt)
	}

	first, second := t.submit(id), t.submit(id)
	is("two turns", model.ThreadSummary{Status: model.ThreadQueued, Unfinished: 2})
	l := t.claim(id, "w1", long)
	is("offered", model.ThreadSummary{Status: model.ThreadQueued, Unfinished: 2, Owner: "w1"})
	t.start(l, first)
	is("started", model.ThreadSummary{Status: model.ThreadRunning, Unfinished: 2, Owner: "w1", RuntimeVersion: "v1"})

	ask := model.Step{TurnID: first, Key: "q", Kind: model.KindAsk, State: model.StepBegun}
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: first, Key: "work", Kind: model.KindStep, State: model.StepBegun}))
	})
	is("a step", model.ThreadSummary{Status: model.ThreadRunning, Unfinished: 2, Owner: "w1", RuntimeVersion: "v1"})
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, ask))
		_, err := f.Append(t.ctx, first, "q", model.NewEvent{Type: model.EventQuestion})
		t.ok(err)
	})
	is("asked", model.ThreadSummary{Status: model.ThreadRunning, Unfinished: 2, Owner: "w1", RuntimeVersion: "v1", QuestionOpen: true})
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, first))
		t.ok(f.Release(t.ctx, false))
	})
	is("parked", model.ThreadSummary{Status: model.ThreadParked, Unfinished: 2, RuntimeVersion: "v1", QuestionOpen: true})
	refused, _, err := t.s.Answer(t.ctx, id, first, "q", json.RawMessage(`1`))
	t.ok(err)
	t.equal(refused, model.AnswerRefusal(""))
	is("answered", model.ThreadSummary{Status: model.ThreadParked, Unfinished: 2, RuntimeVersion: "v1"})

	l = t.claim(id, "w2", long)
	t.start(l, first)
	t.fenced(l, func(f store.Fenced) {
		ask.Key, ask.State = "late", model.StepFailed // nobody answered it in time
		t.ok(f.PutStep(t.ctx, ask))
	})
	is("expired", model.ThreadSummary{Status: model.ThreadRunning, Unfinished: 2, Owner: "w2", RuntimeVersion: "v1"})
	t.end(l, first, model.TurnDone)
	is("the next one waits", model.ThreadSummary{Status: model.ThreadQueued, Unfinished: 1, Owner: "w2"})
	t.start(l, second)
	t.end(l, second, model.TurnFailed)
	t.fenced(l, func(f store.Fenced) { t.ok(f.KeepIdle(t.ctx, false)) })
	is("held idle", model.ThreadSummary{Status: model.ThreadIdle, Owner: "w2"})
	t.db.Exec(t, `UPDATE threads SET lease_until = $1`, t.db.Time(time.Now().Add(-time.Minute)))
	is("the lease has run out", model.ThreadSummary{Status: model.ThreadIdle, Owner: "w2", LeaseExpired: true})

	t.ok(t.s.Delete(t.ctx, id, false))
	t.equal(len(t.list(model.ThreadFilter{}, 10)), 0)
}

// Every filter gives the threads that fit, with pages of any size.
func testListFilters(t *suite) {
	runtimes := []string{"r1", "r2"}
	// Names that a pattern or another order of the text would get wrong.
	scopes := []model.Scope{{"acme"}, {"acme", "eng"}, {"acme", "eng", "u1"}, {"acme", "engineering"}, {"acme", "Eng"}, {"acme%"}, {"acme0"}, {"Zoë", "a_b"}, {"b"}}
	type made struct {
		id, runtime string
		scope       model.Scope
		status      model.ThreadStatus
	}
	var all []made
	for i, scope := range scopes {
		for j := range 6 {
			m := made{scope: scope, runtime: runtimes[(i+j)%2], status: model.ThreadIdle}
			th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: scope, Runtime: m.runtime})
			t.ok(err)
			m.id = th.ID
			if j > 0 {
				turn := t.submit(m.id)
				t.submit(m.id)
				t.submit(m.id)
				m.status = model.ThreadQueued
				if j > 2 {
					l := t.claim(m.id, "w", long)
					t.start(l, turn)
					m.status = model.ThreadRunning
					if j > 4 {
						t.fenced(l, func(f store.Fenced) { t.ok(f.ParkTurn(t.ctx, turn)); t.ok(f.Release(t.ctx, false)) })
						m.status = model.ThreadParked
					}
				}
			}
			all = append(all, m)
		}
	}
	unders := append([]model.Scope{nil, {"acm"}, {"nobody"}}, scopes...)
	for _, under := range unders {
		for _, runtime := range []string{"", "r1", "r3"} {
			for _, status := range []model.ThreadStatus{"", model.ThreadIdle, model.ThreadQueued, model.ThreadRunning, model.ThreadParked} {
				for _, prefix := range []string{"", all[0].id[:1], strings.ToUpper(all[9].id[:4]), all[17].id[:9], all[26].id} {
					f := model.ThreadFilter{Under: under, Runtime: runtime, Status: status, IDPrefix: prefix}
					want := []string{}
					for _, m := range all {
						if (under == nil || under.Contains(m.scope)) && (runtime == "" || runtime == m.runtime) &&
							(status == "" || status == m.status) && strings.HasPrefix(m.id, strings.ToLower(prefix)) {
							want = append(want, m.id)
						}
					}
					slices.Sort(want)
					for _, limit := range []int{1, 7, 100} {
						if got := idsOf(t.list(f, limit)); !slices.Equal(got, want) {
							t.Fatalf("%+v by %d:\n got %v\nwant %v", f, limit, got, want)
						}
					}
				}
			}
		}
	}
	for _, prefix := range []string{"%", "acme", "abcd-", all[0].id + "0", "\x00", "\xff"} {
		page, err := t.s.ListThreads(t.ctx, model.ThreadFilter{IDPrefix: prefix}, store.ThreadPlace{}, 10)
		if err != nil || len(page.Threads) != 0 || page.Next != nil {
			t.Errorf("the prefix %q: %+v, %v; want an empty list", prefix, page, err)
		}
	}
	// A place from elsewhere doesn't lead out of the scope.
	for _, f := range []model.ThreadFilter{{Under: model.Scope{"acme", "eng"}}, {Under: model.Scope{"acme", "eng"}, Status: model.ThreadQueued}} {
		for _, key := range []string{"", "acme", "acme/", "b/", "acme%"} {
			page, err := t.s.ListThreads(t.ctx, f, store.ThreadPlace{Key: key, ID: unknownID}, 100)
			t.ok(err)
			for _, s := range page.Threads {
				if !f.Under.Contains(s.Scope) {
					t.Errorf("%+v from %q on lists a thread of %v", f, key, s.Scope)
				}
			}
			if n := page.Next; n != nil {
				t.Errorf("%+v from %q on goes on at %v", f, key, n)
			}
		}
	}
}

// A page ends after a bounded look, also if nothing fits, and the list goes on.
func testListSparse(t *suite) {
	const many = 2500
	th := t.threadIn("acme")
	column, id := "'00000000-0000-4000-8000-' || printf('%012d', i)", "WITH RECURSIVE g (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g WHERE i < $1)"
	if t.concurrent() {
		column, id = "('00000000-0000-4000-8000-' || lpad(i::text, 12, '0'))::uuid", "WITH g (i) AS (SELECT generate_series(1, $1::int))"
	}
	t.db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, created_at)
		`+id+` SELECT `+column+`, `+column+`, 'acme', 'acme/', 'other', '{}', $2 FROM g`, many, t.db.Time(time.Now()))
	for _, f := range []model.ThreadFilter{{Under: model.Scope{"acme"}, Runtime: "r1"}, {Under: model.Scope{"acme"}, IDPrefix: th[:3]}} {
		pages, found := 0, 0
		for after := (&store.ThreadPlace{}); after != nil; pages++ {
			page, err := t.s.ListThreads(t.ctx, f, *after, 10)
			t.ok(err)
			after = page.Next
			found += len(idsOf(page.Threads))
		}
		if pages != 3 || found < 1 {
			t.Errorf("%+v: %d threads on %d pages; want the one, on 3 pages of 1000 looks", f, found, pages)
		}
	}
	t.submit(th)
	t.equal(idsOf(t.list(model.ThreadFilter{Status: model.ThreadQueued}, 10)), []string{th})

	// Threads outside of the scope count as looks too.
	inside := t.threadIn("acme", "eng")
	t.submit(inside)
	t.db.Exec(t, `INSERT INTO turns (id, thread_id, tenant, root_id, n, key, input, status, created_at)
		SELECT id, id, tenant, root_id, 1, 'k', '[]', 'queued', created_at FROM threads WHERE runtime = 'other'`)
	for _, f := range []model.ThreadFilter{{Status: model.ThreadQueued, Under: model.Scope{"acme", "eng"}}, {IDPrefix: "00000000", Under: model.Scope{"acme", "eng"}}} {
		pages, found := 0, []string(nil)
		for after := (&store.ThreadPlace{}); after != nil; pages++ {
			page, err := t.s.ListThreads(t.ctx, f, *after, 10)
			t.ok(err)
			found = append(found, idsOf(page.Threads)...)
			after = page.Next
		}
		if pages < 3 || pages > 6 || f.Status != "" && !slices.Equal(found, []string{inside}) || f.Status == "" && len(found) != 0 {
			t.Errorf("%+v: %v on %d pages; want 1000 looks each", f, found, pages)
		}
	}

	// One thread outside with more turns than a page has looks is one look. Pages
	// that end at it again and again would each tell more of its id.
	t.db.Exec(t, `DELETE FROM turns WHERE thread_id IN (SELECT id FROM threads WHERE runtime = 'other')`)
	outside := t.threadIn("acme", "sales")
	t.submit(outside)
	numbers := "WITH RECURSIVE g (i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM g WHERE i < $1)"
	newID := "lower(hex(randomblob(4)) || '-0000-4000-8000-' || printf('%012d', i))"
	if t.concurrent() {
		numbers, newID = "WITH g (i) AS (SELECT generate_series(2, $1::int))", "gen_random_uuid()"
	}
	t.db.Exec(t, `INSERT INTO turns (id, thread_id, tenant, root_id, n, key, input, status, created_at)
		`+numbers+` SELECT `+newID+`, turns.thread_id, turns.tenant, turns.root_id, i, 'k' || i, '[]', 'queued', turns.created_at
		FROM g, turns WHERE turns.thread_id = `+"$2"+` AND turns.n = 1`, many, outside)
	page, err := t.s.ListThreads(t.ctx, model.ThreadFilter{Status: model.ThreadQueued, Under: model.Scope{"acme", "eng"}}, store.ThreadPlace{}, 10)
	t.ok(err)
	t.equal(idsOf(page.Threads), []string{inside})
	if page.Next != nil {
		t.Errorf("a page ends at %+v, and the thread outside is %s", *page.Next, outside)
	}
}

func (t *suite) connected(limit int) (out []model.ConnectedRunner) {
	t.Helper()
	after := ""
	for {
		some, err := t.s.ConnectedRunners(t.ctx, after, limit)
		t.ok(err)
		if len(some) == 0 {
			return out
		}
		out = append(out, some...)
		after = some[len(some)-1].Owner
	}
}

func testRunners(t *suite) {
	seen := func(owner, conn, instance string, since time.Duration) store.RunnerSeen {
		return store.RunnerSeen{For: since, ConnectedRunner: model.ConnectedRunner{Owner: owner, Conn: conn, Instance: instance, Token: "tok", Name: "n",
			Runtimes: []model.OfferedRuntime{{Name: "r1", Version: "v1", Replay: true, Park: true}, {Name: "é", Steer: true}},
			Tenants:  []string{"acme", "b"}, MaxTurns: 3, Protocol: "2"}}
	}
	conns := func() (out []string) {
		for _, r := range t.connected(1) {
			out = append(out, r.Owner+" "+r.Conn+" "+r.Instance)
		}
		return out
	}
	t.ok(t.s.PutRunners(t.ctx, nil))
	t.ok(t.s.RemoveRunners(t.ctx, nil))
	t.ok(t.s.PurgeRunners(t.ctx))
	all := seen("b", "c2", "i1", 0)
	all.Tenants, all.Token = nil, ""
	t.ok(t.s.PutRunners(t.ctx, []store.RunnerSeen{seen("a", "c1", "i1", time.Hour), all}))
	got := t.connected(10)
	if len(got) != 2 {
		t.Fatalf("got %+v; want two runners", got)
	}
	for i, want := range []store.RunnerSeen{seen("a", "c1", "i1", time.Hour), all} {
		since := got[i].SeenAt.Sub(got[i].ConnectedAt) - want.For
		if since < -time.Millisecond || since > time.Second || time.Since(got[i].SeenAt).Abs() > time.Minute {
			t.Errorf("connected at %v and seen at %v", got[i].ConnectedAt, got[i].SeenAt)
		}
		want.ConnectedAt, want.SeenAt = got[i].ConnectedAt, got[i].SeenAt
		t.equal(got[i], want.ConnectedRunner)
	}

	// The slots are counted as for a claim.
	held, _ := t.running("acme", "a")
	t.idle("a")
	t.running("acme", "other")
	t.equal(t.connected(10)[0].Held, 2)
	t.release(held, false)
	n, err := t.s.Held(t.ctx, "a")
	t.ok(err)
	t.equal(t.connected(10)[0].Held, n)

	// The same connection is written down again, and began when it did.
	began := t.connected(10)[0]
	t.ok(t.s.PutRunners(t.ctx, []store.RunnerSeen{seen("a", "c1", "i1", 0)}))
	again := t.connected(10)[0]
	if !again.ConnectedAt.Equal(began.ConnectedAt) || again.SeenAt.Before(began.SeenAt) {
		t.Errorf("connected at %v and seen at %v; before that %v and %v", again.ConnectedAt, again.SeenAt, began.ConnectedAt, began.SeenAt)
	}
	// A newer connection takes the row, and the older one can't have it back or
	// delete it.
	t.ok(t.s.PutRunners(t.ctx, []store.RunnerSeen{seen("a", "c3", "i2", time.Minute)}))
	t.ok(t.s.PutRunners(t.ctx, []store.RunnerSeen{seen("a", "c1", "i1", time.Hour)}))
	t.ok(t.s.RemoveRunners(t.ctx, []store.RunnerConn{{Owner: "a", Conn: "c1"}}))
	t.equal(conns(), []string{"a c3 i2", "b c2 i1"})

	// One that isn't seen for a while is gone, and the older one is back.
	old := t.db.Time(time.Now().Add(-store.RunnerGone - time.Second))
	t.db.Exec(t, `UPDATE runners SET seen_at = $1 WHERE owner = 'a'`, old)
	t.equal(conns(), []string{"b c2 i1"})
	t.ok(t.s.PutRunners(t.ctx, []store.RunnerSeen{seen("a", "c1", "i1", time.Hour)}))
	t.equal(conns(), []string{"a c1 i1", "b c2 i1"})

	t.db.Exec(t, `UPDATE runners SET seen_at = $1 WHERE owner = 'b'`, old)
	t.ok(t.s.PurgeRunners(t.ctx))
	var rows int
	t.db.Row(t, []any{&rows}, `SELECT count(*) FROM runners`)
	t.equal(rows, 1)
	t.ok(t.s.RemoveRunners(t.ctx, []store.RunnerConn{{Owner: "a", Conn: "c1"}, {Owner: "x", Conn: "c1"}}))
	t.equal(len(conns()), 0)

	// Several instances at once.
	t.parallel(8, func(i int) error {
		var some []store.RunnerSeen
		var names []store.RunnerConn
		for j := range 20 {
			owner := fmt.Sprintf("w%02d", (i+j)%20)
			some = append(some, seen(owner, fmt.Sprint(i), "i", time.Duration(i)*time.Minute))
			names = append(names, store.RunnerConn{Owner: owner, Conn: fmt.Sprint(i)})
		}
		for range 5 {
			if err := t.s.PutRunners(t.ctx, some); err != nil {
				return err
			}
			if err := t.s.PurgeRunners(t.ctx); err != nil {
				return err
			}
			if err := t.s.RemoveRunners(t.ctx, names[:i]); err != nil {
				return err
			}
		}
		return nil
	})
}

// A database of the first release gets what the lists need, and keeps its threads.
func testUpgrade(t *testing.T, db *dbtest.DB) {
	ctx := t.Context()
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// This build can't create one once the tables are older.
	th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	undo := []string{undoNames(db), `DROP TABLE known_names`, `DROP TABLE known_runtimes`, `DROP TABLE runners`, `DROP TABLE installation`, `DROP INDEX threads_runtime`, `DROP INDEX threads_scope`,
		`CREATE INDEX threads_scope ON threads (scope)`, `ALTER TABLE inbox DROP COLUMN trace_context`, `ALTER TABLE turns DROP COLUMN trace_context`,
		`ALTER TABLE signals DROP COLUMN trace_context`, `ALTER TABLE turns DROP COLUMN handbacks`, `ALTER TABLE turns DROP COLUMN ran`, `DELETE FROM botcore_schema WHERE version > 100`}
	if db.Pool() != nil {
		undo = append(undo, `DROP INDEX turns_status`)
	}
	for _, q := range undo {
		db.Exec(t, q)
	}
	if err := db.Check(ctx); err == nil || !strings.Contains(err.Error(), "version 100") {
		t.Fatalf("Check before the migration: %v; want one that names version 100", err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}
	var version int
	db.Row(t, []any{&version}, `SELECT max(version) FROM botcore_schema`)
	page, err := db.Store.ListThreads(ctx, model.ThreadFilter{Under: model.Scope{"acme"}}, store.ThreadPlace{}, 10)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != th.ID || version != schema.Version {
		t.Errorf("at version %d the list has %+v, %v", version, page, err)
	}
	if err := db.Store.PutRunners(ctx, []store.RunnerSeen{{ConnectedRunner: model.ConnectedRunner{Owner: "a", Conn: "c"}}}); err != nil {
		t.Error(err)
	}
	for kind, name := range map[model.NameKind]string{model.NameTenant: "acme", model.NameRuntime: "r"} {
		names, err := db.Store.KnownNames(ctx, dbtest.IDs, store.NameFilter{Kind: kind}, "", 10)
		if err != nil || len(names) != 1 || names[0].Name != name {
			t.Errorf("the names of the kind %s are %v, %v", kind, names, err)
		}
	}
}

// The database keeps the check value of the installation's key. The first one that is
// stored stays, and every instance gets that one back, whatever its own is.
func testKeyCheck(t *suite) {
	mine, theirs := instkey.New().Check(), instkey.New().Check()
	first, err := t.s.KeyCheck(t.ctx, mine)
	t.ok(err)
	t.equal(first, mine)
	other := t.another()
	for range 2 {
		got, err := other.KeyCheck(t.ctx, theirs)
		t.ok(err)
		t.equal(got, mine)
	}
	// A row that is lost is stored again, and so is one in a table that is lost. Of
	// several instances that start at once then, with different keys, one wins, and
	// all hear which.
	for _, gone := range []string{`DELETE FROM installation`, `DROP TABLE installation`} {
		t.db.Exec(t, gone)
		stores := []store.Store{t.s, other, t.another(), t.another()}
		own := make([][]byte, 8)
		got := make([][]byte, len(own))
		for i := range own {
			own[i] = instkey.New().Check()
		}
		t.parallel(len(own), func(i int) (err error) {
			got[i], err = stores[i%len(stores)].KeyCheck(t.ctx, own[i])
			return err
		})
		winners := 0
		for i := range got {
			if !bytes.Equal(got[i], got[0]) {
				t.Errorf("after %s, two instances got different check values", gone)
			}
			if bytes.Equal(got[i], own[i]) {
				winners++
			}
		}
		t.equal(winners, 1)
		again, err := t.s.KeyCheck(t.ctx, mine)
		t.ok(err)
		t.equal(again, got[0])
	}
	// Nothing but that value is there.
	var rows, size int
	t.db.Row(t, []any{&rows, &size}, `SELECT count(*), coalesce(sum(length(key_check)), 0) FROM installation`)
	t.equal(rows, 1)
	t.equal(size, 32)
}

// A new key takes the place of the old one only while no instance is alive, and the
// identifiers that the old one made go with it.
func testReplaceKeyCheck(t *suite) {
	old, next := instkey.New(), instkey.New()
	_, err := t.s.KeyCheck(t.ctx, old.Check())
	t.ok(err)
	t.thread("acme")
	t.equal(t.found(t.s, model.NameTenant, "acme"), []string{"acme"})

	const alive = time.Minute
	_, err = t.s.Beat(t.ctx, "one", "127.0.0.1:1", alive)
	t.ok(err)
	_, err = t.s.Beat(t.ctx, "two", "", alive)
	t.ok(err)
	running, err := t.s.ReplaceKeyCheck(t.ctx, next.Check(), alive)
	t.ok(err)
	t.equal(running, 2)
	got, err := t.s.KeyCheck(t.ctx, next.Check())
	t.ok(err)
	t.equal(got, old.Check())
	t.equal(t.found(t.s, model.NameTenant, "acme"), []string{"acme"})

	t.ok(t.s.Leave(t.ctx, "one"))
	t.ok(t.s.Leave(t.ctx, "two"))
	running, err = t.s.ReplaceKeyCheck(t.ctx, next.Check(), alive)
	t.ok(err)
	t.equal(running, 0)
	got, err = t.s.KeyCheck(t.ctx, old.Check())
	t.ok(err)
	t.equal(got, next.Check())
	var named int
	t.db.Row(t, []any{&named}, `SELECT count(*) FROM known_names WHERE id IS NOT NULL`)
	t.equal(named, 0)
	// The threads are all there, and their names get the identifiers of the new key.
	t.ids = model.NewNameIDs(next.IDs())
	defer func() { t.ids = dbtest.IDs }()
	t.equal(t.found(t.s, model.NameTenant, "acme"), []string{"acme"})
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameTenant, IDs: []string{dbtest.IDs.Tenant("acme")}})), 0)

	// With no value there yet, it stores one.
	t.db.Exec(t, `DELETE FROM installation`)
	running, err = t.s.ReplaceKeyCheck(t.ctx, old.Check(), alive)
	t.ok(err)
	t.equal(running, 0)
	got, err = t.s.KeyCheck(t.ctx, next.Check())
	t.ok(err)
	t.equal(got, old.Check())
}

// The instances on a database find each other in a table. One that starts sees all
// that wrote their row before, so of any two that start at once, one finds the other.
func testInstances(t *suite) {
	beat := func(id, address string, alive time.Duration) map[string]string {
		t.Helper()
		got, err := t.s.Beat(t.ctx, id, address, alive)
		t.ok(err)
		out := map[string]string{}
		for _, i := range got {
			if time.Since(i.Seen).Abs() > time.Minute {
				t.Errorf("instance %s was seen at %v", i.ID, i.Seen)
			}
			out[i.ID] = i.Address
		}
		return out
	}
	t.ok(t.s.Leave(t.ctx, "nobody"))
	t.equal(beat("a", "10.0.0.1:6222", time.Minute), map[string]string{"a": "10.0.0.1:6222"})
	t.equal(beat("b", "", time.Minute), map[string]string{"a": "10.0.0.1:6222", "b": ""})
	// Another address, and a later sign of life.
	first, err := t.s.Beat(t.ctx, "a", "10.0.0.1:6222", time.Minute)
	t.ok(err)
	t.equal(beat("a", "10.0.0.9:7000", time.Minute), map[string]string{"a": "10.0.0.9:7000", "b": ""})
	again, err := t.s.Beat(t.ctx, "a", "10.0.0.9:7000", time.Minute)
	t.ok(err)
	if !again[0].Seen.After(first[0].Seen) {
		t.Errorf("a was seen at %v and then at %v", first[0].Seen, again[0].Seen)
	}
	t.equal(again[1].Seen, first[1].Seen)

	// One that says nothing any more counts for nothing after a while, and its row
	// goes later. Whoever asks is always there.
	await.Until(t, "b to count for nothing", func() bool { return len(beat("a", "x:1", 20*time.Millisecond)) == 1 })
	t.equal(beat("c", "y:2", time.Minute), map[string]string{"a": "x:1", "b": "", "c": "y:2"})
	await.Until(t, "the row of b to go", func() bool {
		beat("a", "x:1", time.Millisecond)
		_, there := beat("c", "y:2", time.Minute)["b"]
		return !there
	})
	t.ok(t.s.Leave(t.ctx, "c"))
	t.ok(t.s.Leave(t.ctx, "c"))
	t.equal(beat("a", "x:1", time.Minute), map[string]string{"a": "x:1"})

	if !t.concurrent() {
		return
	}
	// Many that start at the same moment: for every two, at least one sees the
	// other with its first look.
	const n = 20
	saw := make([]map[string]string, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			got, err := t.s.Beat(t.ctx, fmt.Sprintf("many-%02d", i), "", time.Minute)
			if err != nil {
				t.Error(err)
			}
			saw[i] = map[string]string{}
			for _, o := range got {
				saw[i][o.ID] = o.Address
			}
		})
	}
	wg.Wait()
	for i := range n {
		for j := range i {
			_, a := saw[i][fmt.Sprintf("many-%02d", j)]
			_, b := saw[j][fmt.Sprintf("many-%02d", i)]
			if !a && !b {
				t.Errorf("neither of the instances %d and %d saw the other", i, j)
			}
		}
	}
}

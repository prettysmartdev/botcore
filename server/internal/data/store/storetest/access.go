package storetest

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const unknownID = "00000000-0000-4000-8000-000000000000"

func (t *suite) threadIn(tiers ...string) string {
	t.Helper()
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: tiers, Runtime: "r1"})
	t.ok(err)
	return th.ID
}

// Work is offered to each runtime for its own tenant, also when the owner of a
// thread died.
func testReadyTenants(t *suite) {
	acme, other := t.thread("acme"), t.thread("other")
	died := t.thread("other")
	for _, th := range []string{acme, other, died} {
		t.submit(th)
	}
	t.claim(died, "w1", short)
	t.equal(t.peek(died).Tenant, "other")
	time.Sleep(10 * short)
	list := func(limit int, runtimes ...string) map[string]bool {
		got := map[string]bool{}
		for _, w := range t.ready(limit, limit, runtimes...) {
			got[w.Thread] = true
		}
		return got
	}
	// A dead owner's thread is the engine's to settle, whoever is connected.
	t.equal(list(100), map[string]bool{died: true})
	t.fenced(t.claim(died, "engine", long), func(f store.Fenced) { t.ok(f.Release(t.ctx, true)) })
	t.equal(list(100, "r1"), map[string]bool{acme: true, other: true, died: true})
	t.equal(list(100, "acme:r1"), map[string]bool{acme: true})
	t.equal(list(100, "other:r1"), map[string]bool{other: true, died: true})
	t.equal(list(100, "acme:r1", "other:r2"), map[string]bool{acme: true}) // the pairs aren't mixed
	t.equal(list(100, "other:r2", "acme:r2", "acme:r1"), map[string]bool{acme: true})
	t.equal(list(100, "acm:r1", "acme2:r1", "%:r1"), map[string]bool{})

	// A tenant that nobody serves doesn't take the place of one with work.
	for i := range 20 {
		t.submit(t.thread(fmt.Sprint("crowd", i)))
	}
	t.equal(list(1, "acme:r1"), map[string]bool{acme: true})
}

func testDeletionsTenants(t *suite) {
	for _, tenant := range []string{"acme", "other"} {
		t.ok(t.s.Delete(t.ctx, t.threadIn(tenant, "x"), false))
	}
	take := func(runtimes ...string) []model.Deletion {
		t.Helper()
		d, err := t.s.TakeDeletions(t.ctx, offers(runtimes...), short, 10)
		t.ok(err)
		time.Sleep(10 * short)
		return d
	}
	t.equal(len(take("r1")), 2)
	t.equal(len(take("acme:r2", "ac:r1")), 0)
	got := take("acme:r1", "other:r2")
	t.equal(len(got), 1)
	t.equal(got[0].Scope, model.Scope{"acme", "x"})

	// Only a runner that it was meant for can confirm it.
	for _, by := range []model.Serves{
		{}, {Runtimes: []string{"r1"}, Tenants: []string{"other"}}, {Runtimes: []string{"r2"}, Tenants: []string{"acme"}},
	} {
		t.ok(t.s.DeletionDone(t.ctx, got[0].ID, got[0].Take, &by))
		got = take("acme:r1")
		t.equal(len(got), 1)
	}
	t.ok(t.s.DeletionDone(t.ctx, got[0].ID, got[0].Take, &model.Serves{Runtimes: []string{"r2", "r1"}, Tenants: []string{"acme"}}))
	t.equal(len(take("acme:r1")), 0)
	t.equal(len(take("other:r1")), 1)
}

func testTokens(t *suite) {
	for i, tok := range []model.Token{
		{ID: "a", Kind: model.TokenAdmin, Hash: "h1"},
		{ID: "b", Kind: model.TokenService, Name: "bff", Hash: "h2",
			Grant: model.Grant{Scope: model.Scope{"acme", "e%g"}, Verbs: []model.Verb{model.VerbRead, model.VerbDecide}}},
		{ID: "c", Kind: model.TokenRunner, Hash: "h3",
			Serves: model.Serves{Runtimes: []string{"r1", "a,b"}, Tenants: []string{"acme", "ü"}, Spawns: []string{"r2", "ü,c"}}},
		{ID: "d", Kind: model.TokenRunner, Hash: "h4", Serves: model.Serves{Runtimes: []string{"r1"}, Tenants: []string{"acme"}}},
	} {
		stored, err := t.s.CreateToken(t.ctx, tok)
		t.ok(err)
		if stored.CreatedAt.IsZero() || !stored.RevokedAt.IsZero() {
			t.Fatalf("a new token has the times %v and %v", stored.CreatedAt, stored.RevokedAt)
		}
		same := func(got model.Token) {
			t.Helper()
			t.equal([]any{got.ID, got.Kind, got.Name, got.Hash, got.Grant.String(), fmt.Sprint(got.Serves), len(got.Grant.Scope)},
				[]any{tok.ID, tok.Kind, tok.Name, tok.Hash, tok.Grant.String(), fmt.Sprint(tok.Serves), len(tok.Grant.Scope)})
		}
		same(stored)
		read, err := t.s.Token(t.ctx, tok.ID)
		t.ok(err)
		same(read)
		all, err := t.s.Tokens(t.ctx)
		t.ok(err)
		t.equal(len(all), i+1)
		same(all[i])
	}
	if _, err := t.s.CreateToken(t.ctx, model.Token{ID: "a", Kind: model.TokenAdmin}); err == nil {
		t.Fatal("two tokens have one id")
	}
	for _, id := range []string{"", "nope", "a\x00", "\xff"} {
		if _, err := t.s.Token(t.ctx, id); err == nil {
			t.Fatalf("there is a token %q", id)
		}
	}
	good := func(want ...string) {
		t.Helper()
		got, err := t.s.GoodTokens(t.ctx, []string{"b", "nope", "c", ""})
		t.ok(err)
		slices.Sort(got)
		t.equal(got, want)
	}
	good("b", "c")
	_, err := t.s.RevokeToken(t.ctx, "nope")
	t.is(err, model.ErrNotFound)
	first, err := t.s.RevokeToken(t.ctx, "b")
	t.ok(err)
	if first.RevokedAt.IsZero() {
		t.Fatal("the token wasn't revoked")
	}
	good("c")
	time.Sleep(2 * short)
	again, err := t.s.RevokeToken(t.ctx, "b")
	t.ok(err)
	t.equal(again.RevokedAt.Equal(first.RevokedAt), true)
	read, err := t.s.Token(t.ctx, "b")
	t.ok(err)
	t.equal(read.RevokedAt.Equal(first.RevokedAt), true)
	read, err = t.s.Token(t.ctx, "a")
	t.ok(err)
	t.equal(read.RevokedAt.IsZero(), true)
}

// The owner of a lease reads the log of its thread, of the parent and of the
// children, and of no other thread. Whoever lost the lease reads nothing.
func testEventsHeld(t *suite) {
	grandparent, turn := t.running("acme", "w0")
	var up []model.Lease // from the parent down to the grandchild
	for i, l := 0, grandparent; i < 4; i++ {
		th := t.spawn(l, turn, "next")
		l = t.claim(th.ID, fmt.Sprint("w", i+1), long)
		turn = t.head(l).ID
		t.start(l, turn)
		up = append(up, l)
	}
	parent, own, child, grandchild := up[0], up[1], up[2], up[3]
	t.fenced(parent, func(f store.Fenced) {
		// Another child of the parent, by the turn that spawned ours.
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		_, err = f.Spawn(t.ctx, store.NewChild{Turn: head.ID, Key: "sibling", Runtime: "r1"})
		t.ok(err)
	})
	var sibling string
	t.db.Row(t, []any{&sibling}, `SELECT CAST(id AS text) FROM threads WHERE parent_id = $1 AND id <> $2`, parent.Thread, own.Thread)
	stranger, foreign := t.thread("acme"), t.thread("other")
	for _, l := range up {
		t.append(l, "a", "b", "c")
	}
	t.append(grandparent, "a")
	t.write(stranger, "a")

	read := func(l model.Lease, thread string, after int64, limit int) ([]int64, int64, error) {
		page, last, err := t.s.EventsHeld(t.ctx, l, thread, after, limit)
		var seqs []int64
		for _, e := range page {
			t.equal(e.ThreadID, thread)
			seqs = append(seqs, e.Seq)
		}
		return seqs, last, err
	}
	for _, thread := range []string{own.Thread, parent.Thread, child.Thread} {
		// It is the page that Events gives.
		for _, at := range [][2]int{{0, 100}, {0, 2}, {2, 100}, {100, 100}} {
			want, end, err := t.s.Events(t.ctx, thread, int64(at[0]), at[1])
			t.ok(err)
			got, last, err := t.s.EventsHeld(t.ctx, own, thread, int64(at[0]), at[1])
			t.ok(err)
			t.equal(last, end)
			t.equal(got, want)
		}
		seqs, last, err := read(own, thread, 0, 2)
		t.ok(err)
		t.equal(seqs, []int64{1, 2})
		t.equal(last >= 3, true)
	}
	for _, thread := range []string{sibling, grandparent.Thread, grandchild.Thread, stranger, foreign, unknownID, "nonsense", ""} {
		_, _, err := read(own, thread, 0, 100)
		t.is(err, model.ErrNotFound)
		_, _, plain := t.s.Events(t.ctx, unknownID, 0, 100)
		t.equal(strings.ReplaceAll(err.Error(), fmt.Sprintf("%q", thread), fmt.Sprintf("%q", unknownID)), plain.Error())
	}

	lost := func(l model.Lease) {
		t.Helper()
		for _, thread := range []string{own.Thread, parent.Thread, child.Thread, stranger, unknownID, "nonsense"} {
			_, _, err := read(l, thread, 0, 100)
			t.is(err, model.ErrLeaseLost)
		}
	}
	for _, l := range []model.Lease{
		{Thread: own.Thread, Epoch: own.Epoch + 1, Owner: own.Owner}, {Thread: own.Thread, Epoch: own.Epoch - 1, Owner: own.Owner},
		{Thread: own.Thread, Epoch: own.Epoch, Owner: "other"}, {Thread: own.Thread, Epoch: own.Epoch},
		{Thread: stranger, Epoch: own.Epoch, Owner: own.Owner}, {Thread: unknownID, Epoch: 1, Owner: own.Owner},
		{Thread: "nonsense", Epoch: 1, Owner: own.Owner}, {},
	} {
		lost(l)
	}

	// Between turns the thread is held, and its owner reads on.
	t.fenced(own, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""))
		t.ok(f.Hold(t.ctx, false))
	})
	_, _, err := read(own, parent.Thread, 0, 100)
	t.ok(err)
	t.release(own, false)
	lost(own)
	t.ok(t.s.Delete(t.ctx, child.Thread, true))
	t.submit(own.Thread)
	next := t.claim(own.Thread, own.Owner, long)
	lost(own) // the same owner, at the next epoch
	_, _, err = read(next, child.Thread, 0, 100)
	t.is(err, model.ErrNotFound)
	_, _, err = read(next, own.Thread, 0, 100)
	t.ok(err)
	t.ok(t.s.Delete(t.ctx, own.Thread, true))
	lost(next)
}

func testLocate(t *suite) {
	thread := t.threadIn("acme", "eng")
	turn := t.submit(thread)
	want := store.Place{Scope: model.Scope{"acme", "eng"}, Runtime: "r1"}
	for _, at := range [][2]string{{thread, ""}, {"", turn}, {thread, turn}} {
		got, err := t.s.Locate(t.ctx, at[0], at[1])
		t.ok(err)
		t.equal(got, want)
	}
	for _, at := range [][2]string{{unknownID, ""}, {"", unknownID}, {"nonsense", ""}, {"", "nonsense"}, {"", ""}, {turn, ""}, {"", thread}} {
		_, err := t.s.Locate(t.ctx, at[0], at[1])
		t.is(err, model.ErrNotFound)
	}
	t.ok(t.s.Delete(t.ctx, thread, false))
	_, err := t.s.Locate(t.ctx, thread, "")
	t.is(err, model.ErrNotFound)
}

func testSubmitWithin(t *suite) {
	thread := t.threadIn("acme", "eng")
	t.submit(thread)
	for _, within := range []model.Scope{{"acme"}, {"acme", "eng"}, nil} {
		t.send(thread, store.Submission{Within: within})
	}
	n := t.turns(thread)
	_, _, missing := t.s.Submit(t.ctx, unknownID, store.Submission{})
	for _, within := range []model.Scope{{"other"}, {"acme", "engineering"}, {"acme", "en"}, {"acme", "eng", "u1"}, {"acme", "%"}, {}} {
		for _, in := range []store.Submission{{Within: within}, {Within: within, MaxTenant: 1}, {Within: within, MaxQueued: 1}} {
			_, _, err := t.s.Submit(t.ctx, thread, in)
			t.is(err, model.ErrNotFound)
			// It says the same as for a thread that isn't there.
			t.equal(strings.ReplaceAll(err.Error(), thread, unknownID), missing.Error())
		}
	}
	t.equal(t.turns(thread), n)

	// In the caller's transaction too, which goes on.
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		_, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Within: model.Scope{"other"}})
		t.is(err, model.ErrNotFound)
		_, err = t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Within: model.Scope{"acme"}})
		return err
	}))
	t.move(thread)
	t.equal(t.turns(thread), n+1)
}

// The database compares paths as the pure rule does, for tiers that mean
// something in a pattern or sort in an odd place. So a feed has exactly the
// threads that a grant for the same scope allows.
func testPathRange(t *suite) {
	tiers := []string{"acme", "acm", "acme0", "eng", "engineering", "eng%", "en_", "acme%", "acme_", "%", "_", "a b", "ü", "Acme", "acme.", "acme-x", "~", "z"}
	var all []model.Scope
	for _, a := range tiers {
		all = append(all, model.Scope{a}, model.Scope{"acme", a}, model.Scope{a, "eng"})
	}
	ids := map[string]model.Scope{}
	for _, s := range all {
		id := t.threadIn(s...)
		ids[id] = s
		t.write(id, "e")
	}
	for _, outer := range all {
		from, to := outer.PathRange()
		covered := 0
		for id, s := range ids {
			var in bool
			t.db.Row(t, []any{&in}, t.pathRange(), id, from, to)
			want := outer.Contains(s)
			if in != want {
				t.Fatalf("the range of %q has %q: %v; want %v", outer, s, in, want)
			}
			if want {
				covered++
			}
		}
		events, _ := t.follow(t.feed(model.Selector{Under: outer}, 1000), model.Position{}, covered)
		if len(events) != covered {
			t.Fatalf("the feed of %q has %d threads; want %d", outer, len(events), covered)
		}
		for _, e := range events {
			if !outer.Contains(ids[e.ThreadID]) {
				t.Fatalf("the feed of %q has an event of %q", outer, ids[e.ThreadID])
			}
		}
	}
}

// pathRange asks if a thread's path is in a range, byte by byte. That is how
// SQLite compares, and in Postgres, where it depends on the collation, it is
// what these operators and the index on the path do.
func (t *suite) pathRange() string {
	if t.db.Pool() == nil {
		return `SELECT scope >= $2 AND scope < $3 FROM threads WHERE id = $1`
	}
	return `SELECT scope ~>=~ $2 AND scope ~<~ $3 FROM threads WHERE id = $1`
}

func testTenantLimit(t *suite) {
	in := store.Submission{MaxTenant: 3}
	a, b, other := t.threadIn("acme", "x"), t.threadIn("acme", "y"), t.threadIn("acme2")
	first := t.send(a, in).Turn.ID
	t.send(b, store.Submission{MaxTenant: 3, Key: "k"})
	t.send(b, in)
	busy := func(thread string, in store.Submission) {
		t.Helper()
		_, _, err := t.s.Submit(t.ctx, thread, in)
		t.is(err, model.ErrBusy)
		err = t.db.InTx(t.ctx, func(tx driver.Tx) error {
			_, err := t.s.SubmitIn(t.ctx, tx, thread, in)
			return err
		})
		t.is(err, model.ErrBusy)
	}
	busy(a, in)
	busy(b, in)
	t.equal(t.send(b, store.Submission{MaxTenant: 3, Key: "k"}).Created, false) // a repeat is never busy
	t.send(other, in)                                                           // another tenant has its own

	// A running turn counts, and one that is parked. Steering adds none.
	l := t.claim(a, "w1", long)
	t.start(l, first)
	busy(a, in)
	t.equal(t.send(a, store.Submission{MaxTenant: 3, Mode: model.SubmitSteer}).Steered, true)
	// A child's turn counts, but isn't refused: the tree's limits are for that.
	child := t.spawn(l, first, "c")
	t.fenced(l, func(f store.Fenced) { t.ok(f.EndTurn(t.ctx, first, model.TurnDone, nil, "")) })
	busy(b, in)

	// Room comes from a cancel and from a deletion.
	_, err := t.s.Cancel(t.ctx, store.CancelTarget{Thread: child.ID})
	t.ok(err)
	t.ok(t.s.Delete(t.ctx, b, false))
	t.send(a, in)
}

// A transaction that doesn't see the turns of later submits gets its turn past
// the limit, however old its snapshot is. One that sees them is busy.
func testTenantLimitSnapshot(t *suite) {
	if !t.concurrent() {
		t.Skip("nothing is stored while a transaction is open")
	}
	in := store.Submission{MaxTenant: 1}
	try := func(tenant string, meanwhile func()) (moved store.Submitted, err error) {
		thread := t.thread(tenant)
		err = t.db.InSnapshot(t.ctx, func(tx driver.Tx) error {
			var n int
			t.ok(dbtest.RowTx(t.ctx, tx, []any{&n}, `SELECT count(*) FROM turns`)) // takes the snapshot
			meanwhile()
			_, err := t.s.SubmitIn(t.ctx, tx, thread, in)
			return err
		})
		if err == nil {
			moved = t.move(thread)[0]
		}
		return moved, err
	}
	open := func(tenant string) (n int) {
		t.db.Row(t, []any{&n}, `SELECT count(*) FROM turns WHERE tenant = $1 AND status = 'queued'`, tenant)
		return n
	}
	// The tenant's first submit, and one after another.
	for range 2 {
		var other string
		moved, err := try("acme", func() { other = t.thread("acme"); t.send(other, in) })
		t.ok(err)
		t.equal(moved.Turn.Status, model.TurnQueued)
		t.equal(open("acme"), 2)
		_, err = try("acme", func() {})
		t.is(err, model.ErrBusy)
		t.ok(t.s.Delete(t.ctx, other, false))
		t.ok(t.s.Delete(t.ctx, moved.Turn.ThreadID, false))
	}
	moved, err := try("acme", func() { t.send(t.thread("other"), in) })
	t.ok(err)
	t.equal(moved.Turn.Status, model.TurnQueued)
	t.equal(open("acme"), 1)
}

// With a limit that is high enough for submits to run side by side, the last
// places go to exactly as many as there are.
func testTenantLimitExact(t *suite) {
	const most, callers, each = 60, 16, 6 // 96 for 60 places
	threads := make([]string, callers)
	for i := range threads {
		threads[i] = t.thread("acme")
	}
	for round := range 3 {
		var in, busy atomic.Int64
		t.parallel(callers, func(i int) error {
			for range each {
				_, _, err := t.s.Submit(t.ctx, threads[i], store.Submission{MaxTenant: most})
				switch {
				case err == nil:
					in.Add(1)
				case errors.Is(err, model.ErrBusy):
					busy.Add(1)
				default:
					return err
				}
			}
			return nil
		})
		if in.Load() != most || busy.Load() != callers*each-most {
			t.Fatalf("round %d: %d got in and %d were busy; want %d in", round, in.Load(), busy.Load(), most)
		}
		t.db.Exec(t, `UPDATE turns SET status = 'done' WHERE tenant = 'acme'`)
	}
}

// However many submits there are at once, no more than the limit get in, but for
// those in apps' transactions that were open meanwhile, while others end turns.
func testTenantLimitRace(t *suite) {
	const most, callers = 5, 12
	threads := make([]string, callers)
	for i := range threads {
		threads[i] = t.thread("acme")
	}
	open := func() (n int) {
		t.db.Row(t, []any{&n}, `SELECT count(*) FROM turns WHERE tenant = 'acme' AND status IN ('queued', 'running', 'parked')`)
		return n
	}
	for round := range 5 {
		var in atomic.Int64
		t.parallel(callers, func(i int) error {
			submit := func() (err error) {
				if i%2 == 0 {
					_, _, err = t.s.Submit(t.ctx, threads[i], store.Submission{MaxTenant: most})
					return err
				}
				if err := t.db.InTx(t.ctx, func(tx driver.Tx) error {
					if _, err := t.s.SubmitIn(t.ctx, tx, threads[i], store.Submission{MaxTenant: most}); err != nil {
						return err
					}
					time.Sleep(5 * time.Millisecond) // counted before it commits
					if i%4 == 1 {
						return errRollback
					}
					return nil
				}); err != nil {
					return err
				}
				_, err = t.s.MoveInbox(t.ctx, threads[i], 10)
				return err
			}
			err := submit()
			switch {
			case err == nil:
				in.Add(1)
			case errors.Is(err, model.ErrBusy), errors.Is(err, errRollback):
			default:
				return err
			}
			return nil
		})
		if n := open(); n > most+callers/4 || int64(n) != in.Load() { // a quarter commits a SubmitIn
			t.Fatalf("round %d: %d turns are open and %d got in; want the same and at most %d", round, n, in.Load(), most+callers/4)
		}
		// One that rolled back left its place free.
		for n := open(); n < most; n++ {
			t.send(threads[0], store.Submission{MaxTenant: most})
		}
		_, _, err := t.s.Submit(t.ctx, threads[0], store.Submission{MaxTenant: most})
		t.is(err, model.ErrBusy)
		t.parallel(callers, func(i int) error {
			l, err := t.s.Claim(t.ctx, threads[i], "w", long)
			if err != nil || l == nil {
				return err
			}
			return t.s.Fenced(t.ctx, *l, func(f store.Fenced) error {
				for {
					head, err := f.HeadTurn(t.ctx)
					if err != nil {
						return err
					}
					if head == nil {
						return f.Release(t.ctx, false)
					}
					if err := f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""); err != nil {
						return err
					}
				}
			})
		})
		t.equal(open(), 0)
	}
}

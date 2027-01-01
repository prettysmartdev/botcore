package storetest

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/sqlite"
)

// nameIDs are the identifiers that the database has. One of a name that isn't there is one
// that nothing has.
type nameIDs struct{ t *suite }

func (i nameIDs) Of(kind model.NameKind, name string) string {
	i.t.Helper()
	return cmp.Or(i.t.db.NameID(i.t, kind, name), "t_nothing")
}
func (i nameIDs) Tenant(name string) string  { return i.Of(model.NameTenant, name) }
func (i nameIDs) Runtime(name string) string { return i.Of(model.NameRuntime, name) }

// known are the names of a kind that s has, in its order.
func (t *suite) known(s store.Store, f store.NameFilter) []string {
	t.Helper()
	ids := nameIDs{t}
	var out []string
	for after := ""; ; {
		page, err := s.KnownNames(t.ctx, f, after, 2)
		t.ok(err)
		for _, n := range page {
			if n.ID != ids.Of(f.Kind, n.Name) {
				t.Errorf("the identifier of %s %q is %s; want %s", f.Kind, n.Name, n.ID, ids.Of(f.Kind, n.Name))
			}
			out = append(out, n.Name)
			after = n.Name
		}
		if len(page) < 2 {
			return out
		}
	}
}

// found is the name behind each identifier, asked for one by one.
func (t *suite) found(s store.Store, kind model.NameKind, names ...string) []string {
	t.Helper()
	ids := nameIDs{t}
	var out []string
	for _, name := range names {
		out = append(out, t.known(s, store.NameFilter{Kind: kind, IDs: []string{ids.Of(kind, name)}})...)
	}
	return out
}

// another is the store of another instance, or of this one after a start.
func (t *suite) another() store.Store {
	t.Helper()
	path, isFile := strings.CutPrefix(t.db.URL, "sqlite:")
	if !isFile {
		return t.db.Another(t).Store
	}
	s, err := sqlite.Open(t.ctx, path, false)
	t.ok(err)
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

// Whoever creates a thread leaves its names behind, with identifiers that lead to them.
func testKnownNames(t *suite) {
	tenants, runtimes := store.NameFilter{Kind: model.NameTenant}, store.NameFilter{Kind: model.NameRuntime}
	t.equal(len(t.known(t.s, tenants))+len(t.known(t.s, runtimes)), 0)

	create := func(n store.NewThread) model.Thread {
		t.Helper()
		th, err := t.s.CreateThread(t.ctx, n)
		t.ok(err)
		return th
	}
	long := strings.Repeat("x", 2600)
	var names []string
	for _, name := range []string{"b", "a", "B", "é", "a b", "%"} {
		create(store.NewThread{Scope: model.Scope{name, "deeper"}, Runtime: "r-" + name})
		create(store.NewThread{Scope: model.Scope{name}, Runtime: "r-" + name})
		names = append(names, name)
	}
	create(store.NewThread{Scope: model.Scope{"a"}, Runtime: long})
	_, _, err := t.s.PutBot(t.ctx, "helper", "of-a-bot", nil)
	t.ok(err)
	create(store.NewThread{Scope: model.Scope{"a"}, Bot: "helper"})
	slices.Sort(names) // by bytes
	t.equal(t.known(t.s, tenants), names)
	want := []string{"of-a-bot", long}
	for _, name := range names {
		want = append(want, "r-"+name)
	}
	slices.Sort(want)
	t.equal(t.known(t.s, runtimes), want)
	t.equal(t.found(t.s, model.NameTenant, names...), names)
	t.equal(t.found(t.s, model.NameRuntime, want...), want)

	// The filters, together and with what isn't there.
	ids := nameIDs{t}
	some := []string{ids.Tenant("b"), ids.Tenant("a"), ids.Runtime("r-a"), ids.Tenant("nobody"), "other", "", ids.Tenant("a")}
	t.equal(t.known(t.s, store.NameFilter{Kind: model.NameTenant, IDs: some}), []string{"a", "b"})
	t.equal(t.known(t.s, store.NameFilter{Kind: model.NameRuntime, IDs: some}), []string{"r-a"})
	t.equal(t.known(t.s, store.NameFilter{Kind: model.NameTenant, Name: "b", IDs: some}), []string{"b"})
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameTenant, Name: "é", IDs: some})), 0)
	t.equal(t.known(t.s, store.NameFilter{Kind: model.NameTenant, Name: "é"}), []string{"é"})
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameTenant, Name: "r-a"})), 0)

	// A thread that isn't created leaves nothing, and one that is deleted all.
	if _, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"gone"}, Bot: "nobody"}); !errors.Is(err, model.ErrNotFound) {
		t.Fatal(err)
	}
	t.equal(t.known(t.s, tenants), names)
	t.ok(t.s.Delete(t.ctx, create(store.NewThread{Scope: model.Scope{"deleted"}, Runtime: "r-a"}).ID, false))
	t.equal(t.found(t.s, model.NameTenant, "deleted"), []string{"deleted"})
}

// A tenant's runtimes are those that a thread of its ever had, by whatever way the thread
// came, and nothing tells that there are others.
func testRuntimesOfATenant(t *suite) {
	long, other := strings.Repeat("t", 1000), strings.Repeat("t", 999)+"u"
	longest := strings.Repeat("x", 2600)
	for _, th := range []struct{ tenant, runtime string }{{"a", "r2"}, {"a", "R"}, {"a", "é"}, {"a", "r2"}, {"a", "r1"}, {"a b", "r2"}, {"a b", "theirs"}, {"b", "z"},
		{long, longest}, {other, "r1"}} {
		_, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{th.tenant, "deeper"}, Runtime: th.runtime})
		t.ok(err)
	}
	_, _, err := t.s.PutBot(t.ctx, "helper", "of-a-bot", nil)
	t.ok(err)
	bot, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"b"}, Bot: "helper"})
	t.ok(err)
	of := func(tenant string, ids ...string) []string {
		t.Helper()
		return t.known(t.s, store.NameFilter{Kind: model.NameRuntime, Tenant: tenant, IDs: ids})
	}
	t.equal(of("a"), []string{"R", "r1", "r2", "é"})
	t.equal(of("a b"), []string{"r2", "theirs"})
	t.equal(of("b"), []string{"of-a-bot", "z"})
	t.equal(of(long), []string{longest})
	t.equal(of(other), []string{"r1"})
	for _, nobody := range []string{"nobody", "a ", "A", "r1", "a/deeper", "%"} {
		t.equal(len(of(nobody)), 0)
	}

	// The filter finds a tenant's own, in pages too. What another one has is as what
	// nobody has.
	ids := nameIDs{t}
	some := []string{ids.Runtime("theirs"), ids.Runtime("é"), ids.Runtime("nothing"), ids.Tenant("a"), ids.Runtime("r1"), ids.Runtime("R"), ids.Runtime("r1"), ""}
	t.equal(of("a", some...), []string{"R", "r1", "é"})
	t.equal(of("a b", some...), []string{"theirs"})
	t.equal(len(of("a", ids.Runtime("theirs"), ids.Runtime("z"))), 0)
	t.equal(len(of("nobody", some...)), 0)
	t.equal(t.known(t.s, store.NameFilter{Kind: model.NameRuntime, Tenant: "a", Name: "r1", IDs: some}), []string{"r1"})
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameRuntime, Tenant: "a", Name: "theirs"})), 0)

	// Another thread that is deleted leaves its runtime, and one that isn't created none.
	t.ok(t.s.Delete(t.ctx, bot.ID, false))
	t.equal(of("b"), []string{"of-a-bot", "z"})
	l, turn := t.running("spawner", "w1")
	before := of("spawner")
	failed := errors.New("not today")
	for _, want := range []error{failed, nil} {
		if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			if _, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "c", Runtime: "of-the-child"}); err != nil {
				return err
			}
			return want
		}); !errors.Is(err, want) {
			t.Fatal(err)
		}
		t.equal(len(of("spawner")) == len(before)+1, want == nil)
	}

	// What a restore took away comes back with the next thread, also if only this is gone.
	t.db.Exec(t, `DELETE FROM known_runtimes`)
	t.equal(len(of("a")), 0)
	_, err = t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"a"}, Runtime: "r1"})
	t.ok(err)
	t.equal(of("a"), []string{"r1"})
}

// The names of a child are there exactly if the write that spawned it is committed. The
// same instance stores them later all the same.
func testKnownNamesOfSpawns(t *suite) {
	l, turn := t.running("acme", "w1")
	failed := errors.New("not today")
	for _, want := range []error{failed, failed, nil} {
		err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			if _, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "c", Runtime: "of-the-child"}); err != nil {
				return err
			}
			return want
		})
		if !errors.Is(err, want) {
			t.Fatal(err)
		}
		t.equal(len(t.found(t.s, model.NameRuntime, "of-the-child")) == 1, want == nil)
	}
	t.equal(t.found(t.s, model.NameTenant, "acme"), []string{"acme"})
}

// A restore can take names back that an instance had stored. The next thread stores them
// again, without anybody having noticed.
func testKnownNamesAfterARestore(t *suite) {
	t.thread("acme")
	t.db.Exec(t, `DELETE FROM known_names`)
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameTenant})), 0)
	t.thread("acme")
	t.equal(t.found(t.s, model.NameTenant, "acme"), []string{"acme"})
}

// An identifier is random and stays as it is: with another key, a migration, a deleted
// thread and at every instance. No two names have the same one, and it doesn't tell the name.
func testNameIDsStay(t *suite) {
	form := regexp.MustCompile(`^[tr]_[0-9a-f]{16}$`)
	_, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "acme"})
	t.ok(err)
	before := []string{nameIDs{t}.Tenant("acme"), nameIDs{t}.Runtime("acme")}
	for _, id := range before {
		if !form.MatchString(id) {
			t.Errorf("an identifier is %q", id)
		}
	}
	t.equal(before[0][2:] == before[1][2:], false)
	key := instkey.New()
	_, err = t.s.ReplaceKeyCheck(t.ctx, key.Check(), 0)
	t.ok(err)
	t.ok(t.db.Migrate(t.ctx))
	t.db.Exec(t, `DELETE FROM threads`)
	t.thread("acme")
	_, err = t.another().CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "acme"})
	t.ok(err)
	t.equal([]string{nameIDs{t}.Tenant("acme"), nameIDs{t}.Runtime("acme")}, before)
}

// A name without a thread gets its identifier when somebody adds it, and the thread that
// comes later has that one. Without add nothing is stored. Those who add the same names at
// once all get the same.
func testNameIDsAdded(t *suite) {
	got, err := t.s.NameIDs(t.ctx, model.NameRuntime, []string{"new"}, false)
	t.ok(err)
	t.equal(len(got), 0)
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameRuntime})), 0)
	stores := []store.Store{t.s, t.another(), t.another()}
	names := []string{"é", "b", "a", "new"}
	all := make([]map[string]string, 9)
	t.parallel(len(all), func(i int) (err error) {
		mine := slices.Clone(names)
		if i%2 == 1 {
			slices.Reverse(mine)
		}
		all[i], err = stores[i%3].NameIDs(t.ctx, model.NameRuntime, mine, true)
		return err
	})
	t.equal(len(all[0]), len(names))
	for _, one := range all {
		t.equal(one, all[0])
	}
	_, err = t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "new"})
	t.ok(err)
	t.equal(nameIDs{t}.Runtime("new"), all[0]["new"])
	// A tenant sees only what a thread of its has.
	t.equal(t.known(t.s, store.NameFilter{Kind: model.NameRuntime, Tenant: "acme"}), []string{"new"})
}

// A name that was just stored is found by its identifier at once, also when several
// instances look for it at the same moment, and when more names come meanwhile.
func testKnownNamesFoundAtOnce(t *suite) {
	stores := []store.Store{t.s, t.another(), t.another()}
	const rounds = 15
	for n := range rounds {
		tenant, runtime := fmt.Sprint("tenant-", n), fmt.Sprint("runtime-", n)
		_, err := stores[n%len(stores)].CreateThread(t.ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: runtime})
		t.ok(err)
		t.parallel(3*len(stores), func(i int) error {
			s := stores[i%len(stores)]
			if i%3 == 2 { // more names come while the others look
				_, err := s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{fmt.Sprint("more-", n, "-", i)}, Runtime: fmt.Sprint("more-", n, "-", i)})
				return err
			}
			kind, name := model.NameTenant, tenant
			if i%3 == 1 {
				kind, name = model.NameRuntime, runtime
			}
			found, err := s.KnownNames(t.ctx, store.NameFilter{Kind: kind, IDs: []string{nameIDs{t}.Of(kind, name)}}, "", 10)
			if err != nil {
				return err
			}
			if len(found) != 1 || found[0].Name != name || found[0].ID == "" {
				return fmt.Errorf("round %d: looking for the %s %q by its identifier found %v", n, kind, name, found)
			}
			return nil
		})
	}
}

// Several instances bring the same new names at once, in roots and in children.
func testKnownNamesAtOnce(t *suite) {
	stores := []store.Store{t.s, t.another()}
	parents := make([]model.Lease, 8)
	turns := make([]string, len(parents))
	for i := range parents {
		parents[i], turns[i] = t.running("t0", fmt.Sprint("w", i))
	}
	const names = 20
	t.parallel(len(parents), func(i int) error {
		s := stores[i%2]
		for n := range names {
			if _, err := s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{fmt.Sprint("t", n)}, Runtime: fmt.Sprint("r", names-n)}); err != nil {
				return err
			}
			if err := s.Fenced(t.ctx, parents[i], func(f store.Fenced) error {
				_, err := f.Spawn(t.ctx, store.NewChild{Turn: turns[i], Key: fmt.Sprint(n), Runtime: fmt.Sprint("c", n)})
				return err
			}); err != nil {
				return err
			}
		}
		return nil
	})
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameTenant})), names)
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameRuntime})), 2*names)
	for n := range names {
		t.equal(t.known(t.s, store.NameFilter{Kind: model.NameRuntime, Tenant: fmt.Sprint("t", n)}), t.runtimesNow(fmt.Sprint("t", n)))
	}
}

// runtimesNow are the runtimes of a tenant's threads that are there.
func (t *suite) runtimesNow(tenant string) []string {
	t.Helper()
	var all string
	agg := `group_concat(runtime, '|')`
	if t.db.Pool() != nil {
		agg = `string_agg(runtime, '|')`
	}
	t.db.Row(t, []any{&all}, `SELECT coalesce(`+agg+`, '') FROM (SELECT DISTINCT runtime FROM threads WHERE tenant = $1) r`, tenant)
	out := strings.Split(all, "|")
	slices.Sort(out)
	return out
}

// undoNames takes away what stores the names of new threads.
func undoNames(db *dbtest.DB) string {
	if db.Pool() != nil {
		return `DROP FUNCTION botcore_know_thread CASCADE`
	}
	return `DROP TRIGGER threads_are_known`
}

// An instance of an older version doesn't know that there is a table of names. The
// threads that it creates have theirs there all the same, at once, and a rollback takes
// them back. A migration finds what is missing for any other reason.
func testKnownNamesOfOthers(t *suite) {
	insert := func(n int) string {
		return fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, created_at)
			SELECT id, id, 'old%[1]d', 'old%[1]d/', 'r-old%[1]d', labels, created_at FROM (SELECT '00000000-0000-0000-0000-00000000000%[1]d' AS id, labels, created_at FROM threads LIMIT 1) t`, n)
	}
	if t.db.Pool() != nil {
		plain := insert
		insert = func(n int) string { return strings.ReplaceAll(plain(n), "SELECT id, id", "SELECT id::uuid, id::uuid") }
	}
	t.thread("acme")
	t.db.Exec(t, insert(1))
	t.equal(t.found(t.s, model.NameTenant, "old1", "acme"), []string{"old1", "acme"})
	t.equal(t.found(t.s, model.NameRuntime, "r-old1"), []string{"r-old1"})
	t.equal(t.known(t.s, store.NameFilter{Kind: model.NameRuntime, Tenant: "old1"}), []string{"r-old1"})
	failed := errors.New("not today")
	if err := t.db.InTx(t.ctx, func(tx driver.Tx) error {
		t.ok(dbtest.ExecTx(t.ctx, tx, insert(2)))
		return failed
	}); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	t.equal(len(t.found(t.s, model.NameTenant, "old2")), 0)
	t.equal(len(t.known(t.s, store.NameFilter{Kind: model.NameRuntime, Tenant: "old2"})), 0)

	t.db.Exec(t, `DELETE FROM known_names WHERE name <> 'acme'`)
	t.equal(len(t.found(t.s, model.NameTenant, "old1")), 0)
	t.ok(t.db.Migrate(t.ctx))
	t.equal(t.found(t.s, model.NameTenant, "acme", "old1"), []string{"acme", "old1"})
	t.equal(t.found(t.s, model.NameRuntime, "r-old1"), []string{"r-old1"})
}

// A database from before the names were stored gets those of its threads, however many
// threads each has.
func testNamesMigration(t *testing.T, db *dbtest.DB) {
	ctx := t.Context()
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	s := &suite{T: t, ctx: ctx, s: db.Store, db: db}
	// A tenant that begins like another one, on either side of the slash.
	tenants := []string{"a", "a b", "a!", "a-b", "a0", "a00", "ab", "É", "~", "%"}
	runtimes := []string{"R", "r", "r 1", "r-1", "r1", "ö"}
	for i := range 3 * len(tenants) * len(runtimes) {
		scope := model.Scope{tenants[i%len(tenants)], "u" + fmt.Sprint(i%3)}
		if i%2 == 0 {
			scope = scope[:1]
		}
		if _, err := db.Store.CreateThread(ctx, store.NewThread{Scope: scope, Runtime: runtimes[i/2%len(runtimes)]}); err != nil {
			t.Fatal(err)
		}
	}
	db.Exec(t, undoNames(db))
	db.Exec(t, `DROP TABLE known_names`)
	db.Exec(t, `DROP TABLE known_runtimes`)
	db.Exec(t, `ALTER TABLE turns DROP COLUMN handbacks`)
	db.Exec(t, `ALTER TABLE turns DROP COLUMN ran`)
	db.Exec(t, `DELETE FROM botcore_schema WHERE version > 102`)
	s.ok(db.Migrate(ctx))
	slices.Sort(tenants)
	slices.Sort(runtimes)
	s.equal(s.known(s.s, store.NameFilter{Kind: model.NameTenant}), tenants)
	s.equal(s.known(s.s, store.NameFilter{Kind: model.NameRuntime}), runtimes)
	s.equal(s.found(s.s, model.NameTenant, tenants...), tenants)
	s.equal(s.found(s.s, model.NameRuntime, runtimes...), runtimes)
	for _, tenant := range tenants {
		s.equal(s.known(s.s, store.NameFilter{Kind: model.NameRuntime, Tenant: tenant}), s.runtimesNow(tenant))
	}
}

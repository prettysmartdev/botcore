//go:build unix

package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// clusters makes Postgres clusters of a test's own, for what can't be done to
// one that others use. They listen on a socket in their directory only.
type clusters struct {
	*testing.T
	bin, dir string
	as       *syscall.Credential // Postgres doesn't run as root
}

// newClusters skips the test where Postgres's programs aren't installed.
func newClusters(t *testing.T) *clusters {
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") == "" {
		t.Skip("set BOTCORE_TEST_DATABASE_URL to run the tests that need Postgres")
	}
	// Those of the newest version that is there.
	found, _ := filepath.Glob("/usr/lib/postgresql/*/bin/initdb")
	slices.SortFunc(found, func(a, b string) int { return len(a) - len(b) + strings.Compare(a, b) })
	if p, err := exec.LookPath("initdb"); err == nil {
		found = append(found, p)
	}
	if len(found) == 0 {
		t.Skip("this test needs initdb, pg_ctl and pg_basebackup")
	}
	c := &clusters{T: t, bin: filepath.Dir(found[len(found)-1])}
	var err error
	if c.dir, err = os.MkdirTemp("", "botcore-pg"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(c.dir) })
	if os.Geteuid() == 0 {
		u, err := user.Lookup("postgres")
		if err != nil {
			t.Skip("Postgres doesn't run as root, and there is no user postgres")
		}
		uid, _ := strconv.Atoi(u.Uid)
		gid, _ := strconv.Atoi(u.Gid)
		c.as = &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}
		if err := os.Chown(c.dir, uid, gid); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

// run runs a program as the user that owns the clusters.
func (c *clusters) run(name string, args ...string) {
	c.Helper()
	if name != "cp" {
		name = filepath.Join(c.bin, name)
	}
	cmd := exec.Command(name, args...)
	cmd.Dir, cmd.SysProcAttr = c.dir, &syscall.SysProcAttr{Credential: c.as}
	// A file, because a server that pg_ctl starts would keep a pipe open.
	log, err := os.CreateTemp(c.dir, "out")
	if err != nil {
		c.Fatal(err)
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Run(); err != nil {
		out, _ := os.ReadFile(log.Name())
		server, _ := os.ReadFile(filepath.Join(c.dir, "log"))
		c.Fatalf("%s %s: %v\n%s\n%s", name, strings.Join(args, " "), err, out, server[max(0, len(server)-4000):])
	}
}

// mkdir makes a directory for them if it isn't there.
func (c *clusters) mkdir(path string) {
	c.Helper()
	err := os.MkdirAll(path, 0o700)
	if err == nil && c.as != nil {
		err = os.Chown(path, int(c.as.Uid), int(c.as.Gid))
	}
	if err != nil {
		c.Fatal(err)
	}
}

// cluster is one of them.
type cluster struct {
	*clusters
	data string
}

// init makes a cluster and starts it.
func (c *clusters) init(name string, settings ...string) *cluster {
	c.Helper()
	p := &cluster{c, filepath.Join(c.dir, name)}
	c.run("initdb", "-D", p.data, "-U", "postgres", "-A", "trust", "--no-sync", "-E", "UTF8", "--locale=C")
	// Nothing in the background may flush the log before a test does.
	p.set(append([]string{"listen_addresses = ''", "wal_level = replica", "wal_writer_delay = 10s", "autovacuum = off"}, settings...)...)
	c.Cleanup(p.kill)
	return p
}

// copied is a cluster on a directory that is there.
func (c *clusters) copied(name string) *cluster {
	p := &cluster{c, filepath.Join(c.dir, name)}
	c.Cleanup(p.kill)
	return p
}

func (p *cluster) set(settings ...string) {
	p.Helper()
	f, err := os.OpenFile(filepath.Join(p.data, "postgresql.conf"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		p.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(strings.Join(settings, "\n") + "\n"); err != nil {
		p.Fatal(err)
	}
}

func (p *cluster) start() *cluster {
	p.Helper()
	p.mkdir(p.socket())
	p.set(fmt.Sprintf("unix_socket_directories = '%s'", p.socket()))
	p.run("pg_ctl", "-D", p.data, "-l", filepath.Join(p.dir, "log"), "-w", "start")
	return p
}

// socket is the directory of the socket, which isn't in that of the data so that
// a copy doesn't have it.
func (p *cluster) socket() string { return p.data + ".socket" }

func (p *cluster) stop(mode string) {
	p.Helper()
	p.run("pg_ctl", "-D", p.data, "-m", mode, "-w", "stop")
}

func (p *cluster) kill() {
	pid, err := os.ReadFile(filepath.Join(p.data, "postmaster.pid"))
	if err != nil {
		return // it was stopped
	}
	first, _, _ := bytes.Cut(pid, []byte("\n"))
	if n, err := strconv.Atoi(string(first)); err == nil && n > 1 {
		_ = syscall.Kill(n, syscall.SIGQUIT)
		for range 500 {
			if syscall.Kill(n, 0) != nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (p *cluster) pool(role, database string) *pgxpool.Pool {
	p.Helper()
	cfg, err := pgxpool.ParseConfig(fmt.Sprintf("host=%s user=%s database=%s", p.socket(), role, database))
	if err != nil {
		p.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		p.Fatal(err)
	}
	p.Cleanup(pool.Close)
	return pool
}

func (p *cluster) exec(pool *pgxpool.Pool, sql string) {
	p.Helper()
	if _, err := pool.Exec(p.Context(), sql); err != nil {
		p.Fatalf("%s: %v", sql, err)
	}
}

// instance is a botcore on a database, with a thread to write to.
type instance struct {
	*cluster
	pool  *pgxpool.Pool
	st    *postgres.Store
	lease model.Lease
	// restored is what the last call of tail wrote down about a restore, if it did.
	restored string
}

func (p *cluster) instance(role, database string) *instance {
	p.Helper()
	pool := p.pool(role, database)
	st := postgres.New(pool)
	p.Cleanup(st.Close)
	return &instance{cluster: p, pool: pool, st: st}
}

// install makes botcore's tables and a thread.
func (i *instance) install() *instance {
	i.Helper()
	ctx := i.Context()
	if _, err := schema.MigratePostgres(ctx, i.pool); err != nil {
		i.Fatal(err)
	}
	th, err := i.st.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		i.Fatal(err)
	}
	if _, _, err := i.st.Submit(ctx, th.ID, store.Submission{}); err != nil {
		i.Fatal(err)
	}
	l, err := i.st.Claim(ctx, th.ID, "w", time.Hour)
	if err != nil || l == nil {
		i.Fatal(l, err)
	}
	i.lease = *l
	return i
}

// at is the same botcore on another cluster.
func (i *instance) at(p *cluster) *instance {
	i.Helper()
	other := p.instance("postgres", i.pool.Config().ConnConfig.Database)
	other.lease = i.lease
	return other
}

func (i *instance) add(types ...string) {
	i.Helper()
	for _, typ := range types {
		if err := i.st.Fenced(i.Context(), i.lease, func(f store.Fenced) error {
			_, err := f.Append(i.Context(), "", "", model.NewEvent{Type: typ})
			return err
		}); err != nil {
			i.Fatal(err)
		}
	}
}

func (i *instance) tail(after model.Position) store.Page {
	i.Helper()
	p, restored, err := noted(i.Context(), i.st, func() (store.Page, error) { return i.st.Tail(i.Context(), after, 100) })
	if err != nil {
		i.Fatal(err)
	}
	i.restored = restored
	return p
}

func (i *instance) wants(p store.Page, types ...string) {
	i.Helper()
	var got []string
	for _, e := range p.Events {
		got = append(got, e.Type)
	}
	if !slices.Equal(got, types) {
		i.Errorf("events %v; want %v", got, types)
	}
}

// raised checks that the generation was raised since old, once, and that readers
// then get new events.
func (i *instance) raised(what string, old store.Page) store.Page {
	i.Helper()
	p := i.tail(model.Position{})
	if p.Generation <= old.Generation || i.restored == "" {
		i.Fatalf("%s: generation %d after %d, %q; want it raised", what, p.Generation, old.Generation, i.restored)
	}
	i.Logf("%s: %s", what, i.restored)
	i.add("after " + what)
	next := i.tail(p.End)
	i.wants(next, "after "+what)
	if next.Generation != p.Generation || i.restored != "" {
		i.Errorf("%s: raised again, from %d to %d", what, p.Generation, next.Generation)
	}
	return next
}

func (i *instance) notRaised(what string, old store.Page) {
	i.Helper()
	if p := i.tail(old.End); p.Generation != old.Generation {
		i.Errorf("%s: the generation was raised: %s", what, i.restored)
	}
}

// url is what BOTCORE_DATABASE_URL would be.
func (p *cluster) url() string {
	return fmt.Sprintf("postgres:///postgres?host=%s&user=postgres", p.socket())
}

// refused checks that botcore doesn't work on a server that is a standby.
func (p *cluster) refused() {
	p.Helper()
	ctx := p.Context()
	if db, err := database.Open(ctx, p.url(), database.Options{}); !errors.Is(err, postgres.ErrStandby) || !errors.Is(err, database.ErrUnreachable) {
		p.Errorf("opening a standby: %v; want ErrStandby and ErrUnreachable", err)
		if err == nil {
			db.Close()
		}
	} else if !strings.Contains(err.Error(), "primary") {
		p.Errorf("opening a standby: %v; want it to say what to do", err)
	}
	if _, err := database.Migrate(ctx, p.url()); !errors.Is(err, postgres.ErrStandby) {
		p.Errorf("migrating a standby: %v; want ErrStandby", err)
	}
	// Nor does a store read there whose connections were made another way.
	i := p.instance("postgres", "postgres")
	if page, err := i.st.Tail(ctx, model.Position{}, 10); !errors.Is(err, postgres.ErrStandby) || !errors.Is(err, model.ErrUnavailable) {
		p.Errorf("a page of %d events from a standby: %v; want ErrStandby and ErrUnavailable", len(page.Events), err)
	}
	if _, err := i.st.Feed(ctx, model.Selector{Under: model.Scope{"acme"}}, model.Position{}, 10); !errors.Is(err, postgres.ErrStandby) || !errors.Is(err, model.ErrUnavailable) {
		p.Errorf("a scope's page from a standby: %v; want ErrStandby", err)
	}
}

func TestRestoresAreNoticed(t *testing.T) {
	c := newClusters(t)
	archive := filepath.Join(c.dir, "archive")
	c.mkdir(archive)
	first := c.init("first", "archive_mode = on", fmt.Sprintf("archive_command = 'cp %%p %s/%%f'", archive)).start()
	b := first.instance("postgres", "postgres").install()
	b.add("1", "2")
	before := b.tail(model.Position{})
	b.wants(before, "1", "2")
	if _, tracked, err := b.st.History(t.Context()); err != nil || !tracked {
		t.Errorf("the timeline is not known: %v", err)
	}

	// A standby, and a backup to restore from.
	c.run("pg_basebackup", "-D", filepath.Join(c.dir, "standby"), "-h", first.socket(), "-U", "postgres", "-R", "-X", "stream", "-c", "fast", "--no-sync")
	c.run("pg_basebackup", "-D", filepath.Join(c.dir, "backup"), "-h", first.socket(), "-U", "postgres", "-X", "none", "-c", "fast", "--no-sync")

	// A restart doesn't lose anything.
	first.stop("fast")
	first.start()
	b = b.at(first)
	b.notRaised("a restart", before)

	// The standby is left behind, and becomes the primary.
	standby := c.copied("standby")
	standby.set("archive_mode = off")
	standby.start()
	reached := func() (n int) {
		if err := standby.pool("postgres", "postgres").QueryRow(t.Context(), `SELECT count(*) FROM events`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for deadline := time.Now().Add(time.Minute); reached() < 2; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the standby doesn't get the events")
		}
	}
	standby.refused()
	// Of several hosts, the primary is taken.
	both := fmt.Sprintf("postgres:///postgres?host=%s,%s&user=postgres", standby.socket(), first.socket())
	if db, err := database.Open(t.Context(), both, database.Options{}); err != nil {
		t.Errorf("opening a standby or its primary: %v", err)
	} else {
		if _, err := db.Store.Tail(t.Context(), model.Position{}, 10); err != nil {
			t.Error(err)
		}
		db.Close()
	}
	b.add("3")
	first.exec(b.pool, `SELECT pg_create_restore_point('here')`)
	b.add("4", "5", "6")
	last := b.tail(model.Position{})
	b.wants(last, "1", "2", "3", "4", "5", "6")
	first.exec(b.pool, `SELECT pg_switch_wal()`)
	first.stop("fast")
	standby.run("pg_ctl", "-D", standby.data, "-w", "promote")
	promoted := b.at(standby).raised("a promotion", last)
	standby.stop("fast")
	standby.start()
	b.at(standby).notRaised("a restart after it", promoted)
	if db, err := database.Open(t.Context(), standby.url(), database.Options{}); err != nil {
		t.Errorf("opening what is the primary now: %v", err)
	} else {
		db.Close()
	}

	// To a point in time.
	if err := os.WriteFile(filepath.Join(c.dir, "backup", "recovery.signal"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	restored := c.copied("backup")
	restored.set("archive_mode = off", fmt.Sprintf("restore_command = 'cp %s/%%f %%p'", archive),
		"recovery_target_timeline = 'current'", "recovery_target_name = 'here'", "recovery_target_action = 'promote'")
	restored.start()
	r := b.at(restored)
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(20 * time.Millisecond) {
		var recovering bool
		if err := r.pool.QueryRow(t.Context(), `SELECT pg_is_in_recovery()`).Scan(&recovering); err != nil {
			t.Fatal(err)
		}
		if !recovering {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the restore doesn't end")
		}
	}
	r.wants(r.tail(model.Position{}), "1", "2", "3")
	if p := r.tail(model.Position{}); p.Generation <= last.Generation {
		t.Errorf("generation %d after a restore to a point in time; it was %d", p.Generation, last.Generation)
	}
}

// A crash can take back transaction ids that nobody stored anything durable
// with. A reader can have a cursor behind them. The copy of a running server's
// disk starts as after a crash.
func TestCrashesAndCopiesAreNoticed(t *testing.T) {
	c := newClusters(t)
	p := c.init("first").start()
	b := p.instance("postgres", "postgres").install()
	b.add("1")
	p.exec(b.pool, `CHECKPOINT`)
	for range 5 {
		tx, err := b.pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(t.Context(), `SELECT pg_current_xact_id()`); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	old := b.tail(model.Position{})
	p.stop("immediate")
	c.run("cp", "-r", p.data, filepath.Join(c.dir, "disk"))
	p.start()
	b = b.at(p)
	var next int64
	if err := b.pool.QueryRow(t.Context(), `SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint`).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if next >= old.End.N {
		t.Logf("the crash took no ids back: %d, and a cursor at %d", next, old.End.N)
	}
	b.raised("a crash", old)
	b.at(c.copied("disk").start()).raised("the copy of a disk", old)

	// A dump, in the same cluster.
	now := b.tail(model.Position{})
	dump := filepath.Join(c.dir, "dump")
	c.run("pg_dump", "-h", p.socket(), "-U", "postgres", "-f", dump, "postgres")
	p.exec(b.pool, `CREATE DATABASE restored`)
	c.run("psql", "-h", p.socket(), "-U", "postgres", "-d", "restored", "-v", "ON_ERROR_STOP=1", "-f", dump)
	r := p.instance("postgres", "restored")
	r.lease = b.lease
	r.raised("a dump", now)
}

// A database that is made from another one is a copy that goes its own way.
func TestCopiesInTheClusterAreNoticed(t *testing.T) {
	c := newClusters(t)
	p := c.init("first").start()
	admin := p.pool("postgres", "postgres")
	p.exec(admin, `CREATE DATABASE app`)
	b := p.instance("postgres", "app").install()
	b.add("1")
	old := b.tail(model.Position{})
	// Nobody may be connected to a database that is copied or gets a new name.
	b.st.Close()
	b.pool.Close()
	p.exec(admin, `CREATE DATABASE copy TEMPLATE app`)
	b = b.at(p)
	b.add("2")
	b.notRaised("the original of a copy", old)
	other := p.instance("postgres", "copy")
	other.lease = b.lease
	last := other.raised("a copy", old)

	other.st.Close()
	other.pool.Close()
	p.exec(admin, `ALTER DATABASE copy RENAME TO renamed`)
	renamed := p.instance("postgres", "renamed")
	renamed.lease = b.lease
	renamed.notRaised("a new name", last)
}

// Two roles without any privilege, on a cluster whose transaction ids have gone
// around once before and do it again in the middle of the test. pg_locks has
// only their low 32 bits.
func TestPlainRolesAndIDsThatWrap(t *testing.T) {
	c := newClusters(t)
	p := c.init("first", "max_prepared_transactions = 5")
	const near = 1<<32 - 400
	p.start()
	c.run("vacuumdb", "-h", p.socket(), "-U", "postgres", "--all", "--freeze")
	p.stop("fast")
	c.run("pg_resetwal", "-D", p.data, "-e", "3", "-x", strconv.Itoa(near))
	// The status of the ids just before, which pg_resetwal leaves to its caller.
	segment := filepath.Join(p.data, "pg_xact", fmt.Sprintf("%04X", near/(32*8192*4)))
	if err := os.WriteFile(segment, make([]byte, 32*8192), 0o600); err != nil {
		t.Fatal(err)
	}
	if c.as != nil {
		if err := os.Chown(segment, int(c.as.Uid), int(c.as.Gid)); err != nil {
			t.Fatal(err)
		}
	}
	p.start()
	admin := p.pool("postgres", "postgres")
	p.exec(admin, `CREATE ROLE owner LOGIN`)
	p.exec(admin, `CREATE ROLE other LOGIN`)
	p.exec(admin, `CREATE DATABASE app OWNER owner`)
	b := p.instance("owner", "app").install()
	p.exec(b.pool, `GRANT ALL ON SCHEMA public TO other`)
	p.exec(b.pool, `GRANT ALL ON ALL TABLES IN SCHEMA public TO other`)
	second := p.instance("other", "app")
	second.lease = b.lease

	open(t, admin, `CREATE TABLE elsewhere (i int)`)
	b.add("1")
	start := second.tail(model.Position{})
	second.wants(start, "1")
	if start.End.N>>32 != 3 {
		t.Fatalf("at %d; want epoch 3", start.End.N)
	}
	if now, tracked, err := second.st.History(t.Context()); err != nil || !tracked {
		t.Errorf("%s, tracked %v, %v; want a timeline", now, tracked, err)
	}
	// A writer of the one role holds readers of the other up.
	writer, id := open(t, b.pool, lockFeed)
	for next := id; next < 4<<32+10; {
		if err := admin.QueryRow(t.Context(), `SELECT pg_current_xact_id()::text::bigint`).Scan(&next); err != nil {
			t.Fatal(err)
		}
	}
	second.add("2")
	if held := second.tail(start.End); len(held.Events) != 0 || !held.Waiting() || held.End.N != id {
		t.Errorf("%d events up to %d, waiting %v; want none up to %d", len(held.Events), held.End.N, held.Waiting(), id)
	}
	// It does so as well once it is prepared, and nobody is connected.
	if _, err := writer.Exec(t.Context(), `PREPARE TRANSACTION 'writer'`); err != nil {
		t.Fatal(err)
	}
	if held := second.tail(start.End); len(held.Events) != 0 || held.End.N != id {
		t.Errorf("%d events up to %d while the writer is prepared; want none up to %d", len(held.Events), held.End.N, id)
	}
	p.exec(b.pool, `ROLLBACK PREPARED 'writer'`)
	after := second.tail(start.End)
	second.wants(after, "2")
	if after.End.N>>32 != 4 || after.Waiting() {
		t.Errorf("the feed is at %d, waiting %v; want epoch 4", after.End.N, after.Waiting())
	}
}

package main

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

const keyTestToken = "a-long-token-of-the-tests"

// keyEnv is the environment of an instance on a database, with a key.
func keyEnv(at string, key instkey.Key) map[string]string {
	return map[string]string{"BOTCORE_DATABASE_URL": at, "BOTCORE_TOKEN": keyTestToken, "BOTCORE_INSTALLATION_KEY": key.Reveal(),
		"BOTCORE_LISTEN": "127.0.0.1:0", "BOTCORE_BUS_LISTEN": "127.0.0.1:0", "BOTCORE_SWEEP_INTERVAL": "50ms"}
}

// serving starts "botcore serve" and waits until it serves.
func serving(t *testing.T, env map[string]string) *program {
	t.Helper()
	p := start(t, env, nil, "serve")
	p.serves(t)
	return p
}

var listens = regexp.MustCompile(`listen="?(127\.0\.0\.1:\d+)`)

// at is where it serves.
func (p *program) at() string {
	return "http://" + listens.FindStringSubmatch(p.log.String())[1]
}

// alive waits until so many instances have said that they are alive.
func alive(t *testing.T, db *dbtest.DB, want int) {
	t.Helper()
	await.Until(t, fmt.Sprint(want, " instances to be alive"), func() bool {
		var n int
		db.Row(t, []any{&n}, `SELECT count(*) FROM instances`)
		return n == want
	})
}

// post makes a call as any program can, and returns the status and the answer.
func post(t *testing.T, at, name, body string) (int, string) {
	t.Helper()
	return postAs(t, at, keyTestToken, name, body)
}

func postAs(t *testing.T, at, token, name, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", at+"/botcore.v1.ClientService/"+name, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header = http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer " + token}, "Botcore-Protocol-Version": {command.ProtocolVersion}}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	answer, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(answer)
}

// must is post for a call that works, and reads the answer into out.
func must(t *testing.T, at, name, body string, out any) string {
	t.Helper()
	status, answer := post(t, at, name, body)
	if status != http.StatusOK {
		t.Fatalf("%s: %d %s", name, status, answer)
	}
	if err := json.Unmarshal([]byte(answer), out); err != nil {
		t.Fatal(err)
	}
	return answer
}

type listed struct {
	Threads       []struct{ ID string }
	Tenants       []struct{ ID, Name string }
	NextPageToken string
}

func newThread(t *testing.T, at, tenant, runtime string) string {
	t.Helper()
	var made struct{ ThreadID string }
	must(t, at, "CreateThread", fmt.Sprintf(`{"scope": [%q], "runtime": %q}`, tenant, runtime), &made)
	return made.ThreadID
}

// On a database where instances run with one key, an instance with another one ends
// before it listens anywhere, and is never among those that are alive. The one that runs
// notices nothing.
func TestWrongKeyDoesntServe(t *testing.T) {
	db := dbtest.Open(t)
	// Whoever ever said that it is alive.
	db.Exec(t, `CREATE TABLE seen (id text)`)
	if db.Pool() == nil {
		db.Exec(t, `CREATE TRIGGER see AFTER INSERT ON instances BEGIN INSERT INTO seen VALUES (new.id); END`)
	} else {
		db.Exec(t, `CREATE FUNCTION see() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen VALUES (new.id); RETURN new; END $$`)
		db.Exec(t, `CREATE TRIGGER see AFTER INSERT ON instances FOR EACH ROW EXECUTE FUNCTION see()`)
	}
	right, other := instkey.New(), instkey.New()
	first := serving(t, keyEnv(db.URL, right))
	alive(t, db, 1)
	before := first.log.String()

	// If it tried to listen, that would fail in another way: this test has its ports.
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	env := keyEnv(db.URL, other)
	env["BOTCORE_LISTEN"], env["BOTCORE_BUS_LISTEN"] = taken.Addr().String(), taken.Addr().String()
	for _, wait := range []string{"0s", "1m"} { // which isn't for this
		opened, why := 0, error(nil)
		p := start(t, env, func(e *cli.Env) {
			open := e.Open
			e.Open = func(ctx context.Context, cfg config.Config, log *slog.Logger) (cli.Instance, error) {
				opened++
				i, err := open(ctx, cfg, log)
				why = err
				return i, err
			}
		}, "serve", "--wait="+wait)
		began := time.Now()
		exit := p.wait(t)
		log := p.log.String()
		if exit != cli.ExitWrongKey || opened != 1 || time.Since(began) > 20*time.Second || !errors.Is(why, command.ErrWrongKey) {
			t.Errorf("with --wait=%s: exit %d after %v and %d tries, %v; want %d after one", wait, exit, time.Since(began), opened, why, cli.ExitWrongKey)
		}
		if !strings.Contains(log, "BOTCORE_INSTALLATION_KEY_FILE") || strings.Contains(log, "is serving") || strings.Contains(log, "address already in use") {
			t.Errorf("with --wait=%s, the log is\n%s", wait, log)
		}
	}
	time.Sleep(3500 * time.Millisecond) // the one that runs looks every three seconds who is there
	var seen, now int
	db.Row(t, []any{&seen, &now}, `SELECT (SELECT count(DISTINCT id) FROM seen), (SELECT count(*) FROM instances)`)
	if seen != 1 || now != 1 {
		t.Errorf("%d instances said that they are alive, and %d are; want only the first", seen, now)
	}
	if page := get(t, first.at()+"/metrics"); db.Pool() != nil && !regexp.MustCompile(`(?m)^botcore_bus_instances_alive(\{.*\})? 1$`).MatchString(page) {
		t.Errorf("the first one counts others:\n%s", page)
	}
	newThread(t, first.at(), "acme", "echo")
	if more := strings.TrimPrefix(first.log.String(), before); strings.Contains(more, "level=WARN") || strings.Contains(more, "level=ERROR") {
		t.Errorf("the first one logs\n%s", more)
	}
	first.end(t)
}

// Of two first starts at once with different keys, one stays, and it is the one whose
// check value the database has.
func TestTwoFirstStarts(t *testing.T) {
	for n := range 20 {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			db := dbtest.Open(t)
			keys := []instkey.Key{instkey.New(), instkey.New()}
			var both []*program
			for _, key := range keys {
				both = append(both, start(t, keyEnv(db.URL, key), nil, "serve"))
			}
			// Exactly one ends.
			var exit, loser int
			select {
			case exit = <-both[0].exit:
			case exit = <-both[1].exit:
				loser = 1
			case <-time.After(time.Minute):
				t.Fatal("both go on")
			}
			if exit != cli.ExitWrongKey || strings.Contains(both[loser].log.String(), "is serving") {
				t.Errorf("one ended with %d:\n%s", exit, both[loser].log.String())
			}
			winner := both[1-loser]
			winner.serves(t)
			newThread(t, winner.at(), "acme", "echo")
			var check []byte
			db.Row(t, []any{&check}, `SELECT key_check FROM installation`)
			if string(check) != string(keys[1-loser].Check()) {
				t.Error("the database has the check value of the one that ended")
			}
			winner.end(t)
		})
	}
}

// "botcore key replace" through a life: refused while an instance is alive, and then the
// new key counts and the old one doesn't. No thread is lost.
func TestKeyReplace(t *testing.T) {
	db := dbtest.Open(t)
	old, next := instkey.New(), instkey.New()
	replace := func(key instkey.Key) (int, string, string) {
		t.Helper()
		return run(t, keyEnv(db.URL, key), "key", "replace")
	}
	tenants := func(key instkey.Key) (out []struct{ ID, Name string }) {
		t.Helper()
		exit, text, log := run(t, keyEnv(db.URL, key), "tenants", "--json")
		if err := json.Unmarshal([]byte(text), &out); exit != 0 || err != nil {
			t.Fatalf("tenants: exit %d, %v, %s", exit, err, log)
		}
		return out
	}
	p := serving(t, keyEnv(db.URL, old))
	alive(t, db, 1)
	threads := []string{newThread(t, p.at(), "acme", "echo"), newThread(t, p.at(), "other", "echo"), newThread(t, p.at(), "acme", "more")}
	var page listed
	must(t, p.at(), "ListThreads", `{"limit": 1}`, &page)
	if len(page.Threads) != 1 || page.NextPageToken == "" {
		t.Fatalf("the first page is %+v", page)
	}
	names := tenants(old)

	// Nothing to do, also while it runs.
	if exit, out, log := replace(old); exit != 0 || !strings.Contains(out, "Nothing was changed") {
		t.Errorf("with the same key: exit %d, %q, %q", exit, out, log)
	}
	refused := func(what string) {
		t.Helper()
		exit, out, log := replace(next)
		if exit != 1 || out != "" || !strings.Contains(log, "running on this database: 1 ") || !strings.Contains(log, "Fix: stop every instance") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q", what, exit, out, log)
		}
		var check []byte
		db.Row(t, []any{&check}, `SELECT key_check FROM installation`)
		if string(check) != string(old.Check()) || fmt.Sprint(tenants(old)) != fmt.Sprint(names) {
			t.Errorf("%s: a replace that was refused changed something", what)
		}
	}
	refused("while an instance runs")
	p.end(t)
	// One that was killed may still be alive for all that anybody knows, for ten seconds.
	if _, err := db.Store.Beat(t.Context(), "killed", "", time.Minute); err != nil {
		t.Fatal(err)
	}
	refused("just after one was killed")
	db.Exec(t, `UPDATE instances SET seen_at = $1`, db.Time(time.Now().Add(-11*time.Second)))

	without := keyEnv(db.URL, next)
	delete(without, "BOTCORE_INSTALLATION_KEY")
	if exit, out, log := run(t, without, "key", "replace"); exit != 2 || out != "" || !strings.Contains(log, "needs the installation key") {
		t.Errorf("without a key: exit %d, %q, %q", exit, out, log)
	}
	if exit, out, log := replace(next); exit != 0 || !strings.Contains(out, "The installation key is replaced") || log != "" {
		t.Fatalf("exit %d, %q, %q", exit, out, log)
	}

	if exit, _, log := run(t, keyEnv(db.URL, old), "serve"); exit != cli.ExitWrongKey || strings.Contains(log, "is serving") {
		t.Errorf("the old key: exit %d, %q", exit, log)
	}
	p = serving(t, keyEnv(db.URL, next))
	defer p.end(t)
	var all listed
	must(t, p.at(), "ListThreads", `{}`, &all)
	var got []string
	for _, th := range all.Threads {
		got = append(got, th.ID)
	}
	if slices.Sort(got); !slices.Equal(got, slices.Sorted(slices.Values(threads))) {
		t.Errorf("the threads are %v; want %v", got, threads)
	}
	if status, answer := post(t, p.at(), "ListThreads", fmt.Sprintf(`{"limit": 1, "pageToken": %q}`, page.NextPageToken)); status != http.StatusBadRequest || !strings.Contains(answer, "not a page token") {
		t.Errorf("a page token from before: %d %s", status, answer)
	}
	now := tenants(next)
	if len(now) != 2 || len(names) != 2 || now[0].Name != names[0].Name || now[1].Name != names[1].Name || now[0].ID == names[0].ID || now[1].ID == names[1].ID {
		t.Errorf("the tenants were %v and are %v; want the same names with other identifiers", names, now)
	}
	for id, want := range map[string]int{names[0].ID: 0, now[0].ID: 1} {
		var found listed
		if must(t, p.at(), "ListTenants", fmt.Sprintf(`{"ids": [%q]}`, id), &found); len(found.Tenants) != want {
			t.Errorf("behind the identifier %s is %+v", id, found.Tenants)
		}
	}
}

// secrets are the keys that must never be seen anywhere, in each form in which they could
// be written down. What each one is of is only for a message.
func secrets(t *testing.T, what string, key instkey.Key) map[string]string {
	t.Helper()
	text := key.Reveal()
	raw, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(text[6:58])
	if err != nil || len(raw) != instkey.Size {
		t.Fatalf("%d bytes, %v", len(raw), err)
	}
	// The one derived key that the package doesn't give away.
	authority, err := hkdf.Key(sha256.New, raw, nil, "botcore bus: certificate authority, 1", 32)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	add := func(name string, b []byte) {
		for form, s := range map[string]string{"": string(b), " in hex": hex.EncodeToString(b), " in capital hex": strings.ToUpper(hex.EncodeToString(b)),
			" in base64": base64.RawStdEncoding.EncodeToString(b), " in base64 for URLs": base64.RawURLEncoding.EncodeToString(b),
			" in base32": base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b), " in decimal": strings.Trim(fmt.Sprint(b), "[]")} {
			out[s] = what + ": " + name + form
		}
	}
	bus := key.Bus()
	add("the key", raw)
	add("the text of the key", []byte(text))
	add("the key of page tokens", key.Pages())
	add("the key of identifiers", key.IDs())
	add("the key that seals messages", bus.Seal)
	add("the key of labels", bus.Labels)
	add("the join secret", bus.Join)
	add("the key of the authority", authority)
	return out
}

// clean fails the test if a text has one of the secrets.
func clean(t *testing.T, where, text string, secrets ...map[string]string) {
	t.Helper()
	for _, all := range secrets {
		for s, name := range all {
			if strings.Contains(text, s) {
				t.Errorf("%s has %s", where, name)
			}
		}
	}
}

// wire passes connections on to a Postgres and keeps what botcore sends there: each
// statement with its parameters.
type wire struct {
	net.Listener
	mu   sync.Mutex
	sent []*strings.Builder // of each connection
}

func newWire(t *testing.T, to string) *wire {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	w := &wire{Listener: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			db, err := net.Dial("tcp", to)
			if err != nil {
				_ = c.Close()
				continue
			}
			w.mu.Lock()
			kept := &strings.Builder{}
			w.sent = append(w.sent, kept)
			w.mu.Unlock()
			go func() { _, _ = io.Copy(io.MultiWriter(noted{w, kept}, db), c); _ = db.Close() }()
			go func() { _, _ = io.Copy(c, db); _ = c.Close() }()
		}
	}()
	return w
}

type noted struct {
	w    *wire
	kept *strings.Builder
}

func (n noted) Write(p []byte) (int, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	return n.kept.Write(p)
}

func (w *wire) all() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out strings.Builder
	for _, s := range w.sent {
		out.WriteString(s.String() + "\n")
	}
	return out.String()
}

// dump is every value of every table, bytes as hex, and on Postgres the source of every
// function and trigger too.
func dump(t *testing.T, db *dbtest.DB) string {
	t.Helper()
	var out strings.Builder
	err := db.InTx(t.Context(), func(tx driver.Tx) error {
		texts := func(query string, args ...any) (all []string) {
			t.Helper()
			// The rows of a query as one value, which both kinds of database can give.
			for n := 0; ; n++ {
				var s string
				err := dbtest.RowTx(t.Context(), tx, []any{&s}, fmt.Sprintf("%s LIMIT 1 OFFSET %d", query, n), args...)
				if errors.Is(err, dbtest.ErrNoRow) {
					return all
				}
				if err != nil {
					t.Fatalf("%s: %v", query, err)
				}
				all = append(all, s)
			}
		}
		if db.Pool() != nil {
			tables := texts(`SELECT c.oid::regclass::text FROM pg_class c WHERE c.relnamespace = current_schema()::regnamespace AND c.relkind IN ('r', 'p', 'm') ORDER BY 1`)
			for _, table := range tables {
				for _, row := range texts(`SELECT x::text FROM ` + table + ` x ORDER BY 1`) {
					fmt.Fprintf(&out, "%s: %s\n", table, row)
				}
			}
			for _, source := range texts(`SELECT proname || ': ' || prosrc || coalesce(' ' || array_to_string(proconfig, ' '), '') FROM pg_proc WHERE pronamespace = current_schema()::regnamespace ORDER BY 1`) {
				fmt.Fprintf(&out, "function %s\n", source)
			}
			for _, source := range texts(`SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace = current_schema()::regnamespace) ORDER BY 1`) {
				fmt.Fprintf(&out, "trigger %s\n", source)
			}
			return nil
		}
		for _, table := range texts(`SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY 1`) {
			for _, column := range texts(`SELECT name FROM pragma_table_info($1) ORDER BY 1`, table) {
				value := fmt.Sprintf(`CASE typeof("%[1]s") WHEN 'blob' THEN lower(hex("%[1]s")) ELSE coalesce("%[1]s", '') || '' END`, column)
				for _, v := range texts(`SELECT ` + value + ` FROM "` + table + `" ORDER BY 1`) {
					fmt.Fprintf(&out, "%s.%s: %s\n", table, column, v)
				}
			}
		}
		for _, source := range texts(`SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY 1`) {
			fmt.Fprintln(&out, source)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// use has an installation do everything that takes a key: turns of several tenants on
// several runtimes through a runner, lists with page tokens, names behind identifiers,
// metrics and spans, and on Postgres a second instance and the bus between the two. It
// returns what the API and /metrics answered, and stops the instances.
func use(t *testing.T, env map[string]string, instances int) (answers, logs string) {
	t.Helper()
	var said strings.Builder
	call := func(at, name, body string, out any) {
		t.Helper()
		said.WriteString(must(t, at, name, body, out) + "\n")
	}
	var all []*program
	for range instances {
		all = append(all, serving(t, env))
	}
	first, last := all[0].at(), all[len(all)-1].at()
	if instances > 1 {
		for _, p := range all {
			await.Until(t, "the instances to hear each other", func() bool {
				return regexp.MustCompile(fmt.Sprintf(`(?m)^botcore_bus_instances_connected(\{.*\})? %d$`, instances)).MatchString(get(t, p.at()+"/metrics"))
			})
		}
	}
	transport := connecthttp.NewTransport(http.DefaultClient, last)
	runner := botcorev1connect.NewRuntimeServiceClient(connect.NewClient(transport, func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			info, _ := connect.CallInfoForClientContext(ctx)
			info.RequestHeader().Set("Botcore-Protocol-Version", command.ProtocolVersion)
			info.RequestHeader().Set("Authorization", "Bearer "+keyTestToken)
			return next(ctx, spec)
		}
	}))
	hello := &botcorev1.WorkRequest{RunnerId: "runner", MaxTurns: 10}
	for _, name := range []string{"echo", "other"} {
		hello.Runtimes = append(hello.Runtimes, &botcorev1.RuntimeInfo{Name: name, Version: "1"})
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	stream, err := runner.Work(ctx, hello)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	tenants := []string{"acme", "globex", "initech"}
	for i, tenant := range tenants {
		thread := newThread(t, first, tenant, []string{"echo", "other"}[i%2])
		call(first, "Submit", fmt.Sprintf(`{"threadId": %q, "input": [{"role": "user", "text": "hello"}]}`, thread), new(any))
	}
	for done := 0; done < len(tenants); {
		m, err := stream.Receive()
		if err != nil {
			t.Fatal(err)
		}
		offer := m.GetOffer()
		if offer == nil {
			continue
		}
		got, err := runner.AcceptTurn(ctx, &botcorev1.AcceptTurnRequest{Lease: offer.GetLease(), TurnId: offer.GetTurnId(), RuntimeVersion: "1"})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&said, m, got)
		ended, err := runner.EndTurn(ctx, &botcorev1.EndTurnRequest{Lease: offer.GetLease(), TurnId: offer.GetTurnId(), Status: botcorev1.TurnStatus_TURN_STATUS_DONE})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&said, ended)
		done++
	}
	stop()
	for _, at := range []string{first, last} {
		pages, token := 0, ""
		for {
			var page listed
			call(at, "ListThreads", fmt.Sprintf(`{"limit": 1, "pageToken": %q}`, token), &page)
			if pages++; page.NextPageToken == "" {
				break
			}
			token = page.NextPageToken
		}
		if pages < len(tenants) {
			t.Errorf("the threads were %d pages", pages)
		}
		_, refused := post(t, at, "ListThreads", `{"pageToken": "nonsense"}`)
		said.WriteString(refused)
		page := get(t, at+"/metrics")
		said.WriteString(page)
		for _, m := range regexp.MustCompile(`tenant_id="(t_[^"]*)"`).FindAllStringSubmatch(page, -1) {
			var found listed
			if call(last, "ListTenants", fmt.Sprintf(`{"ids": [%q]}`, m[1]), &found); len(found.Tenants) != 1 {
				t.Errorf("behind %s are %+v", m[1], found.Tenants)
			}
		}
		call(at, "ListRuntimes", `{}`, new(any))
		call(at, "ListRunners", `{}`, new(any))
	}
	if !strings.Contains(said.String(), `tenant_id="t_`) || !strings.Contains(said.String(), `runtime_id="r_`) {
		t.Errorf("no identifier was in the metrics:\n%s", said.String())
	}
	for _, p := range all {
		p.end(t)
		logs += p.log.String()
	}
	return said.String(), logs
}

// Neither the installation key nor a key that is made from it gets into the database,
// but for the check value, which is there once. On Postgres that holds for every byte
// that botcore sends it, and so for each statement and its parameters. On SQLite it holds
// for the whole file, also for what was deleted there.
func TestKeyStaysOutOfTheDatabase(t *testing.T) {
	db := dbtest.Open(t)
	instances, at, sent := 1, db.URL, func() string { return "" }
	if db.Pool() != nil {
		u, err := url.Parse(db.URL)
		if err != nil {
			t.Fatal(err)
		}
		if u.Query().Get("sslmode") != "disable" {
			t.Skip("over TLS, this test can't read what botcore sends")
		}
		w := newWire(t, u.Host)
		u.Host = w.Addr().String()
		instances, at, sent = 2, u.String(), w.all
	}
	old, next, wrong := instkey.New(), instkey.New(), instkey.New()
	all := []map[string]string{secrets(t, "the first key", old), secrets(t, "the second key", next), secrets(t, "a wrong key", wrong)}
	for _, key := range []instkey.Key{old, next, wrong} { // the name of the cluster is no secret, but has no business there
		all[0][string(key.Bus().Name)] = "the name of a cluster"
	}
	// Only a scan that finds what is there says something.
	scan := func(when string, now instkey.Key) {
		t.Helper()
		tables := dump(t, db)
		clean(t, when+", a table or a function", tables, all...)
		if n := strings.Count(tables, hex.EncodeToString(now.Check())); n != 1 || !regexp.MustCompile(`(?m)^installation.*`+hex.EncodeToString(now.Check())).MatchString(tables) {
			t.Errorf("%s, the check value is there %d times:\n%s", when, n, tables)
		}
		for _, key := range []instkey.Key{old, wrong} {
			if key != now && strings.Contains(tables, hex.EncodeToString(key.Check())) {
				t.Errorf("%s, the check value of another key is there", when)
			}
		}
		if !strings.Contains(tables, "globex") {
			t.Errorf("%s, the dump doesn't have what is in the database:\n%s", when, tables)
		}
		if path, ok := strings.CutPrefix(db.URL, "sqlite:"); ok {
			var bytes string
			for _, more := range []string{"", "-wal", "-journal"} {
				b, err := os.ReadFile(path + more)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
				bytes += string(b)
			}
			clean(t, when+", the file", bytes, all...)
			if !strings.Contains(bytes, string(now.Check())) {
				t.Errorf("%s, the file doesn't have the check value", when)
			}
			return
		}
		text := sent()
		clean(t, when+", what Postgres got", text, all...)
		if !strings.Contains(text, string(now.Check())) && !strings.Contains(text, hex.EncodeToString(now.Check())) {
			t.Errorf("%s, the check value isn't in what Postgres got, so nothing was seen", when)
		}
	}
	env := keyEnv(at, old)
	if exit, _, log := run(t, env, "migrate"); exit != 0 {
		t.Fatal(log)
	}
	use(t, env, instances)
	for _, args := range [][]string{{"tenants"}, {"runtimes"}, {"doctor"}, {"key", "replace"},
		{"token", "add", "runner", "--id=abcdefghijkl", "--sha256=" + strings.Repeat("ab", 32), "--tenant=acme", "--runtime=echo", "--json"}} {
		if exit, _, log := run(t, env, args...); exit != 0 {
			t.Errorf("%q: exit %d, %s", args, exit, log)
		}
	}
	scan("with the first key", old)
	if exit, _, log := run(t, keyEnv(at, wrong), "serve"); exit != cli.ExitWrongKey {
		t.Errorf("exit %d, %s", exit, log)
	}
	if exit, _, log := run(t, keyEnv(at, next), "key", "replace"); exit != 0 {
		t.Fatal(log)
	}
	use(t, keyEnv(at, next), instances)
	scan("after it was replaced", next)
}

// Nor are they in anything that botcore says: logs as text and as JSON, errors, the
// doctor, metrics, spans and the answers of the API.
func TestKeyStaysOutOfTheOutput(t *testing.T) {
	c := &collector{got: map[string]string{}}
	hs := httptest.NewServer(c)
	defer hs.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", hs.URL)
	db := dbtest.Open(t)
	instances := 1
	if db.Pool() != nil {
		instances = 2
	}
	right, wrong := instkey.New(), instkey.New()
	all := []map[string]string{secrets(t, "the key", right), secrets(t, "another key", wrong)}
	env := keyEnv(db.URL, right)
	answers, logs := use(t, env, instances)
	clean(t, "an answer or a metric", answers, all...)
	clean(t, "a log", logs, all...)
	if !strings.Contains(logs, "botcore has stopped") {
		t.Errorf("the log is\n%s", logs)
	}
	c.mu.Lock()
	for path, body := range c.got {
		clean(t, "what the collector got at "+path, body, all...)
	}
	if !strings.Contains(c.got["/v1/traces"], "submit") || !strings.Contains(c.got["/v1/metrics"], "botcore_turns_ended_total") {
		t.Errorf("the collector got no spans or no metrics: %d and %d bytes", len(c.got["/v1/traces"]), len(c.got["/v1/metrics"]))
	}
	c.mu.Unlock()

	said := func(what string, exit int, want string, env map[string]string, args ...string) {
		t.Helper()
		got, out, log := run(t, env, args...)
		if got != exit || !strings.Contains(out+log, want) {
			t.Errorf("%s: %q exits with %d; want %d and %q:\n%s%s", what, args, got, exit, want, out, log)
		}
		clean(t, fmt.Sprintf("%s, what %q says", what, args), out+log, all...)
		// Nor a piece of one that is long enough to help.
		for _, key := range []instkey.Key{right, wrong} {
			if strings.Contains(out+log, key.Reveal()[6:20]) {
				t.Errorf("%s: %q shows a part of a key", what, args)
			}
		}
	}
	with := func(name, value string) map[string]string {
		e := keyEnv(db.URL, right)
		delete(e, "BOTCORE_INSTALLATION_KEY")
		e[name] = value
		e["BOTCORE_LISTEN"] = "127.0.0.1:1" // for the doctor, which looks whether it could have the port
		return e
	}
	const text, file = "BOTCORE_INSTALLATION_KEY", "BOTCORE_INSTALLATION_KEY_FILE"
	said("another key", cli.ExitWrongKey, "another installation key", with(text, wrong.Reveal()), "serve")
	said("another key", cli.ExitWrongKey, "another installation key", with(text, wrong.Reveal()), "tenants")
	for what, e := range map[string]map[string]string{"cut off": with(text, right.Reveal()[:50]), "another version": with(text, "bck_2_"+right.Reveal()[6:]),
		"a wrong character": with(text, right.Reveal()[:66]+"0"), "in the place of the file": with(file, right.Reveal())} {
		said(what, 2, "installation key", e, "serve")
		said(what, 2, "installation key", e, "key", "replace")
	}
	for what, e := range map[string]map[string]string{"right": with(text, right.Reveal()), "another": with(text, wrong.Reveal()), "cut off": with(text, right.Reveal()[:50]),
		"in the place of the file": with(file, right.Reveal())} {
		p := start(t, e, nil, "doctor", "--json")
		p.wait(t)
		if !strings.Contains(p.out.String(), `"name": "key"`) {
			t.Errorf("%s: the doctor says\n%s%s", what, p.out.String(), p.log.String())
		}
		clean(t, what+", the doctor", p.out.String()+p.log.String(), all...)
		if strings.Contains(p.out.String()+p.log.String(), right.Reveal()[6:20]) {
			t.Errorf("%s: the doctor shows a part of the key", what)
		}
	}

	// "botcore dev" logs as JSON, and also what happens to turns.
	dir := filepath.Join(t.TempDir(), "dev")
	p, info := dev(t, dir)
	b, err := os.ReadFile(filepath.Join(dir, "dev.key"))
	if err != nil {
		t.Fatal(err)
	}
	key, err := instkey.Parse(string(b))
	if err != nil {
		t.Fatal(err)
	}
	own := secrets(t, "the key of botcore dev", key)
	page := get(t, info.URL+"/metrics")
	// A turn that is cancelled is logged at the debug level, without a runner.
	var made struct{ ThreadID string }
	status, answer := postAs(t, info.URL, info.Token, "CreateThread", `{"scope": ["acme"], "runtime": "echo"}`)
	if err := json.Unmarshal([]byte(answer), &made); status != http.StatusOK || err != nil {
		t.Fatal(status, answer, err)
	}
	for _, call := range [][2]string{{"Submit", `, "input": [{"role": "user", "text": "hi"}]`}, {"Cancel", ""}} {
		if status, answer := postAs(t, info.URL, info.Token, call[0], fmt.Sprintf(`{"threadId": %q%s}`, made.ThreadID, call[1])); status != http.StatusOK {
			t.Fatal(call[0], status, answer)
		}
	}
	p.until(t, "the log to have the turn", func() bool { return strings.Contains(p.log.String(), `"level":"DEBUG"`) })
	p.end(t)
	variables, err := os.ReadFile(info.EnvFile)
	if err != nil {
		t.Fatal(err)
	}
	// The variables are what a runner of the project gets.
	clean(t, "botcore dev", page+p.out.String()+p.log.String()+string(variables)+strings.Join(info.Env, " "), own)
	if !strings.Contains(p.log.String(), `"level":"DEBUG"`) || strings.Contains(string(variables), "KEY") {
		t.Errorf("the variables are %q, and the log is\n%s", variables, p.log.String())
	}
}

// "botcore dev" makes the key of its project by itself, and keeps it for as long as the
// database. The one in the environment belongs to another installation.
func TestDevKey(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	file := filepath.Join(dir, "dev.key")
	read := func() instkey.Key {
		t.Helper()
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		key, err := instkey.Parse(string(b))
		if err != nil {
			t.Fatal(err)
		}
		if info, err := os.Lstat(file); err != nil || runtime.GOOS != "windows" && info.Mode() != 0o600 {
			t.Errorf("the key file has the mode %v, %v", info.Mode(), err)
		}
		return key
	}
	p, _ := dev(t, dir)
	first := read()
	p.end(t)
	if left, err := filepath.Glob(filepath.Join(dir, ".botcore-key-*")); err != nil || len(left) > 0 {
		t.Errorf("it left %v", left)
	}
	if ignored, err := os.ReadFile(filepath.Join(dir, ".gitignore")); err != nil || !slices.Contains(strings.Split(string(ignored), "\n"), "/dev.key") {
		t.Errorf(".gitignore is %q, %v", ignored, err)
	}

	theirs := instkey.New()
	for name, value := range map[string]string{"BOTCORE_INSTALLATION_KEY": theirs.Reveal(), "BOTCORE_INSTALLATION_KEY_FILE": filepath.Join(t.TempDir(), "none")} {
		p := start(t, map[string]string{name: value}, nil, "dev", "--dir", dir)
		p.serves(t)
		if log := p.log.String(); !strings.Contains(log, name+" is set, and botcore dev doesn't use it") || strings.Contains(log, value) {
			t.Errorf("with %s, the log is\n%s", name, log)
		}
		p.end(t)
		if again := read(); again != first {
			t.Errorf("with %s, the next start has another key", name)
		}
	}

	// A key that can't be read isn't replaced silently: that would lock the database out.
	if err := os.WriteFile(file, []byte(first.Reveal()[:30]), 0o600); err != nil {
		t.Fatal(err)
	}
	if exit, _, log := run(t, nil, "dev", "--dir", dir); exit != 1 || !strings.Contains(log, "not whole") || !strings.Contains(log, "Fix: start with --reset") || strings.Contains(log, first.Reveal()[6:20]) {
		t.Errorf("a key file that is cut off: exit %d, %s", exit, log)
	}
	p, _ = dev(t, dir, "--reset")
	if read() == first {
		t.Error("after --reset it has the key of the database that is gone")
	}
	p.end(t)

	// A key that is gone while the database is there is another key.
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if exit, _, log := run(t, nil, "dev", "--dir", dir); exit != cli.ExitWrongKey || strings.Contains(log, "is serving") {
		t.Errorf("without its key file: exit %d, %s", exit, log)
	}
}

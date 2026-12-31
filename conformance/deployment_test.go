package conformance

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/testkit"
)

// shortLease is for scenarios that wait until the lease of a dead runner has run
// out. A runner that lives must never lose one, also on a machine that stands
// still for some seconds, or the scenario is another one.
const shortLease = 10 * time.Second

// settings of a botcore. The zero value is for scenarios without kills: the
// lease is longer than any test.
type settings struct {
	lease    time.Duration
	attempts int
	env      []string
	addr     *testkit.Addr // where to listen; the default is an address of its own
	traced   bool          // sends its spans to the suite, and so do its runners and clients
}

// deployment is a botcore process with a database and a token of its own.
// Scenarios share one where they can, each in its own world.
type deployment struct {
	*testkit.Botcore
	t        *testing.T
	programs programs
	url      string
	token    string // of an administrator; no other deployment knows it
	lease    time.Duration
	attempts int     // that a turn has
	database string  // its URL
	db       *sql.DB // which only reads
	log      string
	worlds   atomic.Int64
	env      []string // of the commands of botcore
	// telemetry is nil if nothing sends any.
	telemetry *telemetry
}

func deploy(t *testing.T, s settings) *deployment {
	t.Helper()
	d, err := tryDeploy(t, s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// tryDeploy returns an error if botcore doesn't get its address.
func tryDeploy(t *testing.T, s settings) (*deployment, error) {
	t.Helper()
	url := testkit.Database(t, "conformance")
	d := &deployment{t: t, database: url, programs: build(t), token: testkit.Token(tokenName), lease: s.lease, attempts: s.attempts,
		db: testkit.Reader(t, url), log: filepath.Join(t.TempDir(), "botcore.log")}
	if d.lease == 0 {
		d.lease = 2 * time.Minute
	}
	if d.attempts == 0 {
		d.attempts = 5
	}
	if s.traced || findLeaks {
		s.env = append(s.env, d.collect()...)
	}
	if s.addr == nil {
		s.addr = testkit.Reserve(t)
	}
	d.env = append(append(os.Environ(), "BOTCORE_DATABASE_URL="+url, "BOTCORE_TOKEN="+d.token), s.env...)
	testkit.Migrate(t, d.programs.botcore, d.env)
	d.telemetry.secret(testkit.Key(t, d.programs.botcore, url)) // which Serve gives it
	var err error
	d.Botcore, err = testkit.Serve(t, s.addr, d.log, d.command)
	d.url = d.URL()
	if err == nil && findLeaks {
		t.Cleanup(d.scrape)
	}
	return d, err
}

// command is what starts its botcore.
func (d *deployment) command(listen string) *exec.Cmd {
	cmd := exec.Command(d.programs.botcore, "serve", "--listen", listen, "--lease-ttl", d.lease.String(),
		"--sweep-interval", "100ms", "--max-attempts", fmt.Sprint(d.attempts),
		// Several of them are on this machine, and each wants a port for the bus.
		"--bus-listen", "127.0.0.1:0")
	cmd.Env = d.env
	return cmd
}

// tokenName is what the tokens of all deployments begin with, those of other runs
// of the suite too.
const tokenName = "conformance"

// foreign reports whether a call comes from a runner or a client of another
// deployment: one whose suite was interrupted, and which goes on calling the
// address that it knew.
func foreign(header http.Header, token string) bool {
	got := header.Get("Authorization")
	return got != "Bearer "+token && strings.HasPrefix(got, "Bearer "+tokenName+"-")
}

// newToken makes a token with botcore's command. args are what follows
// "botcore token create".
func (d *deployment) newToken(t *testing.T, args ...string) string {
	t.Helper()
	var stderr strings.Builder
	cmd := exec.Command(d.programs.botcore, append([]string{"token", "create"}, args...)...)
	cmd.Env, cmd.Stderr = d.env, &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("token create %q: %v\n%s", args, err, stderr.String())
	}
	made := strings.TrimSpace(string(out))
	d.telemetry.secret(made)
	d.telemetry.secret(made[strings.LastIndex(made, "_")+1:]) // without its id, which is none
	return made
}

// restart kills botcore the way a crash does, or tells it to stop as a deploy
// does, and starts it again.
func (d *deployment) restart(asked bool) {
	d.t.Helper()
	if asked {
		d.Stop()
	} else {
		d.Crash()
	}
	d.Start()
}

// lapse lets so much time go by that a lease which nobody has renewed since the
// call has run out one lease ago.
func (d *deployment) lapse() { time.Sleep(2 * d.lease) }

// A deployment has a botcore of its own. If another one has its address, it doesn't
// start, and isn't taken for running because the other one answers.
func TestConformanceOwnBotcore(t *testing.T) {
	t.Parallel()
	addr := testkit.Reserve(t)
	first := deploy(t, settings{addr: addr})
	if _, err := tryDeploy(t, settings{addr: addr}); err == nil || !strings.Contains(err.Error(), "address already in use") {
		t.Errorf("a second botcore at %s: %v; want none", first.url, err)
	}
	th := first.world(t).thread("root", "script")
	if got := first.query(t.Context(), "id FROM threads", "id", th.id, ""); len(got) != 1 {
		t.Errorf("%d rows of the thread in the database of its deployment; want 1", len(got))
	}
}

// A runner of another deployment, one that an interrupted run has left behind, gets
// nothing when it comes to an address that it knew: not from the botcore that is
// there now, and not from the suite, which most runners take for botcore. It ends,
// and what goes on there isn't disturbed.
func TestConformanceStrangersGetNothing(t *testing.T) {
	t.Parallel()
	eachSDK(t, func(t *testing.T, s sdk) {
		addr := testkit.Reserve(t)
		first := deploy(t, settings{addr: addr})
		old := first.world(t)
		left := old.start(s, "left", options{url: first.url})
		th := old.thread("root", "script")
		th.end(th.run(work("one")), "done")
		first.Crash()

		second := deploy(t, settings{addr: addr})
		w := second.world(t)
		// Its runtime has the name that the runner knows: worlds are counted.
		mine := w.thread("root", "script")
		turn := mine.run(work("two"))
		if code := left.exit(); code != 1 {
			t.Errorf("the runner that was left ended with code %d, want 1", code)
		}
		if owner, _ := mine.holder(); owner != "" {
			t.Errorf("%q has the thread of the other deployment", owner)
		}
		if n := len(find(mine.events(), turn, "turn.started")); n != 0 {
			t.Errorf("the turn was started %d times before there was a runner", n)
		}

		a := w.start(s, "a", options{})
		mine.end(turn, "done")
		if code := old.start(s, "lost", options{url: a.url}).exit(); code != 1 {
			t.Errorf("a runner that came to another one's connection ended with code %d, want 1", code)
		}
		mine.end(mine.run(work("three")), "done")
	})
}

var isID = regexp.MustCompile(`^[0-9a-f-]{36}$`)

// query reads rows of text columns. where is a condition on a uuid column,
// whose value is put into the statement so that no database's placeholders or
// casts are needed.
func (d *deployment) query(ctx context.Context, what, where, id, rest string) [][]string {
	d.t.Helper()
	if !isID.MatchString(id) {
		d.t.Fatalf("%q is no id", id)
	}
	stmt := fmt.Sprintf("SELECT %s WHERE %s = '%s' %s", what, where, id, rest)
	rows, err := d.db.QueryContext(ctx, stmt)
	if err != nil {
		d.t.Fatalf("%s: %v", stmt, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		d.t.Fatal(err)
	}
	var out [][]string
	for rows.Next() {
		values, into := make([]sql.NullString, len(cols)), make([]any, len(cols))
		for i := range values {
			into[i] = &values[i]
		}
		if err := rows.Scan(into...); err != nil {
			d.t.Fatalf("%s: %v", stmt, err)
		}
		row := make([]string, len(cols))
		for i, v := range values {
			row[i] = v.String
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		d.t.Fatalf("%s: %v", stmt, err)
	}
	return out
}

// held says that a transaction kept botcore from sending stored events, if its log
// does. A stream waits for older transactions of botcore's that store events.
func (d *deployment) held() string {
	b, _ := os.ReadFile(d.log)
	lines := strings.Split(string(b), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "holds up stored events") {
			return "\nThe cause may be a transaction of botcore's that hangs. Its log has:\n" + lines[i]
		}
	}
	return ""
}

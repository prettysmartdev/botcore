package conformance

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const token = "conformance-token"

// shortLease is for scenarios that wait until the lease of a dead runner has run
// out. A runner that lives must never lose one, also on a machine that stands
// still for a second or two, or the scenario is another one.
const shortLease = 5 * time.Second

// settings of a botcore. The zero value is for scenarios without kills: the
// lease is longer than any test.
type settings struct {
	lease    time.Duration
	attempts int
	env      []string
	addr     string // where to try to listen first
}

// deployment is a botcore process with a database of its own. Scenarios share
// one where they can, each in its own world.
type deployment struct {
	t        *testing.T
	programs programs
	url      string
	db       *sql.DB
	dir      string
	worlds   atomic.Int64
	env      []string // of the commands of botcore

	cmd func() *exec.Cmd
	mu  sync.Mutex
	run *process
}

func deploy(t *testing.T, s settings) *deployment {
	t.Helper()
	url, db := openDatabase(t)
	d := &deployment{t: t, programs: build(t), db: db, dir: t.TempDir()}
	if s.lease == 0 {
		s.lease = 2 * time.Minute
	}
	if s.attempts == 0 {
		s.attempts = 5
	}
	env := append(append(os.Environ(), "BOTCORE_DATABASE_URL="+url, "BOTCORE_TOKEN="+token), s.env...)
	d.env = env
	migrate := exec.Command(d.programs.botcore, "migrate")
	migrate.Env = env
	if out, err := migrate.CombinedOutput(); err != nil {
		t.Fatalf("migrate: %v\n%s", err, out)
	}
	addr := s.addr
	if addr == "" {
		addr = freeAddr(t)
	}
	d.cmd = func() *exec.Cmd {
		cmd := exec.Command(d.programs.botcore, "serve", "--listen", addr, "--lease-ttl", s.lease.String(),
			"--sweep-interval", "100ms", "--max-attempts", fmt.Sprint(s.attempts))
		cmd.Env = env
		return cmd
	}
	for tries := 1; !d.tryStart(); tries++ {
		if tries == 10 {
			t.Fatalf("ten addresses were taken, %s last", addr)
		}
		addr = freeAddr(t)
	}
	d.url = "http://" + addr
	t.Cleanup(func() { d.process().kill() })
	return d
}

// token makes a token with botcore's command. args are what follows
// "botcore token create".
func (d *deployment) token(t *testing.T, args ...string) string {
	t.Helper()
	var stderr strings.Builder
	cmd := exec.Command(d.programs.botcore, append([]string{"token", "create"}, args...)...)
	cmd.Env, cmd.Stderr = d.env, &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("token create %q: %v\n%s", args, err, stderr.String())
	}
	return strings.TrimSpace(string(out))
}

func (d *deployment) process() *process {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.run
}

// tryStart starts botcore and waits until it serves. False if somebody else has
// the address. That is not enough to know that somebody listens there: it could
// be the botcore of another deployment, which takes the same calls and has
// another database.
func (d *deployment) tryStart() bool {
	d.t.Helper()
	log := filepath.Join(d.dir, "botcore.log")
	before, _ := os.ReadFile(log)
	p, err := startProcess(d.t, d.cmd(), log)
	if err != nil {
		d.t.Fatal(err)
	}
	d.mu.Lock()
	d.run = p
	d.mu.Unlock()
	said := func(what string) bool {
		now, _ := os.ReadFile(log)
		return strings.Contains(string(now[min(len(before), len(now)):]), what)
	}
	deadline := time.After(20 * time.Second)
	for !said("botcore is serving") {
		select {
		case <-p.dead:
			if said("address already in use") {
				return false
			}
			d.t.Fatalf("botcore ended with code %d instead of serving", p.code)
		case <-deadline:
			d.t.Fatal("botcore doesn't serve")
		case <-time.After(10 * time.Millisecond):
		}
	}
	return true
}

// restart kills botcore the way a crash does, or tells it to stop as a deploy
// does, and starts it again.
func (d *deployment) restart(asked bool) {
	d.t.Helper()
	if asked {
		d.process().stop(d.t)
	} else {
		d.process().kill()
	}
	d.start()
}

// start starts a botcore that was killed again, at the same address.
func (d *deployment) start() {
	d.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !d.tryStart(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			d.t.Fatalf("somebody else has taken %s", d.url)
		}
	}
}

// A deployment has a botcore of its own, also if another one took its address
// just before it.
func TestConformanceOwnBotcore(t *testing.T) {
	t.Parallel()
	first := deploy(t, settings{})
	second := deploy(t, settings{addr: strings.TrimPrefix(first.url, "http://")})
	if first.url == second.url {
		t.Errorf("both are at %s", first.url)
	}
	th := second.world(t).thread("root", "script")
	if got := second.query(t.Context(), "id FROM threads", "id", th.id, ""); len(got) != 1 {
		t.Errorf("%d rows of the thread in the database of its deployment; want 1", len(got))
	}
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

// freeAddr returns an address that nobody listens on. Its port is one that the
// system gives to nobody by itself, so that it stays free while botcore is
// restarted, unless another deployment happens to choose it too.
func freeAddr(t *testing.T) string {
	t.Helper()
	for range 100 {
		addr := fmt.Sprintf("127.0.0.1:%d", 10000+rand.IntN(22000))
		if ln, err := net.Listen("tcp", addr); err == nil {
			_ = ln.Close()
			return addr
		}
	}
	t.Fatal("found no port that is free")
	return ""
}

// process is a program under the suite's control.
type process struct {
	cmd  *exec.Cmd
	dead chan struct{} // closed when it has ended
	code int           // its exit code, once dead is closed; -1 for a signal
}

// startProcess starts a program that writes to the log file, unless its output
// goes elsewhere. The end of the log is shown if the test fails.
func startProcess(t *testing.T, cmd *exec.Cmd, log string) (*process, error) {
	f, err := os.OpenFile(log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	if cmd.Stdout == nil {
		cmd.Stdout = f
	}
	cmd.Stderr = f
	// A group of its own, so that what the program started dies with it.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = f.Close()
		return nil, err
	}
	p := &process{cmd: cmd, dead: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		p.code = cmd.ProcessState.ExitCode()
		_ = f.Close()
		close(p.dead)
	}()
	return p, nil
}

// held says that a transaction kept botcore from sending stored events, if its log
// does. A stream waits for older transactions of botcore's that store events.
func (d *deployment) held() string {
	b, _ := os.ReadFile(filepath.Join(d.dir, "botcore.log"))
	lines := strings.Split(string(b), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "holds up stored events") {
			return "\nThe cause may be a transaction of botcore's that hangs. Its log has:\n" + lines[i]
		}
	}
	return ""
}

func showLog(t *testing.T, log string) {
	b, _ := os.ReadFile(log)
	t.Logf("---- %s (tail)\n%s", filepath.Base(log), b[max(0, len(b)-5000):])
}

// stop tells the process to end, and waits until it has. That is no failure of it.
func (p *process) stop(t *testing.T) {
	t.Helper()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.dead:
		if p.code != 0 {
			t.Errorf("the process ended with code %d after SIGTERM", p.code)
		}
	case <-time.After(30 * time.Second):
		t.Error("the process goes on after SIGTERM")
		p.kill()
	}
}

// kill ends the process the way a crash does, and waits until it is gone.
func (p *process) kill() {
	_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	<-p.dead
}

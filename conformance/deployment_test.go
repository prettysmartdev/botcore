package conformance

import (
	"context"
	"database/sql"
	"fmt"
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
	addr := freeAddr(t)
	d.url = "http://" + addr
	env := append(append(os.Environ(), "BOTCORE_DATABASE_URL="+url, "BOTCORE_TOKEN="+token), s.env...)
	migrate := exec.Command(d.programs.botcore, "migrate")
	migrate.Env = env
	if out, err := migrate.CombinedOutput(); err != nil {
		t.Fatalf("migrate: %v\n%s", err, out)
	}
	d.cmd = func() *exec.Cmd {
		cmd := exec.Command(d.programs.botcore, "serve", "--listen", addr, "--lease-ttl", s.lease.String(),
			"--sweep-interval", "100ms", "--max-attempts", fmt.Sprint(s.attempts))
		cmd.Env = env
		return cmd
	}
	d.start()
	t.Cleanup(func() { d.process().kill() })
	return d
}

func (d *deployment) process() *process {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.run
}

func (d *deployment) start() {
	d.t.Helper()
	p, err := startProcess(d.t, d.cmd(), filepath.Join(d.dir, "botcore.log"))
	if err != nil {
		d.t.Fatal(err)
	}
	d.mu.Lock()
	d.run = p
	d.mu.Unlock()
	addr := strings.TrimPrefix(d.url, "http://")
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if c, err := net.Dial("tcp", addr); err == nil {
			_ = c.Close()
			return
		}
	}
	d.t.Fatalf("botcore doesn't listen on %s", addr)
}

// restart kills botcore the way a crash does, and starts it again.
func (d *deployment) restart() {
	d.process().kill()
	d.start()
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

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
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

// held says that something outside of the suite kept botcore from sending stored
// events, if its log does. A stream waits for older transactions of the whole
// Postgres cluster, and so for those of other databases and other programs.
func (d *deployment) held() string {
	b, _ := os.ReadFile(filepath.Join(d.dir, "botcore.log"))
	lines := strings.Split(string(b), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "holds up stored events") {
			return "\nThe cause may be a transaction of another program on this Postgres cluster. botcore's log has:\n" + lines[i]
		}
	}
	return ""
}

func showLog(t *testing.T, log string) {
	b, _ := os.ReadFile(log)
	t.Logf("---- %s (tail)\n%s", filepath.Base(log), b[max(0, len(b)-5000):])
}

// kill ends the process the way a crash does, and waits until it is gone.
func (p *process) kill() {
	_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	<-p.dead
}

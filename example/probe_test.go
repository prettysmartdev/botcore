package example_test

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // the database/sql driver "pgx"
	"github.com/prettysmartdev/botcore/example/probe"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	_ "modernc.org/sqlite" // and "sqlite"
)

// The helpers here are for the tests of what a runner does with a thread
// between and around its turns. They run the probe runtime in runner processes,
// and look at its calls, the logs and the database.

const allCaps = "replay,steer,park"

type probeOptions struct {
	caps     string
	instance int
	version  string
	maxTurns int           // 0 means 4
	idle     time.Duration // 0 means an hour
}

// probeRunner starts a runner process. id is new for each.
func (e *env) probeRunner(id string, o probeOptions) *proc {
	e.t.Helper()
	binaries(e.t)
	if o.maxTurns == 0 {
		o.maxTurns = 4
	}
	if o.idle == 0 {
		o.idle = time.Hour
	}
	p := &proc{name: id, path: filepath.Join(buildDir, "probe"), log: filepath.Join(e.dir, "probe-"+id+".log"),
		env: []string{"BOTCORE_URL=" + e.urls[o.instance], "BOTCORE_TOKEN=" + token, "PROBE_DIR=" + e.dir,
			"PROBE_RUNNER=" + id, "PROBE_CAPS=" + o.caps, "PROBE_VERSION=" + o.version,
			"PROBE_MAX_TURNS=" + fmt.Sprint(o.maxTurns), "PROBE_IDLE_TIMEOUT=" + o.idle.String()}}
	p.run(e.t)
	e.runners = append(e.runners, p)
	return p
}

// terminate asks the process to stop, as a deploy does, and waits until it has.
func (p *proc) terminate(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	p.stopped = true
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	p.mu.Unlock()
	select {
	case <-p.done:
	case <-time.After(20 * time.Second):
		t.Fatalf("%s didn't stop", p.name)
	}
}

func eventually(ctx context.Context, t *testing.T, what string, ok func() bool) {
	t.Helper()
	for !ok() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (e *env) open(gate string) {
	e.t.Helper()
	if err := probe.Open(e.dir, gate); err != nil {
		e.t.Fatal(err)
	}
}

// calls returns what the runtimes were called for so far, on one thread.
func (e *env) calls(th core.ThreadID) []probe.Call {
	e.t.Helper()
	all := must(probe.Calls(e.dir))(e.t)
	return slices.DeleteFunc(all, func(c probe.Call) bool { return c.Thread != th })
}

func callsOf(calls []probe.Call, what string) (out []probe.Call) {
	for _, c := range calls {
		if c.What == what {
			out = append(out, c)
		}
	}
	return out
}

// awaitCall waits until a thread has at least n calls of a kind, and returns the
// nth.
func (e *env) awaitCall(ctx context.Context, th core.ThreadID, what string, n int) probe.Call {
	e.t.Helper()
	var got []probe.Call
	eventually(ctx, e.t, fmt.Sprintf("call %d of %s", n, what), func() bool {
		got = callsOf(e.calls(th), what)
		return len(got) >= n
	})
	return got[n-1]
}

// values drops the positions of refs.
func values(refs map[string]runtime.Ref) map[string]string {
	out := map[string]string{}
	for k, r := range refs {
		out[k] = r.Value
	}
	return out
}

func wantValues(t *testing.T, what string, refs map[string]runtime.Ref, want map[string]string) {
	t.Helper()
	if got := values(refs); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("%s: refs %v, want %v", what, got, want)
	}
}

// rows runs a query that both databases know and calls fn after reading each
// row into dst. It returns how many there were.
func (e *env) rows(ctx context.Context, query string, args, into []any, fn func()) (n int) {
	e.t.Helper()
	driver, dsn := "pgx", e.dsn
	if path, ok := strings.CutPrefix(e.dsn, "sqlite:"); ok {
		driver, dsn = "sqlite", "file:"+path+"?mode=rw&_pragma=busy_timeout(10000)"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		e.t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		e.t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	for ; rows.Next(); n++ {
		if err := rows.Scan(into...); err != nil {
			e.t.Fatalf("%s: %v", query, err)
		}
		fn()
	}
	if err := rows.Err(); err != nil {
		e.t.Fatalf("%s: %v", query, err)
	}
	return n
}

// scan reads the one row of a query.
func (e *env) scan(ctx context.Context, query string, args []any, into ...any) {
	e.t.Helper()
	if n := e.rows(ctx, query, args, into, func() {}); n != 1 {
		e.t.Fatalf("%s: %d rows; want 1", query, n)
	}
}

// storedRefs reads a thread's own refs.
func (e *env) storedRefs(ctx context.Context, th core.ThreadID) map[string]runtime.Ref {
	e.t.Helper()
	refs := map[string]runtime.Ref{}
	var key string
	var r runtime.Ref
	e.rows(ctx, `SELECT key, value, seq FROM refs WHERE thread_id = $1`, []any{string(th)},
		[]any{&key, &r.Value, &r.Seq}, func() { refs[key] = r })
	return refs
}

// holding reads who holds a thread, "" for nobody.
func (e *env) holding(ctx context.Context, th core.ThreadID) (owner string, idle bool) {
	e.t.Helper()
	e.scan(ctx, `SELECT coalesce(owner, ''), idle FROM threads WHERE id = $1`, []any{string(th)}, &owner, &idle)
	return owner, idle
}

func (e *env) awaitIdle(ctx context.Context, th core.ThreadID, runner string) {
	e.t.Helper()
	eventually(ctx, e.t, "the thread to be idle on "+runner, func() bool {
		owner, idle := e.holding(ctx, th)
		return owner == runner && idle
	})
}

func (e *env) awaitReleased(ctx context.Context, th core.ThreadID) {
	e.t.Helper()
	eventually(ctx, e.t, "the thread to be given up", func() bool {
		owner, _ := e.holding(ctx, th)
		return owner == ""
	})
}

func submit(ctx context.Context, t *testing.T, c *client.Client, th core.ThreadID, text string) core.TurnID {
	t.Helper()
	return must(c.Submit(ctx, th, client.Input{Text: text}))(t).Turn
}

// tap records the status of each answer to a path that ends in suffix.
type tap struct {
	next   http.RoundTripper
	suffix string

	mu     sync.Mutex
	bodies []string // of the refusals
	ok     int
}

func (p *tap) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := p.next.RoundTrip(req)
	if err != nil || !strings.HasSuffix(req.URL.Path, p.suffix) {
		return res, err
	}
	body, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil {
		return nil, err
	}
	res.Body = io.NopCloser(bytes.NewReader(body))
	p.mu.Lock()
	defer p.mu.Unlock()
	if res.StatusCode == http.StatusOK {
		p.ok++
	} else {
		p.bodies = append(p.bodies, string(body))
	}
	return res, nil
}

func (p *tap) counts() (ok, refused int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ok, len(p.bodies)
}

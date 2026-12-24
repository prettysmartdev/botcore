package example_test

import (
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/jackc/pgx/v5"
	"github.com/prettysmartdev/botcore/example/probe"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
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

// scan reads one row of the database.
func (e *env) scan(ctx context.Context, sql string, args []any, into ...any) {
	e.t.Helper()
	conn, err := pgx.Connect(ctx, e.dsn)
	if err != nil {
		e.t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if err := conn.QueryRow(ctx, sql, args...).Scan(into...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

// storedRefs reads a thread's own refs.
func (e *env) storedRefs(ctx context.Context, th core.ThreadID) map[string]runtime.Ref {
	e.t.Helper()
	var raw []byte
	e.scan(ctx, `SELECT coalesce(jsonb_object_agg(key, jsonb_build_object('Value', value, 'Seq', seq)), '{}') FROM refs WHERE thread_id = $1`,
		[]any{string(th)}, &raw)
	var refs map[string]runtime.Ref
	if err := json.Unmarshal(raw, &refs); err != nil {
		e.t.Fatal(err)
	}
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

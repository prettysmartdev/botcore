//go:build unix

package killtest

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path"
	"strings"
	"sync"
	"testing"
)

// gate stands between a runner and one of the two that it talks to, awman or
// botcore. It knows the requests that matter here by name, so a test can do
// something exactly when one passes, such as kill the runner.
type gate struct {
	t     *testing.T
	proxy *httputil.ReverseProxy
	// name returns a request's name, or "" for one that is only passed on.
	name func(r *http.Request, body []byte) string
	// done, if it is set, hears of each named request once its work is done and
	// before the runner gets the answer.
	done func(name string, req []byte, status int, answer []byte)

	mu    sync.Mutex
	hooks []*hook
}

// when says at which side of its work a request is caught.
type when string

const (
	// arrives is when the runner has sent the request and nobody has read it.
	arrives when = "arrives"
	// answered is when its work is done and the runner hasn't heard of it.
	answered when = "answered"
)

type hook struct {
	when when
	name string
	fn   func(r *http.Request) (pass bool)
}

func newGate(t *testing.T, target string, dial func(ctx context.Context) (net.Conn, error), name func(*http.Request, []byte) string) *gate {
	to, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	return &gate{t: t, name: name, proxy: &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(to) },
		// A request goes out once. Go can repeat one by itself on a connection
		// that was used before.
		Transport: &http.Transport{DisableKeepAlives: true, DisableCompression: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx) }},
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
		// Who is behind the gate didn't answer, so the runner gets no answer.
		ErrorHandler: func(http.ResponseWriter, *http.Request, error) { panic(http.ErrAbortHandler) },
	}}
}

// serve has the gate listen, until the test is over.
func (g *gate) serve(l net.Listener) {
	s := &http.Server{Handler: g, ErrorLog: log.New(io.Discard, "", 0)}
	go func() { _ = s.Serve(l) }()
	g.t.Cleanup(func() { _ = s.Close() })
}

// on has fn run once, for the next request with the name. If fn returns false,
// the request goes no further, or its answer doesn't, and the runner sees a
// broken connection.
func (g *gate) on(w when, name string, fn func(r *http.Request) (pass bool)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hooks = append(g.hooks, &hook{w, name, fn})
}

// clear forgets the hooks that nothing has reached.
func (g *gate) clear() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hooks = nil
}

func (g *gate) reached(w when, name string, r *http.Request) {
	g.mu.Lock()
	var found *hook
	for i, h := range g.hooks {
		if h.when == w && h.name == name {
			found = h
			g.hooks = append(g.hooks[:i:i], g.hooks[i+1:]...)
			break
		}
	}
	g.mu.Unlock()
	if found != nil && !found.fn(r) {
		panic(http.ErrAbortHandler)
	}
}

func (g *gate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		g.proxy.ServeHTTP(w, r)
		return
	}
	// The stream of work is a POST too. Its one message is there at once.
	body, err := io.ReadAll(r.Body)
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	name := g.name(r, body)
	if name == "" {
		g.proxy.ServeHTTP(w, r)
		return
	}
	g.reached(arrives, name, r)
	// Once a request is through the gate, its work is done and its answer is
	// seen here, whatever becomes of the runner. So the test always knows what
	// botcore has stored.
	answer := httptest.NewRecorder()
	g.proxy.ServeHTTP(answer, r.WithContext(context.WithoutCancel(r.Context())))
	if g.done != nil {
		g.done(name, body, answer.Code, answer.Body.Bytes())
	}
	g.reached(answered, name, r)
	for k, v := range answer.Header() {
		w.Header()[k] = v
	}
	w.WriteHeader(answer.Code)
	_, _ = w.Write(answer.Body.Bytes())
}

// The names of the requests to awman that tests wait for.
const (
	create  = "create"  // a session
	submits = "submit"  // a command
	take    = "take"    // a snapshot
	release = "release" // the snapshots that aren't needed
	closes  = "close"   // a session
)

func awmanName(r *http.Request, _ []byte) string {
	switch p := r.URL.Path; {
	case r.Method == http.MethodDelete:
		return closes
	case strings.HasSuffix(p, "/worker/sessions"):
		return create
	case strings.HasSuffix(p, "/worker/commands"):
		return submits
	case strings.HasSuffix(p, "/snapshots"):
		return take
	case strings.HasSuffix(p, "/snapshots/release"):
		return release
	}
	return ""
}

// The names of the writes to botcore that tests wait for. A step's name goes
// after begin or commit.
const (
	begin    = "begin "
	commit   = "commit "
	saveRefs = "refs" // what a runner stores when it gives a thread up

	stepFiles    = "awman/files" // the refs that an earlier turn could not store
	stepStart    = "awman/start"
	stepEnd      = "awman/end"
	stepSnapshot = "awman/snapshot"
)

func botcoreName(r *http.Request, body []byte) string {
	switch path.Base(r.URL.Path) {
	case "BeginStep":
		return begin + first(fields(body)[3])
	case "CommitStep":
		return commit + first(fields(body)[3])
	case "SaveRefs":
		return saveRefs
	}
	return ""
}

// stored returns the thread and the refs of a CommitStep or SaveRefs. What the
// numbers mean is in proto/botcore/v1/runtime.proto.
func stored(name string, body []byte) (thread string, refs map[string]string) {
	msg, at := fields(body), 6
	if name == saveRefs {
		at = 2
	}
	refs = map[string]string{}
	for _, entry := range msg[at] {
		kv := fields([]byte(entry))
		refs[first(kv[1])] = first(kv[2])
	}
	return first(fields([]byte(first(msg[1])))[1]), refs
}

func first(list []string) string {
	if len(list) == 0 {
		return ""
	}
	return list[0]
}

// fields reads the strings, bytes and messages of a protobuf message, by the
// number of their field. The tests of this module may not use botcore's schema:
// see tools/layers.
func fields(b []byte) map[int][]string {
	out := map[int][]string{}
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 {
			return out
		}
		b = b[n:]
		switch size := uint64(0); tag & 7 {
		case 0:
			if _, n = binary.Uvarint(b); n <= 0 {
				return out
			}
			b = b[n:]
		case 1, 5:
			if size = 8; tag&7 == 5 {
				size = 4
			}
			if uint64(len(b)) < size {
				return out
			}
			b = b[size:]
		case 2:
			if size, n = binary.Uvarint(b); n <= 0 || uint64(len(b)-n) < size {
				return out
			}
			out[int(tag>>3)] = append(out[int(tag>>3)], string(b[n:n+int(size)]))
			b = b[n+int(size):]
		default:
			return out
		}
	}
	return out
}

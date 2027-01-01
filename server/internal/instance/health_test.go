package instance

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

// ask is a call without a token.
func ask(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(rpc.VersionHeader, command.ProtocolVersion)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	text, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, strings.TrimSpace(string(text))
}

// However many ask, one check runs at a time and once a second, and one that hangs
// ends.
func TestHealthAsksSeldom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := &output{}
		var checks atomic.Int32
		var fail atomic.Bool
		h := newHealth(func(ctx context.Context) (string, error) {
			checks.Add(1)
			if fail.Load() {
				<-ctx.Done()
				return "it hangs", errors.New("the detail")
			}
			time.Sleep(100 * time.Millisecond)
			return "", nil
		}, slog.New(slog.NewTextHandler(out, nil)))
		if got := h.ready(t.Context()); got != notStarted || checks.Load() != 0 {
			t.Errorf("before Run: %q after %d checks", got, checks.Load())
		}
		h.serving()
		all := func(want string) {
			t.Helper()
			var wg sync.WaitGroup
			for range 100 {
				wg.Go(func() {
					if got := h.ready(t.Context()); got != want {
						t.Errorf("got %q; want %q", got, want)
					}
				})
			}
			wg.Wait()
		}
		all(isReady)
		all(isReady)
		if n := checks.Load(); n != 1 {
			t.Errorf("%d checks for all of them", n)
		}
		fail.Store(true)
		time.Sleep(fresh)
		began := time.Now()
		all("it hangs")
		if took := time.Since(began); took != checkWithin || checks.Load() != 2 {
			t.Errorf("it took %v and %d checks", took, checks.Load())
		}
		time.Sleep(fresh)
		all("it hangs")
		if n := strings.Count(out.String(), "botcore is not ready"); n != 1 || !strings.Contains(out.String(), "the detail") {
			t.Errorf("the log says so %d times:\n%s", n, out)
		}
		fail.Store(false)
		time.Sleep(fresh)
		all(isReady)
		if !strings.Contains(out.String(), "ready again") {
			t.Errorf("the log is\n%s", out)
		}

		// A stop waits for no check.
		fail.Store(true)
		time.Sleep(fresh)
		said := make(chan string)
		go func() { said <- h.ready(t.Context()) }()
		synctest.Wait()
		began = time.Now()
		h.stop()
		if got := <-said; got != isStopping || time.Since(began) != 0 {
			t.Errorf("%q after %v", got, time.Since(began))
		}
		n := checks.Load()
		h.serving()
		if got := h.ready(t.Context()); got != isStopping || checks.Load() != n {
			t.Errorf("after the stop: %q", got)
		}
	})
}

// The paths need no token, and get nobody past the check of one.
func TestOpsPaths(t *testing.T) {
	r := newRig(t, true, command.AppOptions{}, func(r *rig) {
		r.in.metrics = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "some 1\n") })
		r.in.srv.Handler = r.in.withOps(r.in.Handler())
	})
	await.Until(t, "it to be ready", func() bool { status, _ := ask(t, "GET", r.url+"/readyz", ""); return status == 200 })
	const rpcPath = "/botcore.v1.ClientService/ListThreads"
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/livez", "", 200}, {"HEAD", "/livez", "", 200}, {"GET", "/readyz?verbose", "", 200}, {"GET", "/metrics", "", 200},
		{"POST", "/livez", "", 405}, {"POST", "/readyz", "{}", 400}, {"GET", "/metrics", "x", 400},
		{"POST", rpcPath, "{}", 401}, {"POST", "/livez/.." + rpcPath, "{}", 401}, {"POST", "/livez" + rpcPath, "{}", 404},
		{"GET", "/livez/", "", 404}, {"GET", "/%6Civez/x", "", 404}, {"GET", "/", "", 404}, {"GET", "/debug/pprof/", "", 404},
	} {
		if status, text := ask(t, tc.method, r.url+tc.path, tc.body); status != tc.status {
			t.Errorf("%s %s: %d %s; want %d", tc.method, tc.path, status, text, tc.status)
		}
	}
	// Calls that wrote nothing count for nothing in a stop.
	if n := r.in.calls.count(); n != 0 {
		t.Errorf("%d calls are open", n)
	}
	r.stop()
	r.free()
	if err := r.result(); err != nil {
		t.Error(err)
	}
}

// speaking is a client with one version of HTTP.
func speaking(t *testing.T, version int, roots *x509.CertPool) *http.Client {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetHTTP1(version == 1)
	protocols.SetHTTP2(version == 2)
	protocols.SetUnencryptedHTTP2(version == 2)
	tr := &http.Transport{Protocols: protocols, TLSClientConfig: &tls.Config{RootCAs: roots}}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr, Timeout: patience}
}

// lasting answers "begin ", is silent until goOn closes, and then says "end".
func lasting(goOn <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "begin ")
		_ = http.NewResponseController(w).Flush()
		<-goOn
		_, _ = io.WriteString(w, "end")
	}
}

// An answer that nobody reads ends when its time is over, over every protocol and at
// both addresses. In HTTP/2, other calls of the same connection go on, also one that lasts
// and is silent. The handler works until
// then, so what it counts is what is held.
func TestAnswersEndInTime(t *testing.T) {
	cert, key, roots := selfSigned(t)
	const within = 300 * time.Millisecond
	for name, tc := range map[string]struct {
		args  []string
		proto int
		ops   bool
	}{
		"HTTP/1.1":              {nil, 1, false},
		"HTTP/2":                {nil, 2, false},
		"HTTP/1.1 over TLS":     {[]string{"--tls-cert=" + cert, "--tls-key=" + key}, 1, false},
		"HTTP/2 over TLS":       {[]string{"--tls-cert=" + cert, "--tls-key=" + key}, 2, false},
		"an address of its own": {[]string{"--ops-listen=127.0.0.1:0"}, 1, true},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, _, err := config.Resolve(append(tc.args, "--listen=127.0.0.1:0"), func(string) string { return "" })
			if err != nil {
				t.Fatal(err)
			}
			var open atomic.Int32
			ended := make(chan time.Duration, 10)
			goOn := make(chan struct{})
			i := &Instance{log: slog.New(slog.DiscardHandler), answerWithin: within, cutAfter: patience, cut: t.Context(), rpc: lasting(goOn), metrics: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				open.Add(1)
				defer open.Add(-1)
				began := time.Now()
				for some := make([]byte, 64<<10); ; {
					if _, err := w.Write(some); err != nil {
						ended <- time.Since(began)
						return
					}
				}
			})}
			if err := i.configure(cfg); err != nil {
				t.Fatal(err)
			}
			srv := i.srv
			if tc.ops {
				srv = i.ops
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			url, serve := "http://"+ln.Addr().String(), func() error { return srv.Serve(ln) }
			if srv.TLSConfig != nil {
				url, serve = "https://"+ln.Addr().String(), func() error { return srv.ServeTLS(ln, "", "") }
			}
			go func() { _ = serve() }()
			t.Cleanup(func() { _ = srv.Close() })

			client := speaking(t, tc.proto, roots)
			do := func(path string) (res *http.Response, reused bool) {
				t.Helper()
				ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(c httptrace.GotConnInfo) { reused = c.Reused }})
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				if res, err = client.Do(req); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = res.Body.Close() })
				if res.StatusCode != http.StatusOK || res.ProtoMajor != tc.proto {
					t.Fatalf("%s: %s over %s", path, res.Status, res.Proto)
				}
				return res, reused
			}

			var long *http.Response
			if !tc.ops {
				long, _ = do("/lasts")
			}
			const callers = 3
			var unread []*http.Response
			for range callers {
				res, _ := do("/metrics")
				unread = append(unread, res)
			}
			for range callers {
				if took := await.Get(t, "the handler to return", ended); took < within/2 || took > patience/2 {
					t.Errorf("it returned after %v; want about %v", took, within)
				}
			}
			await.Until(t, "all of them to be over", func() bool { return open.Load() == 0 })
			for _, res := range unread {
				if _, err := io.Copy(io.Discard, res.Body); err == nil {
					t.Error("the caller got an answer that looks whole")
				}
			}

			// A deadline is for one answer. In HTTP/1.1 its connection ends with it, and
			// in HTTP/2 the next call has the same one.
			for n := range 2 {
				res, reused := do("/livez")
				if _, err := io.Copy(io.Discard, res.Body); err != nil {
					t.Error(err)
				}
				if tc.proto == 1 && (!res.Close || reused) || tc.proto == 2 && !reused {
					t.Errorf("call %d: close=%t, reused=%t", n, res.Close, reused)
				}
				time.Sleep(within * 3 / 2)
			}
			close(goOn)
			if long != nil {
				if text, err := io.ReadAll(long.Body); string(text) != "begin end" || err != nil {
					t.Errorf("the call that lasts got %q, %v", text, err)
				}
			}
		})
	}
}

// frame is one of HTTP/2.
func frame(kind, flags byte, stream uint32, payload ...byte) []byte {
	head := []byte{byte(len(payload) >> 16), byte(len(payload) >> 8), byte(len(payload)), kind, flags}
	return append(binary.BigEndian.AppendUint32(head, stream), payload...)
}

// The places of /metrics are free again a bounded time after the deadline, whatever
// those who have them do with their connections: also if they allow any amount of data
// and then read none of it, or only some bytes now and then. Nobody else's connection
// ends with theirs.
func TestPlacesAreFreeInTime(t *testing.T) {
	cert, key, roots := selfSigned(t)
	const places, within = 4, 2 * time.Second
	// More than what fits into the buffers of a connection.
	page := make([]byte, 16<<20)
	for name, tc := range map[string]struct {
		proto        int
		tls, trickle bool
	}{
		"HTTP/1.1, nothing is read":          {1, false, false},
		"HTTP/1.1, little is read":           {1, false, true},
		"HTTP/1.1 over TLS, nothing is read": {1, true, false},
		"HTTP/1.1 over TLS, little is read":  {1, true, true},
		"HTTP/2, nothing is read":            {2, false, false},
		"HTTP/2, little is read":             {2, false, true},
		"HTTP/2 over TLS, nothing is read":   {2, true, false},
		"HTTP/2 over TLS, little is read":    {2, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			args := []string{"--listen=127.0.0.1:0"}
			if tc.tls {
				args = append(args, "--tls-cert="+cert, "--tls-key="+key)
			}
			cfg, _, err := config.Resolve(args, func(string) string { return "" })
			if err != nil {
				t.Fatal(err)
			}
			goOn := make(chan struct{})
			var held atomic.Int32
			i := &Instance{log: slog.New(slog.DiscardHandler), answerWithin: within, cutAfter: within / 2, cut: t.Context(),
				// As the handler of the binary counts, which has a test there.
				metrics: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					defer held.Add(-1)
					if held.Add(1) > places {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					_, _ = w.Write(page)
				}),
				rpc: lasting(goOn)}
			if err := i.configure(cfg); err != nil {
				t.Fatal(err)
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			url := "http://" + ln.Addr().String()
			if tc.tls {
				url = "https://" + ln.Addr().String()
				go func() { _ = i.srv.ServeTLS(ln, "", "") }()
			} else {
				go func() { _ = i.srv.Serve(ln) }()
			}
			t.Cleanup(func() { _ = i.srv.Close() })

			client := speaking(t, tc.proto, roots)
			// A runner, or somebody who follows a thread.
			long, err := client.Get(url + "/lasts")
			if err != nil {
				t.Fatal(err)
			}
			defer long.Body.Close()

			connect := func() net.Conn {
				raw, err := net.Dial("tcp", ln.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = raw.Close() })
				_ = raw.(*net.TCPConn).SetReadBuffer(4 << 10)
				if !tc.tls {
					return raw
				}
				c := tls.Client(raw, &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", NextProtos: []string{map[int]string{1: "http/1.1", 2: "h2"}[tc.proto]}})
				if err := c.HandshakeContext(t.Context()); err != nil {
					t.Fatal(err)
				}
				return c
			}
			var conns []net.Conn
			began := time.Now()
			if tc.proto == 1 {
				for range places {
					c := connect()
					if _, err := io.WriteString(c, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
						t.Fatal(err)
					}
					conns = append(conns, c)
				}
			} else {
				c := connect()
				// Both windows are far larger than all pages together.
				hello := append([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"), frame(4, 0, 0, 0, 4, 0x70, 0, 0, 0)...)
				hello = append(hello, frame(8, 0, 0, 0x70, 0, 0, 0)...)
				for n := range places {
					// GET, http or https, the path and the host.
					scheme := map[bool]string{false: "\x86", true: "\x87"}[tc.tls]
					hello = append(hello, frame(1, 5, uint32(2*n+1), []byte("\x82"+scheme+"\x04\x08/metrics\x01\x01x")...)...)
				}
				if _, err := c.Write(hello); err != nil {
					t.Fatal(err)
				}
				conns = append(conns, c)
			}
			over := make(chan struct{})
			defer close(over)
			for _, c := range conns {
				go func() {
					for some := make([]byte, 16); ; {
						if tc.trickle {
							_, _ = c.Read(some)
						}
						if tc.proto == 2 { // it is alive, and gets no ping
							_, _ = c.Write(frame(8, 0, 0, 0, 0, 0, 1))
						}
						select {
						case <-over:
							return
						case <-time.After(20 * time.Millisecond):
						}
					}
				}()
			}

			await.Until(t, "all places to be taken", func() bool { return held.Load() == places })
			ask := func() int {
				res, err := client.Get(url + "/metrics")
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				if _, err := io.Copy(io.Discard, res.Body); err != nil {
					t.Fatal(err)
				}
				return res.StatusCode
			}
			if status := ask(); status != http.StatusServiceUnavailable && time.Since(began) < within {
				t.Errorf("one more gets %d", status)
			}
			await.Until(t, "the places to be free", func() bool { return held.Load() == 0 })
			// The rest is for a machine that is busy. A ping that nobody answers would
			// take 30 seconds.
			if took, most := time.Since(began), i.answerWithin+i.cutAfter+5*time.Second; took < within || took > most {
				t.Errorf("the places were free after %v; want %v to %v", took, within, most)
			}
			if status := ask(); status != http.StatusOK {
				t.Errorf("after that, one gets %d", status)
			}
			close(goOn)
			if text, err := io.ReadAll(long.Body); string(text) != "begin end" || err != nil {
				t.Errorf("a call on another connection got %q, %v", text, err)
			}
		})
	}
}

// With an address of their own, they are only there, and nothing else is.
func TestOpsListen(t *testing.T) {
	in, out, stop := serving(t, nil, nil, "--ops-listen=127.0.0.1:0")
	api, ops := "http://"+in.Addr(), "http://"+in.OpsAddr()
	await.Until(t, "it to be ready", func() bool { status, _ := ask(t, "GET", ops+"/readyz", ""); return status == 200 })
	for url, want := range map[string]int{ops + "/livez": 200, ops + "/metrics": 404, ops + "/": 404, ops + "/botcore.v1.ClientService/ListThreads": 404,
		api + "/livez": 404, api + "/readyz": 404, api + "/metrics": 404} {
		if status, _ := ask(t, "GET", url, ""); status != want {
			t.Errorf("%s: %d; want %d", url, status, want)
		}
	}
	if !strings.Contains(out.String(), "ops_listen="+in.OpsAddr()) {
		t.Errorf("the log doesn't say where they are:\n%s", out)
	}
	stop()
	if c, err := net.Dial("tcp", in.OpsAddr()); err == nil {
		_ = c.Close()
		t.Error("it still listens after Run")
	}
}

// If one address is taken, the other one isn't kept, nor the database.
func TestOpsListenFails(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	r := newRig(t, false, command.AppOptions{}, nil)
	cfg, _, err := config.Resolve([]string{"--listen=127.0.0.1:0", "--ops-listen=" + taken.Addr().String()},
		func(k string) string { return map[string]string{"BOTCORE_DATABASE_URL": r.db.URL}[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	if _, err := Open(t.Context(), cfg, Options{App: command.AppOptions{Logger: r.out.log()}, Listen: true}); err == nil || !strings.Contains(err.Error(), "BOTCORE_OPS_LISTEN") {
		t.Errorf("Open: %v; want an error that names the setting", err)
	}
	r.stop()
	r.free()
	_ = r.result()
}

// A stop makes it not ready before calls are refused, and it stays alive until the
// end. The last of the telemetry goes after the database.
func TestReadyInAStop(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		var ready http.Handler
		finished := make(chan struct{})
		r := newRig(t, listen, command.AppOptions{}, func(r *rig) {
			ready = r.in.Readyz()
			r.in.finish = func(context.Context) {
				select {
				case <-r.closed:
				default:
					t.Error("the telemetry ends before the database")
				}
				close(finished)
			}
		})
		said := func(h http.Handler) (int, string) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", "/x", nil))
			return w.Code, strings.TrimSpace(w.Body.String())
		}
		await.Until(t, "it to be ready", func() bool { status, _ := said(ready); return status == 200 })
		finish, status := r.create()
		seen := make(chan struct{})
		go func() {
			defer close(seen)
			for !r.refusesCalls() {
				time.Sleep(time.Millisecond)
			}
			// What is said from the moment on that calls are refused.
			if code, text := said(ready); code != 503 || text != isStopping {
				t.Errorf("while calls are refused: %d %s", code, text)
			}
		}()
		r.stop()
		await.Get(t, "calls to be refused", seen)
		if code, _ := said(r.in.Livez()); code != 200 {
			t.Errorf("it isn't alive in a stop: %d", code)
		}
		finish()
		if got := await.Get(t, "the answer", status); got != "200 OK" {
			t.Errorf("the open call: %s", got)
		}
		r.free()
		if err := r.result(); err != nil {
			t.Error(err)
		}
		await.Get(t, "the telemetry to end", finished)
		if code, text := said(ready); code != 503 || text != isStopping {
			t.Errorf("after Run: %d %s", code, text)
		}
	})
}

// A database that is gone or was migrated makes it not ready, without a word about
// why that strangers shouldn't read.
func TestNotReadyWithoutTheDatabase(t *testing.T) {
	r := newRig(t, true, command.AppOptions{}, nil)
	await.Until(t, "it to be ready", func() bool { status, _ := ask(t, "GET", r.url+"/readyz", ""); return status == 200 })
	// An older one. After a newer one it would never be ready again: TestOutdatedInstance.
	r.db.Exec(t, `UPDATE botcore_schema SET version = version - 1000 WHERE version = (SELECT max(version) FROM botcore_schema)`)
	var text string
	await.Until(t, "it to see another schema", func() (over bool) {
		var status int
		status, text = ask(t, "GET", r.url+"/readyz", "")
		return status == 503
	})
	if text != "the database has another version of botcore's tables" {
		t.Errorf("it says %q", text)
	}
	r.db.Exec(t, `UPDATE botcore_schema SET version = version + 1000 WHERE version < 0`)
	await.Until(t, "it to be ready again", func() bool { status, _ := ask(t, "GET", r.url+"/readyz", ""); return status == 200 })
	r.db.Exec(t, `ALTER TABLE botcore_schema RENAME COLUMN version TO gone`)
	await.Until(t, "it to miss the database", func() (over bool) {
		var status int
		status, text = ask(t, "GET", r.url+"/readyz", "")
		return status == 503
	})
	if text != "the database does not answer" {
		t.Errorf("it says %q", text)
	}
	if status, _ := ask(t, "GET", r.url+"/livez", ""); status != 200 {
		t.Errorf("it isn't alive without a database: %d", status)
	}
	r.stop()
	r.free()
	_ = r.result()
}

// link stands between botcore and Postgres and can be cut.
type link struct {
	net.Listener
	to string

	mu    sync.Mutex
	cut   bool // takes no connection
	mute  bool // takes them, and passes nothing on
	conns []net.Conn
}

func newLink(t *testing.T, to string) *link {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &link{Listener: ln, to: to}
	t.Cleanup(func() { _ = ln.Close(); l.set(true, false) })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			l.join(c)
		}
	}()
	return l
}

func (l *link) join(c net.Conn) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cut {
		_ = c.Close()
		return
	}
	l.conns = append(l.conns, c)
	if l.mute {
		return
	}
	db, err := net.Dial("tcp", l.to)
	if err != nil {
		_ = c.Close()
		return
	}
	l.conns = append(l.conns, db)
	go func() { _, _ = io.Copy(whileOpen{db, l}, c); _ = db.Close() }()
	go func() { _, _ = io.Copy(whileOpen{c, l}, db); _ = c.Close() }()
}

// whileOpen drops what is written while the link is mute.
type whileOpen struct {
	io.Writer
	l *link
}

func (w whileOpen) Write(p []byte) (int, error) {
	w.l.mu.Lock()
	mute := w.l.mute
	w.l.mu.Unlock()
	if mute {
		return len(p), nil
	}
	return w.Writer.Write(p)
}

// set changes what happens to connections, and ends those that are there.
func (l *link) set(cut, mute bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cut, l.mute = cut, mute
	for _, c := range l.conns {
		_ = c.Close()
	}
	l.conns = nil
}

// A Postgres that is away, and one that takes connections and never answers, make it
// not ready and leave it alive. What it says has nothing of the database's URL. When
// the database is back, it is ready again by itself.
func TestNotReadyWithoutPostgres(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	at, err := url.Parse(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	l := newLink(t, at.Host)
	const secret = "the-password-of-the-database"
	if _, has := at.User.Password(); !has { // Postgres asks for none, so any will do
		at.User = url.UserPassword(at.User.Username(), secret)
	}
	at.Host = l.Addr().String()
	cfg, _, err := config.Resolve([]string{"--listen=127.0.0.1:0"}, func(k string) string {
		return map[string]string{"BOTCORE_TOKEN": testToken, "BOTCORE_DATABASE_URL": at.String()}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	out := &output{}
	in, err := Open(t.Context(), cfg, Options{App: command.AppOptions{Logger: out.log()}, Listen: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- in.Run(ctx) }()
	api := "http://" + in.Addr()
	ready := func() bool { status, _ := ask(t, "GET", api+"/readyz", ""); return status == 200 }
	await.Until(t, "it to be ready", ready)
	for _, away := range []struct {
		how       string
		cut, mute bool
	}{{"gone", true, false}, {"silent", false, true}} {
		l.set(away.cut, away.mute)
		var text string
		await.Until(t, "it to miss a database that is "+away.how, func() bool {
			status, said := ask(t, "GET", api+"/readyz", "")
			text = said
			return status == 503
		})
		if text != "the database does not answer" {
			t.Errorf("%s: it says %q", away.how, text)
		}
		if status, text := ask(t, "GET", api+"/livez", ""); status != 200 || text != "alive" {
			t.Errorf("%s: /livez is %d %q", away.how, status, text)
		}
		l.set(false, false)
		await.Until(t, "it to be ready again", ready)
	}
	stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
	if strings.Contains(out.String(), secret) {
		t.Errorf("the log has the password:\n%s", out)
	}
}

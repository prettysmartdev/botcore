package conformance

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2/connecthttp"

	"github.com/prettysmartdev/botcore/testkit"
)

// client is a conformance client of one language: a program that makes the
// calls the suite asks for with the SDK's client part, and serves its BFF part.
type client struct {
	*testkit.Process
	w     *world
	log   string
	relay *relay
	// bff is where the BFF part listens.
	bff string
	in  io.WriteCloser

	mu      sync.Mutex
	rest    []byte // of an unfinished line
	ready   chan struct{}
	calls   int
	replies map[int]chan returned
	follows map[string][]followed
}

// returned is what became of a call.
type returned struct {
	OK    json.RawMessage `json:"ok"`
	Error *failure        `json:"error"`
}

type failure struct {
	Code        string `json:"code"`
	Retryable   bool   `json:"retryable"`
	Unreachable bool   `json:"unreachable"`
}

// followed is one thing that a subscription said.
type followed struct {
	Update *updated `json:"update"`
	End    *struct {
		Error *failure `json:"error"`
	} `json:"end"`
}

type updated struct {
	Type   string          `json:"type"`
	Cursor string          `json:"cursor"`
	Live   bool            `json:"live"`
	Event  json.RawMessage `json:"event"`
	Text   *stepText       `json:"text"`
	Step   *stepText       `json:"step"`
}

type stepText struct {
	Thread  string `json:"thread"`
	Turn    string `json:"turn"`
	StepKey string `json:"step_key"`
	Attempt int    `json:"attempt"`
	Offset  int    `json:"offset"`
	Text    string `json:"text"`
}

// grant is what a call is narrowed to, or what a login of the BFF allows.
type grant struct {
	Scope []string `json:"scope"`
	Verbs []string `json:"verbs"`
	// Error is what the login fails with instead.
	Error *loginError `json:"error,omitempty"`
	// Session names a login that setLogin sets, instead of all this.
	Session string `json:"session,omitempty"`
}

// loginError is an error of the SDK's own type, or without a code another one.
type loginError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

type clientOptions struct {
	heartbeat time.Duration // the default is 15 seconds
	streamAge time.Duration // the default is 10 minutes
	recheck   time.Duration // the default is not to check the login of an open stream
	streams   int           // how many a login can have; the default is the SDK's
	token     string        // the default is the right one
	slow      bool          // its answers come late; see slowRelay
	tls       bool          // it uses https, and so HTTP/2 if it can
}

// client starts a client. name is new for each in the world.
func (w *world) client(s sdk, name string, o clientOptions) *client {
	w.t.Helper()
	if o.heartbeat == 0 {
		o.heartbeat = 15 * time.Second
	}
	if o.streamAge == 0 {
		o.streamAge = 10 * time.Minute
	}
	o.token = cmp.Or(o.token, w.d.token)
	var way *relay
	if o.slow {
		way = w.slowRelay()
	} else {
		way = w.relay(o.token, o.tls)
	}
	c := &client{w: w, log: filepath.Join(w.dir, name+"-"+s.name+".log"), relay: way,
		ready: make(chan struct{}), replies: map[int]chan returned{}, follows: map[string][]followed{}}
	cmd := exec.Command(s.Client[0], s.Client[1:]...)
	cmd.Dir = s.Dir
	cmd.Env = append(os.Environ(), "CONFORMANCE_CONFIG="+string(encode(map[string]any{"botcore_url": c.relay.url, "token": o.token,
		"heartbeat_ms": o.heartbeat.Milliseconds(), "max_stream_age_ms": o.streamAge.Milliseconds(), "login_recheck_ms": o.recheck.Milliseconds(), "max_streams_per_login": o.streams,
		"traces_url": w.d.telemetry.address(w.runtime(name), "traces"), "metrics_url": w.d.telemetry.address(w.runtime(name), "metrics")})))
	if c.relay.authority != "" {
		// The first is for Go on Linux, the second for Node.
		cmd.Env = append(cmd.Env, "SSL_CERT_FILE="+c.relay.authority, "NODE_EXTRA_CA_CERTS="+c.relay.authority)
	}
	cmd.Stdout = c
	var err error
	if c.in, err = cmd.StdinPipe(); err != nil {
		w.t.Fatal(err)
	}
	if c.Process, err = testkit.Start(cmd, c.log); err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() {
		c.Kill()
		if w.t.Failed() {
			testkit.ShowLog(w.t, c.log)
		}
	})
	select {
	case <-c.ready:
	case <-c.Dead():
		w.t.Fatalf("client %s ended with code %d", name, c.Code())
	case <-w.ctx.Done():
		w.t.Fatalf("client %s didn't start", name)
	}
	return c
}

// Write takes what the program prints, which is one JSON object on each line.
func (c *client) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rest = append(c.rest, p...)
	for {
		line, rest, found := bytes.Cut(c.rest, []byte("\n"))
		if !found {
			return len(p), nil
		}
		c.rest = rest
		var said struct {
			BFF string `json:"bff_url"`
			ID  int    `json:"id"`
			Sub string `json:"sub"`
			returned
			followed
		}
		if err := json.Unmarshal(line, &said); err != nil {
			c.w.complain("the client printed %q: %v", line, err)
			continue
		}
		switch waiting := c.replies[said.ID]; {
		case said.BFF != "" && c.bff == "":
			c.bff = said.BFF
			close(c.ready)
		case said.Sub != "":
			c.follows[said.Sub] = append(c.follows[said.Sub], said.followed)
		case waiting != nil:
			delete(c.replies, said.ID)
			waiting <- said.returned
		default:
			c.w.complain("the client printed %q, which nobody asked for", line)
		}
	}
}

// ask has the client make a call. An empty grant means that of the token.
func (c *client) ask(g *grant, name string, fields op) returned {
	c.w.t.Helper()
	answer := make(chan returned, 1)
	command := op{"op": name}
	for k, v := range fields {
		command[k] = v
	}
	if g != nil {
		command["grant"] = g
	}
	c.mu.Lock()
	c.calls++
	command["id"] = c.calls
	c.replies[c.calls] = answer
	c.mu.Unlock()
	if _, err := c.in.Write(append(encode(command), '\n')); err != nil {
		c.w.t.Fatal(err)
	}
	select {
	case r := <-answer:
		return r
	case <-c.Dead():
		c.w.t.Fatalf("the client ended with code %d at %s", c.Code(), encode(command))
	case <-c.w.ctx.Done():
		c.w.t.Fatalf("the client didn't answer %s", encode(command))
	}
	return returned{}
}

// do makes a call that has to work, and returns its result.
func (c *client) do(name string, fields op) json.RawMessage {
	c.w.t.Helper()
	r := c.ask(nil, name, fields)
	if r.Error != nil {
		c.w.t.Fatalf("%s %s failed with the code %q", name, encode(fields), r.Error.Code)
	}
	return r.OK
}

// setLogin says what the login of a session is from now on, or for the next
// times calls of the login function. A nil login is none. It returns how often
// the login was asked for before that.
func (c *client) setLogin(session string, login *grant, times int) int {
	c.w.t.Helper()
	return read[int](c.w.t, c.do("login", op{"session": session, "login": login, "times": times}))
}

// asked is how often the login of a session was asked for.
func (c *client) asked(session string) int {
	c.w.t.Helper()
	return read[int](c.w.t, c.do("asked", op{"session": session}))
}

// outcome is the code of the error of a call, or "ok".
func (r returned) outcome() string {
	if r.Error != nil {
		return r.Error.Code
	}
	return "ok"
}

// follow begins a subscription.
func (c *client) follow(sub string, g *grant, fields op) {
	c.w.t.Helper()
	fields["sub"] = sub
	if r := c.ask(g, "subscribe", fields); r.Error != nil {
		c.w.t.Fatalf("subscribe failed with the code %q", r.Error.Code)
	}
}

// said is what a subscription said so far.
func (c *client) said(sub string) []followed {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]followed{}, c.follows[sub]...)
}

// awaitUpdate waits until a subscription has said something, and returns how
// much it had said up to that.
func (c *client) awaitUpdate(sub, what string, is func(u updated) bool) int {
	c.w.t.Helper()
	n := 0
	c.w.until(sub+" to say "+what, func() bool {
		for i, f := range c.said(sub) {
			if f.Update != nil && is(*f.Update) {
				n = i + 1
				return true
			}
			if f.End != nil {
				c.w.t.Fatalf("%s ended before it said %s: %s", sub, what, encode(f.End))
			}
		}
		return false
	})
	return n
}

// awaitEnd waits until a subscription has ended, and returns the code of its
// error.
func (c *client) awaitEnd(sub string) string {
	c.w.t.Helper()
	code := ""
	c.w.until(sub+" to end", func() bool {
		all := c.said(sub)
		if len(all) == 0 || all[len(all)-1].End == nil {
			return false
		}
		if e := all[len(all)-1].End.Error; e != nil {
			code = e.Code
		}
		return true
	})
	return code
}

// stop closes the client's input, on which it has to end.
func (c *client) stop() {
	c.w.t.Helper()
	_ = c.in.Close()
	if !c.Wait(time.Minute) {
		c.w.t.Fatal("the client didn't end with its input")
	}
	if code := c.Code(); code != 0 {
		c.w.t.Errorf("the client ended with code %d, want 0", code)
	}
}

// relay is a client's way to botcore, which the suite can cut, or answer itself.
type relay struct {
	url string
	// authority is the file with the certificate of a relay with TLS.
	authority string

	mu    sync.Mutex
	conns map[net.Conn]bool
	fault error // what the next calls get instead of an answer of botcore
	times int   // how many calls
	calls map[*http.Request]context.CancelFunc
}

// fail has the next calls fail with err, as botcore writes an error.
func (r *relay) fail(err error, times int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fault, r.times = err, times
}

// left is how many calls of the last fail are still to come.
func (r *relay) left() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.times
}

func (r *relay) takeFault() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.times == 0 {
		return nil
	}
	r.times--
	return r.fault
}

func (w *world) relay(token string, secure bool) *relay {
	w.t.Helper()
	target, err := url.Parse(w.d.url)
	if err != nil {
		w.t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		w.t.Fatal(err)
	}
	r := &relay{url: "http://" + ln.Addr().String(), conns: map[net.Conn]bool{}, calls: map[*http.Request]context.CancelFunc{}}
	proxy := &httputil.ReverseProxy{
		Rewrite:       func(p *httputil.ProxyRequest) { p.SetURL(target) },
		Transport:     direct.Transport,
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0), // it tells of every cut
		// To the client, botcore's fault is a broken connection.
		ErrorHandler: func(http.ResponseWriter, *http.Request, error) { panic(http.ErrAbortHandler) },
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{Protocols: protocols, ConnState: r.track, Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if foreign(req.Header, token) {
			_ = connecthttp.NewErrorWriter().Write(rw, req, errStranger)
			return
		}
		if got := req.Header.Get("Authorization"); got != "Bearer "+token {
			w.complain("the client sent %s with Authorization %q", req.URL.Path, got)
		}
		if got := req.Header.Get(versionHeader); got != protocolVersion {
			w.complain("the client sent %s with protocol version %q", req.URL.Path, got)
		}
		w.d.telemetry.secret(req.Header.Get("Botcore-Grant"))
		if err := r.takeFault(); err != nil {
			_ = connecthttp.NewErrorWriter().Write(rw, req, err)
			return
		}
		// Without this, Go's HTTP/1 server is done with the request's body when the
		// answer begins, which can cut a stream short.
		_ = http.NewResponseController(rw).EnableFullDuplex()
		ctx, cancel := context.WithCancel(req.Context())
		defer cancel()
		r.mu.Lock()
		r.calls[req] = cancel
		r.mu.Unlock()
		defer func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			delete(r.calls, req)
		}()
		proxy.ServeHTTP(rw, req.WithContext(ctx))
	})}
	if secure {
		// The certificate that httptest has is for 127.0.0.1.
		sample := httptest.NewTLSServer(nil)
		sample.Close()
		r.authority = filepath.Join(w.dir, fmt.Sprintf("relay-%d.pem", ln.Addr().(*net.TCPAddr).Port))
		if err := os.WriteFile(r.authority, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: sample.Certificate().Raw}), 0o600); err != nil {
			w.t.Fatal(err)
		}
		r.url = "https://" + ln.Addr().String()
		protocols.SetHTTP2(true)
		srv.TLSConfig = &tls.Config{Certificates: sample.TLS.Certificates}
		srv.ErrorLog = log.New(io.Discard, "", 0) // it tells of every reset
		go func() { _ = srv.ServeTLS(ln, "", "") }()
	} else {
		go func() { _ = srv.Serve(ln) }()
	}
	w.t.Cleanup(func() { _ = srv.Close() })
	return r
}

// slowRelay passes on the bytes as they are, those of botcore a second late. So
// botcore has answered long before the client can know, and if botcore resets the
// connection meanwhile, that is all the client sees. The suite can't cut it or
// have it fail.
func (w *world) slowRelay() *relay {
	w.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			go w.passSlowly(client.(*net.TCPConn))
		}
	}()
	return &relay{url: "http://" + ln.Addr().String()}
}

func (w *world) passSlowly(client *net.TCPConn) {
	defer client.Close()
	botcore, err := net.Dial("tcp", strings.TrimPrefix(w.d.url, "http://"))
	if err != nil {
		return
	}
	defer botcore.Close()
	go func() {
		part := make([]byte, 64<<10)
		for {
			n, err := botcore.Read(part)
			select {
			case <-time.After(time.Second):
			case <-w.ctx.Done():
			}
			if _, failed := client.Write(part[:n]); failed != nil {
				err = failed
			}
			if err == io.EOF {
				_ = client.CloseWrite() // it may still be sending
				return
			}
			if err != nil {
				_ = client.Close()
				return
			}
		}
	}()
	if _, err := io.Copy(botcore, client); err != nil {
		_ = client.SetLinger(0) // so that the Close is a reset too
	}
}

func (r *relay) track(c net.Conn, state http.ConnState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if state == http.StateNew {
		r.conns[c] = true
	} else if state == http.StateClosed {
		delete(r.conns, c)
	}
}

// cut breaks every connection. The client can make new ones at once.
func (r *relay) cut() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for c := range r.conns {
		_ = c.Close()
	}
}

// reset ends every call that is under way, as a proxy does at its time limit. The
// connections stay. Over HTTP/2 that is RST_STREAM with INTERNAL_ERROR. HTTP/1.1 has no
// such thing, so there the call's connection closes.
func (r *relay) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, cancel := range r.calls {
		cancel()
	}
}

// browse makes a request of a browser. A nil login is none.
// headers are more names and values in turn.
func (c *client) browse(login *grant, method, path, contentType, body string, headers ...string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(c.w.ctx, method, c.bff+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	if login != nil {
		req.Header.Set("Conformance-Login", url.PathEscape(string(encode(login))))
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	return direct.Do(req)
}

// request makes a request of a browser, and returns the status with the code of
// the error, if there is one, and the body.
func (c *client) request(login *grant, method, path, contentType, body string, headers ...string) (outcome string, answer []byte) {
	c.w.t.Helper()
	res, err := c.browse(login, method, path, contentType, body, headers...)
	if err != nil {
		c.w.t.Fatal(err)
	}
	defer res.Body.Close()
	if strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
		return fmt.Sprint(res.StatusCode), nil
	}
	if answer, err = io.ReadAll(res.Body); err != nil {
		c.w.t.Fatal(err)
	}
	later := ""
	if res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusServiceUnavailable {
		later = "1"
	}
	if got := res.Header.Get("Retry-After"); got != later {
		c.w.t.Errorf("%s %s: %d with Retry-After %q, want %q", method, path, res.StatusCode, got, later)
	}
	if got := res.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		c.w.t.Errorf("%s %s has X-Content-Type-Options %q", method, path, got)
	}
	if got := res.Header.Get("Content-Type"); got != "application/json" {
		c.w.t.Errorf("%s %s has the type %q", method, path, got)
	}
	var said struct {
		Error *struct{ Code, Message string }
	}
	if err := json.Unmarshal(answer, &said); err != nil {
		c.w.t.Fatalf("%s %s: %q: %v", method, path, answer, err)
	}
	if said.Error == nil {
		return fmt.Sprint(res.StatusCode), answer
	}
	if said.Error.Message == "" {
		c.w.t.Errorf("%s %s: the error has no message", method, path)
	}
	return fmt.Sprintf("%d %s", res.StatusCode, said.Error.Code), answer
}

// eventStream is a stream of server-sent events as a browser gets it.
type eventStream struct {
	c      *client
	cancel func()

	mu    sync.Mutex
	raw   string
	ended bool
	err   error
}

// listen opens a stream. lastID is what an EventSource sends when it comes back.
func (c *client) listen(login grant, query, lastID string) *eventStream {
	c.w.t.Helper()
	req, err := http.NewRequestWithContext(c.w.ctx, http.MethodGet, c.bff+"/events?"+query, nil)
	if err != nil {
		c.w.t.Fatal(err)
	}
	req.Header.Set("Conformance-Login", url.PathEscape(string(encode(login))))
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	res, err := direct.Do(req)
	if err != nil {
		c.w.t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		c.w.t.Fatalf("GET /events?%s: %d %s", query, res.StatusCode, body)
	}
	for name, want := range map[string]string{"Content-Type": "text/event-stream", "Cache-Control": "no-store", "X-Accel-Buffering": "no", "X-Content-Type-Options": "nosniff"} {
		if got := res.Header.Get(name); got != want {
			c.w.t.Errorf("a stream has %s: %q, want %q", name, got, want)
		}
	}
	s := &eventStream{c: c, cancel: func() { _ = res.Body.Close() }}
	c.w.t.Cleanup(s.cancel)
	go func() {
		buf := make([]byte, 32<<10)
		for {
			n, err := res.Body.Read(buf)
			s.mu.Lock()
			s.raw += string(buf[:n])
			if err != nil {
				s.ended = true
				if err != io.EOF {
					s.err = err
				}
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
		}
	}()
	return s
}

// sse is one server-sent event.
type sse struct {
	raw, id, name, data string
	hasID               bool
}

// events returns the whole events so far, without heartbeats, and whether the
// stream has ended.
func (s *eventStream) events() (all []sse, ended bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw := s.raw
	for {
		block, rest, found := strings.Cut(raw, "\n\n")
		if !found {
			return all, s.ended
		}
		raw = rest
		if block == ": ping" {
			continue
		}
		e := sse{raw: block + "\n\n"}
		for line := range strings.SplitSeq(block, "\n") {
			name, value, _ := strings.Cut(line, ": ")
			switch name {
			case "id":
				e.id, e.hasID = value, true
			case "event":
				e.name = value
			case "data":
				e.data = value
			}
		}
		all = append(all, e)
	}
}

// rest waits for the end of the stream, and returns the events after the first
// checkpoint, which are not checkpoints.
func (s *eventStream) rest() string {
	s.c.w.t.Helper()
	s.c.w.until("the stream to end", func() bool { _, ended := s.events(); return ended })
	if s.err != nil {
		s.c.w.t.Errorf("the stream ended with %v", s.err)
	}
	var rest strings.Builder
	all, _ := s.events()
	for _, e := range all {
		if e.name != "checkpoint" {
			rest.WriteString(e.raw)
		}
	}
	return rest.String()
}

// place is the id of the last event before a reload, or of the last one.
func (s *eventStream) place() string {
	all, _ := s.events()
	for _, e := range slices.Backward(all) {
		if e.hasID && e.name != "reload" {
			return e.id
		}
	}
	return ""
}

// await waits for an event, and returns those up to it.
func (s *eventStream) await(what string, is func(e sse) bool) []sse {
	s.c.w.t.Helper()
	var got []sse
	s.c.w.until("the stream to send "+what, func() bool {
		all, ended := s.events()
		for i, e := range all {
			if is(e) {
				got = all[:i+1]
				return true
			}
		}
		if ended {
			s.c.w.t.Fatalf("the stream ended before it sent %s", what)
		}
		return false
	})
	return got
}

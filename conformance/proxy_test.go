package conformance

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/testkit"
)

// Everything a runner says to botcore passes through the suite. That is what
// makes the kills exact, and the same for every language without any help from
// the runner: a runner's work lies between two calls to botcore, so killing it
// when a call has arrived here, or when botcore has answered it and the runner
// hasn't seen the answer yet, covers every moment that botcore can tell apart.
//
// A point is such a moment, and its name looks like
//
//	before CommitStep root pay (turn 1, #2)
//
// for the second time this runner stores the step "pay" in the first turn it
// runs of the thread "root". A thread that no scenario made itself is "child".

// network says what goes wrong between a runner and botcore.
type network struct {
	killAt string // the point to kill the runner at
	// at is called at every point, and says whether to kill the runner there.
	at func(point string) bool
	// lose is called at every point too, and says whether the connection breaks
	// there: the runner gets no answer. It can also take its time, and the call
	// waits for it.
	lose func(point string) bool
	// restartAt is a point at which botcore is killed and started again.
	restartAt string
	// asked has botcore told to stop there, as on a deploy, instead of killed.
	asked bool
	// loseAnswers drops botcore's first answer to each call.
	loseAnswers bool
	// fail gives the error that a call gets instead of reaching botcore, by its
	// method. nil lets it through.
	fail func(method string) error
	// work is a gate that the work of each scripted step waits for before it does
	// anything.
	work string
	// version replaces the protocol version the runner sends.
	version string
	// refusals are what the runner's first calls of Work get, in this order,
	// instead of an answer of botcore.
	refusals []error
}

// errStranger is botcore's answer to a token that it doesn't know. The runners and
// clients of a run that was interrupted can come here. They get it too, and
// nothing about them counts.
var errStranger = coded(connect.CodeUnauthenticated, botcorev1.ErrorCode_ERROR_CODE_DENIED)

// isolation is how much a runner that botcore no longer hears from notices.
type isolation int

const (
	connected isolation = iota
	// cutOff: heartbeats, the work stream, and requests for the next turn or to
	// accept one fail.
	cutOff
	// deceived: the same, but heartbeats are answered as if they had arrived.
	deceived
)

// wiring is the state of one runner's connection.
type wiring struct {
	net     network
	path    string        // of the calls to the suite; a runner of another run doesn't know it
	started chan struct{} // closed when the process is known

	mu        sync.Mutex
	isolation isolation
	cut       chan struct{} // closed when the work stream has to end
	beats     int           // heartbeats that botcore answered
	beat      answer        // the last such answer
	beaten    time.Time     // when it came
	silence   time.Duration // the longest time between two of them
	seen      map[string]int
	turns     map[string][]string // the turns seen, by thread
	trace     []string
	hellos    int      // calls of Work
	hello     []byte   // the body of the last one
	refused   []string // the methods of calls that botcore refused after isolate, "early text" for that
	cancelled []string // the turns whose cancel the runner was sent on its stream
	// The takes of the notices of deleted threads that the runner was sent, by
	// thread, and of its confirmations, in order.
	noticed   map[string][]string
	confirmed []string
}

type answer struct {
	status int
	header http.Header
	body   []byte
}

func newWiring(n network) *wiring {
	return &wiring{net: n, path: "/" + testkit.Token("suite"), started: make(chan struct{}), cut: make(chan struct{}), seen: map[string]int{}, turns: map[string][]string{}, noticed: map[string][]string{}}
}

// direct is the suite's own client. It must not use a proxy from the
// environment.
var direct = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 5 * time.Second}}

func (r *runner) listen() (*http.Server, string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	mux := http.NewServeMux()
	mux.HandleFunc("/", r.forward)
	mux.Handle(r.path+"/", http.StripPrefix(r.path, http.HandlerFunc(r.serve)))
	srv := &http.Server{Handler: mux, Protocols: protocols}
	go func() { _ = srv.Serve(ln) }()
	return srv, "http://" + ln.Addr().String(), nil
}

// isolate cuts the runner off from what keeps a lease and brings work, once a
// heartbeat has worked. Its other calls still arrive, so a late one is really
// refused by botcore.
func (r *runner) isolate(how isolation) {
	r.w.t.Helper()
	r.w.until("a heartbeat of "+r.id, func() bool {
		r.wiring.mu.Lock()
		defer r.wiring.mu.Unlock()
		if r.beats == 0 {
			return false
		}
		r.isolation = how
		close(r.cut)
		return true
	})
}

// streams returns how often the runner has opened its work stream.
func (r *runner) streams() int {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	return r.hellos
}

// breakStream ends the work stream of a runner. It can open another one at once.
func (r *runner) breakStream() {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	close(r.cut)
	r.cut = make(chan struct{})
}

// starved says of a scenario that failed if botcore went longer than a lease
// without a heartbeat of this runner. If nothing was to cut it off, the machine was
// too slow for the scenario.
func (r *runner) starved() {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	if r.isolation == connected && r.silence > r.w.d.lease {
		r.w.t.Logf("%s had no heartbeat answered for %v, and a lease lasts %v: it lost its threads, or it held none for so long",
			r.id, r.silence.Round(time.Millisecond), r.w.d.lease)
	}
}

func (r *runner) refusals(method string) (n int) {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	for _, m := range r.refused {
		if m == method {
			n++
		}
	}
	return n
}

// repeatable returns the points the runner has reached that another run reaches
// too. How often a runner asks for the next turn depends on when it is woken,
// so only the first time counts.
func (r *runner) repeatable() []string {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(r.trace), func(p string) bool {
		return strings.Contains(p, " NextTurn ") && !strings.HasSuffix(p, "#1)")
	})
}

// forward passes a call on to botcore.
func (r *runner) forward(w http.ResponseWriter, req *http.Request) {
	<-r.started
	method := path.Base(req.URL.Path)
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return
	}
	header := req.Header.Clone()
	if foreign(header, r.token) {
		_ = connecthttp.NewErrorWriter().Write(w, req, errStranger)
		return
	}
	if got := header.Get("Authorization"); got != "Bearer "+r.token {
		r.w.complain("runner %s sent %s with Authorization %q", r.id, method, got)
	}
	if got := header.Get(versionHeader); got != protocolVersion {
		r.w.complain("runner %s sent %s with protocol version %q", r.id, method, got)
	}
	if r.net.version != "" {
		header.Set(versionHeader, r.net.version)
	}

	r.wiring.mu.Lock()
	isolation, beat := r.isolation, r.beat
	var refusal error
	if method == "Work" {
		if r.hellos++; r.hellos <= len(r.net.refusals) {
			refusal = r.net.refusals[r.hellos-1]
		}
		r.hello = body
	}
	r.wiring.mu.Unlock()
	if refusal != nil {
		_ = connecthttp.NewErrorWriter().Write(w, req, refusal)
		return
	}
	if method == "Work" || method == "Heartbeat" || method == "NextTurn" || method == "AcceptTurn" {
		if isolation == deceived && method == "Heartbeat" {
			beat.write(w)
			return
		}
		if isolation != connected {
			panic(http.ErrAbortHandler)
		}
	}

	if r.net.fail != nil {
		if err := r.net.fail(method); err != nil {
			_ = connecthttp.NewErrorWriter().Write(w, req, err)
			return
		}
	}

	point, name := r.name(method, header, body)
	r.reach("before", point)
	out, err := http.NewRequestWithContext(req.Context(), req.Method, r.w.d.url+req.URL.Path, bytes.NewReader(body))
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	out.URL.RawQuery = req.URL.RawQuery
	header.Del("Connection")
	out.Header = header
	if out.Header.Get("Accept-Encoding") == "" {
		// Otherwise Go would ask for gzip and unpack the answer by itself.
		out.Header.Set("Accept-Encoding", "identity")
	}
	switch method {
	case "Work":
		out.Header.Del("Connect-Accept-Encoding") // stream reads the messages
	case "DeletionDone":
		var m botcorev1.DeletionDoneRequest
		if err := unmarshal(header, body, &m); err != nil {
			r.w.complain("runner %s sent a %s that can't be read: %v", r.id, method, err)
		}
		r.wiring.mu.Lock()
		r.confirmed = append(r.confirmed, m.GetTake())
		r.wiring.mu.Unlock()
	}
	res, err := direct.Do(out)
	if err != nil {
		panic(http.ErrAbortHandler) // to the runner, botcore's fault is a broken connection
	}
	defer res.Body.Close()
	if method == "Work" {
		r.stream(w, res)
		return
	}
	a := answer{status: res.StatusCode, header: res.Header}
	if a.body, err = io.ReadAll(res.Body); err != nil {
		panic(http.ErrAbortHandler)
	}
	r.wiring.mu.Lock()
	if method == "Heartbeat" && a.status == http.StatusOK {
		now := time.Now()
		if r.beats > 0 {
			r.silence = max(r.silence, now.Sub(r.beaten))
		}
		r.beats, r.beat, r.beaten = r.beats+1, a, now
	}
	if r.isolation != connected && a.status != http.StatusOK {
		if method == "StreamText" && point == "" {
			method = "early text"
		}
		r.refused = append(r.refused, method)
	}
	r.wiring.mu.Unlock()
	r.reach("after", point)
	if r.net.loseAnswers && name != "" && strings.HasSuffix(point, "#1)") && r.first("lost "+point) {
		panic(http.ErrAbortHandler)
	}
	a.write(w)
}

func (a answer) write(w http.ResponseWriter) {
	for k, v := range a.header {
		if k != "Content-Length" && k != "Transfer-Encoding" && k != "Connection" {
			w.Header()[k] = v
		}
	}
	w.WriteHeader(a.status)
	_, _ = w.Write(a.body)
}

func (r *runner) first(what string) bool {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	r.seen[what]++
	return r.seen[what] == 1
}

func (r *runner) stream(w http.ResponseWriter, res *http.Response) {
	for k, v := range res.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(res.StatusCode)
	r.wiring.mu.Lock()
	cut := r.cut
	r.wiring.mu.Unlock()
	flush := http.NewResponseController(w)
	_ = flush.Flush()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-cut:
			_ = res.Body.Close()
		case <-done:
		}
	}()
	buf := make([]byte, 32<<10)
	var rest []byte
	for {
		n, err := res.Body.Read(buf)
		if _, werr := w.Write(buf[:n]); werr != nil {
			return
		}
		_ = flush.Flush()
		rest = r.notices(res.Header, append(rest, buf[:n]...))
		if err == io.EOF {
			return
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

// notices notes the deletions among the messages that the runner has been sent on
// its work stream, and returns what is left after the last whole one. A message
// has a byte of flags and four of its length before it.
func (r *runner) notices(header http.Header, sent []byte) []byte {
	const prefix, ends = 5, 2
	for len(sent) >= prefix {
		n := prefix + int(binary.BigEndian.Uint32(sent[1:]))
		if len(sent) < n {
			break
		}
		var m botcorev1.WorkResponse
		if sent[0]&ends == 0 {
			if err := unmarshal(header, sent[prefix:n], &m); err != nil {
				r.w.complain("botcore sent runner %s a message that can't be read: %v", r.id, err)
			}
		}
		if c := m.GetCancel(); c != nil {
			r.wiring.mu.Lock()
			r.cancelled = append(r.cancelled, c.GetTurnId())
			r.wiring.mu.Unlock()
		}
		if d := m.GetDeleted(); d != nil {
			r.wiring.mu.Lock()
			r.noticed[d.GetThreadId()] = append(r.noticed[d.GetThreadId()], d.GetTake())
			r.wiring.mu.Unlock()
		}
		sent = sent[n:]
	}
	return sent
}

// deletions returns the takes of the notices about a thread that the runner was
// sent, and those of all its confirmations.
func (r *runner) deletions(th *thread) (noticed, confirmed []string) {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	return slices.Clone(r.noticed[th.id]), slices.Clone(r.confirmed)
}

// requests has the calls at which there are points: those of one thread.
var requests = map[string]func() proto.Message{
	"AcceptTurn": func() proto.Message { return new(botcorev1.AcceptTurnRequest) },
	"BeginStep":  func() proto.Message { return new(botcorev1.BeginStepRequest) },
	"StreamText": func() proto.Message { return new(botcorev1.StreamTextRequest) },
	"CommitStep": func() proto.Message { return new(botcorev1.CommitStepRequest) },
	"EndTurn":    func() proto.Message { return new(botcorev1.EndTurnRequest) },
	"NextTurn":   func() proto.Message { return new(botcorev1.NextTurnRequest) },
	"SaveRefs":   func() proto.Message { return new(botcorev1.SaveRefsRequest) },
}

// name gives the points of a call their name, without "before" or "after". Both
// results are empty for a call without points; the second is also the name
// without its number.
func (r *runner) name(method string, header http.Header, body []byte) (point, name string) {
	if requests[method] == nil {
		return "", ""
	}
	m := requests[method]()
	if err := unmarshal(header, body, m); err != nil {
		r.w.complain("runner %s sent a %s that can't be read: %v", r.id, method, err)
		return "", ""
	}
	if text, ok := m.(*botcorev1.StreamTextRequest); ok && text.GetEarly() {
		// It is for live readers only and stores nothing. How often it is sent
		// depends on time.
		return "", ""
	}
	lease := m.(interface{ GetLease() *botcorev1.Lease }).GetLease()
	who := "child"
	r.w.mu.Lock()
	for _, th := range r.w.threads {
		if th.id == lease.GetThreadId() {
			who = th.name
		}
	}
	r.w.mu.Unlock()
	name = method + " " + who

	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	if t, ok := m.(interface{ GetTurnId() string }); ok {
		turns := r.turns[lease.GetThreadId()]
		n := slices.Index(turns, t.GetTurnId())
		if n < 0 {
			n = len(turns)
			r.turns[lease.GetThreadId()] = append(turns, t.GetTurnId())
		}
		switch k := m.(type) {
		case interface{ GetKey() string }:
			name += " " + r.w.keyName(k.GetKey())
		case interface{ GetStepKey() string }:
			name += " " + r.w.keyName(k.GetStepKey())
		}
		name += fmt.Sprintf(" (turn %d,", n+1)
	} else {
		name += " ("
	}
	r.seen[name]++
	return strings.Replace(fmt.Sprintf("%s #%d)", name, r.seen[name]), "( ", "(", 1), name
}

// keyName is a step's key without the ids in it, which differ between runs.
func (w *world) keyName(key string) string {
	if strings.HasPrefix(key, "join/") {
		return "join"
	}
	return key
}

// unmarshal reads a message in either of the encodings Connect has.
func unmarshal(header http.Header, body []byte, m proto.Message) error {
	switch enc := cmp.Or(header.Get("Content-Encoding"), "identity"); enc {
	case "identity":
	case "gzip":
		z, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return err
		}
		if body, err = io.ReadAll(z); err != nil {
			return err
		}
	default:
		return fmt.Errorf("content encoding %q", enc)
	}
	if strings.Contains(header.Get("Content-Type"), "json") {
		return protojson.Unmarshal(body, m)
	}
	return proto.Unmarshal(body, m)
}

// reach is called at each point. It doesn't return if the runner is to die
// there.
func (r *runner) reach(when, point string) {
	if point == "" {
		return
	}
	point = when + " " + point
	r.wiring.mu.Lock()
	r.trace = append(r.trace, point)
	r.wiring.mu.Unlock()
	if point == r.net.killAt || r.net.at != nil && r.net.at(point) {
		r.Kill()
		panic(http.ErrAbortHandler)
	}
	if r.net.lose != nil && r.net.lose(point) {
		panic(http.ErrAbortHandler)
	}
	if point == r.net.restartAt {
		r.w.d.restart(r.net.asked)
		if when == "after" {
			panic(http.ErrAbortHandler) // the answer died with it
		}
	}
}

// serve is the outside world of the runtimes. See the README.
func (r *runner) serve(w http.ResponseWriter, req *http.Request) {
	if req.URL.Path == "/responses" {
		if r.w.model == nil {
			http.Error(w, "the scenario has no model", http.StatusNotFound)
			return
		}
		r.w.model.ServeHTTP(w, req)
		return
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return
	}
	read := func(into any) bool {
		if err := json.Unmarshal(body, into); err != nil {
			r.w.complain("runner %s sent %s to %s: %v", r.id, body, req.URL.Path, err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return false
		}
		return true
	}
	switch req.URL.Path {
	case "/note":
		n := note{runner: r.id}
		if !read(&n) {
			return
		}
		r.w.mu.Lock()
		r.w.notes = append(r.w.notes, n)
		refusal, held := r.w.refused[n.What], r.w.held[n.What]
		r.w.mu.Unlock()
		if held != "" {
			select {
			case <-r.w.gate(held):
			case <-req.Context().Done():
				return
			}
		}
		if refusal != "" {
			http.Error(w, refusal, http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case "/ran":
		v := ran{runner: r.id}
		if !read(&v) {
			return
		}
		if want := v.Turn + "/" + v.Key; v.IdempotencyKey != want {
			r.w.complain("step %q has the idempotency key %q, want %q", v.Key, v.IdempotencyKey, want)
		}
		r.w.mu.Lock()
		r.w.rans = append(r.w.rans, v)
		r.w.mu.Unlock()
		if r.net.work != "" {
			select {
			case <-r.w.gate(r.net.work):
			case <-req.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	case "/gate":
		var v struct{ Name string }
		if !read(&v) {
			return
		}
		select {
		case <-r.w.gate(v.Name):
			w.WriteHeader(http.StatusNoContent)
		case <-req.Context().Done():
		}
	case "/tool":
		var v toolCall
		if !read(&v) {
			return
		}
		r.w.mu.Lock()
		r.w.calls = append(r.w.calls, v)
		r.w.mu.Unlock()
		out, err := r.w.tool(v)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(encode(out))
	default:
		r.w.complain("runner %s called %s", r.id, req.URL.Path)
		http.NotFound(w, req)
	}
}

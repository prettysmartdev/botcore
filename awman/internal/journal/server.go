package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The limits of a token. They are far above what aw needs, and are there for
// what else may run in the sandbox that has the token.
const (
	// maxBody is how large the body of a request may be.
	maxBody = 8 << 20
	// maxOpen is how many requests may be open at once, those that wait included.
	// One more is refused, and since aw never sends a `begin` again, that ends the
	// run. So there is room for 64 tool calls at the same time whose `end` was
	// sent three times each, as often as aw does while one is held, and for as many
	// calls again.
	maxOpen = 256
	// rate is how many requests are let through in a second, and burst how many of
	// them at once. The others wait. A rerun asks for all that it has done as fast
	// as it can. The rate alone holds none up for longer than half a second, which is
	// far below the time that aw gives a request.
	rate  = 500
	burst = 500
	// maxAnswers is how many requests other than an `end` may be answered at once.
	// The others wait. An answer can be as large as the largest body, or a whole
	// history, and stays in memory until it has left.
	maxAnswers = 16
	// maxHeld is how much the bodies of the open requests may have together. A
	// body stays in memory until its request is answered, and an `end` can be
	// held for long. A request that finds too little room waits.
	maxHeld = 8 * maxBody
)

// The limits of all tokens together, so that the memory a server needs doesn't grow
// with the number of runs. What finds no room waits.
const (
	// maxRead is how much the bodies may have that are arriving or being looked
	// at. It is more than one token can fill, so that no run can keep the others
	// waiting.
	maxRead = 4 * maxHeld
	// maxParsed is how many bodies may be looked at, once they have arrived. That
	// can take several times the size of a body, and is over in a moment.
	maxParsed = 8
)

// transferTime is how long a body may take to arrive, and an answer to leave.
const transferTime = 30 * time.Second

// Server answers the journal protocol over HTTP for any number of attempts. A
// request's bearer token says which attempt it is of. The server never stores
// or logs a token.
type Server struct {
	logger *slog.Logger
	// reading has maxRead, and parsing maxParsed.
	reading, parsing *room

	mu sync.Mutex
	// attempts are by the SHA-256 of their token.
	attempts map[Hash]*Attempt
}

// Attempt is one attempt of a run at a Server.
type Attempt struct {
	server  *Server
	token   Hash
	journal *Journal
	// held has maxHeld, and answering maxAnswers.
	held, answering *room

	mu   sync.Mutex
	open int
	// ends are the `end`s that are being answered, by the hash of their body.
	ends  map[Hash]*ending
	spare float64 // of the rate
	last  time.Time
}

// ending is an `end` that is being answered. err is its answer, once done is
// closed.
type ending struct {
	done chan struct{}
	err  error
}

// NewServer makes a server without attempts. A logger of nil is the default
// one.
func NewServer(logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{logger: logger, reading: newRoom(maxRead), parsing: newRoom(maxParsed), attempts: map[Hash]*Attempt{}}
}

// Register lets the requests with this token in. Each attempt needs a token of
// its own that is never used again and can't be guessed.
func (s *Server) Register(token string, log Log) (*Attempt, error) {
	// Anything else would not come back in a header as it is.
	odd := func(c rune) bool { return c <= ' ' || c > '~' }
	if token == "" || strings.ContainsFunc(token, odd) {
		return nil, errors.New("a token has to be printable ASCII without spaces")
	}
	a := &Attempt{
		server: s, token: sha256.Sum256([]byte(token)), held: newRoom(maxHeld), answering: newRoom(maxAnswers),
		ends: map[Hash]*ending{}, spare: burst, last: time.Now(),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.attempts[a.token] != nil {
		return nil, errors.New("another attempt has the same token")
	}
	a.journal = New(log, s.logger)
	s.attempts[a.token] = a
	return a, nil
}

// Journal is what decides about the attempt's calls.
func (a *Attempt) Journal() *Journal { return a.journal }

// End refuses the token from now on, and answers the requests in flight with
// 401. It doesn't wait, so the attempt's Log may call it. It can be called
// twice.
func (a *Attempt) End() {
	a.server.mu.Lock()
	if a.server.attempts[a.token] == a {
		delete(a.server.attempts, a.token)
	}
	a.server.mu.Unlock()
	a.journal.Close()
}

// Idle is closed once the attempt has ended and its Log is left alone.
func (a *Attempt) Idle() <-chan struct{} { return a.journal.Idle() }

// find is the attempt that a request is of, with its token.
func (s *Server) find(r *http.Request) (*Attempt, string, *Refusal) {
	header := r.Header.Values("Authorization")
	if len(header) != 1 {
		return nil, "", refuse(http.StatusUnauthorized, "a bearer token must name the run")
	}
	scheme, token, _ := strings.Cut(header[0], " ")
	if token = strings.TrimSpace(token); !strings.EqualFold(scheme, "Bearer") || token == "" {
		return nil, "", refuse(http.StatusUnauthorized, "a bearer token must name the run")
	}
	// The time that the search takes depends only on the hash, which says
	// nothing of a token that is close to a right one.
	sum := Hash(sha256.Sum256([]byte(token)))
	s.mu.Lock()
	a := s.attempts[sum]
	s.mu.Unlock()
	if a == nil || subtle.ConstantTimeCompare(a.token[:], sum[:]) != 1 {
		return nil, token, over()
	}
	return a, token, nil
}

// over is the answer to a token that is not or no longer known. aw doesn't
// try again after a 401.
func over() *Refusal {
	return refuse(http.StatusUnauthorized, "the token names no run that is under way")
}

// admit gives a request one of the attempt's places, or says why it can't.
func (a *Attempt) admit() *Refusal {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.open >= maxOpen {
		return refuse(http.StatusTooManyRequests, "this run has %d requests open already", maxOpen)
	}
	a.open++
	return nil
}

// turn waits until the rate lets one more request through, or ctx is over.
func (a *Attempt) turn(ctx context.Context) error {
	a.mu.Lock()
	now := time.Now()
	a.spare = min(burst, a.spare+now.Sub(a.last).Seconds()*rate)
	a.last = now
	// Below zero it is what those that wait have taken in advance.
	a.spare--
	wait := time.Duration(-a.spare / rate * float64(time.Second))
	a.mu.Unlock()
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		a.mu.Lock()
		defer a.mu.Unlock()
		a.spare++
		return ctx.Err()
	}
}

// join finds the same `end` if it is being answered already. Otherwise this one is
// the first, and finish has to be called with its answer.
func (a *Attempt) join(body []byte) (e *ending, first bool, finish func(error)) {
	name := Hash(sha256.Sum256(body))
	a.mu.Lock()
	defer a.mu.Unlock()
	if e := a.ends[name]; e != nil {
		return e, false, nil
	}
	e = &ending{done: make(chan struct{})}
	a.ends[name] = e
	return e, true, func(err error) {
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.ends, name)
		e.err = err
		close(e.done)
	}
}

func (a *Attempt) leave() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.open--
}

// ServeHTTP answers one request.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a, token, refusal := s.find(r)
	if refusal == nil {
		refusal = a.admit()
	}
	if refusal != nil {
		respond(w, token, nil, refusal)
		return
	}
	// The place is taken until the answer has left, also when aw has given up:
	// this waits for the Log in any case.
	leave := sync.OnceFunc(a.leave)
	defer leave()

	// What waits doesn't wait longer than aw or the attempt.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer context.AfterFunc(a.journal.ctx, cancel)()
	if err := a.turn(ctx); err != nil {
		respond(w, token, nil, a.gone(err))
		return
	}
	function := r.Method + " " + r.URL.Path
	if function != endFunction {
		if err := a.answering.take(ctx, 1); err != nil {
			respond(w, token, nil, a.gone(err))
			return
		}
		defer a.answering.give(1)
	}
	size := r.ContentLength
	switch {
	case size < 0: // it doesn't say
		size = maxBody
	case size > maxBody: // it is refused
		size = 0
	}
	if err := a.held.take(ctx, size); err != nil {
		respond(w, token, nil, a.gone(err))
		return
	}
	release := sync.OnceFunc(func() { a.held.give(size) })
	defer release()
	if err := s.reading.take(ctx, size); err != nil {
		respond(w, token, nil, a.gone(err))
		return
	}
	arrived := sync.OnceFunc(func() { s.reading.give(size) })
	defer arrived()

	body, err := a.read(w, r)
	if err != nil {
		respond(w, token, nil, err)
		return
	}
	work, finish := ctx, func(error) {}
	if function == endFunction {
		e, first, ended := a.join(body)
		if !first {
			// aw has sent it again, because the first one takes long. This one needs
			// nothing but the answer to that.
			body = nil
			arrived()
			release()
			leave()
			select {
			case <-e.done:
				respond(w, token, nil, e.err)
			case <-ctx.Done():
				respond(w, token, nil, a.gone(ctx.Err()))
			}
			return
		}
		// Others may wait for this one, so it goes on when its own aw has given up.
		work, finish = a.journal.ctx, ended
	}
	type result struct {
		answer []byte
		err    error
	}
	done := make(chan result, 1)
	// Beside this, since the Log may take its time when the attempt has ended.
	go func() {
		var got result
		defer func() {
			if p := recover(); p != nil {
				s.logger.Error("a request of a run's journal panicked", "panic", p)
				got = result{err: refuse(http.StatusInternalServerError, "the journal could not answer")}
			}
			finish(got.err)
			done <- got
		}()
		if err := s.parsing.take(work, 1); err != nil {
			got.err = a.gone(err)
			return
		}
		read := sync.OnceFunc(func() { s.parsing.give(1); arrived() })
		defer read()
		got.answer, got.err = a.answer(work, function, token, body, read)
	}()
	var got result
	select {
	case got = <-done:
	case <-a.journal.ctx.Done():
	}
	// Whatever the answer would have been, the attempt must not act on it.
	if a.journal.ctx.Err() != nil {
		got = result{err: ErrEnded}
	}
	respond(w, token, got.answer, got.err)
}

// gone is why a request stopped waiting: the attempt has ended, or err.
func (a *Attempt) gone(err error) error {
	if a.journal.ctx.Err() != nil {
		return ErrEnded
	}
	return err
}

// read reads the body of a request.
func (a *Attempt) read(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	tooLarge := refuse(http.StatusRequestEntityTooLarge, "the body is larger than %d bytes", maxBody)
	if r.ContentLength > maxBody {
		return nil, tooLarge
	}
	// Some writers in tests have no deadlines. A server's connection has.
	conn := http.NewResponseController(w)
	_ = conn.SetReadDeadline(time.Now().Add(transferTime))
	stop := context.AfterFunc(a.journal.ctx, func() { _ = conn.SetReadDeadline(time.Now()) })
	var buffer bytes.Buffer
	if r.ContentLength > 0 {
		// Otherwise it is copied several times while it grows.
		buffer.Grow(int(r.ContentLength) + bytes.MinRead)
	}
	_, err := buffer.ReadFrom(http.MaxBytesReader(w, r.Body, maxBody))
	stop()
	if err != nil || a.journal.ctx.Err() != nil {
		// Otherwise the server would wait for the rest before it answers.
		w.Header().Set("Connection", "close")
	}
	var limit *http.MaxBytesError
	switch {
	case a.journal.ctx.Err() != nil:
		return nil, ErrEnded
	case errors.As(err, &limit):
		return nil, tooLarge
	case err != nil:
		return nil, refuse(http.StatusBadRequest, "the body did not arrive")
	}
	// From here on nothing is read but whether aw is still there, and an answer
	// can take long.
	_ = conn.SetReadDeadline(time.Time{})
	return buffer.Bytes(), nil
}

const endFunction = "POST /v1/calls/end"

// answer is the body of a success. It is empty for an `end`. read is called once
// all of the request's body was looked at.
func (a *Attempt) answer(ctx context.Context, function, token string, body []byte, read func()) ([]byte, error) {
	switch function {
	case "POST /v1/calls/begin":
		return a.journal.begin(ctx, body, token, read)
	case endFunction:
		return nil, a.journal.end(ctx, body, read)
	case "GET /v1/history":
		read()
		return a.journal.History(ctx)
	default:
		return nil, refuse(http.StatusNotFound, "the journal has no such request")
	}
}

func respond(w http.ResponseWriter, token string, answer []byte, err error) {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(transferTime))
	status := http.StatusOK
	if err != nil {
		var refusal *Refusal
		switch {
		case errors.Is(err, ErrEnded):
			refusal = over()
		case !errors.As(err, &refusal):
			// Only a request that aw has given up ends like this.
			refusal = refuse(http.StatusServiceUnavailable, "the request was given up")
		}
		text := refusal.Text
		if len(token) >= shortToken {
			text = strings.ReplaceAll(text, token, "…")
		}
		status, answer = refusal.Status, errorBody(text)
	}
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
		// Whoever has no token has no use for the connection either.
		w.Header().Set("Connection", "close")
	}
	if len(answer) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(answer)))
	w.WriteHeader(status)
	_, _ = w.Write(answer)
}

func errorBody(text string) []byte {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	// It cannot fail on a string.
	_ = e.Encode(map[string]string{"error": text})
	return bytes.TrimSpace(b.Bytes())
}

// Listen opens the one address that sandboxes reach the server at, as an IP
// address and a port. It refuses to listen on all interfaces, because the
// journal is plain HTTP and has all that the model sees. Connections over a limit are
// closed at once.
func Listen(address string) (net.Listener, error) {
	at, err := netip.ParseAddrPort(address)
	if err != nil {
		return nil, fmt.Errorf("the journal needs an IP address and a port to listen on, and %q is not that", address)
	}
	// An address with a zone is never equal to "::", so the zone is taken off first.
	if at.Addr().WithZone("").Unmap().IsUnspecified() {
		return nil, fmt.Errorf("the journal must not listen on all interfaces, as %q asks for", address)
	}
	network := "tcp6"
	if at.Addr().Unmap().Is4() {
		network = "tcp4"
		at = netip.AddrPortFrom(at.Addr().Unmap(), at.Port())
	}
	l, err := net.Listen(network, at.String())
	if err != nil {
		return nil, err
	}
	return limit(l, maxConns, maxConnsEach), nil
}

// NewHTTP is an HTTP server for the handler, with the times that a journal
// needs. There is none for writing: an `end` can be held for as long as storing
// takes. The handler sets one for the answer itself. aw opens a connection for each
// request, so one that rests is of no use to it.
func NewHTTP(handler http.Handler, logger *slog.Logger) *http.Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       transferTime,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
}

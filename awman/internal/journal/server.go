package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	// maxOpen is how many requests may be open at once.
	maxOpen = 16
	// rate is how many requests may come in a second, and burst how many of
	// them at once.
	rate  = 100
	burst = 200
)

// transferTime is how long a body may take to arrive, and an answer to leave.
const transferTime = 30 * time.Second

// Server answers the journal protocol over HTTP for any number of attempts. A
// request's bearer token says which attempt it is of. The server never stores
// or logs a token.
type Server struct {
	logger *slog.Logger
	now    func() time.Time

	mu sync.Mutex
	// attempts are by the SHA-256 of their token.
	attempts map[Hash]*Attempt
}

// Attempt is one attempt of a run at a Server.
type Attempt struct {
	server  *Server
	token   Hash
	journal *Journal

	mu    sync.Mutex
	open  int
	spare float64 // of the rate
	last  time.Time
}

// NewServer makes a server without attempts. A logger of nil is the default
// one.
func NewServer(logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{logger: logger, now: time.Now, attempts: map[Hash]*Attempt{}}
}

// Register lets the requests with this token in. Each attempt needs a token of
// its own that is never used again and can't be guessed.
func (s *Server) Register(token string, log Log) (*Attempt, error) {
	// Anything else would not come back in a header as it is.
	odd := func(c rune) bool { return c <= ' ' || c > '~' }
	if token == "" || strings.ContainsFunc(token, odd) {
		return nil, errors.New("a token has to be printable ASCII without spaces")
	}
	a := &Attempt{server: s, token: sha256.Sum256([]byte(token)), spare: burst, last: s.now()}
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

// admit takes one request from the limits, or says why it can't.
func (a *Attempt) admit() *Refusal {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.server.now()
	a.spare = min(burst, a.spare+max(0, now.Sub(a.last).Seconds())*rate)
	a.last = now
	if a.spare < 1 {
		return refuse(http.StatusTooManyRequests, "this run sends more than %d requests in a second", rate)
	}
	a.spare--
	if a.open >= maxOpen {
		return refuse(http.StatusTooManyRequests, "this run has %d requests open already", maxOpen)
	}
	a.open++
	return nil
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
	defer a.leave()

	body, err := a.read(w, r)
	if err != nil {
		respond(w, token, nil, err)
		return
	}
	type result struct {
		answer []byte
		err    error
	}
	done := make(chan result, 1)
	// Beside this, since the Log may take its time when the attempt has ended.
	go func() {
		defer func() {
			if p := recover(); p != nil {
				s.logger.Error("a request of a run's journal panicked", "panic", p)
				done <- result{err: refuse(http.StatusInternalServerError, "the journal could not answer")}
			}
		}()
		answer, err := a.answer(r.Context(), r.Method+" "+r.URL.Path, token, body)
		done <- result{answer, err}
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
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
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
	return body, nil
}

// answer is the body of a success. It is empty for an `end`.
func (a *Attempt) answer(ctx context.Context, function, token string, body []byte) ([]byte, error) {
	switch function {
	case "POST /v1/calls/begin":
		return a.journal.begin(ctx, body, token)
	case "POST /v1/calls/end":
		return nil, a.journal.End(ctx, body)
	case "GET /v1/history":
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
// journal is plain HTTP and has all that the model sees.
func Listen(address string) (net.Listener, error) {
	at, err := netip.ParseAddrPort(address)
	if err != nil {
		return nil, fmt.Errorf("the journal needs an IP address and a port to listen on, and %q is not that", address)
	}
	if at.Addr().Unmap().IsUnspecified() {
		return nil, fmt.Errorf("the journal must not listen on all interfaces, as %q asks for", address)
	}
	network := "tcp6"
	if at.Addr().Unmap().Is4() {
		network = "tcp4"
		at = netip.AddrPortFrom(at.Addr().Unmap(), at.Port())
	}
	return net.Listen(network, at.String())
}

// NewHTTP is an HTTP server for the handler, with the times that a journal
// needs. There is none for writing: an `end` can be held for as long as storing
// takes. The handler sets one for the answer itself.
func NewHTTP(handler http.Handler, logger *slog.Logger) *http.Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       transferTime,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
}

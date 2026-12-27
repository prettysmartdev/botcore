package instance

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
)

const (
	// fresh is how long an answer about readiness counts. However often somebody
	// asks, the database is asked once in that time.
	fresh = time.Second
	// checkWithin is how long the parts have to answer.
	checkWithin = 2 * time.Second
)

// What /readyz says besides the reasons of the command layer. Anybody can read it.
const (
	notStarted = "botcore is starting"
	isStopping = "botcore is stopping"
	isReady    = "ready"
	isOutdated = "this instance is older than the database's tables"
)

// health knows whether the instance can take calls. All who ask at the same time
// wait for one check.
type health struct {
	check func(context.Context) (reason string, err error)
	log   *slog.Logger
	life  context.Context // of the checks
	end   context.CancelFunc

	mu     sync.Mutex
	always string        // said without a check, if it isn't empty
	reason string        // of the last check
	at     time.Time     // when that was; zero for never
	asking chan struct{} // closed when the check that runs is over; nil if none does
}

func newHealth(check func(context.Context) (string, error), log *slog.Logger) *health {
	h := &health{check: check, log: log, always: notStarted}
	h.life, h.end = context.WithCancel(context.Background())
	return h
}

// serving says that Run has begun. After stop it does nothing.
func (h *health) serving() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.always == notStarted {
		h.always = ""
	}
}

// never makes the instance not ready from now on, for a reason that stays. It waits
// for nothing: a check that runs is broken off.
func (h *health) never(reason string) {
	h.mu.Lock()
	h.always = reason
	h.mu.Unlock()
	h.end()
}

// stop makes the instance not ready from now on, and returns when no check runs
// any more, so that the database can close.
func (h *health) stop() {
	h.never(isStopping)
	h.mu.Lock()
	asking := h.asking
	h.mu.Unlock()
	if asking != nil {
		<-asking
	}
}

// ready returns why the instance isn't ready, or isReady.
func (h *health) ready(ctx context.Context) string {
	h.mu.Lock()
	if h.always != "" || !h.at.IsZero() && time.Since(h.at) < fresh {
		defer h.mu.Unlock()
		return h.said()
	}
	if h.asking == nil {
		h.asking = make(chan struct{})
		go h.ask(h.asking)
	}
	asking := h.asking
	h.mu.Unlock()
	select {
	case <-asking:
	case <-ctx.Done():
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.said()
}

func (h *health) said() string {
	switch {
	case h.always != "":
		return h.always
	case h.at.IsZero():
		return notStarted // whoever asked has gone
	case h.reason != "":
		return h.reason
	}
	return isReady
}

func (h *health) ask(over chan struct{}) {
	defer close(over)
	ctx, cancel := context.WithTimeout(h.life, checkWithin)
	defer cancel()
	reason, err := h.check(ctx)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.asking = nil
	if h.life.Err() != nil {
		return // it was broken off, and says nothing
	}
	was, first := h.reason, h.at.IsZero()
	h.reason, h.at = reason, time.Now()
	switch {
	case reason != "" && reason != was:
		about := []any{"reason", reason}
		if err != nil {
			about = append(about, "err", err)
		}
		h.log.Warn("botcore is not ready", about...)
	case reason == "" && !first && was != "":
		h.log.Info("botcore is ready again")
	}
}

// The paths that need no token.
const (
	pathLive    = "/livez"
	pathReady   = "/readyz"
	pathMetrics = "/metrics"
)

// bodyWithin is how long a caller has for a body that nobody wants.
const bodyWithin = time.Second

// answerWithin is how long an answer of these paths may take, until the last of it is
// written.
const answerWithin = 30 * time.Second

// cutAfter is how long after that the connection is closed, if the answer still goes on.
const cutAfter = 5 * time.Second

// connKey is where the context of a request has its connection.
type connKey struct{}

// withConn is the ConnContext of the server.
func withConn(ctx context.Context, c net.Conn) context.Context {
	if t, ok := c.(*tls.Conn); ok {
		c = t.NetConn() // closing the other one can wait for its last message
	}
	return context.WithValue(ctx, connKey{}, c)
}

// Livez answers as long as the process does. It asks nothing else: to start botcore
// again doesn't bring a database back.
func (i *Instance) Livez() http.Handler {
	return i.plain(func(w http.ResponseWriter, _ *http.Request) { say(w, http.StatusOK, "alive") })
}

// Readyz says whether the instance can take calls, and else why not. It works from
// Open on, also after Run.
func (i *Instance) Readyz() http.Handler {
	return i.plain(func(w http.ResponseWriter, r *http.Request) {
		reason, status := i.health.ready(r.Context()), http.StatusOK
		if reason != isReady {
			status = http.StatusServiceUnavailable
		}
		say(w, status, reason)
	})
}

// withOps answers the paths that need no token, and gives everything else to next.
// The path has to be exactly one of them, and such a request never gets to next.
// So nobody gets anywhere with it that a call without a token doesn't.
func (i *Instance) withOps(next http.Handler) http.Handler {
	paths := map[string]http.Handler{pathLive: i.Livez(), pathReady: i.Readyz()}
	if i.metrics != nil {
		paths[pathMetrics] = i.plain(i.metrics.ServeHTTP)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := paths[r.URL.Path]; h != nil {
			h.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// plain lets only requests through that read and that have no body, and bounds the
// time to write the answer. A write that takes longer fails, so next has returned soon
// after that.
//
// In HTTP/2, the stream ends with a frame, and that goes out only if the connection takes
// one. If next still writes cutAfter later, the connection is closed, with every stream in
// it. Then the write fails whatever the caller does. A connection that takes frames is
// left alone, however long its other streams last. The server of a program that embeds
// botcore has only the short answers here. They fit into its buffer, so next doesn't wait
// for the caller.
func (i *Instance) plain(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The server of a program that embeds botcore may know no deadlines.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(i.answerWithin))
		if c, ok := r.Context().Value(connKey{}).(net.Conn); ok {
			defer time.AfterFunc(i.answerWithin+i.cutAfter, func() { _ = c.Close() }).Stop()
		}
		if r.ProtoMajor == 1 {
			// The deadline is the connection's here, and would be there for the next
			// request too. In HTTP/2 it is the stream's, and other calls go on.
			w.Header().Set("Connection", "close")
		}
		if r.ContentLength != 0 {
			// net/http reads some of it after the answer.
			_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(bodyWithin))
			w.Header().Set("Connection", "close")
			say(w, http.StatusBadRequest, "send no body")
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			say(w, http.StatusMethodNotAllowed, "use GET")
			return
		}
		next(w, r)
	})
}

func say(w http.ResponseWriter, status int, text string) {
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, text+"\n")
}

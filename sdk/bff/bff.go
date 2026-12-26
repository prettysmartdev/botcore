// Package bff is the backend of a front end, on the app's own origin. It turns
// the app's login into a grant, takes input from browsers, and sends them events
// as server-sent events. A browser that reconnects carries on where it stopped.
//
//	h, err := bff.New(bff.Config{
//		Client: client.New(client.Config{URL: "http://localhost:8080", Token: token}),
//		Path:   "/botcore",
//		Login: func(r *http.Request) (*core.Grant, error) {
//			user, err := sessionOf(r)
//			if user == nil || err != nil {
//				return nil, err
//			}
//			return &core.Grant{Scope: core.Scope{"acme", user.Team}, Verbs: []core.Verb{core.Read, core.Write}}, nil
//		},
//	})
//	mux.Handle("/botcore/", h)
//
// Some requests don't come this far. An http.ServeMux answers a path with "..", or
// with two slashes in a row, with a redirect to the path without them, and
// http.Server a wrong percent-escape with a 400 in plain text.
//
// The requests and the bytes of the events are the same as those of the BFF for
// TypeScript, so @botcore/sdk/browser reads them. They are specified in
// aspec/architecture/apis.md of the repository.
package bff

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// Config is what a Handler needs from its app. Client is required, and so is one
// of Login and LoginWithKey.
type Config struct {
	// Client makes the calls to botcore. Give it a service token whose grant is
	// the most that any user of the app may do, because botcore holds every
	// grant from Login to that.
	Client *client.Client
	// Login turns the app's own login into a grant: what the user who sent the
	// request may do. Without a login it returns nil, and the request is
	// refused. If the error is a *core.Error, the browser gets its code and
	// message, for example of &core.Error{Code: core.CodeDenied, Message: "your
	// trial is over"}. So don't return the error of a call to botcore as it is: its
	// message is for the app's developers. Any other error, also one that wraps a *core.Error, is
	// logged, and the browser only learns that there was one. So is a grant that
	// can't be one: without a scope or verbs, or with an empty tier or a verb that
	// core doesn't have. Don't take the grant, or a part of it, from what a
	// browser can choose.
	//
	// Login is called for each request, and for an open stream of events again
	// every LoginRecheck. It then gets a copy of the request that opened the
	// stream, with the headers and the context's values as they were: it sees that
	// a session was ended in the app's store, and not that the browser has other
	// cookies now. So it has to look the login up itself, and not take what
	// middleware has read for the request. The context of the copy ends after 10
	// seconds, or after LoginRecheck if that is shorter.
	Login func(*http.Request) (*core.Grant, error)
	// LoginWithKey takes the place of Login in an app that calls
	// Handler.CloseStreams. It also returns whose login it is, for example the id
	// of the session or of the user. The key is only compared, and has to stay the
	// same for as long as the login does. An empty one is none.
	LoginWithKey func(*http.Request) (*core.Grant, string, error)
	// LoginRecheck is how often the login of an open stream is asked for again. A
	// stream whose login is gone or has another grant or key then ends. So it does
	// after three checks in a row that failed. The default is 30 seconds. Below 0
	// nothing is asked before the stream is MaxStreamAge old.
	LoginRecheck time.Duration
	// MaxStreamsPerLogin is how many streams of events one login can have open at a
	// time in this process. One more is refused with the status 429. The default is
	// 100, which is a lot of tabs, and below 0 there is no limit. It counts by the
	// key from LoginWithKey. Without a key, logins can't be told apart, and
	// nothing is limited.
	MaxStreamsPerLogin int
	// Path is the prefix of the paths, such as "/botcore". It is empty by
	// default, which is also right behind http.StripPrefix.
	Path string
	// AllowedOrigins are other origins whose pages may post here, such as
	// "https://app.example.com". The origin that the BFF is served on needs no
	// entry. Any other is refused, a subdomain of the same site included. The BFF
	// itself sends no CORS headers, so for those listed here the app has to.
	//
	// Without TLS, and in old browsers, a page's own origin is told by the header
	// Host. If a proxy changes that, list the origin here.
	AllowedOrigins []string
	// MaxStreamAge is how long a stream of events lasts before the browser has
	// to come back and Login is asked again. Nothing is lost then. The default is
	// 10 minutes.
	MaxStreamAge time.Duration
	// Heartbeat is how long a stream may be quiet before the browser gets a sign
	// of life. The default is 15 seconds. Browsers give up after 45.
	Heartbeat time.Duration
	// Logger is slog.Default() unless set.
	Logger *slog.Logger
	// TrustTraceparent has the calls to botcore, and so the turns, go on in the trace
	// that a browser names in the header "traceparent". Without it the header is
	// ignored: whoever can log in could otherwise put spans into any trace of yours
	// whose id they know, and decide which of them are kept and paid for. Set it if all
	// users are your own, or if what is in front of the BFF replaces the header.
	// "tracestate" is never taken from a browser.
	//
	// A span that middleware has put into the request's context counts either way,
	// before the header. Such middleware often trusts the header by itself.
	TrustTraceparent bool
}

// Handler answers the requests of browsers. It keeps nothing between them but
// knows its open streams, for CloseStreams. Any number of processes can serve
// the same front end.
//
// A stream of events needs a ResponseWriter that http.ResponseController can
// flush. Middleware that wraps it has to have an Unwrap method. The read and
// write timeouts of an http.Server don't apply to streams.
type Handler struct {
	cfg     Config
	log     *slog.Logger
	origins map[string]bool

	mu      sync.Mutex
	streams map[*openStream]struct{}
	perKey  map[string]int // how many of the streams have a key
}

// New returns a Handler. It is an error if something is missing in cfg.
func New(cfg Config) (*Handler, error) {
	cfg.Path = strings.TrimRight(cfg.Path, "/")
	switch {
	case cfg.Client == nil:
		return nil, errors.New("bff: Config.Client is missing")
	case cfg.Client.Err() != nil:
		return nil, fmt.Errorf("bff: Config.Client can't be used: %w", cfg.Client.Err())
	case cfg.Login == nil && cfg.LoginWithKey == nil:
		return nil, errors.New("bff: Config.Login is missing")
	case cfg.Login != nil && cfg.LoginWithKey != nil:
		return nil, errors.New("bff: Config.Login and Config.LoginWithKey are both there")
	case cfg.Path != "" && cfg.Path[0] != '/':
		return nil, fmt.Errorf("bff: Config.Path is %q; it has to begin with a slash", cfg.Path)
	}
	if login := cfg.Login; login != nil {
		cfg.LoginWithKey = func(r *http.Request) (*core.Grant, string, error) {
			g, err := login(r)
			return g, "", err
		}
	}
	if cfg.LoginRecheck == 0 {
		cfg.LoginRecheck = 30 * time.Second
	}
	if cfg.MaxStreamsPerLogin == 0 {
		cfg.MaxStreamsPerLogin = 100
	}
	if cfg.MaxStreamAge <= 0 {
		cfg.MaxStreamAge = 10 * time.Minute
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 15 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	origins, err := allowed(cfg.AllowedOrigins)
	if err != nil {
		return nil, err
	}
	return &Handler{cfg: cfg, log: cfg.Logger, origins: origins, streams: map[*openStream]struct{}{}, perKey: map[string]int{}}, nil
}

// Client returns a client that may do what the user who sent the request may. It
// is for the app's own endpoints, for example to create a thread. Without a
// login, the error is core.ErrDenied. The BFF for TypeScript returns undefined
// then.
func (h *Handler) Client(r *http.Request) (*client.Client, error) {
	s, err := h.login(r)
	return s.client, err
}

var errNoLogin = &core.Error{Code: core.CodeDenied, Message: "there is no login"}

func (h *Handler) login(r *http.Request) (session, error) {
	g, key, err := h.cfg.LoginWithKey(r)
	if err != nil {
		return session{}, err
	}
	if g == nil {
		return session{}, errNoLogin
	}
	if err := check(*g); err != nil {
		// The app is wrong here, and not the browser.
		return session{}, fmt.Errorf("bff: Config.Login returned something that is no grant: %w", err)
	}
	// The app may go on using what it returned.
	own := core.Grant{Scope: slices.Clone(g.Scope), Verbs: slices.Clone(g.Verbs)}
	return session{h.cfg.Client.WithGrant(own), own, key}, nil
}

// check refuses what can't be a grant. botcore would too, but its refusal would
// blame the browser.
func check(g core.Grant) error {
	if len(g.Scope) == 0 {
		return errors.New("it has no scope")
	}
	for _, tier := range g.Scope {
		if tier == "" || !utf8.ValidString(tier) {
			return fmt.Errorf("the tier %q is empty or not UTF-8", tier)
		}
	}
	if len(g.Verbs) == 0 {
		return errors.New("it has no verbs")
	}
	for _, v := range g.Verbs {
		if v != core.Read && v != core.Write && v != core.Decide {
			return fmt.Errorf("%q is not a verb", v)
		}
	}
	return nil
}

// refusal is what a browser is told about an error: a status, and the code and
// message in the body.
type refusal struct {
	status        int
	code, message string
}

func (e *refusal) Error() string { return e.message }

func invalid(format string, args ...any) error {
	return &refusal{http.StatusBadRequest, "invalid", fmt.Sprintf(format, args...)}
}

// refuse says what a browser is told about an error, and logs what it isn't
// told.
func (h *Handler) refuse(r *http.Request, err error) *refusal {
	var known *refusal
	if errors.As(err, &known) {
		return known
	}
	if r.Context().Err() != nil {
		// The browser has gone, and nobody reads this.
		return &refusal{http.StatusServiceUnavailable, "unavailable", "the request was given up"}
	}
	code := core.CodeInternal
	var e *core.Error
	if errors.As(err, &e) {
		code = e.Code
	} else if client.IsUnreachable(err) {
		code = core.CodeUnavailable
	}
	if code == core.CodeInternal || code == core.CodeUnavailable {
		h.log.Error("a request of a browser failed", "err", err)
	} else {
		h.log.Info("botcore refused a request of a browser", "err", err)
	}
	return &refusal{statusOf(code), string(code), messageOf(code)}
}

func statusOf(code core.Code) int {
	switch code {
	case core.CodeInvalid:
		return http.StatusBadRequest
	case core.CodeDenied:
		return http.StatusForbidden
	case core.CodeNotFound:
		return http.StatusNotFound
	case core.CodeBusy:
		return http.StatusTooManyRequests
	case core.CodeInternal:
		return http.StatusInternalServerError
	case core.CodeUnavailable:
		return http.StatusServiceUnavailable
	}
	return http.StatusConflict
}

// messageOf is what a browser is told of botcore's error. botcore's own message
// is for the app's developers: it can name the grant of the service token, which
// no browser may learn.
func messageOf(code core.Code) string {
	switch code {
	case core.CodeInvalid:
		return "botcore can't take this request"
	case core.CodeDenied:
		return "this login may not do that"
	case core.CodeNotFound:
		return "there is no such thing, or this login may not see it"
	case core.CodeBusy:
		return "too much is waiting; try again later"
	case core.CodeLimitExceeded:
		return "a limit is reached"
	case core.CodeHasChildren:
		return "the thread has children"
	case core.CodeInternal:
		return "internal error"
	case core.CodeUnavailable:
		return "the service is not available right now; try again later"
	}
	return "this can't be done now"
}

var internalError = &refusal{http.StatusInternalServerError, "internal", messageOf(core.CodeInternal)}

// ServeHTTP answers a request.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.cfg.TrustTraceparent {
		r = traced(r)
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if err := h.serve(w, r); err != nil {
		no := h.refuse(r, err)
		body, _ := json.Marshal(map[string]problem{"error": {Code: no.code, Message: no.message}}) // two strings always work
		reply(w, no.status, body)
	}
}

// traced is the request with the span that its header names in its context, unless
// there is one already.
func traced(r *http.Request) *http.Request {
	parent := r.Header.Values("Traceparent")
	if len(parent) != 1 {
		return r
	}
	return r.WithContext(wire.Named(r.Context(), parent[0]))
}

// serve returns an error if nothing was written yet.
func (h *Handler) serve(w http.ResponseWriter, r *http.Request) error {
	raw, _, err := target(r.URL)
	if err != nil {
		return err
	}
	path, ours := strings.CutPrefix(raw, h.cfg.Path)
	parts, id := strings.Split(path, "/"), ""
	ours = ours && !slices.ContainsFunc(parts, dots)
	if len(parts) == 4 && parts[2] != "" {
		id, parts[2] = parts[2], "{id}"
	}
	to, ok := routes[strings.Join(parts, "/")]
	if !ours || !ok || len(parts) == 4 && id == "" {
		return &refusal{http.StatusNotFound, "not_found", "there is no such path"}
	}
	if r.Method != to.method {
		w.Header().Set("Allow", to.method)
		return &refusal{http.StatusMethodNotAllowed, "not_found", "this path takes " + to.method}
	}
	if to.method == http.MethodPost && h.fromElsewhere(r) {
		return &refusal{http.StatusForbidden, "denied", "the request comes from another site"}
	}
	var s *openStream
	if to.call == nil {
		// Before the login, so that no call of CloseStreams is missed.
		s = h.open()
		defer h.forget(s)
	}
	who, err := h.login(r)
	switch {
	case err == errNoLogin:
		return &refusal{http.StatusUnauthorized, "denied", errNoLogin.Message}
	case r.Context().Err() != nil && err != nil:
		return err // the browser has gone, and refuse knows what to do with that
	case err != nil:
		// Only an error that is itself botcore's kind is meant for the browser. One
		// that wraps such an error is a call of the app's own that failed.
		if e, ok := err.(*core.Error); ok && e != nil && e.Code != core.CodeInternal {
			// The fix is for developers.
			return &refusal{statusOf(e.Code), string(e.Code), (&core.Error{Code: e.Code, Message: e.Message}).Error()}
		}
		h.log.Error("a browser's login failed", "err", err)
		return internalError
	case to.call == nil:
		if !h.name(s, who.key) {
			return &refusal{http.StatusTooManyRequests, "busy", "this login has too many open streams"}
		}
		return h.stream(w, r, who, s)
	}
	if id, err = unescape(id); err != nil {
		return err
	}
	answer, err := to.call(w, r, who.client, id)
	if err != nil {
		return err
	}
	body, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	reply(w, http.StatusOK, body)
	return nil
}

// target is the path and the query as they were sent. A fragment has no place in
// a request, and neither have bytes that aren't ASCII. net/http lets both in, and
// Node's server neither.
func target(u *url.URL) (path, search string, err error) {
	path = u.EscapedPath()
	// EscapedPath doesn't believe a path with odd characters in it, and takes an
	// escaped slash for a real one then.
	if s, err := url.PathUnescape(u.RawPath); err == nil && s == u.Path {
		path = u.RawPath
	}
	if strings.ContainsFunc(path+u.RawQuery, func(r rune) bool { return r >= utf8.RuneSelf }) {
		return "", "", invalid("the path is not percent-encoded text")
	}
	path, _, cut := strings.Cut(path, "#")
	if !cut {
		search, _, _ = strings.Cut(u.RawQuery, "#")
	}
	return path, search, nil
}

// dots reports whether a segment of a path, still encoded, is "." or "..". Some
// servers and proxies resolve those and others don't, so no path has any.
func dots(segment string) bool {
	s := strings.ReplaceAll(strings.ToLower(segment), "%2e", ".")
	return s == "." || s == ".."
}

func reply(w http.ResponseWriter, status int, body []byte) {
	if seconds := retryAfter(status); seconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(seconds))
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

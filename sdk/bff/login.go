package bff

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// loginTimeout is how long the app's login function has for a check of an open
	// stream. With a shorter Config.LoginRecheck it has only that long.
	loginTimeout = 10 * time.Second
	// loginFailures is how many checks in a row may fail before the stream ends.
	loginFailures = 3
)

// session is what a login allows.
type session struct {
	client *client.Client
	grant  core.Grant
	key    string
}

// ending is why the BFF ends a stream that could go on.
type ending int

const (
	// closed says nothing to the browser, which comes back and logs in again.
	closed ending = iota
	// moved is closed for a stream that covers the scope of a grant that now has
	// another one. The browser is told to read its threads again.
	moved
	loggedOut
)

// openStream is a stream, from before its login is known until it is over.
type openStream struct {
	// These are guarded by Handler.mu.
	key     string
	known   bool     // whether key is
	missed  []string // keys that were closed while this one's wasn't known
	counted bool     // whether it is in Handler.perKey

	once sync.Once
	why  ending        // read it after over is closed
	over chan struct{} // closed when the BFF ends the stream
}

func (s *openStream) end(why ending) {
	s.once.Do(func() {
		s.why = why
		close(s.over)
	})
}

func (s *openStream) isOver() bool {
	select {
	case <-s.over:
		return true
	default:
		return false
	}
}

// last is what the browser gets at the end, or nothing. place is its cursor.
func (s *openStream) last(place string) []byte {
	var b []byte
	switch {
	case s.why == loggedOut:
		b, _ = sse("", "end", noLogin) // two strings and a number always work
	case s.why == moved && place != "":
		b, _ = sse(place, "reload", struct{}{})
	}
	return b
}

// noLogin is the end of a stream whose browser has to log in. The status is what
// tells it from other refusals, as it does in an answer.
var noLogin = problem{Code: string(errNoLogin.Code), Message: errNoLogin.Message, Status: http.StatusUnauthorized}

func (h *Handler) open() *openStream {
	s := &openStream{over: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.streams[s] = struct{}{}
	return s
}

// name says whose stream it is. A login that was closed since open can have been
// read before the app ended it. It is false if the login has all the streams that
// it can have.
func (h *Handler) name(s *openStream, key string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if most := h.cfg.MaxStreamsPerLogin; key != "" && most > 0 {
		if h.perKey[key] >= most {
			return false
		}
		h.perKey[key]++
		s.counted = true
	}
	s.key, s.known = key, true
	if slices.Contains(s.missed, key) {
		s.end(closed)
	}
	s.missed = nil
	return true
}

func (h *Handler) forget(s *openStream) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.streams, s)
	if s.counted {
		s.counted = false
		if h.perKey[s.key]--; h.perKey[s.key] == 0 {
			delete(h.perKey, s.key)
		}
	}
}

// CloseStreams closes the open streams of a login at once: those for which
// Config.LoginWithKey returned this key. An app calls it on logout, after it has
// ended the login on its side. Each browser then comes back once, and Login
// decides: without a login it gets a 401 and stops. So the key can also be a
// user's whose other logins go on, and the call also serves to have a new grant
// take effect at once. It doesn't wait for the browsers. An empty key closes
// nothing.
//
// It reaches the streams of this Handler and not those of other processes. There,
// Config.LoginRecheck ends them. To be faster, an app with several processes
// tells them all over its own pub/sub, and each calls CloseStreams.
func (h *Handler) CloseStreams(key string) {
	if key == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.streams {
		if !s.known {
			s.missed = append(s.missed, key)
		} else if s.key == key {
			s.end(closed)
		}
	}
}

// watch asks for the login of an open stream again and again, and ends the
// stream when it isn't the same any more. whole says that the stream covers the
// scope of the grant.
func (h *Handler) watch(ctx context.Context, r *http.Request, was session, s *openStream, whole bool) {
	every := h.cfg.LoginRecheck
	if every < 0 {
		return
	}
	// Streams that began together, such as after a restart, are spread this way.
	next := time.NewTimer(rand.N(every))
	defer next.Stop()
	busy := make(chan struct{}, 1)
	for failed := 0; ; {
		select {
		case <-next.C:
		case <-s.over:
			return
		case <-ctx.Done():
			return
		}
		next.Reset(every)
		now, err := h.loginAgain(ctx, r, busy)
		switch {
		case ctx.Err() != nil:
			return
		case err == errNoLogin:
			s.end(loggedOut)
		case err != nil:
			failed++
			h.log.Warn("the login of an open stream can't be checked", "err", err, "failures", failed)
			if failed == loginFailures {
				s.end(closed)
			}
		case !slices.Equal(now.grant.Scope, was.grant.Scope) && whole:
			s.end(moved)
		case !sameGrant(now.grant, was.grant) || now.key != was.key:
			s.end(closed)
		default:
			failed = 0
		}
	}
}

// loginAgain calls the login function with a copy of the request, for as long as
// it may take. busy holds a value while a call runs: one that takes no notice of
// its context goes on, and there is no second one beside it.
func (h *Handler) loginAgain(ctx context.Context, r *http.Request, busy chan struct{}) (session, error) {
	select {
	case busy <- struct{}{}:
	default:
		return session{}, errors.New("bff: the login function is still busy with an earlier check")
	}
	ctx, cancel := context.WithTimeout(ctx, min(loginTimeout, h.cfg.LoginRecheck))
	defer cancel()
	type answer struct {
		session
		err error
	}
	answers := make(chan answer, 1)
	r = r.Clone(ctx)
	go func() {
		var a answer
		// net/http isn't there to recover, and a panic would end the process.
		defer func() {
			if p := recover(); p != nil {
				a.err = fmt.Errorf("bff: the login function panicked: %v", p)
			}
			<-busy
			answers <- a
		}()
		a.session, a.err = h.login(r)
	}()
	select {
	case a := <-answers:
		return a.session, a.err
	case <-ctx.Done():
		return session{}, fmt.Errorf("bff: the login function took too long: %w", ctx.Err())
	}
}

// sameGrant compares what the grants allow. The order of the verbs doesn't count,
// and neither does one that is there twice.
func sameGrant(a, b core.Grant) bool {
	verbs := func(g core.Grant) []core.Verb { return slices.Compact(slices.Sorted(slices.Values(g.Verbs))) }
	return slices.Equal(a.Scope, b.Scope) && slices.Equal(verbs(a), verbs(b))
}

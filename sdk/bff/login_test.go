package bff_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/bff"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	place     = "id: 1.1\nevent: checkpoint\ndata: {\"live\":true}\n\n"
	loggedOut = "event: end\ndata: {\"code\":\"denied\",\"message\":\"there is no login\",\"status\":401}\n\n"
	reload    = "id: 1.1\nevent: reload\ndata: {}\n\n"
)

// logins is an app's store of logins, which a test changes.
type logins struct {
	mu    sync.Mutex
	say   func(ctx context.Context) (*core.Grant, string, error)
	calls []time.Time
}

func (l *logins) set(say func(ctx context.Context) (*core.Grant, string, error)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.say = say
}

func (l *logins) grant(scope string, verbs ...core.Verb) {
	l.set(func(context.Context) (*core.Grant, string, error) {
		return &core.Grant{Scope: strings.Split(scope, "/"), Verbs: verbs}, "ann", nil
	})
}

func (l *logins) login(r *http.Request) (*core.Grant, string, error) {
	l.mu.Lock()
	say := l.say
	l.calls = append(l.calls, time.Now())
	l.mu.Unlock()
	return say(r.Context())
}

func (l *logins) asked() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

func (l *logins) count() int { return len(l.asked()) }

// opened is a stream that goes on beside the test.
type opened struct {
	w    *httptest.ResponseRecorder
	done chan struct{}
}

func openStream(h http.Handler, path string) *opened {
	o := &opened{httptest.NewRecorder(), make(chan struct{})}
	go func() {
		defer close(o.done)
		h.ServeHTTP(o.w, request("GET", path, ""))
	}()
	return o
}

// ended waits for the end of the stream, and returns how long that took.
func (o *opened) ended() time.Duration {
	start := time.Now()
	<-o.done
	return time.Since(start)
}

// said is what the stream had besides its place. The stand-in for botcore says
// nothing for so long that the client asks it again, and then that comes again.
func (o *opened) said() string { return strings.ReplaceAll(o.w.Body.String(), place, "") }

func (o *opened) goesOn() bool {
	synctest.Wait()
	select {
	case <-o.done:
		return false
	default:
		return true
	}
}

// withLogins runs a test with a clock that isn't a real one, and without
// heartbeats.
func withLogins(t *testing.T, change func(*bff.Config), test func(t *testing.T, l *logins, h *bff.Handler)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		l := &logins{}
		l.grant("acme/eng", core.Read, core.Write)
		b := &botcore{}
		h := newHandler(t, b, func(c *bff.Config) {
			c.Login, c.LoginWithKey, c.Heartbeat = nil, l.login, time.Hour
			if change != nil {
				change(c)
			}
		})
		test(t, l, h)
		time.Sleep(15 * time.Minute) // until every stream and connection is closed
	})
}

func TestStreamEndsAfterLogout(t *testing.T) {
	withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
		s := openStream(h, "/events?thread=t")
		time.Sleep(5 * time.Minute)
		if n := l.count(); !s.goesOn() || n < 10 || n > 12 {
			t.Fatalf("after 5 minutes the login was asked for %d times, and the stream goes on: %t", n, s.goesOn())
		}
		l.set(func(context.Context) (*core.Grant, string, error) { return nil, "", nil })
		if took := s.ended(); took > 30*time.Second {
			t.Errorf("the stream went on for %v", took)
		}
		equal(t, "stream", s.said(), loggedOut)
	})
}

func TestStreamEndsWhenTheGrantChanges(t *testing.T) {
	for name, tc := range map[string]struct {
		path  string
		scope string
		verbs []core.Verb
		ends  bool
		want  string
	}{
		"the same in another order":         {"/events", "acme/eng", []core.Verb{core.Write, core.Read, core.Write}, false, ""},
		"fewer verbs":                       {"/events", "acme/eng", []core.Verb{core.Read}, true, ""},
		"more verbs":                        {"/events", "acme/eng", []core.Verb{core.Read, core.Write, core.Decide}, true, ""},
		"another scope":                     {"/events", "acme/sales", []core.Verb{core.Read, core.Write}, true, reload},
		"a wider scope":                     {"/events", "acme", []core.Verb{core.Read, core.Write}, true, reload},
		"another scope, but its own thread": {"/events?thread=t", "acme/sales", []core.Verb{core.Read, core.Write}, true, ""},
	} {
		t.Run(name, func(t *testing.T) {
			withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
				s := openStream(h, tc.path)
				synctest.Wait()
				l.grant(tc.scope, tc.verbs...)
				if !tc.ends {
					if time.Sleep(5 * time.Minute); !s.goesOn() {
						t.Error("the stream has ended")
					}
					return
				}
				if took := s.ended(); took > 30*time.Second {
					t.Errorf("the stream went on for %v", took)
				}
				equal(t, "stream", s.said(), tc.want)
			})
		})
	}
	withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
		s := openStream(h, "/events")
		synctest.Wait()
		l.set(func(context.Context) (*core.Grant, string, error) {
			return &core.Grant{Scope: core.Scope{"acme", "eng"}, Verbs: []core.Verb{core.Read, core.Write}}, "bob", nil
		})
		if took := s.ended(); took > 30*time.Second {
			t.Errorf("with another key, the stream went on for %v", took)
		}
		equal(t, "stream", s.said(), "")
	})
}

// One failure ends no stream, and three in a row do.
func TestLoginThatFailsForAnOpenStream(t *testing.T) {
	for name, fails := range map[string]func(ctx context.Context) (*core.Grant, string, error){
		"any error":      func(context.Context) (*core.Grant, string, error) { return nil, "", errors.New("the store is down") },
		"botcore's kind": func(context.Context) (*core.Grant, string, error) { return nil, "", core.ErrDenied },
		"no real grant":  func(context.Context) (*core.Grant, string, error) { return &core.Grant{}, "", nil },
		"a panic":        func(context.Context) (*core.Grant, string, error) { panic("no store") },
		"too slow":       func(ctx context.Context) (*core.Grant, string, error) { <-ctx.Done(); return nil, "", ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
				s := openStream(h, "/events")
				// Between two checks.
				time.Sleep(30 * time.Second)
				for l.count() < 3 {
					time.Sleep(time.Second)
				}
				time.Sleep(time.Second)
				for range 3 {
					l.set(fails)
					time.Sleep(60 * time.Second) // two checks
					l.grant("acme/eng", core.Read, core.Write)
					time.Sleep(30 * time.Second)
					if !s.goesOn() {
						t.Fatal("two failures ended the stream")
					}
				}
				l.set(fails)
				if took := s.ended(); took <= 60*time.Second || took > 100*time.Second {
					t.Errorf("the stream went on for %v", took)
				}
				equal(t, "stream", s.said(), "")
			})
		})
	}
}

// A login function that takes no notice of its context is not called again beside
// itself.
func TestLoginThatHangs(t *testing.T) {
	withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
		s := openStream(h, "/events")
		synctest.Wait()
		before, release := l.count(), make(chan struct{})
		l.set(func(context.Context) (*core.Grant, string, error) { <-release; return nil, "", nil })
		if took := s.ended(); took > 100*time.Second {
			t.Errorf("the stream went on for %v", took)
		}
		if n := l.count() - before; n != 1 {
			t.Errorf("%d calls at the same time", n)
		}
		equal(t, "stream", s.said(), "")
		close(release)
	})
}

func TestLoginIsNotCheckedAgain(t *testing.T) {
	withLogins(t, func(c *bff.Config) { c.LoginRecheck = -1 }, func(t *testing.T, l *logins, h *bff.Handler) {
		if took := openStream(h, "/events").ended(); took != 10*time.Minute || l.count() != 1 {
			t.Errorf("the stream lasted %v, and the login was asked for %d times", took, l.count())
		}
	})
}

func TestChecksAreSpread(t *testing.T) {
	withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
		for range 40 {
			openStream(h, "/events")
		}
		synctest.Wait()
		time.Sleep(30 * time.Second)
		seconds := map[time.Duration]int{}
		calls := l.asked()
		for _, at := range calls[40:] {
			seconds[at.Sub(calls[0]).Truncate(time.Second)]++
		}
		if len(seconds) < 10 {
			t.Errorf("the checks came in these seconds: %v", seconds)
		}
	})
}

func TestCloseStreams(t *testing.T) {
	withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
		ann, two := openStream(h, "/events"), openStream(h, "/events?thread=t")
		synctest.Wait()
		say := l.say
		l.set(func(ctx context.Context) (*core.Grant, string, error) { g, _, err := say(ctx); return g, "bob", err })
		bob := openStream(h, "/events")
		synctest.Wait()
		l.set(func(ctx context.Context) (*core.Grant, string, error) { g, _, err := say(ctx); return g, "", err })
		nobody := openStream(h, "/events")
		synctest.Wait()

		h.CloseStreams("")
		h.CloseStreams("an")
		if !ann.goesOn() || !two.goesOn() || !bob.goesOn() || !nobody.goesOn() {
			t.Error("a key that isn't theirs closed a stream")
		}
		h.CloseStreams("ann")
		if ann.ended()+two.ended() != 0 {
			t.Error("the streams went on")
		}
		equal(t, "stream", ann.said(), "")
		if !bob.goesOn() || !nobody.goesOn() {
			t.Error("the streams of others were closed")
		}
	})
}

// One login can't take every connection, and others don't notice.
func TestStreamsOfALogin(t *testing.T) {
	const refused = `{"error":{"code":"busy","message":"this login has too many open streams"}}`
	as := func(l *logins, key string) {
		l.set(func(context.Context) (*core.Grant, string, error) {
			return &core.Grant{Scope: core.Scope{"acme"}, Verbs: []core.Verb{core.Read, core.Write}}, key, nil
		})
	}
	withLogins(t, func(c *bff.Config) { c.MaxStreamsPerLogin = 2 }, func(t *testing.T, l *logins, h *bff.Handler) {
		as(l, "ann")
		one, two := openStream(h, "/events"), openStream(h, "/events")
		synctest.Wait()
		for range 2 { // the refused one isn't counted
			w := send(h, request("GET", "/events", ""))
			want(t, w, 429, refused)
			if got := w.Header().Get("Retry-After"); got == "" {
				t.Error("the refusal has no Retry-After")
			}
		}
		if w := send(h, request("GET", "/threads/t/events", "")); w.Code != 200 {
			t.Errorf("another request of the login: %d %s", w.Code, w.Body)
		}
		as(l, "bob")
		bob := openStream(h, "/events")
		synctest.Wait()
		as(l, "") // nobody knows whose these are
		all := []*opened{one, two, bob, openStream(h, "/events"), openStream(h, "/events"), openStream(h, "/events")}
		synctest.Wait()
		for i, s := range all {
			if !s.goesOn() {
				t.Errorf("stream %d ended: %d %q", i, s.w.Code, s.said())
			}
		}
		// Each that ends makes room for another.
		h.CloseStreams("ann")
		one.ended()
		two.ended()
		as(l, "ann")
		one, two = openStream(h, "/events"), openStream(h, "/events")
		synctest.Wait()
		if !one.goesOn() || !two.goesOn() {
			t.Error("the login got no new streams")
		}
		want(t, send(h, request("GET", "/events", "")), 429, refused)
	})
	for most, open := range map[int]int{0: 100, -1: 150} {
		withLogins(t, func(c *bff.Config) { c.MaxStreamsPerLogin = most }, func(t *testing.T, l *logins, h *bff.Handler) {
			as(l, "ann")
			var all []*opened
			for range open {
				all = append(all, openStream(h, "/events"))
			}
			synctest.Wait()
			for _, s := range all {
				if !s.goesOn() {
					t.Fatalf("with the limit %d, a stream ended: %d %q", most, s.w.Code, s.said())
				}
			}
			if most == 0 {
				want(t, send(h, request("GET", "/events", "")), 429, refused)
			}
		})
	}
}

// The login may have been read just before the app ended it.
func TestCloseStreamsWhileOneOpens(t *testing.T) {
	withLogins(t, nil, func(t *testing.T, l *logins, h *bff.Handler) {
		l.set(func(context.Context) (*core.Grant, string, error) {
			h.CloseStreams("ann")
			return &core.Grant{Scope: core.Scope{"acme"}, Verbs: []core.Verb{core.Read}}, "ann", nil
		})
		s := openStream(h, "/events")
		if took := s.ended(); took != 0 || s.w.Code != 200 || s.w.Body.Len() != 0 {
			t.Errorf("after %v: %d %q", took, s.w.Code, s.w.Body)
		}
	})
}

// stuck is a browser that takes nothing after the first event. Its deadline can
// be moved while a write waits.
type stuck struct {
	*httptest.ResponseRecorder
	moved chan time.Time
}

func (s *stuck) SetWriteDeadline(t time.Time) error { s.moved <- t; return nil }
func (s *stuck) Write(p []byte) (int, error) {
	if s.Body.Len() == 0 {
		return s.ResponseRecorder.Write(p)
	}
	for at := <-s.moved; ; {
		select {
		case at = <-s.moved:
		case <-time.After(time.Until(at)):
			return 0, context.DeadlineExceeded
		}
	}
}

// Nor does someone who takes nothing keep the connection after a logout.
func TestBrowserThatTakesNothingAfterLogout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &botcore{subscribe: func(ctx context.Context, send func(*botcorev1.SubscribeResponse)) error {
			send(live("1.1"))
			send(live("1.2"))
			<-ctx.Done()
			return nil
		}}
		l := &logins{}
		l.grant("acme", core.Read)
		h := newHandler(t, b, func(c *bff.Config) { c.Login, c.LoginWithKey, c.MaxStreamsPerLogin = nil, l.login, 1 })
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(&stuck{httptest.NewRecorder(), make(chan time.Time, 8)}, request("GET", "/events", ""))
		}()
		time.Sleep(time.Minute)
		start := time.Now()
		h.CloseStreams("ann")
		// The login has room for another stream at once.
		synctest.Wait()
		again := openStream(h, "/events")
		synctest.Wait()
		if !again.goesOn() {
			t.Errorf("another stream got %d %q", again.w.Code, again.said())
		}
		<-done
		if took := time.Since(start); took != 15*time.Second {
			t.Errorf("the connection was kept for %v", took)
		}
		h.CloseStreams("ann")
		time.Sleep(5 * time.Minute)
	})
}

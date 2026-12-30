package bff_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/bff"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// botcore is a stand-in that notes each call as a line, and answers with fail if
// that is set.
type botcore struct {
	botcorev1connect.UnimplementedClientServiceHandler
	mu     sync.Mutex
	calls  []string
	grants []string
	fail   error
	// subscribe is what a subscription says. Without it, it is live and stays so.
	subscribe func(ctx context.Context, send func(*botcorev1.SubscribeResponse)) error
	left      chan struct{} // gets a value when a subscription ends
}

func (b *botcore) note(ctx context.Context, format string, args ...any) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, fmt.Sprintf(format, args...))
	info, _ := connect.CallInfoForServerContext(ctx)
	b.grants = append(b.grants, info.RequestHeader().Get("Botcore-Grant"))
	return b.fail
}

func (b *botcore) Submit(ctx context.Context, r *botcorev1.SubmitRequest) (*botcorev1.SubmitResponse, error) {
	var in []string
	for _, m := range r.GetInput() {
		in = append(in, m.GetRole()+": "+m.GetText())
	}
	steer := r.GetMode() == botcorev1.SubmitMode_SUBMIT_MODE_STEER
	err := b.note(ctx, "submit %q %q key=%q steer=%t", r.GetThreadId(), in, r.GetKey(), steer)
	return &botcorev1.SubmitResponse{TurnId: "u", Created: true, Steered: steer}, err
}

func (b *botcore) Answer(ctx context.Context, r *botcorev1.AnswerRequest) (*botcorev1.AnswerResponse, error) {
	err := b.note(ctx, "answer %q %q %q %s", r.GetThreadId(), r.GetTurnId(), r.GetKey(), r.GetAnswer())
	if string(r.GetAnswer()) == `"late"` {
		return &botcorev1.AnswerResponse{Refusal: botcorev1.AnswerRefusal_ANSWER_REFUSAL_EXPIRED}, err
	}
	return &botcorev1.AnswerResponse{Accepted: true}, err
}

func (b *botcore) Cancel(ctx context.Context, r *botcorev1.CancelRequest) (*botcorev1.CancelResponse, error) {
	err := b.note(ctx, "cancel thread=%q tree=%q turn=%q", r.GetThreadId(), r.GetTreeId(), r.GetTurnId())
	return &botcorev1.CancelResponse{}, err
}

func (b *botcore) ListEvents(ctx context.Context, r *botcorev1.ListEventsRequest) (*botcorev1.ListEventsResponse, error) {
	err := b.note(ctx, "events %q after=%d limit=%d", r.GetThreadId(), r.GetAfterSeq(), r.GetLimit())
	return &botcorev1.ListEventsResponse{Events: []*botcorev1.Event{stored(2, "x", ` 1 `)}, LastSeq: 3}, err
}

func (b *botcore) Subscribe(ctx context.Context, r *botcorev1.SubscribeRequest, s botcorev1connect.ClientServiceSubscribeServerStream) error {
	defer func() {
		select {
		case b.left <- struct{}{}:
		default:
		}
	}()
	parts := r.GetSelector().GetAnyOf().GetSelectors()
	if parts == nil {
		parts = []*botcorev1.Selector{r.GetSelector()}
	}
	var sel []string
	for _, p := range parts {
		sel = append(sel, fmt.Sprintf("thread=%q tree=%q under=%q", p.GetThreadId(), p.GetTreeId(), p.GetUnder().GetTiers()))
	}
	if err := b.note(ctx, "subscribe %s cursor=%q beginning=%t", strings.Join(sel, " or "), r.GetCursor(),
		r.GetStart() == botcorev1.SubscribeStart_SUBSCRIBE_START_BEGINNING); err != nil {
		return err
	}
	send := func(m *botcorev1.SubscribeResponse) { _ = s.Send(m) }
	if b.subscribe != nil {
		return b.subscribe(ctx, send)
	}
	send(live("1.1"))
	<-ctx.Done()
	return nil
}

func (b *botcore) noted() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.calls)
}

func stored(seq int64, typ, data string) *botcorev1.Event {
	return &botcorev1.Event{ThreadId: "t", Seq: seq, TurnId: "u", Type: typ, Data: []byte(data), Time: timestamppb.New(time.Unix(0, 0))}
}

func live(cursor string) *botcorev1.SubscribeResponse {
	return &botcorev1.SubscribeResponse{Cursor: cursor, Message: &botcorev1.SubscribeResponse_Checkpoint{Checkpoint: &botcorev1.Checkpoint{Live: true}}}
}

func refusal(code botcorev1.ErrorCode, message string) error {
	e := connect.NewError(connect.CodeFailedPrecondition, message)
	d, err := connectproto.NewErrorDetail(&botcorev1.ErrorDetail{Code: code, Message: message, Fix: "a fix for developers"})
	if err != nil {
		panic(err)
	}
	return e.WithDetail(d)
}

// serving is the handler of a stand-in.
func serving(b botcorev1connect.ClientServiceHandler) http.Handler {
	service, mux := connect.NewServer(), http.NewServeMux()
	botcorev1connect.RegisterClientServiceHandler(service, b)
	connecthttp.Mount(mux, service)
	return mux
}

func newHandler(t testing.TB, b *botcore, change func(*bff.Config)) *bff.Handler {
	t.Helper()
	b.left = make(chan struct{}, 16)
	service := serving(b)
	cfg := bff.Config{
		Client: client.New(client.Config{Handler: service}),
		Path:   "/bc/",
		Login: func(r *http.Request) (*core.Grant, error) {
			if r.Header.Get("Cookie") != "user=1" {
				return nil, nil
			}
			return &core.Grant{Scope: core.Scope{"acme", "u 1"}, Verbs: []core.Verb{core.Read, core.Write}}, nil
		},
		Logger: slog.New(slog.DiscardHandler),
	}
	if change != nil {
		change(&cfg)
	}
	h, err := bff.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// request is one of a user's browser. headers are names and values in turn.
func request(method, path, body string, headers ...string) *http.Request {
	r := httptest.NewRequest(method, "/bc"+path, strings.NewReader(body))
	r.Header.Set("Cookie", "user=1")
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	return r
}

func send(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func want(t *testing.T, w *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if w.Code != status || w.Body.String() != body {
		t.Errorf("%d %s\nwant %d %s", w.Code, w.Body, status, body)
	}
	if got := w.Header(); got.Get("Content-Type") != "application/json" || got.Get("Cache-Control") != "no-store" ||
		got.Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("headers %v", got)
	}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %q\nwant %q", what, got, want)
	}
}

func TestInputGoesToBotcoreUnderTheGrant(t *testing.T) {
	b := &botcore{}
	h := newHandler(t, b, nil)
	want(t, send(h, request("POST", "/threads/t%2F%201/submit", `{"text":"hi","key":"k","mode":"steer","scope":["other"],"role":"system"}`)),
		200, `{"turn":"u","created":true,"steered":true}`)
	want(t, send(h, request("POST", "/threads/t/submit", `{"text":"hé"}`, "Content-Type", "Application/JSON; charset=utf-8")),
		200, `{"turn":"u","created":true,"steered":false}`)
	// An answer goes on as it is.
	want(t, send(h, request("POST", "/threads/t/answer", `{"turn":"u","key":"q","answer": {"b": 1.50, "a": null} }`)), 200, `{"accepted":true}`)
	want(t, send(h, request("POST", "/threads/t/answer", `{"answer":null}`)), 200, `{"accepted":true}`)
	want(t, send(h, request("POST", "/threads/t/answer", `{"answer":"late"}`)), 200, `{"accepted":false,"refusal":"expired"}`)
	want(t, send(h, request("POST", "/threads/t/cancel", `{}`)), 200, `{}`)
	want(t, send(h, request("POST", "/threads/t/cancel", ` {"tree": true} `)), 200, `{}`)
	want(t, send(h, request("POST", "/turns/u/cancel", `{}`)), 200, `{}`)
	want(t, send(h, request("GET", "/threads/t/events?after=1&limit=2147483647", "")), 200,
		`{"events":[{"thread":"t","seq":2,"turn":"u","type":"x","data":1,"time":"1970-01-01T00:00:00.000Z"}],"last_seq":3}`)
	equal(t, "calls", b.noted(), []string{
		`submit "t/ 1" ["user: hi"] key="k" steer=true`,
		`submit "t" ["user: hé"] key="" steer=false`,
		`answer "t" "u" "q" {"b":1.50,"a":null}`,
		`answer "t" "" "" null`,
		`answer "t" "" "" "late"`,
		`cancel thread="t" tree="" turn=""`,
		`cancel thread="" tree="t" turn=""`,
		`cancel thread="" tree="" turn="u"`,
		`events "t" after=1 limit=2147483647`,
	})
	for _, g := range b.grants {
		equal(t, "grant", g, "read,write;acme/u%201")
	}
}

func TestWhatIsWrongWithARequest(t *testing.T) {
	b := &botcore{}
	h := newHandler(t, b, nil)
	for _, tc := range []struct {
		status             int
		code, method, path string
		body               string
		headers            []string
	}{
		{404, "not_found", "GET", "/threads/t", "", nil},
		{404, "not_found", "GET", "/threads//events", "", nil},
		{404, "not_found", "GET", "events", "", nil},
		{404, "not_found", "GET", "/events/", "", nil},
		// Nothing is resolved.
		{404, "not_found", "GET", "/threads/x/../t/events", "", nil},
		{404, "not_found", "GET", "/threads/x/%2E%2e/t/events", "", nil},
		{404, "not_found", "GET", "/threads/../events", "", nil},
		{404, "not_found", "GET", "/threads/%2e/events", "", nil},
		{404, "not_found", "GET", "/./events", "", nil},
		{404, "not_found", "GET", "/nothing", "", []string{"Cookie", ""}},
		{405, "not_found", "GET", "/threads/t/submit", "", nil},
		{405, "not_found", "HEAD", "/events", "", nil},
		{405, "not_found", "POST", "/events", "{}", []string{"Cookie", ""}},
		{401, "denied", "GET", "/events", "", []string{"Cookie", ""}},
		{401, "denied", "POST", "/threads/t/submit", "", []string{"Cookie", "", "Content-Type", "text/plain"}},
		{400, "invalid", "GET", "/threads/%ff/events", "", nil},
		{400, "invalid", "GET", "/threads/t/events?after=-1", "", nil},
		{400, "invalid", "GET", "/threads/t/events?limit=x", "", nil},
		{400, "invalid", "GET", "/events?start=then", "", nil},
		{400, "invalid", "GET", "/events?under=a/%25zz", "", nil},
		// Without what can't be read it would be the whole scope of the grant.
		{400, "invalid", "GET", "/events?thread=%zz", "", nil},
		{400, "invalid", "GET", "/events?thread=%ff", "", nil},
		{400, "invalid", "GET", "/events?thread=t;tree=t", "", nil},
		{415, "invalid", "POST", "/threads/t/submit", `{"text":"x"}`, []string{"Content-Type", "text/plain"}},
		{415, "invalid", "POST", "/threads/t/submit", `text=x`, []string{"Content-Type", "application/x-www-form-urlencoded"}},
		{415, "invalid", "POST", "/turns/u/cancel", "", []string{"Content-Type", ""}},
		{400, "invalid", "POST", "/threads/t/submit", "", nil},
		{400, "invalid", "POST", "/threads/t/submit", `{"text":"x"} {}`, nil},
		{400, "invalid", "POST", "/threads/t/submit", "[]", nil},
		{400, "invalid", "POST", "/threads/t/submit", "null", nil},
		{400, "invalid", "POST", "/threads/t/submit", "{}", nil},
		{400, "invalid", "POST", "/threads/t/submit", `{"Text":"x"}`, nil}, // names are exact
		{400, "invalid", "POST", "/threads/t/submit", `{"text":1}`, nil},
		{400, "invalid", "POST", "/threads/t/submit", `{"text":"x","key":1}`, nil},
		{400, "invalid", "POST", "/threads/t/submit", `{"text":"x","mode":"interrupt"}`, nil},
		{400, "invalid", "POST", "/threads/t/answer", `{"turn":"u","key":"q"}`, nil},
		{400, "invalid", "POST", "/threads/t/submit", `{"text":"\ud83d"}`, nil},
		{400, "invalid", "POST", "/threads/t/submit", "{\"text\":\"\xff\"}", nil},
		{400, "invalid", "POST", "/threads/t/answer", `{"turn":"u","key":"q","answer":{"\udf0d\ud83c":1}}`, nil},
		{400, "invalid", "POST", "/threads/t/cancel", `{"tree":"yes"}`, nil},
		{413, "invalid", "POST", "/threads/t/submit", `{"text":"` + strings.Repeat("x", 1<<20) + `"}`, nil},
	} {
		w := send(h, request(tc.method, tc.path, tc.body, tc.headers...))
		if w.Code != tc.status || !strings.HasPrefix(w.Body.String(), `{"error":{"code":"`+tc.code+`","message":"`) {
			t.Errorf("%s %s %.40s: %d %s; want %d %s", tc.method, tc.path, tc.body, w.Code, w.Body, tc.status, tc.code)
		}
		if allow := w.Header().Get("Allow"); (allow != "") != (tc.status == 405) {
			t.Errorf("%s %s: Allow is %q", tc.method, tc.path, allow)
		}
	}
	// Without the prefix, a path is somebody else's.
	for _, path := range []string{"/events", "/threads/t/events", "/b/events", "/bcevents", "/BC/events"} {
		r := request("GET", "", "")
		r.URL.Path = path
		if w := send(h, r); w.Code != http.StatusNotFound {
			t.Errorf("GET %s: %d %s", path, w.Code, w.Body)
		}
	}
	equal(t, "botcore was asked", b.noted(), []string(nil))
}

// The same table is in the test of the BFF for TypeScript.
func TestPathsAreTakenAsTheyAre(t *testing.T) {
	for _, tc := range []struct {
		path, thread string // no thread is a 404
	}{
		{"/bc/threads/t/events", "t"},
		{"/bc/threads/t/events?x=/../y", "t"},
		{"/bc/threads/x/../t/events", ""},
		{"/bc/threads/./t/events", ""},
		{"/bc/threads/x/%2e%2e/t/events", ""},
		{"/bc/threads/x/%2E./t/events", ""},
		{"/bc/threads/x/.%2E/t/events", ""},
		{"/bc/threads/%2e/events", ""},
		{"/bc/threads/../events", ""},
		{"/bc/./events", ""},
		{"/bc/x/../threads/t/events", ""},
		{"/x/../bc/threads/t/events", ""},
		{"/bc/threads/t/events/..", ""},
		{"/bc/threads/t/events/.", ""},
		// Decoded once, these are ids that look odd.
		{"/bc/threads/%252e%252e/events", "%2e%2e"},
		{"/bc/threads/%252E/events", "%2E"},
		{"/bc/threads/...%2F../events", ".../.."},
		{"/bc/threads/..%2Ft/events", "../t"},
		// A backslash is no slash.
		{"/bc/threads\\t/events", ""},
		{"/bc\\threads/t/events", ""},
		{"/bc/threads/x\\..\\t/events", "x\\..\\t"},
		{"/bc/threads/..\\t/events", "..\\t"},
		{"/bc/threads/%5C..%5Ct/events", "\\..\\t"},
		// Characters that a URL shouldn't have change nothing about an escaped slash.
		{"/bc/threads/a%2Fb\\c/events", "a/b\\c"},
		{"/bc/threads/a%2Fb^/events", "a/b^"},
		// A fragment isn't part of a request.
		{"/bc/threads/a#b/events", ""},
		{"/bc/threads/t/events#x", "t"},
		{"/bc/threads/t/events#?after=x", "t"},
		{"/bc/threads/t/events?limit=0#x?after=x&;", "t"},
		{"/bc/threads//events", ""},
		{"/bc//threads/t/events", ""},
		{"//bc/threads/t/events", ""},
		{"/bc/threads/t//events", ""},
		{"/bc/threads/t/events/", ""},
	} {
		b := &botcore{}
		w := send(newHandler(t, b, nil), func() *http.Request {
			r := request("GET", "", "")
			u, err := url.ParseRequestURI(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			r.URL = u
			return r
		}())
		if tc.thread == "" {
			if w.Code != 404 || len(b.noted()) != 0 {
				t.Errorf("GET %s: %d %s after the calls %q, want 404", tc.path, w.Code, w.Body, b.noted())
			}
			continue
		}
		if w.Code != 200 {
			t.Errorf("GET %s: %d %s", tc.path, w.Code, w.Body)
		}
		equal(t, tc.path, b.noted(), []string{fmt.Sprintf("events %q after=0 limit=0", tc.thread)})
	}
}

// The same table is in the test of the BFF for TypeScript. The host is
// app.example.com:8443, and https://other.example.com is allowed.
func TestPostsOfOtherSites(t *testing.T) {
	const absent = "-"
	for _, tc := range []struct {
		site, origin string
		ok           bool
	}{
		{absent, absent, true}, // no browser, or a page of the same origin in an old one
		{"same-origin", "https://app.example.com:8443", true},
		{"same-origin", "https://behind.a.proxy", true}, // which changed the host
		{"none", absent, true},
		{"cross-site", "https://evil.example", false},
		{"cross-site", absent, false},
		{"cross-site", "https://app.example.com:8443", false},
		{"same-site", "https://www.example.com", false},
		{"same-site", absent, false},
		{"", absent, false},
		{"later", absent, false},
		{"Same-Origin", absent, false},
		{absent, "https://app.example.com:8443", true},
		{absent, "http://APP.example.com:8443", true}, // TLS can end before the BFF
		{absent, "https://app.example.com", false},
		{absent, "https://app.example.com:8443.evil.example", false},
		{absent, "https://evil.example", false},
		{absent, "null", false},
		{absent, "app.example.com:8443", false},
		{absent, "https://", false},
		{"same-site", "https://other.example.com", true},
		{"cross-site", "https://OTHER.example.com", true},
		{absent, "https://other.example.com", true},
		{absent, "http://other.example.com", false},
		{"cross-site", "https://other.example.com:444", false},
	} {
		for _, path := range []string{"/threads/t/submit", "/threads/t/answer", "/threads/t/cancel", "/turns/t/cancel"} {
			b := &botcore{}
			h := newHandler(t, b, func(c *bff.Config) { c.AllowedOrigins = []string{"https://Other.example.com"} })
			r := request("POST", path, `{"text":"x","answer":1}`)
			r.Host = "app.example.com:8443"
			for name, value := range map[string]string{"Sec-Fetch-Site": tc.site, "Origin": tc.origin} {
				if value != absent {
					r.Header.Set(name, value)
				}
			}
			w := send(h, r)
			if tc.ok {
				if w.Code != 200 || len(b.noted()) != 1 {
					t.Errorf("%s from %q, %q: %d %s", path, tc.site, tc.origin, w.Code, w.Body)
				}
				continue
			}
			want(t, w, 403, `{"error":{"code":"denied","message":"the request comes from another site"}}`)
			if calls := b.noted(); len(calls) != 0 {
				t.Errorf("%s from %q, %q: botcore got %q", path, tc.site, tc.origin, calls)
			}
		}
	}

	// The login isn't asked, so nobody learns whether there is one. What only
	// reads can be asked from anywhere, and a browser keeps the answer to itself.
	h := newHandler(t, &botcore{}, nil)
	elsewhere := []string{"Cookie", "", "Sec-Fetch-Site", "cross-site"}
	want(t, send(h, request("POST", "/turns/u/cancel", "{}", elsewhere...)), 403, `{"error":{"code":"denied","message":"the request comes from another site"}}`)
	if w := send(h, request("GET", "/threads/t/events", "", elsewhere[2:]...)); w.Code != 200 {
		t.Errorf("a page: %d %s", w.Code, w.Body)
	}

	login := func(*http.Request) (*core.Grant, error) { return nil, nil }
	for _, origin := range []string{"", "*", "null", "app.example.com", "https://", "https://a/", "https://a/b", "https://*.a", "https://u@a", "https://a:443", "http://a:80", "https://a b"} {
		if _, err := bff.New(bff.Config{Client: client.New(client.Config{Handler: http.NotFoundHandler()}), Login: login, AllowedOrigins: []string{origin}}); err == nil {
			t.Errorf("the origin %q is accepted", origin)
		}
	}
}

// The same table is in the test of the BFF for TypeScript, with the same words.
func TestNumbersAndNulls(t *testing.T) {
	const (
		after = "after is not a whole number from 0 to 9007199254740991"
		limit = "limit is not a whole number from 0 to 2147483647"
	)
	for _, tc := range []struct{ request, message string }{
		{"after=0&limit=0", ""},
		{"after=&limit=", ""},
		{"after=007", ""},
		{"after=9007199254740991", ""},
		{"after=9007199254740992", after},
		{"after=9007199254740993", after},
		{"after=9223372036854775808", after},
		{"after=99999999999999999999999", after},
		{"after=-1", after},
		{"after=%2B1", after},
		{"after=1.0", after},
		{"after=1e3", after},
		{"after=0x10", after},
		{"after=1_000", after},
		{"after=+1", after},     // a space
		{"after=%D9%A1", after}, // a digit, but not one of ours
		{"limit=2147483647", ""},
		{"limit=2147483648", limit},
		{"limit=99999999999999999999999", limit},
		{"limit=-1", limit},
		{"limit=x", limit},

		{`{"text":"x"}`, ""},
		{`{"text":"x","key":"","mode":""}`, ""},
		{`{"text":"x","key":null}`, "key is not a string"},
		{`{"text":"x","key":1}`, "key is not a string"},
		{`{"text":"x","key":["k"]}`, "key is not a string"},
		{`{"text":"x","key":{"k":1}}`, "key is not a string"},
		{`{"text":"x","key":false}`, "key is not a string"},
		{`{"text":"x","mode":null}`, "mode is not a string"},
		{`{"text":"x","mode":0}`, "mode is not a string"},
		{`{"text":null}`, "text is not a string"},
		{`{"text":["x"]}`, "text is not a string"},
		{`{}`, "text is missing or empty"},
		{`{"answer":null,"turn":"u","key":"q"}`, ""},
		{`{"answer":1,"turn":null,"key":"q"}`, "turn is not a string"},
		{`{"answer":1,"turn":"u","key":null}`, "key is not a string"},
		{`{"tree":null}`, "tree is true or false"},
	} {
		b := &botcore{}
		r := request("GET", "/threads/t/events?"+tc.request, "")
		if strings.HasPrefix(tc.request, "{") {
			path := "/threads/t/submit"
			for field, to := range map[string]string{`{"answer"`: "/threads/t/answer", `{"tree"`: "/threads/t/cancel"} {
				if strings.HasPrefix(tc.request, field) {
					path = to
				}
			}
			r = request("POST", path, tc.request)
		}
		w := send(newHandler(t, b, nil), r)
		if tc.message == "" {
			if w.Code != 200 || len(b.noted()) != 1 {
				t.Errorf("%s: %d %s", tc.request, w.Code, w.Body)
			}
			continue
		}
		want(t, w, 400, `{"error":{"code":"invalid","message":"`+tc.message+`"}}`)
		if calls := b.noted(); len(calls) != 0 {
			t.Errorf("%s: botcore got %q", tc.request, calls)
		}
	}
}

// botcore holds a call to the grant, and what it says has a status. So a user
// can't leave the scope, or answer with the verb write alone.
func TestErrorsOfBotcore(t *testing.T) {
	b := &botcore{}
	var log strings.Builder
	h := newHandler(t, b, func(c *bff.Config) { c.Logger = slog.New(slog.NewTextHandler(&log, nil)) })
	// The same table is in the test of the BFF for TypeScript.
	for code, tc := range map[botcorev1.ErrorCode]struct {
		status        int
		code, message string
	}{
		botcorev1.ErrorCode_ERROR_CODE_INVALID:        {400, "invalid", "botcore can't take this request"},
		botcorev1.ErrorCode_ERROR_CODE_DENIED:         {403, "denied", "this login may not do that"},
		botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND:      {404, "not_found", "there is no such thing, or this login may not see it"},
		botcorev1.ErrorCode_ERROR_CODE_HAS_CHILDREN:   {409, "has_children", "the thread has children"},
		botcorev1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED: {409, "limit_exceeded", "a limit is reached"},
		botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST:     {409, "lease_lost", "this can't be done now"},
		botcorev1.ErrorCode_ERROR_CODE_BUSY:           {429, "busy", "too much is waiting; try again later"},
		botcorev1.ErrorCode_ERROR_CODE_INTERNAL:       {500, "internal", "internal error"},
	} {
		// What botcore says is for the log alone.
		b.fail = refusal(code, "the token has the scope acme and "+tc.code)
		body := `{"error":{"code":"` + tc.code + `","message":"` + tc.message + `"}}`
		for _, r := range []*http.Request{
			request("GET", "/events", ""), request("GET", "/threads/t/events", ""), request("POST", "/threads/t/submit", `{"text":"x"}`),
			request("POST", "/threads/t/answer", `{"answer":1}`), request("POST", "/turns/u/cancel", `{}`),
		} {
			log.Reset()
			want(t, send(h, r), tc.status, body)
			if !strings.Contains(log.String(), "the token has the scope acme and "+tc.code) {
				t.Errorf("%s: the log says %q", tc.code, &log)
			}
		}
	}
	log.Reset()
	submit := func() *httptest.ResponseRecorder {
		return send(h, request("POST", "/threads/t/submit", `{"text":"x"}`))
	}
	b.fail = connect.NewError(connect.CodeUnknown, "a secret")
	want(t, submit(), 500, `{"error":{"code":"internal","message":"internal error"}}`)
	b.fail = connect.NewError(connect.CodeUnavailable, "stopping")
	want(t, submit(), 503, `{"error":{"code":"unavailable","message":"the service is not available right now; try again later"}}`)
	b.fail = refusal(botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE, "botcore can't reach its database")
	want(t, submit(), 503, `{"error":{"code":"unavailable","message":"the service is not available right now; try again later"}}`)
	if !strings.Contains(log.String(), "a secret") || !strings.Contains(log.String(), "stopping") {
		t.Errorf("the log says %s", &log)
	}
}

func TestLoginThatFails(t *testing.T) {
	b := &botcore{}
	var fails error
	h := newHandler(t, b, func(c *bff.Config) {
		c.Login = func(*http.Request) (*core.Grant, error) { return &core.Grant{}, fails }
	})
	const internal = `{"error":{"code":"internal","message":"internal error"}}`
	for _, tc := range []struct {
		err    error
		status int
		body   string
	}{
		{&core.Error{Code: core.CodeDenied, Message: "your trial is over", Fix: "for developers"}, 403, `{"error":{"code":"denied","message":"your trial is over"}}`},
		{&core.Error{Code: core.CodeBusy}, 429, `{"error":{"code":"busy","message":"busy"}}`},
		{&core.Error{Code: core.CodeInternal, Message: "secret"}, 500, internal},
		// Whatever another error is, it isn't the browser's business.
		{errors.New("the session store is down"), 500, internal},
		{fmt.Errorf("reading the session: %w", core.ErrDenied), 500, internal},
	} {
		fails = tc.err
		want(t, send(h, request("GET", "/events", "")), tc.status, tc.body)
	}
	for _, wrong := range []core.Grant{
		{}, {Verbs: []core.Verb{core.Read}}, {Scope: core.Scope{"acme"}}, {Scope: core.Scope{"acme", ""}, Verbs: []core.Verb{core.Read}},
		{Scope: core.Scope{"\xff"}, Verbs: []core.Verb{core.Read}}, {Scope: core.Scope{"acme"}, Verbs: []core.Verb{core.Read, "admin"}},
	} {
		var log strings.Builder
		h := newHandler(t, b, func(c *bff.Config) {
			c.Login = func(*http.Request) (*core.Grant, error) { return &wrong, nil }
			c.Logger = slog.New(slog.NewTextHandler(&log, nil))
		})
		want(t, send(h, request("GET", "/events", "")), 500, internal)
		if !strings.Contains(log.String(), "bff: Config.Login returned something that is no grant") {
			t.Errorf("%v: the log says %q", wrong, &log)
		}
		if _, err := h.Client(request("GET", "/", "")); err == nil || errors.Is(err, core.ErrDenied) {
			t.Errorf("Client with %v: %v", wrong, err)
		}
	}
	fails = core.ErrNotFound
	if _, err := h.Client(request("GET", "/", "")); !errors.Is(err, core.ErrNotFound) {
		t.Errorf("Client: %v", err)
	}
	equal(t, "botcore was asked", b.noted(), []string(nil))
}

func TestClientOfTheAppsOwnEndpoints(t *testing.T) {
	b := &botcore{}
	h := newHandler(t, b, nil)
	if _, err := h.Client(request("GET", "/", "", "Cookie", "")); !errors.Is(err, core.ErrDenied) {
		t.Errorf("without a login: %v", err)
	}
	c, err := h.Client(request("GET", "/", ""))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CancelTurn(t.Context(), "u"); err != nil {
		t.Fatal(err)
	}
	equal(t, "grants", b.grants, []string{"read,write;acme/u%201"})
}

func TestNewRefuses(t *testing.T) {
	c := client.New(client.Config{URL: "http://localhost:8080"})
	login := func(*http.Request) (*core.Grant, error) { return nil, nil }
	for _, cfg := range []bff.Config{{Login: login}, {Client: c}, {Client: c, Login: login, Path: "bc"},
		{Client: client.New(client.Config{URL: "localhost:8080"}), Login: login},
		{Client: c, Login: login, LoginWithKey: func(*http.Request) (*core.Grant, string, error) { return nil, "", nil }}} {
		if _, err := bff.New(cfg); err == nil {
			t.Errorf("%+v is accepted", cfg)
		}
	}
}

func TestStream(t *testing.T) {
	b := &botcore{subscribe: func(_ context.Context, send func(*botcorev1.SubscribeResponse)) error {
		send(live("1.1"))
		send(&botcorev1.SubscribeResponse{Message: &botcorev1.SubscribeResponse_EarlyText{
			EarlyText: &botcorev1.EarlyText{ThreadId: "t", TurnId: "u", StepKey: "k", Attempt: 1, Text: "hé"}}})
		send(&botcorev1.SubscribeResponse{Cursor: "1.2", Message: &botcorev1.SubscribeResponse_Event{Event: stored(4, "step.retried", `{"attempt": 2}`)}})
		send(&botcorev1.SubscribeResponse{Cursor: "2.1", Message: &botcorev1.SubscribeResponse_Reload{Reload: &botcorev1.Reload{}}})
		return refusal(botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND, "there is no thread")
	}}
	h := newHandler(t, b, nil)
	w := send(h, request("GET", "/events", ""))
	equal(t, "headers", w.Header(), http.Header{"Content-Type": {"text/event-stream"}, "Cache-Control": {"no-store"}, "X-Accel-Buffering": {"no"}, "X-Content-Type-Options": {"nosniff"}})
	equal(t, "stream", w.Body.String(), "id: 1.1\nevent: checkpoint\ndata: {\"live\":true}\n\n"+
		"event: text\ndata: {\"thread\":\"t\",\"turn\":\"u\",\"step_key\":\"k\",\"attempt\":1,\"offset\":0,\"text\":\"hé\"}\n\n"+
		"id: 1.2\nevent: void\ndata: {\"thread\":\"t\",\"seq\":4,\"turn\":\"u\",\"type\":\"step.retried\",\"data\":{\"attempt\":2},\"time\":\"1970-01-01T00:00:00.000Z\"}\n\n"+
		"id: 2.1\nevent: reload\ndata: {}\n\n"+
		"event: end\ndata: {\"code\":\"not_found\",\"message\":\"there is no such thing, or this login may not see it\",\"status\":404}\n\n")

	// What can go away by itself says so, and when to come back.
	for status, want := range map[int]string{
		503: "event: end\ndata: {\"code\":\"c\",\"message\":\"m\",\"status\":503,\"retry_after\":1}\n\n",
		429: "event: end\ndata: {\"code\":\"c\",\"message\":\"m\",\"status\":429,\"retry_after\":1}\n\n",
		500: "event: end\ndata: {\"code\":\"c\",\"message\":\"m\",\"status\":500}\n\n",
	} {
		equal(t, "the end", string(bff.EndFrame(status, "c", "m")), want)
	}
}

func TestWhatAStreamCovers(t *testing.T) {
	b := &botcore{fail: refusal(botcorev1.ErrorCode_ERROR_CODE_DENIED, "no")}
	h := newHandler(t, b, nil)
	const own = `subscribe thread="" tree="" under=["acme" "u 1"]`
	for _, tc := range []struct{ path, lastID, want string }{
		{"/events", "", own + ` cursor="" beginning=false`},
		{"/events?start=beginning", "", own + ` cursor="" beginning=true`},
		{"/events?start=beginning&cursor=9.9", "", own + ` cursor="9.9" beginning=false`},
		{"/events?cursor=9.9", "9.10", own + ` cursor="9.10" beginning=false`},
		{"/events?under=acme%2F%25C3%25A9%252F", "", `subscribe thread="" tree="" under=["acme" "é/"] cursor="" beginning=false`},
		{"/events?tree=c&under=x&thread=a&thread=b", "", `subscribe thread="a" tree="" under=[] or thread="b" tree="" under=[] or ` +
			`thread="" tree="c" under=[] or thread="" tree="" under=["x"] cursor="" beginning=false`},
	} {
		want(t, send(h, request("GET", tc.path, "", "Last-Event-ID", tc.lastID)), 403, `{"error":{"code":"denied","message":"this login may not do that"}}`)
		calls := b.noted()
		equal(t, tc.path, calls[len(calls)-1], tc.want)
	}
}

// With the defaults, a stream gets a heartbeat after 15 quiet seconds and is
// closed after 10 minutes. The clock is not a real one.
func TestQuietStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &botcore{subscribe: func(ctx context.Context, send func(*botcorev1.SubscribeResponse)) error {
			for {
				send(live("1.1"))
				select {
				case <-time.After(40 * time.Second):
				case <-ctx.Done():
					return nil
				}
			}
		}}
		h := newHandler(t, b, nil)
		start := time.Now()
		w := send(h, request("GET", "/events", ""))
		if took := time.Since(start); took != 10*time.Minute {
			t.Errorf("the stream lasted %v", took)
		}
		const place, ping = "id: 1.1\nevent: checkpoint\ndata: {\"live\":true}\n\n", ": ping\n\n"
		// At the very end, a last place may or may not get through.
		if got, want := w.Body.String(), strings.Repeat(place+ping+ping, 15); got != want && got != want+place {
			t.Errorf("got %q", got)
		}
		<-b.left
		time.Sleep(5 * time.Minute) // until the idle connections are closed
	})
}

// Nobody reads the answer, but the app may count and log the status, and an error
// in the log would be a false alarm.
func TestBrowserThatLeft(t *testing.T) {
	const givenUp = `{"error":{"code":"unavailable","message":"the request was given up"}}`
	for name, tc := range map[string]struct {
		login  bool // whether the browser leaves during the login
		method string
		path   string
		status int
		body   string
	}{
		"during the login":              {true, "GET", "/threads/t/events", 503, givenUp},
		"during a stream's login":       {true, "GET", "/events", 503, givenUp},
		"while botcore is asked":        {false, "GET", "/threads/t/events", 503, givenUp},
		"while its body was on the way": {false, "POST", "/threads/t/cancel", 400, `{"error":{"code":"invalid","message":"the body can't be read"}}`},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, leave := context.WithCancel(t.Context())
			defer leave()
			var log strings.Builder
			h := newHandler(t, &botcore{}, func(c *bff.Config) {
				c.Logger = slog.New(slog.NewTextHandler(&log, nil))
				allow := c.Login
				c.Login = func(r *http.Request) (*core.Grant, error) {
					leave()
					if tc.login {
						return nil, &core.Error{Code: core.CodeUnavailable, Message: "the database was not asked"}
					}
					return allow(r)
				}
			})
			r := request(tc.method, tc.path, "").WithContext(ctx)
			if tc.method == http.MethodPost {
				r.Body = io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))
			}
			want(t, send(h, r), tc.status, tc.body)
			if log.Len() > 0 {
				t.Errorf("the log has %s", &log)
			}
		})
	}
}

// slow is a browser that takes nothing after the first events.
type slow struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (s *slow) SetWriteDeadline(t time.Time) error { s.deadline = t; return nil }
func (s *slow) Write(p []byte) (int, error) {
	if s.Body.Len() == 0 {
		return s.ResponseRecorder.Write(p)
	}
	time.Sleep(time.Until(s.deadline))
	return 0, context.DeadlineExceeded
}

func TestBrowserThatTakesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &botcore{}
		h := newHandler(t, b, func(c *bff.Config) { c.MaxStreamAge = time.Minute })
		start := time.Now()
		w := &slow{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(w, request("GET", "/events", ""))
		if took := time.Since(start); took > 2*time.Minute {
			t.Errorf("the stream lasted %v", took)
		}
		if !w.deadline.IsZero() {
			t.Error("the connection's next answer has the deadline of the stream")
		}
		<-b.left
		time.Sleep(5 * time.Minute)
	})
}

// Over a real connection: the timeouts of the server don't end a stream, and a
// browser that leaves ends its subscription.
func TestStreamOverHTTP(t *testing.T) {
	more := make(chan struct{})
	b := &botcore{subscribe: func(ctx context.Context, send func(*botcorev1.SubscribeResponse)) error {
		send(live("1.1"))
		select {
		case <-more:
		case <-ctx.Done():
		}
		send(live("1.2"))
		<-ctx.Done()
		return nil
	}}
	srv := httptest.NewUnstartedServer(newHandler(t, b, nil))
	srv.Config.ReadTimeout, srv.Config.WriteTimeout = time.Second, time.Second
	srv.Start()
	defer srv.Close()
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/bc/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Cookie", "user=1")
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body := bufio.NewReader(res.Body)
	read := func(cursor string) {
		t.Helper()
		want := "id: " + cursor + "\nevent: checkpoint\ndata: {\"live\":true}\n\n"
		got := make([]byte, len(want))
		if _, err := io.ReadFull(body, got); err != nil || string(got) != want {
			t.Fatalf("got %q, %v", got, err)
		}
	}
	read("1.1")
	time.Sleep(1500 * time.Millisecond) // longer than the timeouts
	close(more)
	read("1.2")
	leave()
	select {
	case <-b.left:
	case <-time.After(10 * time.Second):
		t.Error("the subscription goes on without its browser")
	}
}

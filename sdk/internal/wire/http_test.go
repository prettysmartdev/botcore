package wire_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

// raw serves what a test writes, and returns its URL.
func raw(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

func framed(flags byte, data []byte) []byte {
	return append(binary.BigEndian.AppendUint32([]byte{flags}, uint32(len(data))), data...)
}

// A URL that CheckURL lets through is used as it is written: a proxy can tell an
// escaped slash from another one.
func TestPathsOfTheURL(t *testing.T) {
	var got string
	at := raw(t, func(w http.ResponseWriter, r *http.Request) {
		got = r.RequestURI
		http.NotFound(w, r)
	})
	for path, want := range map[string]string{
		"": "", "/": "", "//": "", "/a": "/a", "/a/": "/a", "/a//": "/a", "/a/b": "/a/b", "/a//b": "/a//b", "/a%2Fb": "/a%2Fb", "/a%2F": "/a%2F", "/a%2f/": "/a%2f",
		"/%7e": "/%7e", "/a%20b": "/a%20b", "/a;b=c": "/a;b=c", "/a%3Bb": "/a%3Bb",
	} {
		c := wire.New(wire.Options{URL: at + path})
		if _, err := c.GetBot(t.Context(), "b", 0); err == nil {
			t.Fatal("a server without botcore answered")
		}
		if want += "/botcore.v1.ClientService/GetBot"; got != want {
			t.Errorf("with the path %q the call went to %s, want %s", path, got, want)
		}
		if err := c.Work(t.Context(), wire.Hello{}, wire.Notices{}); err == nil {
			t.Fatal("a server without botcore has a stream")
		}
		if want := strings.TrimSuffix(want, "ClientService/GetBot") + "RuntimeService/Work"; got != want {
			t.Errorf("with the path %q the stream went to %s, want %s", path, got, want)
		}
	}
	// A user in the URL is no login at botcore. The token is.
	var auth string
	at = raw(t, func(w http.ResponseWriter, r *http.Request) { auth = r.Header.Get("Authorization"); http.NotFound(w, r) })
	_, _ = wire.New(wire.Options{URL: strings.Replace(at, "//", "//user:pass@", 1), Token: "secret"}).GetBot(t.Context(), "b", 0)
	if auth != "Bearer secret" {
		t.Errorf("with a user in the URL the call has %q", auth)
	}
}

// botcore's limits are its own, and can be raised. The SDK takes what it is sent.
func TestLargeAnswers(t *testing.T) {
	big := []byte(`"` + strings.Repeat("x", 6<<20) + `"`)
	s := wiretest.New(t, wiretest.Hooks{})
	s.SetEvents([]core.Event{{Thread: "th", Seq: 1, Type: "big", Data: big}})
	events, _, err := dial(s).ListEvents(t.Context(), "th", 0, 0)
	if err != nil || len(events) != 1 || len(events[0].Data) != len(big) {
		t.Errorf("a call: %d events, %v", len(events), err)
	}
	m, err := proto.Marshal(&botcorev1.SubscribeResponse{Cursor: "1.1", Message: &botcorev1.SubscribeResponse_Event{
		Event: &botcorev1.Event{ThreadId: "th", Seq: 1, Type: "big", Data: big}}})
	if err != nil {
		t.Fatal(err)
	}
	c := wire.New(wire.Options{URL: raw(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/connect+proto")
		_, _ = w.Write(framed(0, m))
	})})
	got := 0
	if err := c.Subscribe(t.Context(), wire.Subscribe{}, func(u wire.Update) bool { got = len(u.Event.Data); return false }); err != nil || got != len(big) {
		t.Errorf("a stream: %d bytes, %v", got, err)
	}
}

// An answer that can't be botcore's, or of which a part is missing, says that
// botcore can't be reached if that can go away by itself, and what is wrong if not.
func TestAnswersOfOthers(t *testing.T) {
	page := func(status int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "<html>", status) }
	}
	cut := func(contentType, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", contentType)
			_, _ = io.WriteString(w, body)
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
	}
	whole := func(contentType, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", contentType)
			_, _ = io.WriteString(w, body)
		}
	}
	const stream = "application/connect+proto"
	for name, tc := range map[string]struct {
		h           http.HandlerFunc
		call, watch bool // whether each says that botcore can't be reached
		text        string
	}{
		"a proxy that finds nobody":      {page(502), true, true, "502"},
		"a proxy that is overloaded":     {page(503), true, true, "503"},
		"a proxy that waited too long":   {page(504), true, true, "504"},
		"a proxy with a limit":           {page(429), true, true, "429"},
		"another server":                 {page(404), false, false, "404"},
		"a server that fails":            {page(500), false, false, "500"},
		"a web page":                     {whole("text/html", "<html>"), false, false, "text/html"},
		"no answer":                      {func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, true, true, "EOF"},
		"a cut answer":                   {cut("application/proto", "\x0a"), true, false, ""},
		"a cut stream":                   {cut(stream, ""), false, true, ""},
		"a stream cut in a head":         {cut(stream, "\x00\x00"), false, true, ""},
		"a stream cut in a message":      {cut(stream, "\x00\x00\x00\x00\x05\x0a"), false, true, ""},
		"a stream that ends without end": {whole(stream, ""), false, true, ""},
		"a short head":                   {whole(stream, "\x00\x00"), false, true, ""},
		"a short message":                {whole(stream, "\x00\x00\x00\x00\x05\x0a"), false, true, ""},
		"an error for a stream": {whole(stream, string(framed(2, []byte(`{"error":{"code":"unknown","message":"unexpected EOF"}}`)))),
			false, false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			c := wire.New(wire.Options{URL: raw(t, tc.h)})
			// This one isn't repeated.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			_, call := c.CreateThread(ctx, wire.NewThread{Runtime: "rt"})
			watch := c.Work(ctx, wire.Hello{}, wire.Notices{Opened: func() {}})
			for kind, got := range map[string]struct {
				err         error
				unreachable bool
			}{"call": {call, tc.call}, "stream": {watch, tc.watch}} {
				if wire.IsTransport(got.err) != got.unreachable || !got.unreachable && !errors.Is(got.err, core.ErrInternal) || !strings.Contains(got.err.Error(), tc.text) {
					t.Errorf("%s: got %T %v; want it unreachable: %v", kind, got.err, got.err, got.unreachable)
				}
			}
		})
	}
}

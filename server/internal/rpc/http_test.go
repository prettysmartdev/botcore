package rpc_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

// The tests in this file say what a caller gets over HTTP, whatever library
// answers it. They use none of the generated code to call.

// framed is a message on a stream: a byte of flags, the length and the data.
func framed(flags byte, data string) string {
	return string(binary.BigEndian.AppendUint32([]byte{flags}, uint32(len(data)))) + data
}

// lastOf returns the last message of a stream, which says how it ended.
func lastOf(t *testing.T, stream string) string {
	t.Helper()
	for {
		if len(stream) < 5 {
			t.Fatalf("the stream has no end: %q", stream)
		}
		size := 5 + int(binary.BigEndian.Uint32([]byte(stream[1:5])))
		if len(stream) < size {
			t.Fatalf("a message is cut off: %q", stream)
		}
		if stream[0]&2 != 0 {
			return stream[5:size]
		}
		stream = stream[size:]
	}
}

// What botcore doesn't have is 404 in every protocol, and only for a caller with a
// token. An SDK tells by it that it talks to something else, or to an older botcore.
func TestUnknownProcedures(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	for _, path := range []string{"/botcore.v1.ClientService/Nope", "/botcore.v1.RuntimeService/Nope", "/botcore.v1.ClientService/", "/botcore.v1.ClientService/CreateThread/"} {
		for _, contentType := range []string{"application/json", "application/proto", "application/connect+json", "application/grpc", "application/grpc-web+proto", "text/plain"} {
			if status, answer := s.post(t, token, path, contentType, strings.NewReader("{}"), 2); status != http.StatusNotFound || answer != "404 page not found\n" {
				t.Errorf("%s as %s: %d %q", path, contentType, status, answer)
			}
		}
		if status, answer := s.post(t, "wrong", path, "application/json", strings.NewReader("{}"), 2); status != http.StatusUnauthorized {
			t.Errorf("%s with a wrong token: %d %q", path, status, answer)
		}
	}
	if status, answer := s.post(t, token, "/botcore.v1.OtherService/Nope", "application/json", strings.NewReader("{}"), 2); status != http.StatusNotFound {
		t.Errorf("an unknown service: %d %q", status, answer)
	}
}

// A procedure takes a POST and nothing else, also not a WebSocket.
func TestOnlyPOST(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	websocket := http.Header{"Connection": {"keep-alive, Upgrade"}, "Upgrade": {"websocket"},
		"Sec-Websocket-Version": {"13"}, "Sec-Websocket-Key": {"dGhlIHNhbXBsZSBub25jZQ=="}}
	for _, path := range []string{botcorev1connect.ClientServiceCreateThreadProcedure, botcorev1connect.ClientServiceSubscribeProcedure, botcorev1connect.RuntimeServiceWorkProcedure} {
		for name, header := range map[string]http.Header{"a GET": {}, "a WebSocket": websocket} {
			for bearer, want := range map[string]int{token: http.StatusMethodNotAllowed, "wrong": http.StatusUnauthorized} {
				req, err := http.NewRequestWithContext(t.Context(), "GET", s.url+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header = header.Clone()
				req.Header.Set("Authorization", "Bearer "+bearer)
				req.Header.Set("Botcore-Protocol-Version", command.ProtocolVersion)
				res, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				_ = res.Body.Close()
				if res.StatusCode != want || want == http.StatusMethodNotAllowed && res.Header.Get("Allow") != "POST" {
					t.Errorf("%s for %s: %d %v, want %d", name, path, res.StatusCode, res.Header, want)
				}
			}
		}
	}
}

// Only botcore's own limit counts. A library's would refuse what the configuration
// allows, with an error that has no code.
func TestNoLimitButOurs(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	lease := `{"threadId":"00000000-0000-0000-0000-000000000000","epoch":"1","runnerId":"r"}`
	repeats := 6 << 20 / len(lease)
	beat := `{"runnerId":"r","leases":[` + strings.Repeat(lease+",", repeats) + lease + `]}`
	status, answer := s.post(t, token, botcorev1connect.RuntimeServiceHeartbeatProcedure, "application/json", strings.NewReader(beat), int64(len(beat)))
	if status != http.StatusOK {
		t.Errorf("a call of %d bytes: %d %.200s", len(beat), status, answer)
	}
	var heartbeat struct{ Leases []json.RawMessage }
	if err := json.Unmarshal([]byte(answer), &heartbeat); err != nil || len(heartbeat.Leases) != repeats+1 {
		t.Errorf("heartbeat returned %d lease states, want %d: %v", len(heartbeat.Leases), repeats+1, err)
	}
	// Spaces count as bytes and nothing else, so this is refused for what it lacks.
	hello := framed(0, `{"runnerId":"r","maxTurns":1`+strings.Repeat(" ", 6<<20)+`}`)
	_, answer = s.post(t, token, botcorev1connect.RuntimeServiceWorkProcedure, "application/connect+json", strings.NewReader(hello), int64(len(hello)))
	if end := lastOf(t, answer); !strings.Contains(end, `"invalid_argument"`) || strings.Contains(end, "larger") {
		t.Errorf("a stream that begins with %d bytes: %.300s", len(hello), end)
	}
}

// An error that isn't one of botcore's own keeps its status and its text, which is
// all that a developer has to find the mistake.
func TestErrorsOfTheProtocol(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	const good = `{"scope":["acme"],"runtime":"r"}`
	for name, tc := range map[string]struct {
		body    string
		header  []string
		status  int
		code    string
		message string
	}{
		"malformed":               {`{"scope":`, nil, 400, "invalid_argument", "unmarshal message: "},
		"not gzip":                {good, []string{"Content-Encoding", "gzip"}, 400, "invalid_argument", "gzip: invalid header"},
		"an unknown compression":  {good, []string{"Content-Encoding", "br"}, 501, "unimplemented", `unknown compression "br": supported encodings are gzip`},
		"another protocol":        {good, []string{"Connect-Protocol-Version", "2"}, 400, "invalid_argument", `Connect-Protocol-Version must be "1": got "2"`},
		"a timeout without sense": {good, []string{"Connect-Timeout-Ms", "soon"}, 400, "invalid_argument", "parse timeout: "},
		"no time left":            {good, []string{"Connect-Timeout-Ms", "0"}, 504, "deadline_exceeded", "context deadline exceeded"},
	} {
		status, answer := s.post(t, token, botcorev1connect.ClientServiceCreateThreadProcedure, "application/json", strings.NewReader(tc.body), int64(len(tc.body)), tc.header...)
		var got struct{ Code, Message string }
		if err := json.Unmarshal([]byte(answer), &got); err != nil || status != tc.status || got.Code != tc.code || !strings.Contains(got.Message, tc.message) {
			t.Errorf("%s: %d %s; want %d, %s and %q", name, status, answer, tc.status, tc.code, tc.message)
		}
	}
}

// Whoever has no token that counts is told which kind to send, as HTTP wants. That
// holds before a call, and for a stream whose token is revoked while it lasts.
func TestWhichTokenToSend(t *testing.T) {
	db := dbtest.Open(t)
	cfg, _, err := config.Resolve(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	cfg.DatabaseURL = db.URL
	log := slog.New(slog.DiscardHandler)
	app, err := command.NewApp(db.Store, cfg, command.AppOptions{Logger: log, TokenTTL: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	url := serveApp(t, app)
	tokens, err := command.OpenTokens(t.Context(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	defer tokens.Close()
	stored, admin, cerr := tokens.Create(t.Context(), command.Local(), command.NewToken{Kind: "admin"})
	if cerr != nil {
		t.Fatal(cerr)
	}
	send := func(bearer, procedure, contentType, body string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", url+procedure, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Authorization", "Bearer "+bearer)
		req.Header.Set("Botcore-Protocol-Version", command.ProtocolVersion)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = res.Body.Close() })
		return res
	}
	if res := send("wrong", botcorev1connect.ClientServiceCreateThreadProcedure, "application/json", "{}"); res.StatusCode != http.StatusUnauthorized || res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Errorf("a call with a wrong token: %d %v", res.StatusCode, res.Header)
	}

	res := send(admin, botcorev1connect.ClientServiceSubscribeProcedure, "application/connect+json", framed(0, `{"selector":{"under":{"tiers":["acme"]}}}`))
	first := make([]byte, 5)
	if _, err := io.ReadFull(res.Body, first); err != nil || first[0] != 0 {
		t.Fatalf("the stream didn't begin: %q, %v", first, err)
	}
	if _, e := tokens.Revoke(t.Context(), command.Local(), stored.ID); e != nil {
		t.Fatal(e)
	}
	rest, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	var end struct {
		Error    struct{ Code, Message string }
		Metadata http.Header
	}
	last := lastOf(t, string(bytes.Join([][]byte{first, rest}, nil)))
	if err := json.Unmarshal([]byte(last), &end); err != nil {
		t.Fatal(err)
	}
	if end.Error.Code != "unauthenticated" || end.Error.Message != "the token was revoked" || end.Metadata.Get("WWW-Authenticate") != "Bearer" {
		t.Errorf("a stream whose token was revoked ended with %s", last)
	}
}

// The doctor calls the URL as it is written, also below a path with an escaped slash.
func TestProbeUsesTheWholeURL(t *testing.T) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.RequestURI)
		http.NotFound(w, r)
	}))
	defer srv.Close()
	for path, want := range map[string]string{"": "", "/": "", "/a%2Fb//": "/a%2Fb"} {
		got = nil
		if p := rpc.Probe(t.Context(), srv.URL+path, token); p.Other == nil {
			t.Fatal("a server without botcore passes for one")
		}
		if want += botcorev1connect.ClientServiceListEventsProcedure; len(got) != 1 || got[0] != want {
			t.Errorf("with the path %q it called %q, want %s", path, got, want)
		}
	}
}

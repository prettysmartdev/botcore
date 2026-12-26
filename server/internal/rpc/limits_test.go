package rpc_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

// post sends a request as it is, with a body of which the size may be unknown.
func (s *server) post(t *testing.T, bearer, procedure, contentType string, body io.Reader, size int64, header ...string) (status int, answer string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", s.url+procedure, body)
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := body.(io.Closer); ok {
		// Go's client waits for a read of the body, also when the time is over.
		defer context.AfterFunc(ctx, func() { _ = c.Close() })()
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("Botcore-Protocol-Version", command.ProtocolVersion)
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	res, err := s.http.Do(req)
	if err != nil {
		t.Fatalf("no answer: %v", err)
	}
	defer res.Body.Close()
	out, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("no whole answer: %v", err)
	}
	return res.StatusCode, string(out)
}

// never is a body that doesn't come.
func never(t *testing.T) io.ReadCloser {
	r, w := io.Pipe()
	t.Cleanup(func() { _ = w.Close() })
	return r
}

// A request that is refused for its headers is refused before its body comes.
func TestHeadersAreCheckedFirst(t *testing.T) {
	s := newServer(t, config.Config{Limits: config.Limits{Request: 10000}}, command.AppOptions{})
	for _, procedure := range []string{botcorev1connect.ClientServiceCreateThreadProcedure, botcorev1connect.RuntimeServiceCommitStepProcedure} {
		if status, answer := s.post(t, "wrong", procedure, "application/json", never(t), 300<<10); status != http.StatusUnauthorized {
			t.Errorf("%s with a wrong token: %d %s", procedure, status, answer)
		}
		if status, answer := s.post(t, token, procedure, "application/json", never(t), 300<<10); status != http.StatusBadRequest || !strings.Contains(answer, "more than 10000 bytes") {
			t.Errorf("%s with a big body: %d %s", procedure, status, answer)
		}
	}
	for _, procedure := range []string{botcorev1connect.ClientServiceSubscribeProcedure, botcorev1connect.RuntimeServiceWorkProcedure} {
		if _, answer := s.post(t, "wrong", procedure, "application/connect+json", never(t), 300<<10); !strings.Contains(answer, `"unauthenticated"`) {
			t.Errorf("%s with a wrong token: %s", procedure, answer)
		}
	}
}

// A handler that doesn't want a body, here for its type, answers without it too.
func TestAnswerWithoutTheBody(t *testing.T) {
	s := newServer(t, config.Config{Limits: config.Limits{Request: 1 << 20}}, command.AppOptions{})
	if status, answer := s.post(t, token, botcorev1connect.ClientServiceCreateThreadProcedure, "text/plain", never(t), 300<<10); status != http.StatusUnsupportedMediaType {
		t.Errorf("%d %s", status, answer)
	}
}

// However a request is sent, no more than the limit is read or unpacked.
func TestRequestLimit(t *testing.T) {
	s := newServer(t, config.Config{Limits: config.Limits{Request: 10000}}, command.AppOptions{})
	create := func(runtime string, o ...connect.ClientOption) error {
		o = append(o, with(http.Header{"Authorization": {"Bearer " + token}}))
		_, err := botcorev1connect.NewClientServiceClient(http.DefaultClient, s.url, o...).CreateThread(t.Context(),
			connect.NewRequest(&botcorev1.CreateThreadRequest{Scope: []string{"a"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: runtime}}))
		return err
	}
	big := strings.Repeat("x", 10001)
	for name, o := range map[string]connect.ClientOption{"connect": connect.WithClientOptions(), "gzip": connect.WithSendGzip(),
		"grpc-web": connect.WithGRPCWeb(), "grpc-web and gzip": connect.WithClientOptions(connect.WithGRPCWeb(), connect.WithSendGzip())} {
		if err := create("fits", o); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		err := create(big, o)
		if err == nil || errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_INVALID || !strings.Contains(err.Error(), "more than 10000 bytes") {
			t.Errorf("%s with a big body: %v", name, err)
		}
	}
	// One whose size nobody has announced, and one that packs a lot.
	json := `{"runtime":"` + big + `"}`
	if status, answer := s.post(t, token, botcorev1connect.ClientServiceCreateThreadProcedure, "application/json",
		strings.NewReader(json), -1); status != http.StatusBadRequest || !strings.Contains(answer, "more than 10000 bytes") {
		t.Errorf("a body without a size: %d %s", status, answer)
	}
	var packed bytes.Buffer
	gz := gzip.NewWriter(&packed)
	_, _ = gz.Write(make([]byte, 5<<20))
	_ = gz.Close()
	if status, answer := s.post(t, token, botcorev1connect.ClientServiceCreateThreadProcedure, "application/json",
		&packed, int64(packed.Len()), "Content-Encoding", "gzip"); status != http.StatusBadRequest || !strings.Contains(answer, "more than 10000 bytes") {
		t.Errorf("a packed body: %d %s", status, answer)
	}
}

// A caller that sends far too much gets the answer, also if it only reads it
// after it has sent everything. A reset would look like a botcore that can't be
// reached, and the caller would send it all again.
func TestRefusalIsReadAfterTheBody(t *testing.T) {
	s := newServer(t, config.Config{Limits: config.Limits{Request: 10000}}, command.AppOptions{})
	create, work := botcorev1connect.ClientServiceCreateThreadProcedure, botcorev1connect.RuntimeServiceWorkProcedure
	const size = 20 << 20
	part := bytes.Repeat([]byte("x"), 64<<10)
	noise := make([]byte, size) // which gzip can't make smaller
	_, _ = rand.NewChaCha8([32]byte{}).Read(noise)
	var packed bytes.Buffer
	gz := gzip.NewWriter(&packed)
	_, _ = gz.Write(noise)
	_ = gz.Close()
	stream := append([]byte{0, 0x01, 0x40, 0, 0}, make([]byte, size)...) // one message
	for name, tc := range map[string]struct {
		procedure, bearer, header string
		body                      []byte
		want                      string
	}{
		"a call":                 {create, token, "Content-Type: application/json", bytes.Repeat(part, size/len(part)), "more than 10000 bytes"},
		"a packed call":          {create, token, "Content-Type: application/json\r\nContent-Encoding: gzip", packed.Bytes(), "more than 10000 bytes"},
		"a stream":               {work, token, "Content-Type: application/connect+proto", stream, "more than 10000 bytes"},
		"a call without a token": {create, "wrong", "Content-Type: application/json", bytes.Repeat(part, size/len(part)), "unauthenticated"},
	} {
		for _, sized := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, sized %v", name, sized), func(t *testing.T) {
				conn := s.dial(t)
				length := "Transfer-Encoding: chunked"
				if sized {
					length = fmt.Sprintf("Content-Length: %d", len(tc.body))
				}
				_, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: botcore\r\nAuthorization: Bearer %s\r\nBotcore-Protocol-Version: %s\r\n%s\r\n%s\r\n\r\n",
					tc.procedure, tc.bearer, command.ProtocolVersion, tc.header, length)
				if err != nil {
					t.Fatal(err)
				}
				if sized {
					_, err = conn.Write(tc.body)
				} else {
					_, err = fmt.Fprintf(conn, "%x\r\n%s\r\n0\r\n\r\n", len(tc.body), tc.body)
				}
				if err != nil {
					t.Fatalf("sending the body: %v", err)
				}
				if got := whole(t, conn); !strings.Contains(got, tc.want) {
					t.Errorf("got %q, want %q in it", got, tc.want)
				}
			})
		}
	}
	t.Run("HTTP/2", func(t *testing.T) {
		two := &http.Transport{Protocols: new(http.Protocols)}
		two.Protocols.SetUnencryptedHTTP2(true)
		defer two.CloseIdleConnections()
		s := *s
		s.http = &http.Client{Transport: two}
		for _, length := range []int64{size, -1} {
			if status, got := s.post(t, token, create, "application/json", bytes.NewReader(noise), length); status != http.StatusBadRequest || !strings.Contains(got, "more than 10000 bytes") {
				t.Errorf("length %d: %d %s", length, status, got)
			}
		}
	})
}

// A caller that never stops sending gets the answer while it sends, and is cut
// off after a while.
func TestRefusalHasAnEnd(t *testing.T) {
	s := newServer(t, config.Config{Limits: config.Limits{Request: 10000}}, command.AppOptions{})
	for _, length := range []string{"Content-Length: 1000000000000", "Transfer-Encoding: chunked"} {
		conn := s.dial(t)
		if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: botcore\r\nAuthorization: Bearer %s\r\nBotcore-Protocol-Version: %s\r\nContent-Type: application/json\r\n%s\r\n\r\n",
			botcorev1connect.ClientServiceCreateThreadProcedure, token, command.ProtocolVersion, length); err != nil {
			t.Fatal(err)
		}
		cut := make(chan error, 1)
		go func() {
			part := []byte("10000\r\n" + strings.Repeat("x", 64<<10) + "\r\n")
			for {
				if _, err := conn.Write(part); err != nil {
					cut <- err
					return
				}
			}
		}()
		if got := whole(t, conn); !strings.Contains(got, "more than 10000 bytes") {
			t.Errorf("%s: got %q", length, got)
		}
		if err := <-cut; errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("%s: it could send for a minute", length)
		}
	}
}

// dial opens a plain connection to the server, for a minute.
func (s *server) dial(t *testing.T) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(s.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(time.Minute))
	return conn
}

// whole reads an answer to its end.
func whole(t *testing.T, conn net.Conn) string {
	t.Helper()
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no answer: %v", err)
	}
	defer res.Body.Close()
	out, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("no whole answer: %v", err)
	}
	return string(out)
}

// The limits on fields hold for calls and for streams.
func TestFieldLimitsOverTheWire(t *testing.T) {
	s := newServer(t, config.Config{Limits: config.Limits{Tiers: 2, Event: 10}}, command.AppOptions{})
	refused := func(err error, field string) {
		t.Helper()
		if err == nil || errorCode(t, err) != botcorev1.ErrorCode_ERROR_CODE_INVALID || !strings.Contains(err.Error(), field) {
			t.Errorf("got %v; want an invalid error about %s", err, field)
		}
	}
	_, err := s.client.CreateThread(t.Context(), connect.NewRequest(&botcorev1.CreateThreadRequest{Scope: []string{"a", "b", "c"}}))
	refused(err, "scope")
	_, err = s.runtime.CommitStep(t.Context(), connect.NewRequest(&botcorev1.CommitStepRequest{Events: []*botcorev1.NewEvent{{Data: make([]byte, 11)}}}))
	refused(err, "events[0].data")
	_, failure := s.subscribe(t.Context(), t, &botcorev1.SubscribeRequest{Selector: under("a", "b", "c")})
	refused(failure(), "selector.under.tiers")
}

// A caller that doesn't finish its request is let go. A stream lasts longer
// than a request may take to send.
func TestRequestTime(t *testing.T) {
	two := &http.Transport{Protocols: new(http.Protocols)}
	two.Protocols.SetUnencryptedHTTP2(true)
	defer two.CloseIdleConnections()
	for name, hc := range map[string]*http.Client{"HTTP/1.1": http.DefaultClient, "HTTP/2": {Transport: two}} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, config.Config{Limits: config.Limits{RequestTime: time.Second}}, command.AppOptions{})
			s.http = hc
			s.client = botcorev1connect.NewClientServiceClient(hc, s.url, with(http.Header{"Authorization": {"Bearer " + token}}))
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			in, _ := s.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: under("acme")})
			for !next(t, in).GetCheckpoint().GetLive() {
			}
			began := time.Now()
			create := botcorev1connect.ClientServiceCreateThreadProcedure
			rest := never(t)
			half := struct { // with a Close that ends a read, for the client's sake
				io.Reader
				io.Closer
			}{io.MultiReader(strings.NewReader(`{"runtime":`), rest), rest}
			if _, answer := s.post(t, token, create, "application/json", half, 1000); !strings.Contains(answer, "took too long") {
				t.Errorf("half a body: %s", answer)
			}
			if took := time.Since(began); took < time.Second {
				t.Errorf("it was let go after %s", took)
			}
			if status, answer := s.post(t, "wrong", create, "application/json", never(t), 1000); status != http.StatusUnauthorized {
				t.Errorf("no body and a wrong token: %d %s", status, answer)
			}
			// By now the stream has lasted longer than that too.
			th := s.thread(ctx, t, "acme")
			go s.runner(ctx, t, "r", 1)
			s.submit(ctx, t, th, "hi")
			if e, _ := nextEvent(t, in); e.GetThreadId() != th {
				t.Errorf("event %v", e)
			}
		})
	}
}

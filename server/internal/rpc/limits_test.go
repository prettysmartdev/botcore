package rpc_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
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
	s := newServer(t, command.Config{Limits: command.Limits{Request: 10000}}, command.AppOptions{})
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

// However a request is sent, no more than the limit is read or unpacked.
func TestRequestLimit(t *testing.T) {
	s := newServer(t, command.Config{Limits: command.Limits{Request: 10000}}, command.AppOptions{})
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

// The limits on fields hold for calls and for streams.
func TestFieldLimitsOverTheWire(t *testing.T) {
	s := newServer(t, command.Config{Limits: command.Limits{Tiers: 2, Event: 10}}, command.AppOptions{})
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
	refused(eventually(t, failure), "selector.under.tiers")
}

// eventually waits for a stream to fail.
func eventually(t *testing.T, failure func() error) error {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if err := failure(); err != nil {
			return err
		}
	}
	return errors.New("the stream didn't end")
}

// A caller that doesn't finish its request is let go. A stream lasts longer
// than a request may take to send.
func TestRequestTime(t *testing.T) {
	two := &http.Transport{Protocols: new(http.Protocols)}
	two.Protocols.SetUnencryptedHTTP2(true)
	defer two.CloseIdleConnections()
	for name, hc := range map[string]*http.Client{"HTTP/1.1": http.DefaultClient, "HTTP/2": {Transport: two}} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, command.Config{Limits: command.Limits{RequestTime: time.Second}}, command.AppOptions{})
			s.http = hc
			s.client = botcorev1connect.NewClientServiceClient(hc, s.url, with(http.Header{"Authorization": {"Bearer " + token}}))
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			in, failure := s.subscribe(ctx, t, &botcorev1.SubscribeRequest{Selector: under("acme")})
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
				t.Errorf("event %v, %v", e, failure())
			}
		})
	}
}

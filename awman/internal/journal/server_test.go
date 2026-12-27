package journal

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const token = "a-token-that-nobody-can-guess"

// server is a Server behind a real listener, with what it logs.
func server(t *testing.T) (s *Server, url string, logged func() string) {
	t.Helper()
	var mu sync.Mutex
	var log bytes.Buffer
	logger := slog.New(slog.NewTextHandler(writer(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return log.Write(p)
	}), nil))
	s = NewServer(logger)
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := NewHTTP(s, logger)
	go func() { _ = h.Serve(l) }()
	t.Cleanup(func() { _ = h.Close() })
	return s, "http://" + l.Addr().String(), func() string {
		mu.Lock()
		defer mu.Unlock()
		return log.String()
	}
}

type writer func(p []byte) (int, error)

func (w writer) Write(p []byte) (int, error) { return w(p) }

func register(t *testing.T, s *Server, token string, log Log) *Attempt {
	t.Helper()
	a, err := s.Register(token, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.End)
	return a
}

// ask sends a request and returns its status, and its body or the text of its
// error.
func ask(t *testing.T, url, function, authorization string, body []byte) (int, string) {
	t.Helper()
	method, path, _ := strings.Cut(function, " ")
	r, err := http.NewRequest(method, url+path, bytes.NewReader(body))
	if err != nil {
		t.Error(err)
		return 0, ""
	}
	if authorization != "" {
		r.Header.Set("Authorization", authorization)
	}
	answer, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Error(err)
		return 0, ""
	}
	defer answer.Body.Close()
	text, err := io.ReadAll(answer.Body)
	if err != nil {
		t.Error(err)
	}
	if answer.ContentLength != int64(len(text)) {
		t.Errorf("%s: a content length of %d for %d bytes", function, answer.ContentLength, len(text))
	}
	if answer.StatusCode < 300 {
		return answer.StatusCode, string(text)
	}
	var refusal map[string]string
	if err := json.Unmarshal(text, &refusal); err != nil || len(refusal) != 1 || refusal["error"] == "" {
		t.Errorf("%s: the body of a %d is %q, want an error", function, answer.StatusCode, text)
	}
	return answer.StatusCode, refusal["error"]
}

const (
	askBegin   = "POST /v1/calls/begin"
	askEnd     = "POST /v1/calls/end"
	askHistory = "GET /v1/history"
)

func TestARunOverHTTP(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	log.history = []json.RawMessage{json.RawMessage(message("a"))}
	register(t, s, token, log)
	output := "{\"b\": 1.10,\n \"a\": \"<é>\"}"
	for _, step := range []struct {
		function string
		body     []byte
		status   int
		answer   string
	}{
		{askHistory, nil, 200, `{"messages":[` + message("a") + `]}`},
		{askBegin, modelBody("model/1", 1, message("a"), message("b")), 200, `{"action":"run"}`},
		{askEnd, modelEnd("model/1", "[]", message("a"), message("b")), 204, ""},
		{askBegin, toolBody("c", "once"), 200, `{"action":"run"}`},
		{askEnd, endBody("c", output), 204, ""},
		{askBegin, toolBody("c", "once"), 200, `{"action":"replay","output":` + output + `}`},
		{askEnd, endBody("c", "2"), 409, "call c already has another output in this run"},
		{askEnd, endBody("d<", "2"), 409, "call d< never began in this run"},
		{askBegin, []byte("{"), 400, "the body cannot be read: a field has no name at byte 1"},
		{"GET /v1/calls/begin", nil, 404, "the journal has no such request"},
		{"POST /v1/history", nil, 404, "the journal has no such request"},
		{"GET /", nil, 404, "the journal has no such request"},
	} {
		if status, answer := ask(t, url, step.function, "Bearer "+token, step.body); status != step.status || answer != step.answer {
			t.Errorf("%s %s: got %d %s, want %d %s", step.function, step.body, status, answer, step.status, step.answer)
		}
	}
}

// Without the token of an attempt that is under way, nothing is read and
// nothing is done.
func TestWhoIsLetIn(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	ended := register(t, s, "a-token-of-an-attempt-that-ended", log)
	ended.End()
	ended.End()
	register(t, s, token, log)
	for _, authorization := range []string{
		"", "Bearer", "Bearer ", "Basic " + token, token, "Bearer " + token + "x", "Bearer " + token[1:],
		"Bearer " + strings.ToUpper(token), "Bearer unknown", "Bearer a-token-of-an-attempt-that-ended",
	} {
		for _, function := range []string{askBegin, askEnd, askHistory, "GET /"} {
			status, text := ask(t, url, function, authorization, toolBody("c", "once"))
			if status != 401 {
				t.Errorf("%s with %q: %d %s", function, authorization, status, text)
			}
			if _, sent, _ := strings.Cut(authorization, " "); strings.TrimSpace(sent) != "" && strings.Contains(text, sent) {
				t.Errorf("the answer has the token: %s", text)
			}
		}
	}
	if len(log.did) > 0 {
		t.Errorf("the log was asked %v", log.did)
	}
	s.mu.Lock()
	if n := len(s.attempts); n != 1 {
		t.Errorf("the server knows %d attempts, want only the one that is under way", n)
	}
	s.mu.Unlock()
	if status, _ := ask(t, url, askHistory, "bearer "+token, nil); status != 200 {
		t.Errorf("the scheme in small letters: %d", status)
	}
	r := httptest.NewRequest("GET", "/v1/history", nil)
	r.Header["Authorization"] = []string{"Bearer " + token, "Bearer other"}
	w := httptest.NewRecorder()
	if s.ServeHTTP(w, r); w.Code != 401 {
		t.Errorf("two tokens: %d", w.Code)
	}
}

func TestATokenIsOfOneAttempt(t *testing.T) {
	s := NewServer(nil)
	register(t, s, token, newMemory())
	for _, odd := range []string{token, "", "two words", "line\nbreak", "é"} {
		_, err := s.Register(odd, newMemory())
		if err == nil {
			t.Errorf("a second token %q was taken", odd)
		} else if odd != "" && strings.Contains(err.Error(), odd) {
			t.Errorf("the error has the token: %v", err)
		}
	}
}

// Two attempts of a run have tokens of their own, and the journal of one has
// nothing of the other's.
func TestTheEndOfOneAttemptLeavesTheOthers(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	first := register(t, s, "the-first-attempt-of-a-run", log)
	if status, answer := ask(t, url, askBegin, "Bearer the-first-attempt-of-a-run", toolBody("c", "once")); answer != answerRun {
		t.Fatal(status, answer)
	}
	first.End()
	<-first.Idle()
	register(t, s, token, log)
	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); answer != answerUnknown {
		t.Error(status, answer)
	}
	if status, _ := ask(t, url, askEnd, "Bearer the-first-attempt-of-a-run", endBody("c", "1")); status != 401 {
		t.Errorf("a late end of the first attempt: %d", status)
	}
}

// answers sends a request beside the test, and gives its status.
func answers(t *testing.T, url, function string, body []byte) chan string {
	return in(func() string {
		status, _ := ask(t, url, function, "Bearer "+token, body)
		return http.StatusText(status)
	})
}

// A request that waits when the attempt ends is refused at once, whether the Log
// or the body keeps it waiting.
func TestRequestsInFlightWhenAnAttemptEnds(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	a := register(t, s, token, log)
	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); answer != answerRun {
		t.Fatal(status, answer)
	}
	// This Log doesn't heed its context.
	arrived, gate := make(chan struct{}, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	log.on(func(_ context.Context, method, _ string) error {
		if method == "store" {
			arrived <- struct{}{}
			<-gate
		}
		return nil
	})
	storing := answers(t, url, askEnd, endBody("c", "1"))
	<-arrived
	waiting := answers(t, url, askEnd, endBody("c", "2"))
	again := answers(t, url, askEnd, endBody("c", "1"))
	still(t, "the same end", again)

	// And of this request only the head has come.
	slow, err := net.Dial("tcp", strings.TrimPrefix(url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	if _, err := io.WriteString(slow, "POST /v1/calls/end HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer "+token+"\r\nContent-Length: 10\r\n\r\n{"); err != nil {
		t.Fatal(err)
	}
	reading := in(func() string {
		answer, err := http.ReadResponse(bufio.NewReader(slow), nil)
		if err != nil {
			return err.Error()
		}
		defer answer.Body.Close()
		return http.StatusText(answer.StatusCode)
	})
	still(t, "a body that has not come", reading)
	for a.opened() < 3 {
		time.Sleep(time.Millisecond)
	}

	a.End()
	for about, c := range map[string]chan string{"an end being stored": storing, "one that waits for it": waiting, "the same end": again, "one whose body has not come": reading} {
		want(t, about, get(t, about, c), "Unauthorized")
	}
	select {
	case <-a.Idle():
		t.Error("the attempt is idle while its log still stores")
	default:
	}
	release()
	select {
	case <-a.Idle():
	case <-time.After(10 * time.Second):
		t.Error("the attempt is never idle")
	}
}

// An `end` can be held for longer than a request may take to arrive. aw is still
// there, so one that waits must not be given up.
func TestAnAnswerThatTakesLong(t *testing.T) {
	s := NewServer(nil)
	h := NewHTTP(s, nil)
	h.ReadTimeout = 50 * time.Millisecond
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = h.Serve(l) }()
	defer h.Close()
	url := "http://" + l.Addr().String()
	log := newMemory()
	register(t, s, token, log)
	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); answer != answerRun {
		t.Fatal(status, answer)
	}
	arrived, release := block(log, "store", "c")
	defer release()
	first := answers(t, url, askEnd, endBody("c", "1"))
	<-arrived
	second := answers(t, url, askEnd, endBody("c", "1"))
	time.Sleep(4 * h.ReadTimeout)
	release()
	want(t, "the first", get(t, "the first", first), "No Content")
	want(t, "the second", get(t, "the second", second), "No Content")
}

func (a *Attempt) opened() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.open
}

func TestABodyThatIsTooLarge(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	register(t, s, token, log)
	large := func(size int) []byte {
		body := toolBody("c", "once")
		return append(body, bytes.Repeat([]byte(" "), size-len(body))...)
	}
	if status, answer := ask(t, url, askBegin, "Bearer "+token, large(maxBody)); answer != answerRun {
		t.Errorf("a body at the limit: %d %s", status, answer)
	}
	did := len(log.did)
	const refusal = "the body is larger than 8388608 bytes"
	if status, answer := ask(t, url, askBegin, "Bearer "+token, large(maxBody+1)); status != 413 || answer != refusal {
		t.Errorf("a body over the limit: %d %s", status, answer)
	}
	// One that doesn't say how long it is.
	r := httptest.NewRequest("POST", "/v1/calls/begin", io.MultiReader(bytes.NewReader(large(maxBody+1))))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	if s.ServeHTTP(w, r); w.Code != 413 {
		t.Errorf("a body without a length: %d %s", w.Code, w.Body)
	}
	if len(log.did) != did {
		t.Errorf("the log was asked %v", log.did[did:])
	}
}

// Each token has its own limits. A place is free again only when the Log is done
// with the request, so that nobody can pile up work by giving up on requests. An
// `end` that is sent again has the place of the first one.
func TestTooManyRequestsAtOnce(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	a := register(t, s, token, log)
	register(t, s, "another-token-with-its-own-limits", newMemory())
	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); answer != answerRun {
		t.Fatal(status, answer)
	}
	arrived, release := block(log, "store", "c")
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, "POST", url+"/v1/calls/end", bytes.NewReader(endBody("c", "1")))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer "+token)
	gone := in(func() string {
		_, err := http.DefaultClient.Do(r)
		return fmt.Sprint(err != nil)
	})
	<-arrived
	cancel()
	want(t, "a request that is given up fails", get(t, "it", gone), "true")
	var others, again []chan string
	for i := range maxOpen - 1 {
		others = append(others, answers(t, url, askEnd, endBody("c", fmt.Sprint(i+2))))
	}
	for a.opened() < maxOpen {
		time.Sleep(time.Millisecond)
	}
	const refusal = "this run has 256 requests open already"
	if status, text := ask(t, url, askHistory, "Bearer "+token, nil); status != 429 || text != refusal {
		t.Errorf("one more: %d %s", status, text)
	}
	if status, _ := ask(t, url, askHistory, "Bearer another-token-with-its-own-limits", nil); status != 200 {
		t.Errorf("another run: %d", status)
	}
	release()
	for _, c := range others {
		want(t, "an end with another output", get(t, "an end", c), "Conflict")
	}
	for a.opened() > 0 {
		time.Sleep(time.Millisecond)
	}
	if status, _ := ask(t, url, askHistory, "Bearer "+token, nil); status != 200 {
		t.Errorf("after they were answered: %d", status)
	}

	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("d", "once")); answer != answerRun {
		t.Fatal(status, answer)
	}
	arrived, release = block(log, "store", "d")
	defer release()
	first := answers(t, url, askEnd, endBody("d", "1"))
	<-arrived
	for range 3 {
		again = append(again, answers(t, url, askEnd, endBody("d", "1")))
	}
	for _, c := range again {
		still(t, "the same end", c)
	}
	if n, held := a.opened(), a.held.left(); n != 1 || held != maxHeld-int64(len(endBody("d", "1"))) {
		t.Errorf("four of the same end have %d places and leave %d bytes", n, held)
	}
	release()
	for _, c := range append(again, first) {
		want(t, "the same end", get(t, "it", c), "No Content")
	}
	if log.ended != 2 {
		t.Errorf("%d outputs are stored, want 2", log.ended)
	}
}

// An `end` whose aw has given up goes on if it was sent again meanwhile, and what
// went wrong with the first is told to the others too.
func TestAnEndThatIsSentAgain(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	a := register(t, s, token, log)
	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); answer != answerRun {
		t.Fatal(status, answer)
	}
	// Another request has the call, so that the first end has to wait for it.
	arrived, release := block(log, "asked", "c")
	defer release()
	begin := answers(t, url, askBegin, toolBody("c", "once"))
	<-arrived
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := in(func() string {
		r := httptest.NewRequestWithContext(ctx, "POST", "/v1/calls/end", bytes.NewReader(endBody("c", "1")))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return http.StatusText(w.Code)
	})
	for a.opened() < 2 {
		time.Sleep(time.Millisecond)
	}
	still(t, "the first end", first)
	second := answers(t, url, askEnd, endBody("c", "1"))
	still(t, "the second end", second)
	cancel()
	still(t, "the second end", second)
	release()
	want(t, "the begin", get(t, "the begin", begin), "OK")
	// The call was given up by the second begin of a once call.
	want(t, "the first end", get(t, "the first end", first), "Conflict")
	want(t, "the second end", get(t, "the second end", second), "Conflict")
	if n := len(a.ends); n != 0 {
		t.Errorf("%d ends are still noted", n)
	}
}

// What comes faster than the rate waits, and is not refused: aw never sends a
// `begin` again.
func TestTooManyRequestsInASecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewServer(nil)
		a := register(t, s, token, newMemory())
		register(t, s, "another-token-with-its-own-limits", newMemory())
		send := func(ctx context.Context, token string) int {
			r := httptest.NewRequestWithContext(ctx, "GET", "/v1/history", nil)
			r.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			return w.Code
		}
		took := func(about string, want time.Duration, send func()) {
			t.Helper()
			start := time.Now()
			send()
			if d := time.Since(start); d < want || d > want+time.Millisecond {
				t.Errorf("%s: it took %v, want %v", about, d, want)
			}
		}
		all := func(token string, n int) func() {
			return func() {
				for range n {
					if status := send(t.Context(), token); status != 200 {
						t.Fatalf("got %d", status)
					}
				}
			}
		}
		took("a burst", 0, all(token, burst))
		took("two seconds of requests", 2*time.Second, all(token, 2*rate))
		took("another run", 0, all("another-token-with-its-own-limits", burst))
		took("as many as there can be at once", maxOpen*time.Second/rate, func() {
			var wg sync.WaitGroup
			for range maxOpen {
				wg.Go(all(token, 1))
			}
			wg.Wait()
		})
		time.Sleep(time.Hour)
		took("a burst after an hour", 0, all(token, burst))
		took("and one more", time.Second/rate, all(token, 1))

		// One that is given up has not used up its turn.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		took("one that is given up", 0, func() {
			if status := send(ctx, token); status != 503 {
				t.Errorf("got %d", status)
			}
		})
		took("the next one", time.Second/rate, all(token, 1))
		took("one whose attempt ends", 0, func() {
			done := make(chan int)
			go func() { done <- send(t.Context(), token) }()
			synctest.Wait()
			a.End()
			if status := <-done; status != 401 {
				t.Errorf("got %d", status)
			}
		})
	})
}

// An answer can be large, and stays in memory until it has left. So only so many
// are made at once, and the others wait.
func TestAnswersAtOnce(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	a := register(t, s, token, log)
	arrived, release := block(log, "history", "")
	defer release()
	var asked []chan string
	for range 2 * maxAnswers {
		asked = append(asked, answers(t, url, askHistory, nil))
	}
	for a.opened() < 2*maxAnswers || len(arrived) < maxAnswers {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if n := len(arrived); n != maxAnswers {
		t.Errorf("%d are answered at once, want %d", n, maxAnswers)
	}
	release()
	for _, c := range asked {
		want(t, "the history", get(t, "it", c), "OK")
	}
}

// A refusal names the call and nothing else, and the token is nowhere, also if
// the agent sends it as a name.
func TestWhatIsShownAndLogged(t *testing.T) {
	s, url, logged := server(t)
	log := newMemory()
	register(t, s, token, log)
	other := beginBody(Tool, "c", "once", `{"name":"u","arguments":{}}`)
	var texts []string
	send := func(function string, body []byte, status int) {
		t.Helper()
		got, text := ask(t, url, function, "Bearer "+token, body)
		if got != status {
			t.Errorf("%s %s: %d %s, want %d", function, body, got, text, status)
		}
		texts = append(texts, text)
	}
	send(askBegin, toolBody("c", "once"), 200)
	texts = nil
	send(askBegin, other, 409)
	send(askEnd, endBody("other", "1"), 409)
	send(askBegin, modelBody("c", 0, `{"parts":[{"type":"tool-result","stored":"`+token+`"}]}`), 409)
	send(askBegin, bytes.Replace(toolBody("c", "once"), []byte(`"n":1`), []byte(`"n":1e999`), 1), 400)
	log.on(func(context.Context, string, string) error { return errDisk })
	send(askBegin, toolBody("c", "once"), 500)
	log.on(nil)
	for _, text := range texts {
		if !strings.Contains(text, "call c") && !strings.Contains(text, "call other") {
			t.Errorf("%q doesn't name the call", text)
		}
	}
	did := len(log.did)
	send(askBegin, toolBody(token, "once"), 400)
	send(askBegin, bytes.Replace(toolBody(token, "once"), []byte(`"a-token`), []byte(`"\u0061-token`), 1), 400)
	send(askBegin, beginBody(Tool, "c", "once", `{"name":"`+token+`","arguments":{}}`), 400)
	send(askEnd, endBody("x"+token, "1"), 409)
	if len(log.did) != did {
		t.Errorf("the log was asked %v", log.did[did:])
	}
	if !strings.Contains(logged(), errDisk.Error()) {
		t.Errorf("the log of the runner doesn't say what failed: %s", logged())
	}
	texts = append(texts, logged())
	for _, text := range texts {
		if strings.Contains(text, token) {
			t.Errorf("the token is in %q", text)
		}
		if strings.Contains(text, "/var/lib") && text != logged() {
			t.Errorf("a path is in %q", text)
		}
	}
}

func TestALogThatPanics(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	register(t, s, token, log)
	log.on(func(context.Context, string, string) error { panic("odd") })
	if status, text := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); status != 500 {
		t.Errorf("got %d %s", status, text)
	}
	log.on(nil)
	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); answer != answerRun {
		t.Errorf("after it: %d %s", status, answer)
	}
}

// The journal has all that the model sees, in plain HTTP.
func TestTheServerListensOnOneAddress(t *testing.T) {
	for _, address := range []string{
		"", ":0", ":8080", "0.0.0.0:0", "[::]:0", "[::ffff:0.0.0.0]:0", "0:0", "*:0", "localhost:0", "127.0.0.1", "example.com:80", "[::%lo]:0",
	} {
		if l, err := Listen(address); err == nil {
			t.Errorf("it listens on %s for %q", l.Addr(), address)
			_ = l.Close()
		}
	}
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if at := l.Addr().(*net.TCPAddr); !at.IP.Equal(net.IPv4(127, 0, 0, 1)) || at.Port == 0 {
		t.Errorf("it listens on %s", at)
	}
}

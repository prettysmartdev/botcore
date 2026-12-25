package botcoretest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/botcoretest"
	"github.com/prettysmartdev/botcore/server/driver"
)

// call makes a call as any program can, and returns the status and the answer.
func call(t *testing.T, url, token, method, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", url+"/botcore.v1.ClientService/"+method, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Botcore-Protocol-Version", "2")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer res.Body.Close()
	answer, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(answer)
}

const thread = `{"scope":["acme"],"runtime":"echo"}`

func TestListen(t *testing.T) {
	bc := botcoretest.Start(t, server.Options{})
	url, token := bc.Listen()
	if again, same := bc.Listen(); again != url || same != token {
		t.Errorf("Listen returned %s and then %s", url, again)
	}
	if status, answer := call(t, url, token, "CreateThread", thread); status != http.StatusOK {
		t.Errorf("with the token: %d %s", status, answer)
	}
	if status, _ := call(t, url, "a-token-that-is-wrong", "CreateThread", thread); status != http.StatusUnauthorized {
		t.Errorf("with a wrong token: %d", status)
	}
	bc.Stop()
	if status, answer := call(t, url, token, "CreateThread", thread); status != 0 {
		t.Errorf("after Stop: %d %s", status, answer)
	}
}

// Two at a time have nothing in common.
func TestSeparate(t *testing.T) {
	one, two := botcoretest.Start(t, server.Options{}), botcoretest.Start(t, server.Options{})
	url1, token1 := one.Listen()
	url2, token2 := two.Listen()
	if url1 == url2 || token1 == token2 {
		t.Fatalf("both are %s with the token %s", url1, token1)
	}
	if status, _ := call(t, url1, token2, "CreateThread", thread); status != http.StatusUnauthorized {
		t.Errorf("one takes the token of the other: %d", status)
	}
}

// What the program sets counts, and another botcore can go on with the database.
func TestOptions(t *testing.T) {
	file := "sqlite:" + filepath.Join(t.TempDir(), "mine.db")
	const own = "a-token-of-the-test-itself"
	var log strings.Builder // read once botcore has stopped
	o := server.Options{
		Getenv: func(name string) string {
			return map[string]string{"BOTCORE_DATABASE_URL": file, "BOTCORE_TOKEN": own, "BOTCORE_MAX_QUEUED": "1"}[name]
		},
		Logger: slog.New(slog.NewTextHandler(&log, nil)),
	}
	first := botcoretest.Start(t, o)
	url, token := first.Listen()
	if token != own {
		t.Errorf("the token is %q", token)
	}
	status, answer := call(t, url, token, "CreateThread", thread)
	if status != http.StatusOK {
		t.Fatalf("%d %s", status, answer)
	}
	submit := strings.TrimSuffix(answer, "}") + `,"input":[{"role":"user","text":"hello"}]}`
	if status, answer := call(t, url, token, "Submit", submit); status != http.StatusOK {
		t.Fatalf("%d %s", status, answer)
	}
	if status, answer := call(t, url, token, "Submit", submit); status == http.StatusOK || !strings.Contains(answer, "busy") {
		t.Errorf("BOTCORE_MAX_QUEUED isn't used: %d %s", status, answer)
	}
	first.Stop()
	if !strings.Contains(log.String(), "botcore has stopped") {
		t.Errorf("the log is %q", log.String())
	}

	url, token = botcoretest.Start(t, server.Options{DatabaseURL: file}).Listen()
	if status, events := call(t, url, token, "ListEvents", answer); status != http.StatusOK {
		t.Errorf("the thread is gone: %d %s", status, events)
	}
}

// spy notes failures instead of failing.
type spy struct {
	testing.TB
	failed []string
}

func (s *spy) Errorf(format string, args ...any) {
	s.failed = append(s.failed, fmt.Sprintf(format, args...))
}

// If botcore fails during the test, the test does.
func TestFailure(t *testing.T) {
	s := &spy{TB: t}
	bc := botcoretest.Start(s, server.Options{Queue: brokenQueue{}})
	bc.Stop()
	if len(s.failed) != 1 || !strings.Contains(s.failed[0], "the queue broke") {
		t.Errorf("the test failed with %q", s.failed)
	}
}

// brokenQueue ends at once.
type brokenQueue struct{}

func (brokenQueue) Wake(context.Context, driver.Wake) error     { return nil }
func (brokenQueue) Info() driver.QueueInfo                      { return driver.QueueInfo{Name: "broken"} }
func (brokenQueue) Run(context.Context, int, driver.Next) error { return errors.New("the queue broke") }

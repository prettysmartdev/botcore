//go:build unix

package command

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
)

// doctored runs the checks with BOTCORE_LISTEN and returns the one of the port.
func doctored(t *testing.T, listen string, probe Prober) Check {
	t.Helper()
	env := map[string]string{"BOTCORE_LISTEN": listen, "BOTCORE_TOKEN": "a-secret-of-somebody"}
	checks, _, err := Doctor(t.Context(), DoctorOptions{Dir: t.TempDir(), Probe: probe}, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range checks {
		if c.Name == "port" {
			return c
		}
	}
	t.Fatalf("no check of the port in %+v", checks)
	return Check{}
}

// A program can have a port and not answer there.
func TestDoctorTriesThePort(t *testing.T) {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	at, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	got := doctored(t, fmt.Sprintf("127.0.0.1:%d", at.(*syscall.SockaddrInet4).Port), nil)
	if got.Status != CheckFailed || !strings.Contains(got.Message, "can't listen") || got.Fix == "" {
		t.Errorf("a port that somebody has: %+v", got)
	}
}

// Whoever has the port gets the token only after it has answered as a botcore does.
func TestDoctorKeepsTheToken(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	for what, answer := range map[string]Probed{"another program": {Other: net.ErrClosed}, "a botcore": {Client: &Error{Code: CodeUnauthenticated}}} {
		var tokens []string
		got := doctored(t, srv.Listener.Addr().String(), func(_ context.Context, _, token string) Probed {
			tokens = append(tokens, token)
			return answer
		})
		if want := map[bool]string{true: "[]", false: "[ a-secret-of-somebody]"}[answer.Other != nil]; want == "[]" && (len(tokens) != 1 || tokens[0] != "") || want != "[]" && fmt.Sprint(tokens) != want {
			t.Errorf("%s: it was called with %q; the check says %+v", what, tokens, got)
		}
	}
}

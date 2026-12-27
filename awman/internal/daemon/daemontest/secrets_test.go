package daemontest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

func withSecret(t *testing.T, c daemon.API, session, key, value string) (daemon.Command, error) {
	t.Helper()
	return c.Submit(t.Context(), key, daemon.NewCommand{
		Session: session, Agent: "aw", Profile: "p", Prompt: "x", Secrets: map[string]daemon.Secret{"TOKEN": daemon.Secret(value)},
	})
}

// A command that waited while the daemon was started again has lost its
// secrets, and is not started without them. One without secrets is.
func TestRestartLosesSecrets(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.MaxJobs(0)
	with, err := withSecret(t, c, newSession(t, c), "k", "hush")
	if err != nil {
		t.Fatal(err)
	}
	without := submit(t, c, newSession(t, c), "p", "y")
	d.Restart()
	d.MaxJobs(2)
	if got := ended(t, c, with.ID); got.Status != daemon.Failed || got.Result.FailureCode != daemon.SecretsLost || got.Attempt != 1 {
		t.Errorf("got %+v, %+v", got, got.Result)
	}
	if got := ended(t, c, without); got.Status != daemon.Done {
		t.Errorf("the one without secrets: %+v", got)
	}
	if n := d.Starts("x"); n != 0 {
		t.Errorf("it was started %d times", n)
	}
}

// The value is given out only to an overlay that asks for it, and awman shows
// it nowhere else.
func TestSecretNeedsAnOverlay(t *testing.T) {
	d := Start(t)
	c := d.Client()
	envs := make(chan map[string]string, 2)
	d.Agent(func(_ context.Context, r *Run) error { envs <- r.Env; return nil })
	s := newSession(t, c)
	raw := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var n net.Dialer
		return n.DialContext(ctx, "unix", d.Socket())
	}}}
	defer raw.CloseIdleConnections()
	ask := func(key, args, secrets string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", "http://awman/v1/worker/commands", bytes.NewBufferString(
			fmt.Sprintf(`{"session_id":%q,"subcommand":"exec prompt","args":[%s"--","x"],"secrets":%s}`, s, args, secrets)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Idempotency-Key", key)
		res, err := raw.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(body)
	}
	for _, tc := range []struct{ args, want string }{{``, "map[]"}, {`"--overlay","env(TOKEN)",`, "map[TOKEN:hush]"}, {`"--overlay=env(OTHER)",`, "map[]"}} {
		if status, body := ask("key "+tc.args, tc.args, `{"TOKEN":"hush"}`); status != 202 {
			t.Fatalf("%d %s", status, body)
		}
		if got := fmt.Sprint(<-envs); got != tc.want {
			t.Errorf("with %s the agent has %s, want %s", tc.args, got, tc.want)
		}
	}
	for _, bad := range []string{`{"token":"hush"}`, `{"TOKEN":""}`, `{"TOKEN":"` + strings.Repeat("hush", 2049) + `"}`} {
		if status, body := ask("bad"+bad[:9], ``, bad); status != 400 || !strings.Contains(body, "invalid_secrets") || strings.Contains(body, "hush") {
			t.Errorf("%.20s: %d %s", bad, status, body)
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, a := range d.keys {
		if strings.Contains(a.request, "hush") {
			t.Errorf("awman keeps %s", a.request)
		}
	}
	for _, c := range d.commands {
		if c.secrets != nil && c.result != nil {
			t.Error("awman keeps the secrets of a command that has ended")
		}
	}
}

package daemon_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

const hush = "hush-hush"

func TestSecretsReachTheAgent(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	got := make(chan map[string]string, 1)
	d.Agent(func(_ context.Context, r *daemontest.Run) error { got <- r.Env; return nil })
	n := daemon.NewCommand{Session: session(t, c), Agent: "aw", Profile: "p", Prompt: "x", Secrets: map[string]daemon.Secret{"TOKEN": hush, "_2": "two"}}
	cmd, err := c.Submit(t.Context(), "k", n)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := events(t.Context(), c, cmd.ID, ""); err != nil {
		t.Fatal(err)
	}
	if env := <-got; !reflect.DeepEqual(env, map[string]string{"TOKEN": hush, "_2": "two"}) {
		t.Errorf("the agent has %v", env)
	}
	seen := d.Commands()[0]
	if !slices.Equal(seen.SecretNames, []string{"TOKEN", "_2"}) || strings.Contains(strings.Join(seen.Args, " "), hush) {
		t.Errorf("awman has %+v", seen)
	}
}

func TestSecretsThatAreRefused(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	s := session(t, c)
	many := map[string]daemon.Secret{}
	for i := range daemon.MaxSecrets + 1 {
		many[fmt.Sprintf("N%d", i)] = hush
	}
	for name, secrets := range map[string]map[string]daemon.Secret{
		"a name with small letters": {hush: "x"},
		"no name":                   {"": hush},
		"a name with a digit first": {"1A": hush},
		"a long name":               {strings.Repeat("A", 129): hush},
		"an empty value":            {"A": ""},
		"a long value":              {"A": hush + daemon.Secret(strings.Repeat("x", daemon.MaxSecret))},
		"a zero byte":               {"A": hush + "\x00"},
		"too many":                  many,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: s, Agent: "a", Prompt: "x", Secrets: secrets})
			if err == nil || strings.Contains(err.Error(), hush) {
				t.Errorf("got %v", err)
			}
		})
	}
	if len(d.Commands()) > 0 {
		t.Error("awman has a command")
	}
}

// The value of a secret is in no error, whatever awman or the connection does,
// and nothing that prints a command has it.
func TestSecretsStaySecret(t *testing.T) {
	n := daemon.NewCommand{Session: "s", Agent: "a", Prompt: "x", Secrets: map[string]daemon.Secret{"TOKEN": hush}}
	for name, answer := range map[string]http.HandlerFunc{
		"no answer": func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		"a refusal that repeats the request": func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(body), hush) {
				t.Errorf("awman got %s", body)
			}
			data, _ := json.Marshal(map[string]string{"error": string(body), "code": hush})
			w.WriteHeader(400)
			_, _ = w.Write(data)
		},
	} {
		if _, err := serve(t, answer).Submit(t.Context(), "k", n); err == nil || strings.Contains(fmt.Sprintf("%v %+v", err, err), hush) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	var out bytes.Buffer
	fmt.Fprintf(&out, "%v %+v %#v %q %x", n, n, n, n.Secrets, n.Secrets["TOKEN"])
	data, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	out.Write(data)
	slog.New(slog.NewTextHandler(&out, nil)).Info("a", "command", n, "secret", n.Secrets["TOKEN"])
	slog.New(slog.NewJSONHandler(&out, nil)).Info("a", "command", n, "secret", n.Secrets["TOKEN"])
	if s := out.String(); strings.Contains(s, hush) || strings.Contains(s, fmt.Sprintf("%x", hush)) {
		t.Errorf("printed: %s", s)
	}
}

// What the journal needs of awman is told, and an awman without it, or with
// something else in its place, still answers.
func TestStatusOfWhatTheJournalNeeds(t *testing.T) {
	d := daemontest.Start(t)
	check := func(secrets bool, address string) {
		t.Helper()
		s, err := d.Client().Status(t.Context())
		if err != nil || s.Secrets != secrets || s.HostAddress != address {
			t.Errorf("got %+v, %v, want %v and %q", s, err, secrets, address)
		}
	}
	check(true, "127.0.0.1")
	d.HostAddress("172.17.0.1")
	d.Restart()
	check(true, "172.17.0.1")
	d.SecretsOff(true)
	d.HostAddress("")
	check(false, "")

	for _, access := range []string{`null`, `true`, `"x"`, `[1]`, `{}`, `{"address":null}`, `{"address":7}`} {
		c := serve(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"version":"1","capabilities":["labels"],"host_access":`+access+`}`)
		})
		if s, err := c.Status(t.Context()); err != nil || s.HostAddress != "" || s.Version != "1" || s.Secrets {
			t.Errorf("%s: got %+v, %v", access, s, err)
		}
	}
}

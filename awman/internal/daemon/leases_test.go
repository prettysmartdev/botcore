package daemon_test

import (
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// What goes to awman for each request that has to do with a lease.
func TestLeaseRequests(t *testing.T) {
	var got string
	c := serve(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got = r.Method + " " + r.URL.RequestURI() + " " + string(body)
		_, _ = w.Write([]byte(`{"id":"x","owner":"a","epoch":5,"expires_at":"2026-12-29T10:00:00.000Z","stopping":["cmd_1"]}`))
	})
	l := daemon.Lease{Owner: "a", Epoch: 5, TTL: 6 * time.Second}
	held, err := c.Claim(t.Context(), "s", l)
	if err != nil || !held.Expires.Equal(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)) || !slices.Equal(held.Stopping, []string{"cmd_1"}) {
		t.Errorf("the claim: %+v, %v", held, err)
	}
	if want := `PUT /v1/worker/sessions/s/lease {"owner":"a","epoch":5,"ttl_ms":6000}`; got != want {
		t.Errorf("the claim is %s, want %s", got, want)
	}
	for want, call := range map[string]func() error{
		"DELETE /v1/worker/sessions/s/lease?epoch=5 ": func() error { return c.Release(t.Context(), "s", 5) },
		"DELETE /v1/worker/sessions/s?epoch=5 ":       func() error { return c.CloseSession(t.Context(), "s", 5) },
		"DELETE /v1/worker/sessions/s ":               func() error { return c.CloseSession(t.Context(), "s", daemon.NoLease) },
	} {
		if err := call(); err != nil || got != want {
			t.Errorf("the request is %q, %v, want %q", got, err, want)
		}
	}
	// The body of a request that starts something.
	field := func(name string) any {
		var in map[string]any
		if _, body, _ := strings.Cut(got, " {"); json.Unmarshal([]byte("{"+body), &in) != nil {
			t.Fatalf("the request is %s", got)
		}
		if _, there := in["on_restart"]; there {
			t.Errorf("the runner never asks awman to run a command again: %s", got)
		}
		return in[name]
	}
	for epoch, want := range map[uint64]any{daemon.NoLease: nil, 5: 5.0} {
		if _, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: "s", Prompt: "p", Epoch: epoch}); err != nil || field("lease_epoch") != want {
			t.Errorf("a command: %s, %v", got, err)
		}
		if _, err := c.CloseProfile(t.Context(), "k", "s", "claude", "p", epoch); err != nil || field("lease_epoch") != want {
			t.Errorf("closing a profile: %s, %v", got, err)
		}
	}
	if _, err := c.CreateSession(t.Context(), "k", daemon.NewSession{Repo: repo, Lease: &l}); err != nil {
		t.Error(err)
	}
	if asked, _ := field("lease").(map[string]any); !maps.Equal(asked, map[string]any{"owner": "a", "epoch": 5.0, "ttl_ms": 6000.0}) {
		t.Errorf("a session: %s", got)
	}
	if _, err := c.CreateSession(t.Context(), "k", daemon.NewSession{Repo: repo}); err != nil || field("lease") != nil {
		t.Errorf("a session without a lease: %s, %v", got, err)
	}
}

// A lease that awman could take for another is never sent.
func TestLeaseThatIsNone(t *testing.T) {
	c := serve(t, func(_ http.ResponseWriter, r *http.Request) { t.Errorf("sent %s %s", r.Method, r.URL) })
	good := daemon.Lease{Owner: "a", Epoch: 5, TTL: 6 * time.Second}
	for name, change := range map[string]func(*daemon.Lease){
		"no owner":     func(l *daemon.Lease) { l.Owner = "" },
		"a long owner": func(l *daemon.Lease) { l.Owner = strings.Repeat("x", 201) },
		"a line break": func(l *daemon.Lease) { l.Owner = "a\nb" },
		"no epoch":     func(l *daemon.Lease) { l.Epoch = daemon.NoLease },
		"a high epoch": func(l *daemon.Lease) { l.Epoch = daemon.MaxEpoch + 1 },
		"no time":      func(l *daemon.Lease) { l.TTL = 0 },
		"too long":     func(l *daemon.Lease) { l.TTL = daemon.LongestLease + 1 },
	} {
		l := good
		change(&l)
		if _, err := c.Claim(t.Context(), "s", l); err == nil {
			t.Errorf("%s: claimed", name)
		}
		if _, err := c.CreateSession(t.Context(), "k", daemon.NewSession{Repo: repo, Lease: &l}); err == nil {
			t.Errorf("%s: created", name)
		}
	}
	if err := c.Release(t.Context(), "s", daemon.NoLease); err == nil {
		t.Error("released no lease")
	}
	if err := c.CloseSession(t.Context(), "s", daemon.MaxEpoch+1); err == nil {
		t.Error("closed with an epoch that there isn't")
	}
	if _, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: "s", Prompt: "p", Epoch: daemon.MaxEpoch + 1}); err == nil {
		t.Error("submitted with an epoch that there isn't")
	}
}

// An answer that is not about the lease that was asked for holds nothing.
func TestAnotherLeaseInTheAnswer(t *testing.T) {
	for _, body := range []string{`{}`, `{"epoch":4,"expires_at":"2026-12-29T10:00:00Z"}`, `{"epoch":5}`} {
		c := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) })
		if held, err := c.Claim(t.Context(), "s", daemon.Lease{Owner: "a", Epoch: 5, TTL: time.Minute}); err == nil {
			t.Errorf("%s counts as the lease %+v", body, held)
		}
	}
}

func TestLeaseOfASession(t *testing.T) {
	for body, want := range map[string]daemon.Session{
		`{"id":"s"}`: {ID: "s"},
		`{"id":"s","lease":{"owner":"a","epoch":5,"expires_at":"2026-12-29T10:00:00Z"}}`:                    {ID: "s", Epoch: 5, LeaseState: daemon.LeaseHeld},
		`{"id":"s","lease":{"owner":"a","epoch":5,"expires_at":"2026-12-29T10:00:00Z","state":"expired"}}`:  {ID: "s", Epoch: 5, LeaseState: daemon.LeaseEnded},
		`{"id":"s","lease":{"owner":"a","epoch":5,"expires_at":"2026-12-29T10:00:00Z","state":"released"}}`: {ID: "s", Epoch: 5, LeaseState: daemon.LeaseFreed},
	} {
		c := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) })
		if got, err := c.Session(t.Context(), "s"); err != nil || got.Epoch != want.Epoch || got.LeaseState != want.LeaseState {
			t.Errorf("%s is read as %+v, %v", body, got, err)
		}
	}
}

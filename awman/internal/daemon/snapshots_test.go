package daemon_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

const key = "thread-42"

// snapshots makes a session whose snapshots are kept under a key.
func snapshots(t *testing.T, c daemon.API, key, from string) string {
	t.Helper()
	s, err := c.CreateSession(t.Context(), rand.Text(), daemon.NewSession{Repo: repo, Branch: "b", SnapshotKey: key, SnapshotFrom: from})
	if err != nil {
		t.Fatal(err)
	}
	return s.ID
}

func take(t *testing.T, c daemon.API, session string, s daemon.TakeSnapshot) daemon.Snapshot {
	t.Helper()
	got, err := c.TakeSnapshot(t.Context(), session, s)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestSnapshotStatus(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	for _, off := range []bool{false, true} {
		d.SnapshotsOff(off)
		s, err := c.Status(t.Context())
		if err != nil || s.Snapshots == off || len(s.Missing()) != 0 {
			t.Errorf("off is %v: %+v, %v", off, s, err)
		}
	}
	if s, err := recorded(t, "status.json").Status(t.Context()); err != nil || s.Snapshots {
		t.Errorf("an awman without them: %+v, %v", s, err)
	}
}

func TestTakeSnapshot(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	id := snapshots(t, c, key, "")
	if s, err := c.Session(t.Context(), id); err != nil || s.SnapshotKey != key || s.SetupCode != "" {
		t.Fatalf("the session is %+v, %v", s, err)
	}

	d.SetFiles(id, "one")
	first := take(t, c, id, daemon.TakeSnapshot{Epoch: 1, Wait: true})
	if first.ID == "" || first != (daemon.Snapshot{ID: first.ID, State: daemon.SnapshotStored, Changed: true}) {
		t.Fatalf("got %+v", first)
	}
	if again := take(t, c, id, daemon.TakeSnapshot{Epoch: 1, Wait: true}); again != (daemon.Snapshot{ID: first.ID, State: daemon.SnapshotStored}) {
		t.Errorf("without a change: %+v", again)
	}

	// Without waiting, the state comes later.
	d.HoldSnapshots(true)
	d.SetFiles(id, "two")
	second := take(t, c, id, daemon.TakeSnapshot{Epoch: 1})
	if second.State != daemon.SnapshotPending || !second.Changed || second.ID == first.ID {
		t.Fatalf("got %+v", second)
	}
	for _, wait := range []time.Duration{-time.Second, 0, 20 * time.Millisecond} {
		if s, err := c.SnapshotState(t.Context(), id, second.ID, wait); err != nil || s != (daemon.Snapshot{ID: second.ID, State: daemon.SnapshotPending}) {
			t.Errorf("after %s: %+v, %v", wait, s, err)
		}
	}
	time.AfterFunc(20*time.Millisecond, func() { d.HoldSnapshots(false) })
	if s, err := c.SnapshotState(t.Context(), id, second.ID, time.Hour); err != nil || s != (daemon.Snapshot{ID: second.ID, State: daemon.SnapshotStored}) {
		t.Errorf("once released: %+v, %v", s, err)
	}

	d.FailSnapshots("push_refused")
	d.SetFiles(id, "three")
	if s := take(t, c, id, daemon.TakeSnapshot{Epoch: 1, Wait: true}); s.State != daemon.SnapshotFailed || s.FailureCode != "push_refused" || s.FailureMessage == "" {
		t.Errorf("one that fails: %+v", s)
	}
}

func TestStartFromASnapshot(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	id := snapshots(t, c, key, "")
	d.SetFiles(id, "one")
	s := take(t, c, id, daemon.TakeSnapshot{Epoch: 1, Wait: true})
	if next := snapshots(t, c, key, s.ID); d.Files(next) != "one" || d.Sessions()[1].SnapshotFrom != s.ID {
		t.Errorf("the session has %q: %+v", d.Files(next), d.Sessions()[1])
	}
	d.LoseSnapshot(s.ID)
	got, err := c.Session(t.Context(), snapshots(t, c, key, s.ID))
	if err != nil || got.Setup != daemon.SetupFailed || got.SetupCode != "snapshot_not_found" || got.SetupError == "" {
		t.Errorf("from one that is lost: %+v, %v", got, err)
	}
}

func TestReleaseSnapshots(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	id := snapshots(t, c, key, "")
	var last daemon.Snapshot
	for _, files := range []string{"one", "two", "three"} {
		d.SetFiles(id, files)
		last = take(t, c, id, daemon.TakeSnapshot{Epoch: 1, Wait: true})
	}
	for _, tc := range []struct {
		name, keep    string
		removed, left int
	}{
		{"all but the last", last.ID, 2, 1},
		{"again", last.ID, 0, 1},
		{"all", "", 1, 0},
	} {
		removed, failed, err := c.ReleaseSnapshots(t.Context(), repo, key, 1, tc.keep)
		if err != nil || removed != tc.removed || failed != 0 || len(d.Snapshots(repo, key)) != tc.left {
			t.Errorf("%s: %d, %d, %v, left %+v", tc.name, removed, failed, err, d.Snapshots(repo, key))
		}
	}
}

func TestSnapshotRefusals(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	plain, id, other := session(t, c), snapshots(t, c, key, ""), snapshots(t, c, "other", "")
	stored := take(t, c, id, daemon.TakeSnapshot{Epoch: 5, Wait: true}).ID
	foreign := take(t, c, other, daemon.TakeSnapshot{Epoch: 5, Wait: true}).ID
	d.HoldSnapshots(true)
	d.SetFiles(id, "x")
	pending := take(t, c, id, daemon.TakeSnapshot{Epoch: 5}).ID

	create := func(key, from, base string) error {
		_, err := c.CreateSession(t.Context(), rand.Text(), daemon.NewSession{Repo: repo, Branch: "b", Base: base, SnapshotKey: key, SnapshotFrom: from})
		return err
	}
	snap := func(session string, epoch uint64, stored string) error {
		_, err := c.TakeSnapshot(t.Context(), session, daemon.TakeSnapshot{Epoch: epoch, Stored: stored})
		return err
	}
	state := func(session, id string) error {
		_, err := c.SnapshotState(t.Context(), session, id, 0)
		return err
	}
	release := func(key, keep string) error {
		_, _, err := c.ReleaseSnapshots(t.Context(), repo, key, 5, keep)
		return err
	}
	before := len(d.Snapshots(repo, key))
	for _, tc := range []struct {
		name string
		err  error
		http int
		code string
	}{
		{"a long key", create(strings.Repeat("k", 201), "", ""), 400, "snapshot_invalid"},
		{"from and base", create(key, stored, "main"), 400, "snapshot_invalid"},
		{"from nonsense", create(key, "nonsense", ""), 400, "snapshot_invalid"},
		{"from another method", create(key, "tar.1.x", ""), 409, "snapshot_method_unavailable"},
		{"take without snapshots", snap(plain, 5, ""), 409, "snapshots_not_enabled"},
		{"take in no session", snap("ses_none", 5, ""), 404, "session_not_found"},
		{"take with a low epoch", snap(id, 4, ""), 409, "lease_lost"},
		{"take, stored is nonsense", snap(id, 5, "nonsense"), 400, "snapshot_invalid"},
		{"take, stored has another key", snap(id, 5, foreign), 400, "snapshot_invalid"},
		{"take, stored is pending", snap(id, 5, pending), 409, "snapshot_pending"},
		{"take, stored has another method", snap(id, 5, "tar.1.x"), 409, "snapshot_method_unavailable"},
		{"state without snapshots", state(plain, stored), 409, "snapshots_not_enabled"},
		{"state of another session's", state(id, foreign), 404, "snapshot_not_found"},
		{"release, keep has another key", release(key, foreign), 400, "snapshot_invalid"},
		{"release, keep is pending", release(key, pending), 409, "snapshot_pending"},
		{"release, keep has another method", release(key, "tar.1.x"), 409, "snapshot_method_unavailable"},
		{"release without a key", release("", ""), 400, "snapshot_invalid"},
	} {
		var e *daemon.Error
		if !errors.As(tc.err, &e) || e.HTTP != tc.http || daemon.Code(tc.err) != tc.code {
			t.Errorf("%s: %v", tc.name, tc.err)
		}
	}
	if got := d.Snapshots(repo, key); len(got) != before {
		t.Errorf("a refusal changed something: %+v", got)
	}
	d.LoseSnapshot(stored)
	if err := release(key, stored); !daemon.NotFound(err) || daemon.Code(err) != "snapshot_not_found" {
		t.Errorf("release, keep is gone: %v", err)
	}
}

// What goes to awman, where leaving something out would mean something else.
func TestSnapshotRequests(t *testing.T) {
	var path string
	var body map[string]any
	c := serve(t, func(w http.ResponseWriter, r *http.Request) {
		path, body = r.URL.RequestURI(), nil
		_ = json.NewDecoder(r.Body).Decode(&body)
		_, _ = io.WriteString(w, `{"id":"a","state":"stored","changed":true,"failure":null,"removed":7,"failed":1}`)
	})
	check := func(name, wantPath string, want map[string]any) {
		t.Helper()
		if path != "/v1"+wantPath || !maps.Equal(body, want) {
			t.Errorf("%s: %s %v", name, path, body)
		}
	}
	take(t, c, "s", daemon.TakeSnapshot{})
	check("take", "/worker/sessions/s/snapshots", map[string]any{"lease_epoch": 0., "wait": false})
	take(t, c, "s", daemon.TakeSnapshot{Epoch: 3, Wait: true, Stored: "b"})
	check("take and wait", "/worker/sessions/s/snapshots", map[string]any{"lease_epoch": 3., "wait": true, "stored": "b"})
	if s, err := c.SnapshotState(t.Context(), "s", "a.b_c-D", time.Hour); err != nil || s.Changed {
		t.Errorf("got %+v, %v", s, err)
	}
	check("state", "/worker/sessions/s/snapshots/a.b_c-D?wait_ms=30000", nil)
	if removed, failed, err := c.ReleaseSnapshots(t.Context(), "r", "k", 0, ""); removed != 7 || failed != 1 || err != nil {
		t.Errorf("got %d, %d, %v", removed, failed, err)
	}
	check("release", "/worker/snapshots/release", map[string]any{"repo_url": "r", "key": "k", "lease_epoch": 0., "keep": nil})

	path = ""
	for _, id := range []string{"", ".", "..", "a/b", "a b", "a%2f", "ä", "a\n", strings.Repeat("a", 301)} {
		if _, err := c.SnapshotState(t.Context(), "s", id, 0); err == nil || id != "" && len(id) > 2 && strings.Contains(err.Error(), id) {
			t.Errorf("the id %.20q: %v", id, err)
		}
	}
	if _, err := c.CreateSession(t.Context(), "k", daemon.NewSession{Repo: "r", SnapshotFrom: "a"}); err == nil {
		t.Error("a session from a snapshot has no key")
	}
	if path != "" {
		t.Errorf("a request went out to %s", path)
	}
}

func TestBrokenSnapshots(t *testing.T) {
	for _, body := range []string{`{}`, `{"id":"a/b","state":"stored"}`, `{"id":"a","state":"new"}`} {
		c := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) })
		if s, err := c.TakeSnapshot(t.Context(), "s", daemon.TakeSnapshot{}); err == nil || s != (daemon.Snapshot{}) {
			t.Errorf("%s: %+v, %v", body, s, err)
		}
	}
}

// awman may take longer than usual if it was asked to wait, but the caller's
// deadline still counts.
func TestSnapshotPatience(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client().(*daemon.Client)
	id := snapshots(t, c, key, "")
	d.HoldSnapshots(true)
	c.SetLimits(20*time.Millisecond, time.Minute)
	time.AfterFunc(200*time.Millisecond, func() { d.HoldSnapshots(false) })
	if s, err := c.TakeSnapshot(t.Context(), id, daemon.TakeSnapshot{Wait: true}); err != nil || s.State != daemon.SnapshotStored {
		t.Errorf("got %+v, %v", s, err)
	}
	d.HoldSnapshots(true)
	d.SetFiles(id, "x")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err := c.TakeSnapshot(ctx, id, daemon.TakeSnapshot{Wait: true}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the caller's deadline: %v", err)
	}
}

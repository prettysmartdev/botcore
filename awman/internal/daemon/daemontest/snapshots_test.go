package daemontest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

const (
	repo = "https://example.com/app.git"
	key  = "thread-42"
)

func newSnapshots(t *testing.T, c daemon.API, from string) string {
	t.Helper()
	s, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{Repo: repo, Branch: "b", SnapshotKey: key, SnapshotFrom: from})
	if err != nil {
		t.Fatal(err)
	}
	return s.ID
}

// save sets a session's files and takes a snapshot of them.
func save(t *testing.T, d *Daemon, c daemon.API, session, files string, s daemon.TakeSnapshot) daemon.Snapshot {
	t.Helper()
	d.SetFiles(session, files)
	got, err := c.TakeSnapshot(t.Context(), session, s)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// held lists the files of the stored snapshots.
func held(d *Daemon) (out []string) {
	for _, s := range d.Snapshots(repo, key) {
		if s.State == daemon.SnapshotStored {
			out = append(out, s.Files)
		}
	}
	return out
}

func waiting(epoch uint64) daemon.TakeSnapshot { return daemon.TakeSnapshot{Epoch: epoch, Wait: true} }

func TestSnapshotEpochs(t *testing.T) {
	d := Start(t)
	c := d.Client()
	id := newSnapshots(t, c, "")
	first := save(t, d, c, id, "one", waiting(3))
	// A session sees an epoch also if nothing has changed.
	if s := save(t, d, c, id, "one", waiting(4)); s.Changed || s.ID != first.ID {
		t.Errorf("got %+v", s)
	}
	if _, err := c.TakeSnapshot(t.Context(), id, waiting(3)); daemon.Code(err) != "lease_lost" {
		t.Errorf("a lower epoch than before: %v", err)
	}
	next := newSnapshots(t, c, first.ID)
	if _, err := c.TakeSnapshot(t.Context(), next, waiting(2)); daemon.Code(err) != "lease_lost" {
		t.Errorf("a lower epoch than that of from: %v", err)
	}
	// Another key has its own epochs, also if it starts from this one.
	s, err := c.CreateSession(t.Context(), "k", daemon.NewSession{Repo: repo, Branch: "b", SnapshotKey: "fork", SnapshotFrom: first.ID})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.TakeSnapshot(t.Context(), s.ID, waiting(0)); err != nil || !got.Changed || d.Files(s.ID) != "one" {
		t.Errorf("another key: %+v, %v", got, err)
	}
	got := d.Snapshots(repo, key)
	if want := (StoredSnapshot{ID: first.ID, State: daemon.SnapshotStored, Files: "one", Session: id, Epoch: 3}); len(got) != 1 || got[0] != want {
		t.Errorf("got %+v", got)
	}
}

func TestSnapshotUnchanged(t *testing.T) {
	d := Start(t)
	c := d.Client()
	id := newSnapshots(t, c, "")
	first := save(t, d, c, id, "one", waiting(1))
	next := newSnapshots(t, c, first.ID)
	s := save(t, d, c, next, "one", waiting(2))
	if s.Changed || s.ID != first.ID || s.State != daemon.SnapshotStored {
		t.Errorf("since from: %+v", s)
	}
	if s, err := c.SnapshotState(t.Context(), next, first.ID, 0); err != nil || s.State != daemon.SnapshotStored {
		t.Errorf("the state of it: %+v, %v", s, err)
	}

	d.HoldSnapshots(true)
	pending := save(t, d, c, id, "two", daemon.TakeSnapshot{Epoch: 1})
	if s := save(t, d, c, id, "two", daemon.TakeSnapshot{Epoch: 1}); s.Changed || s.ID != pending.ID || s.State != daemon.SnapshotPending {
		t.Errorf("since one that is pending: %+v", s)
	}
	d.FailSnapshots("push_failed")
	d.HoldSnapshots(false)
	d.FailSnapshots("")
	if s, err := c.SnapshotState(t.Context(), id, pending.ID, 0); err != nil || s.FailureCode != "push_failed" {
		t.Errorf("got %+v, %v", s, err)
	}
	if s := save(t, d, c, id, "two", waiting(1)); !s.Changed || s.ID == pending.ID || s.State != daemon.SnapshotStored {
		t.Errorf("since one that failed: %+v", s)
	}
}

// A snapshot that was released is never named again: a session that has not
// changed since gets a new one.
func TestSnapshotUnchangedAfterARelease(t *testing.T) {
	d := Start(t)
	c := d.Client()
	id := newSnapshots(t, c, "")
	first := save(t, d, c, id, "one", waiting(1))
	if removed, failed, err := c.ReleaseSnapshots(t.Context(), repo, key, 1, ""); removed != 1 || failed != 0 || err != nil {
		t.Fatalf("the release: %d, %d, %v", removed, failed, err)
	}
	s := save(t, d, c, id, "one", waiting(1))
	if !s.Changed || s.ID == first.ID || s.State != daemon.SnapshotStored {
		t.Errorf("after the release: %+v, want a new snapshot", s)
	}
	if got := d.Snapshots(repo, key); len(got) != 1 || got[0].ID != s.ID {
		t.Errorf("awman has %+v", got)
	}
}

func TestBusyReleases(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.BusyReleases(1)
	if _, _, err := c.ReleaseSnapshots(t.Context(), repo, key, 1, ""); daemon.Code(err) != "worker_busy" {
		t.Errorf("the first release: %v, want worker_busy", err)
	}
	if _, _, err := c.ReleaseSnapshots(t.Context(), repo, key, 1, ""); err != nil {
		t.Errorf("the second release: %v", err)
	}
}

func TestSnapshotPruning(t *testing.T) {
	d := Start(t)
	c := d.Client()
	id := newSnapshots(t, c, "")
	save(t, d, c, id, "one", waiting(1))
	second := save(t, d, c, id, "two", waiting(1))
	save(t, d, c, id, "three", daemon.TakeSnapshot{Epoch: 1, Wait: true, Stored: second.ID})
	if got := held(d); !slices.Equal(got, []string{"two", "three"}) {
		t.Errorf("got %v", got)
	}
	d.LoseSnapshot(second.ID)
	save(t, d, c, id, "four", daemon.TakeSnapshot{Epoch: 1, Wait: true, Stored: second.ID})
	if got := held(d); !slices.Equal(got, []string{"three", "four"}) {
		t.Errorf("with one that is gone: %v", got)
	}
}

// Two daemons are two machines with the same remote.
func TestSharedSnapshots(t *testing.T) {
	a, b := Start(t), Start(t)
	b.ShareSnapshots(a)
	ca, cb := a.Client(), b.Client()
	old := newSnapshots(t, ca, "")
	first := save(t, a, ca, old, "one", waiting(1))
	next := newSnapshots(t, cb, first.ID)
	if b.Files(next) != "one" {
		t.Fatalf("the other machine has %q", b.Files(next))
	}
	second := save(t, b, cb, next, "two", waiting(2))
	if !slices.Equal(held(a), []string{"one", "two"}) || !slices.Equal(held(b), held(a)) {
		t.Errorf("got %v and %v", held(a), held(b))
	}

	// The first machine has lost the lease. It can neither store nor remove.
	if s := save(t, a, ca, old, "late", waiting(1)); s.State != daemon.SnapshotFailed || s.FailureCode != "lease_lost" {
		t.Errorf("a late snapshot: %+v", s)
	}
	for _, keep := range []string{"", second.ID} {
		if _, _, err := ca.ReleaseSnapshots(t.Context(), repo, key, 1, keep); err != nil || !slices.Equal(held(b), []string{"two"}) {
			t.Errorf("a late release: %v, left %v", err, held(b))
		}
	}
	if n, _, err := cb.ReleaseSnapshots(t.Context(), repo, key, 2, ""); err != nil || n != 1 || len(held(a)) != 0 {
		t.Errorf("released %d, %v", n, err)
	}
}

func TestSnapshotsOverARestart(t *testing.T) {
	d := Start(t)
	c := d.Client()
	id := newSnapshots(t, c, "")
	stored := save(t, d, c, id, "one", waiting(1))
	d.HoldSnapshots(true)
	pending := save(t, d, c, id, "two", daemon.TakeSnapshot{Epoch: 1})
	failed := make(chan error, 1)
	go func() {
		_, err := c.SnapshotState(context.Background(), id, pending.ID, 30*time.Second)
		failed <- err
	}()
	time.Sleep(20 * time.Millisecond)
	d.Kill()
	if err := <-failed; err == nil {
		t.Error("a dead daemon answered")
	}
	d.HoldSnapshots(false)
	d.Restart()
	if s, err := c.SnapshotState(t.Context(), id, pending.ID, 0); err != nil || s.State != daemon.SnapshotFailed || s.FailureCode != "daemon_restarted" {
		t.Errorf("the pending one: %+v, %v", s, err)
	}
	if s, err := c.SnapshotState(t.Context(), id, stored.ID, 0); err != nil || s.State != daemon.SnapshotStored || !slices.Equal(held(d), []string{"one"}) {
		t.Errorf("the stored one: %+v, %v", s, err)
	}
	if s := save(t, d, c, id, "two", waiting(1)); !s.Changed || s.State != daemon.SnapshotStored {
		t.Errorf("a new one: %+v", s)
	}
}

func TestSnapshotOfAClosedSession(t *testing.T) {
	d := Start(t)
	c := d.Client()
	id := newSnapshots(t, c, "")
	d.HoldSnapshots(true)
	pending := save(t, d, c, id, "one", daemon.TakeSnapshot{})
	if err := c.CloseSession(t.Context(), id, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	if s, err := c.SnapshotState(t.Context(), id, pending.ID, time.Second); err != nil || s.FailureCode != "session_closed" {
		t.Errorf("got %+v, %v", s, err)
	}
	if _, err := c.TakeSnapshot(t.Context(), id, daemon.TakeSnapshot{}); daemon.Code(err) != "session_not_found" {
		t.Errorf("taking another: %v", err)
	}
}

func TestSnapshotsOff(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.SnapshotsOff(true)
	id := newSnapshots(t, c, "")
	if s, err := c.Session(t.Context(), id); err != nil || s.SnapshotKey != "" {
		t.Errorf("the session: %+v, %v", s, err)
	}
	if _, err := c.TakeSnapshot(t.Context(), id, daemon.TakeSnapshot{}); daemon.Code(err) != "snapshots_not_enabled" {
		t.Errorf("taking one: %v", err)
	}
	if _, _, err := c.ReleaseSnapshots(t.Context(), repo, key, 1, ""); daemon.Code(err) != "not_found" {
		t.Errorf("releasing: %v", err)
	}
}

// The agent changes the files of its session, until its sandbox is gone.
func TestWrite(t *testing.T) {
	d := Start(t)
	c := d.Client()
	late := make(chan error, 1)
	d.Agent(func(ctx context.Context, r *Run) error {
		if err := r.Write(r.Prompt); err != nil || r.Prompt != "two" {
			return err
		}
		<-ctx.Done()
		late <- r.Write("late")
		return ctx.Err()
	})
	id := newSnapshots(t, c, "")
	ended(t, c, submit(t, c, id, "", "one"))
	if got := d.Files(id); got != "one" {
		t.Errorf("got %q", got)
	}
	two := submit(t, c, id, "", "two")
	wait(t, "the files", func() bool { return d.Files(id) == "two" })
	if err := c.Cancel(t.Context(), two); err != nil {
		t.Fatal(err)
	}
	if err := <-late; !errors.Is(err, ErrGone) || d.Files(id) != "two" {
		t.Errorf("after the sandbox: %v, %q", err, d.Files(id))
	}
}

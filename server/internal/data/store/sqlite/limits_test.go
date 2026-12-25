package sqlite

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

func newThread(t *testing.T, s *Store) string {
	t.Helper()
	th, err := s.CreateThread(t.Context(), store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Submit(t.Context(), th.ID, store.Submission{}); err != nil {
		t.Fatal(err)
	}
	return th.ID
}

// When the host's clock is set forward, owners that are alive keep their
// threads, and a lease of one that is gone still runs out.
func TestClockIsSet(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "x.db"), busyTimeout)
	ctx := t.Context()
	var ran, set time.Duration
	began := time.Now()
	s.clock.read = func() (time.Time, time.Duration) { return began.Add(ran + set), ran }
	alive, gone := newThread(t, s), newThread(t, s)
	leases := map[string]*model.Lease{}
	for _, thread := range []string{alive, gone} {
		l, err := s.Claim(ctx, thread, "w", time.Minute)
		if err != nil || l == nil {
			t.Fatal(l, err)
		}
		leases[thread] = l
		// A lease is renewed for a turn that its owner has accepted.
		if err := s.Fenced(ctx, *l, func(f store.Fenced) error {
			head, err := f.HeadTurn(ctx)
			if err == nil {
				_, err = f.StartTurn(ctx, head.ID, "", model.Capabilities{})
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	expired := func(thread string) bool {
		t.Helper()
		p, err := s.Peek(ctx, thread)
		if err != nil {
			t.Fatal(err)
		}
		l, err := s.Claim(ctx, thread, "thief", time.Minute)
		if err != nil || p.LeaseExpired != (l != nil) {
			t.Fatalf("expired %v, claimed %v, %v", p.LeaseExpired, l, err)
		}
		return p.LeaseExpired
	}
	renew := func() {
		t.Helper()
		if _, err := s.Renew(ctx, []model.Lease{*leases[alive]}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	ran += 10 * time.Second
	set += time.Hour
	if expired(alive) || expired(gone) {
		t.Fatal("a lease ran out because the clock was set")
	}
	if n, err := s.Held(ctx, "w"); err != nil || n != 2 {
		t.Errorf("the owner has %d threads, %v; want 2", n, err)
	}
	if n, err := s.HeldBy(ctx, []string{"w"}); err != nil || n["w"] != 2 {
		t.Errorf("the owner has %v threads, %v; want 2", n, err)
	}
	renew()
	ran += 40 * time.Second // 50 s after the claims
	if expired(alive) || expired(gone) {
		t.Fatal("a lease ran out too soon")
	}
	renew()
	ran += 30 * time.Second // past the lease of the one that is gone
	if expired(alive) || !expired(gone) {
		t.Fatal("only the lease that nobody renewed must run out")
	}
	ran += 2 * time.Minute
	if !expired(alive) {
		t.Error("a lease lasts for good after the clock was set")
	}
}

// A process that never gave out a lease keeps to those of others too, once it
// knows how long they last.
func TestClockIsSetWhereNothingWasClaimed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	ctx := t.Context()
	a, b := openTest(t, path, busyTimeout), openTest(t, path, busyTimeout)
	var ran, set time.Duration
	began := time.Now()
	for _, s := range []*Store{a, b} {
		s.SetLease(time.Minute)
		s.clock.read = func() (time.Time, time.Duration) { return began.Add(ran + set), ran }
	}
	thread := newThread(t, a)
	if l, err := a.Claim(ctx, thread, "w", time.Minute); err != nil || l == nil {
		t.Fatal(l, err)
	}
	look := func() {
		t.Helper()
		if l, err := b.Claim(ctx, thread, "thief", time.Minute); err != nil || l != nil {
			t.Fatalf("claimed %v, %v; want the thread left to its owner", l, err)
		}
	}
	if _, err := b.Peek(ctx, thread); err != nil { // its sweeps read the clock
		t.Fatal(err)
	}
	set += time.Hour
	if p, err := b.Peek(ctx, thread); err != nil || p.LeaseExpired {
		t.Fatalf("expired %v, %v", p.LeaseExpired, err)
	}
	ran += 5 * time.Second
	look()
}

// An older copy that takes the place of the file raises the generation once.
func TestOlderCopyIsNoticed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	if fileID(t.TempDir()) == "" {
		t.Skip("files have no identity here")
	}
	ctx := t.Context()
	tail := func(s *Store) store.Page {
		t.Helper()
		p, err := s.Tail(ctx, model.Position{}, 10)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	s := openTest(t, path, busyTimeout)
	if err := s.NoteFile(ctx); err != nil { // as a migration does
		t.Fatal(err)
	}
	before := tail(s)
	if before.Raised != "" {
		t.Errorf("a new file: raised %s", before.Raised)
	}
	reopen := func(change func()) *Store {
		t.Helper()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		change()
		s = openTest(t, path, busyTimeout)
		return s
	}
	if p := tail(reopen(func() {})); p.Generation != before.Generation || p.Raised != "" {
		t.Errorf("the same file: generation %d after %d, %q", p.Generation, before.Generation, p.Raised)
	}
	backup := path + ".backup"
	reopen(func() {
		copyFile(t, path, backup)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		copyFile(t, backup, path)
	})
	other := openTest(t, path, busyTimeout) // a second process
	first, second := tail(s), tail(other)
	if first.Generation <= before.Generation || first.Raised == "" || second.Generation != first.Generation || second.Raised != "" {
		t.Errorf("a copy: generations %d, %q and %d, %q after %d; want it raised once",
			first.Generation, first.Raised, second.Generation, second.Raised, before.Generation)
	}
	if p := tail(s); p.Generation != first.Generation || p.Raised != "" {
		t.Errorf("the next read: generation %d, %q", p.Generation, p.Raised)
	}
}

// A copy that was made before anybody read a feed doesn't say which file it is
// from. The original may have given out cursors since.
func TestCopyFromBeforeTheFirstReadIsNoticed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	if fileID(t.TempDir()) == "" {
		t.Skip("files have no identity here")
	}
	ctx := t.Context()
	s := openTest(t, path, busyTimeout)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	copyFile(t, path, path+".backup")
	s = openTest(t, path, busyTimeout)
	before, err := s.Tail(ctx, model.Position{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	copyFile(t, path+".backup", path)
	s = openTest(t, path, busyTimeout)
	// Both were raised from the same number, so either can be the higher one.
	if p, err := s.Tail(ctx, model.Position{}, 10); err != nil || p.Generation == before.Generation || p.Raised == "" {
		t.Errorf("generation %d, %q, %v after %d; want it raised", p.Generation, p.Raised, err, before.Generation)
	}
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	in, err := os.Open(from)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

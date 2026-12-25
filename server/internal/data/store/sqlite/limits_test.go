package sqlite

import (
	"errors"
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

// tail reads a page as the engine does: it has the store write down that the
// generation belongs to another file, and then reads again. raised says whether
// that raised the generation.
func tail(t *testing.T, s *Store) (p store.Page, raised bool) {
	t.Helper()
	p, err := s.Tail(t.Context(), model.Position{}, 10)
	var c *store.HistoryChanged
	if errors.As(err, &c) {
		if raised, err = s.NoteHistory(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		p, err = s.Tail(t.Context(), model.Position{}, 10)
	}
	if err != nil {
		t.Fatal(err)
	}
	return p, raised
}

// An older copy that takes the place of the file raises the generation once.
func TestOlderCopyIsNoticed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	if fileID(t.TempDir()) == "" {
		t.Skip("files have no identity here")
	}
	s := openTest(t, path, busyTimeout)
	if err := s.NoteFile(t.Context()); err != nil { // as a migration does
		t.Fatal(err)
	}
	before, raised := tail(t, s)
	if raised {
		t.Error("a new file: raised")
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
	if p, raised := tail(t, reopen(func() {})); p.Generation != before.Generation || raised {
		t.Errorf("the same file: generation %d after %d, raised %v", p.Generation, before.Generation, raised)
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
	// Both have seen it before either writes it down.
	var changed [2]*store.HistoryChanged
	for i, s := range []*Store{s, other} {
		if _, err := s.Tail(t.Context(), model.Position{}, 10); !errors.As(err, &changed[i]) {
			t.Fatalf("a copy: %v; want HistoryChanged", err)
		}
	}
	for i, s := range []*Store{s, other} {
		if raised, err := s.NoteHistory(t.Context(), changed[i]); err != nil || raised != (i == 0) {
			t.Errorf("process %d raised: %v, %v; want it raised by the first alone", i, raised, err)
		}
	}
	first, again := tail(t, s)
	second, late := tail(t, other)
	if first.Generation <= before.Generation || second.Generation != first.Generation || again || late {
		t.Errorf("a copy: generations %d and %d after %d, raised again %v, %v",
			first.Generation, second.Generation, before.Generation, again, late)
	}
}

// A copy that was made before anybody read a feed doesn't say which file it is
// from. The original may have given out cursors since.
func TestCopyFromBeforeTheFirstReadIsNoticed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	if fileID(t.TempDir()) == "" {
		t.Skip("files have no identity here")
	}
	s := openTest(t, path, busyTimeout)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	copyFile(t, path, path+".backup")
	s = openTest(t, path, busyTimeout)
	before, _ := tail(t, s)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	copyFile(t, path+".backup", path)
	s = openTest(t, path, busyTimeout)
	// Both were raised from the same number, so either can be the higher one.
	if p, raised := tail(t, s); p.Generation == before.Generation || !raised {
		t.Errorf("generation %d, raised %v after %d; want it raised", p.Generation, raised, before.Generation)
	}
}

// Reading a feed changes nothing, also not in a file that took another's place.
func TestFeedReadsWriteNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	if fileID(t.TempDir()) == "" {
		t.Skip("files have no identity here")
	}
	ctx := t.Context()
	s := openTest(t, path, busyTimeout)
	if err := s.NoteFile(ctx); err != nil {
		t.Fatal(err)
	}
	row := func() (r struct {
		generation, deletes int64
		file                string
	}) {
		if err := s.reader().get(ctx, []any{&r.generation, &r.deletes, &r.file}, `SELECT generation, deletes, file FROM feed`); err != nil {
			t.Fatal(err)
		}
		return r
	}
	before := row()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	copyFile(t, path, path+".backup")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	copyFile(t, path+".backup", path)
	s = openTest(t, path, busyTimeout)
	for range 2 {
		for name, read := range map[string]func() (store.Page, error){
			"Tail": func() (store.Page, error) { return s.Tail(ctx, model.Position{}, 10) },
			"Feed": func() (store.Page, error) {
				return s.Feed(ctx, model.Selector{Under: model.Scope{"acme"}}, model.Position{}, 10)
			},
		} {
			p, err := read()
			var c *store.HistoryChanged
			if !errors.As(err, &c) || c.Generation != before.generation || c.Was.File != before.file || c.Is.File != fileID(path) || c.Moved || c.Noted || p.Generation != 0 {
				t.Errorf("%s: %+v, %v; want no page, and HistoryChanged from the old file to this one", name, p, err)
			}
			if after := row(); after != before {
				t.Errorf("the row in feed was %+v and is %+v after %s", before, after, name)
			}
		}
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

package daemontest

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// method is how the stand-in says that it stores snapshots. An id starts with
// it.
const method = "git-refs"

// StoredSnapshot is what a test can see of a snapshot.
type StoredSnapshot struct {
	// State is as in daemon.Snapshot, and Session the one that took it.
	ID, State, Files, Session string
	Epoch                     uint64
}

// place is where snapshots are kept together.
type place struct{ repo, key string }

// snapshot is awman's record of one. Once it is stored, the store has a copy,
// and the record stays as it is if that copy is removed.
type snapshot struct {
	StoredSnapshot
	// number counts the snapshots of the whole process, so that those of two
	// daemons have an order.
	number        uint64
	code, message string // of the failure
	// base is what the session's branch held on the remote when the session
	// last had it: what the snapshot's files are a change of.
	base string
}

// older orders snapshots as awman does: a higher epoch is always newer.
func older(a, b snapshot) int {
	return cmp.Or(cmp.Compare(a.Epoch, b.Epoch), cmp.Compare(a.number, b.number))
}

// store is what the remote repositories hold. Several daemons can use it. Its
// lock is taken after a daemon's, and never the other way round.
type store struct {
	mu    sync.Mutex
	last  uint64
	lists map[place][]snapshot // each with the oldest first
	// branches has the files of each branch that was pushed.
	branches map[branch]string
	// holds has the snapshots that the newest commit of each branch came after:
	// those of the session that pushed it.
	holds map[branch]map[string]bool
}

// branch is a branch of a remote repository.
type branch struct{ repo, name string }

func newStore() *store {
	return &store{lists: map[place][]snapshot{}, branches: map[branch]string{}, holds: map[branch]map[string]bool{}}
}

func (s *store) pushed(b branch, files string, after []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.branches[b] = files
	// Whoever pushes on top takes nothing away from what the branch came
	// after.
	if s.holds[b] == nil {
		s.holds[b] = map[string]bool{}
	}
	for _, id := range after {
		s.holds[b][id] = true
	}
}

func (s *store) branch(b branch) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.branches[b]
}

// held reports whether the newest commit of a branch came after a snapshot.
func (s *store) held(b branch, id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.holds[b][id]
}

func (s *store) number() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last++
	return s.last
}

func (s *store) list(p place) []snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.lists[p])
}

// find returns a snapshot of a repository, under whatever key.
func (s *store) find(repo, id string) (snapshot, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, list := range s.lists {
		if i := slices.IndexFunc(list, func(o snapshot) bool { return o.ID == id }); p.repo == repo && i >= 0 {
			return list[i], true
		}
	}
	return snapshot{}, false
}

// put stores a snapshot, unless there is one with a higher epoch. Then somebody
// else holds the key by now.
func (s *store) put(p place, n snapshot) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.lists[p]
	if len(list) > 0 && list[len(list)-1].Epoch > n.Epoch {
		return false
	}
	list = append(list, n)
	slices.SortFunc(list, older)
	s.lists[p] = list
	return true
}

// prune removes what is older than keep, or everything if keep is empty, but
// nothing with a higher epoch than the given one. found is false if keep isn't
// there, and then nothing is removed.
func (s *store) prune(p place, keep string, epoch uint64) (removed int, found bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.lists[p]
	end := len(list)
	if keep != "" {
		if end = slices.IndexFunc(list, func(o snapshot) bool { return o.ID == keep }); end < 0 {
			return 0, false
		}
	}
	var left []snapshot
	for i, o := range list {
		if i >= end || o.Epoch > epoch {
			left = append(left, o)
		}
	}
	s.lists[p] = left
	return len(list) - len(left), true
}

func (s *store) lose(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, list := range s.lists {
		s.lists[p] = slices.DeleteFunc(list, func(o snapshot) bool { return o.ID == id })
	}
}

// ShareSnapshots has d keep its snapshots and pushed branches where other does,
// as two machines do that work with the same remote repositories. Each daemon
// still has its own sessions, and a snapshot that is pending or failed is only
// known to the daemon that took it. Call it before d has taken any: those stay
// behind.
func (d *Daemon) ShareSnapshots(other *Daemon) {
	other.mu.Lock()
	shared := other.store
	other.mu.Unlock()
	d.set(func() { d.store = shared })
}

// SnapshotsOff makes the stand-in an awman that has no snapshots. Its status
// doesn't list them, and a new session ignores that it was asked for them, so
// that taking one is refused with snapshots_not_enabled. Releasing them is
// refused with not_found.
func (d *Daemon) SnapshotsOff(on bool) {
	d.set(func() { d.snapshotsOff = on })
}

// HoldSnapshots keeps new snapshots pending until it is called with false.
func (d *Daemon) HoldSnapshots(on bool) {
	d.set(func() {
		d.holdSnapshots = on
		if !d.up {
			// They fail when the daemon starts again.
			return
		}
		var pending []*snapshot
		for _, s := range d.sessions {
			for _, n := range s.snapshots {
				if n.State == daemon.SnapshotPending {
					pending = append(pending, n)
				}
			}
		}
		slices.SortFunc(pending, func(a, b *snapshot) int { return cmp.Compare(a.number, b.number) })
		for _, n := range pending {
			d.push(d.session(n.Session), n)
		}
	})
}

// EndSnapshot ends one snapshot that HoldSnapshots keeps pending: it is stored, or
// fails with a code if there is one. The others stay as they are.
func (d *Daemon) EndSnapshot(id, code string) {
	d.set(func() {
		for _, s := range d.sessions {
			for _, n := range s.snapshots {
				if n.ID != id || n.State != daemon.SnapshotPending {
					continue
				}
				hold, fail := d.holdSnapshots, d.failSnapshots
				d.holdSnapshots, d.failSnapshots = false, code
				d.push(s, n)
				d.holdSnapshots, d.failSnapshots = hold, fail
				return
			}
		}
		d.t.Errorf("ending the snapshot %q, which isn't pending", id)
	})
}

// Look has each new snapshot take the files that fn finds in the session's clone
// at that moment. Without it, a snapshot has what the agent said last with
// Run.Write. If ok is false, there is no clone to look into.
func (d *Daemon) Look(fn func(session string) (files string, ok bool)) {
	d.set(func() { d.look = fn })
}

// BusyReleases has awman refuse the next n requests to release snapshots, as it
// does when too many are under way.
func (d *Daemon) BusyReleases(n int) {
	d.set(func() { d.busyReleases = n })
}

// MissFiles has awman refuse every snapshot from now on because it would miss
// a file, such as one of a sparse checkout. An empty path ends it.
func (d *Daemon) MissFiles(path, reason string) {
	d.set(func() { d.incomplete = [2]string{path, reason} })
}

// FailSnapshots has every snapshot that ends from now on fail with a code, such
// as push_failed. An empty code ends it.
func (d *Daemon) FailSnapshots(code string) {
	d.set(func() { d.failSnapshots = code })
}

// LoseSnapshot removes a snapshot from the store without awman's doing. A
// session that is to start from it then fails its setup with
// snapshot_not_found.
func (d *Daemon) LoseSnapshot(id string) {
	d.set(func() { d.store.lose(id) })
}

// SetFiles sets what a session's clone holds. The stand-in has no real files,
// so this is any text that stands for them.
func (d *Daemon) SetFiles(session, files string) {
	d.set(func() {
		s := d.session(session)
		if s == nil {
			d.t.Errorf("setting the files of session %q, which isn't there", session)
			return
		}
		s.files = files
	})
}

// Files returns what a session's clone holds, or nothing if there is no such
// session.
func (d *Daemon) Files(session string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if s := d.session(session); s != nil {
		return s.files
	}
	return ""
}

// Branch returns the files of a branch as they were pushed last, or nothing if
// it never was. A session that starts from no snapshot starts with them.
func (d *Daemon) Branch(repo, name string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.store.branch(branch{repo, name})
}

// Snapshots lists the snapshots of a repository and key, the oldest first. One
// with a higher epoch counts as newer. Next to what the store holds, these are
// the ones that this daemon took and that are pending or have failed.
func (d *Daemon) Snapshots(repo, key string) []StoredSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	p := place{repo, key}
	list := d.store.list(p)
	for _, n := range d.unstored(p) {
		list = append(list, *n)
	}
	slices.SortFunc(list, older)
	out := make([]StoredSnapshot, len(list))
	for i, n := range list {
		out[i] = n.StoredSnapshot
	}
	return out
}

// Everything below needs the daemon's lock.

func (s *session) place() place { return place{s.repo, s.snapshotKey} }

// unstored returns this daemon's pending and failed snapshots of a place.
func (d *Daemon) unstored(p place) []*snapshot {
	var out []*snapshot
	for _, s := range d.sessions {
		for _, n := range s.snapshots {
			if s.place() == p && n.State != daemon.SnapshotStored {
				out = append(out, n)
			}
		}
	}
	return out
}

// isUnstored reports whether an id is of a pending or failed snapshot.
func (d *Daemon) isUnstored(p place, id string) bool {
	return slices.ContainsFunc(d.unstored(p), func(n *snapshot) bool { return n.ID == id })
}

// push ends a pending snapshot, as awman does when it has sent it to the remote.
func (d *Daemon) push(s *session, n *snapshot) {
	if d.holdSnapshots {
		return
	}
	if code := d.failSnapshots; code != "" {
		n.fail(code, "the snapshot could not be stored")
		return
	}
	n.State = daemon.SnapshotStored
	if !d.store.put(s.place(), *n) {
		n.fail("lease_lost", "the key has a snapshot with a higher lease_epoch")
	}
}

func (n *snapshot) fail(code, message string) {
	n.State, n.code, n.message = daemon.SnapshotFailed, code, message
}

// failPending fails what the session still had to store.
func (s *session) failPending(code, message string) {
	for _, n := range s.snapshots {
		if n.State == daemon.SnapshotPending {
			n.fail(code, message)
		}
	}
}

// enableSnapshots reads what a new session was asked for. The status is 0 if
// awman takes it.
func (s *session) enableSnapshots(key string, from *string) (int, any) {
	if n := utf8.RuneCountInString(key); n < 1 || n > 200 {
		return refuse(400, "snapshot_invalid", "snapshots.key must have 1 to 200 characters")
	}
	s.snapshotKey = key
	if from == nil {
		return 0, nil
	}
	if s.base != "" {
		return refuse(400, "snapshot_invalid", "snapshots.from and base_ref exclude each other")
	}
	id, status, refusal := parseID(*from)
	if status != 0 {
		return status, refusal
	}
	s.snapshotFrom = *from
	if id.key == keyHash(key) {
		s.epoch = id.epoch
	}
	return 0, nil
}

// fetch ends the setup of a session: it gets the files that the session starts
// with.
func (d *Daemon) fetch(s *session) {
	s.setup = daemon.SetupReady
	now := d.store.branch(branch{s.repo, s.branch})
	s.remote = now
	if s.snapshotFrom == "" {
		s.files = now
		return
	}
	n, ok := d.store.find(s.repo, s.snapshotFrom)
	if !ok {
		s.setup, s.setupStage = daemon.SetupFailed, "snapshot"
		s.setupCode, s.setupError = "snapshot_not_found", "the snapshot to start from could not be fetched"
		return
	}
	// The branch can have moved on since the snapshot was taken. awman then
	// merges the two, so that the session can push.
	// A branch whose newest commit came after the snapshot has all of it, and
	// what was done since: the session starts from the branch. Otherwise
	// someone else pushed, and awman merges the two so that the session can
	// push.
	if d.store.held(branch{s.repo, s.branch}, n.ID) {
		s.files = now
	} else {
		s.files = merge(n.base, n.Files, now)
	}
	if id, _, _ := parseID(n.ID); id.key == keyHash(s.snapshotKey) && s.files == n.Files {
		s.snapshots = append(s.snapshots, &n)
	}
}

// parts is what an id says.
type parts struct {
	key   string // its keyHash
	epoch uint64
}

var (
	idShape = regexp.MustCompile(`^[A-Za-z0-9._-]{1,300}$`)
	ownID   = regexp.MustCompile(`^` + method + `\.1\.([0-9a-f]{12})\.([0-9]+)\.[0-9a-f]{32}$`)
)

// keyHash stands for a key in an id, which can't hold every character of one.
func keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:6])
}

func snapshotID(key string, epoch uint64) string {
	_, random, _ := strings.Cut(newID("snapshot"), "_")
	return fmt.Sprintf("%s.1.%s.%d.%s", method, keyHash(key), epoch, random)
}

// parseID reads an id. The status is 0 if awman can read it.
func parseID(id string) (parts, int, any) {
	if name, _, ok := strings.Cut(id, "."); ok && name != "" && name != method && idShape.MatchString(id) {
		status, refusal := refuse(409, "snapshot_method_unavailable", "the snapshot was made with a method that this awman doesn't have")
		return parts{}, status, refusal
	}
	if m := ownID.FindStringSubmatch(id); m != nil {
		if epoch, err := strconv.ParseUint(m[2], 10, 64); err == nil {
			return parts{key: m[1], epoch: epoch}, 0, nil
		}
	}
	status, refusal := refuse(400, "snapshot_invalid", "the snapshot id can't be read")
	return parts{}, status, refusal
}

// checkKept checks an id that the caller wants to keep the snapshots from.
func checkKept(id, key string) (int, any) {
	got, status, refusal := parseID(id)
	if status == 0 && got.key != keyHash(key) {
		return refuse(400, "snapshot_invalid", "the snapshot id is of another key")
	}
	return status, refusal
}

// leaseEpoch reads a lease_epoch, which has to be there.
func leaseEpoch(raw json.RawMessage) (uint64, bool) {
	epoch, err := strconv.ParseUint(string(raw), 10, 64)
	return epoch, err == nil
}

func (n *snapshot) record() map[string]any {
	out := map[string]any{"id": n.ID, "state": n.State, "failure": nil}
	if n.State == daemon.SnapshotFailed {
		out["failure"] = map[string]any{"code": n.code, "message": n.message}
	}
	return out
}

// await waits until a snapshot's state is final, or for the limit if there is
// one. It gives the lock away in the meantime. If the daemon dies or the caller
// goes, the connection breaks.
func (d *Daemon) await(ctx context.Context, n *snapshot, limit <-chan time.Time) {
	life := d.life
	for over := false; !over && n.State == daemon.SnapshotPending; {
		changed := d.changed
		d.mu.Unlock()
		select {
		case <-changed:
		case <-limit:
			over = true
		case <-ctx.Done():
		}
		d.mu.Lock()
		if d.life != life || ctx.Err() != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

func (d *Daemon) takeSnapshot(r *http.Request) (int, any) {
	var in struct {
		Epoch  json.RawMessage `json:"lease_epoch"`
		Wait   *bool           `json:"wait"`
		Stored *string         `json:"stored"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return refuse(400, "invalid_request", "%v", err)
	}
	s := d.session(r.PathValue("id"))
	switch {
	case s == nil || s.status == closed:
		return refuse(404, "session_not_found", "Session '%s' not found", r.PathValue("id"))
	case s.snapshotKey == "":
		return refuse(409, "snapshots_not_enabled", "the session was created without snapshots")
	case s.status == closing:
		return refuse(409, "session_closing", "session is closing")
	case s.setup != daemon.SetupReady:
		return refuse(409, "session_not_ready", "session is not ready")
	}
	epoch, ok := leaseEpoch(in.Epoch)
	if !ok {
		return refuse(400, "snapshot_invalid", "lease_epoch must be a whole number from 0")
	}
	if in.Stored != nil {
		if status, refusal := checkKept(*in.Stored, s.snapshotKey); status != 0 {
			return status, refusal
		}
	}
	if d.lapse(s); s.lease != nil && s.lease.state != daemon.LeaseFreed && !d.leasesOff {
		// Of a session with an owner, only that one takes snapshots.
		if code := d.permit(s, &epoch); code != "" {
			return refuseLease(code)
		}
	}
	if epoch < s.epoch {
		return refuse(409, "lease_lost", "the session has seen a higher lease_epoch")
	}
	s.epoch = epoch
	if in.Stored != nil {
		if d.isUnstored(s.place(), *in.Stored) {
			return refuse(409, "snapshot_pending", "the snapshot in stored is not stored")
		}
		// It doesn't matter if that one is gone.
		d.store.prune(s.place(), *in.Stored, epoch)
	}

	if d.incomplete[0] != "" {
		return 409, map[string]any{
			"code": "snapshot_incomplete", "error": "the snapshot would miss " + d.incomplete[0],
			"details": map[string]any{"path": d.incomplete[0], "reason": d.incomplete[1]},
		}
	}
	if d.look != nil {
		if files, ok := d.look(s.id); ok {
			s.files = files
		}
	}
	wait := in.Wait == nil || *in.Wait
	var n *snapshot
	if len(s.snapshots) > 0 {
		n = s.snapshots[len(s.snapshots)-1]
	}
	changed := n == nil || n.Files != s.files || n.State == daemon.SnapshotFailed
	if !changed && n.State == daemon.SnapshotStored {
		// One that was released is never named again.
		_, there := d.store.find(s.repo, n.ID)
		changed = !there
	}
	// After a push of awman's own, the next snapshot is a new one, whatever
	// the files are.
	changed = changed || s.pushedSince
	if changed {
		s.pushedSince = false
	}
	var out map[string]any
	if changed {
		n = &snapshot{number: d.store.number(), StoredSnapshot: StoredSnapshot{
			ID: snapshotID(s.snapshotKey, epoch), State: daemon.SnapshotPending, Files: s.files, Session: s.id, Epoch: epoch,
		}, base: s.remote}
		s.snapshots = append(s.snapshots, n)
		// Whoever doesn't wait hears that it is pending, however fast it goes.
		out = n.record()
		d.push(s, n)
	}
	if wait {
		d.await(r.Context(), n, nil)
	}
	if wait || !changed {
		out = n.record()
	}
	out["changed"] = changed
	if out["state"] == daemon.SnapshotPending {
		return 202, out
	}
	return 200, out
}

func (d *Daemon) getSnapshot(r *http.Request) (int, any) {
	s, id := d.session(r.PathValue("id")), r.PathValue("snapshot")
	switch {
	case s == nil:
		return refuse(404, "session_not_found", "Session '%s' not found", r.PathValue("id"))
	case s.snapshotKey == "":
		return refuse(409, "snapshots_not_enabled", "the session was created without snapshots")
	}
	ms := 0
	if v := r.URL.Query().Get("wait_ms"); v != "" {
		var err error
		if ms, err = strconv.Atoi(v); err != nil || ms < 0 || ms > 30000 {
			return refuse(400, "invalid_request", "wait_ms must be between 0 and 30000")
		}
	}
	if _, status, refusal := parseID(id); status != 0 {
		return status, refusal
	}
	i := slices.IndexFunc(s.snapshots, func(n *snapshot) bool { return n.ID == id })
	if i < 0 {
		return refuse(404, "snapshot_not_found", "the session doesn't know the snapshot")
	}
	n := s.snapshots[i]
	if ms > 0 {
		limit := time.NewTimer(time.Duration(ms) * time.Millisecond)
		defer limit.Stop()
		d.await(r.Context(), n, limit.C)
	}
	return 200, n.record()
}

func (d *Daemon) releaseSnapshots(r *http.Request) (int, any) {
	if d.snapshotsOff {
		return refuse(404, "not_found", "resource not found")
	}
	var in struct {
		Repo  string          `json:"repo_url"`
		Key   string          `json:"key"`
		Epoch json.RawMessage `json:"lease_epoch"`
		// Keep is nil if it isn't there, and "null" if it is null.
		Keep json.RawMessage `json:"keep"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return refuse(400, "invalid_request", "%v", err)
	}
	epoch, ok := leaseEpoch(in.Epoch)
	var keep *string
	switch n := utf8.RuneCountInString(in.Key); {
	case in.Repo == "":
		return refuse(400, "invalid_request", "repo_url is required")
	case n < 1 || n > 200:
		return refuse(400, "snapshot_invalid", "key must have 1 to 200 characters")
	case !ok:
		return refuse(400, "snapshot_invalid", "lease_epoch must be a whole number from 0")
	case in.Keep == nil:
		return refuse(400, "invalid_request", "keep is required, and can be null")
	case json.Unmarshal(in.Keep, &keep) != nil:
		return refuse(400, "invalid_request", "keep must be a snapshot id or null")
	}
	if d.busyReleases > 0 {
		d.busyReleases--
		return refuse(409, "worker_busy", "too many requests of this kind are under way")
	}
	p, from := place{in.Repo, in.Key}, ""
	if keep != nil {
		if status, refusal := checkKept(*keep, in.Key); status != 0 {
			return status, refusal
		}
		if d.isUnstored(p, *keep) {
			return refuse(409, "snapshot_pending", "the snapshot in keep is not stored")
		}
		from = *keep
	}
	removed, found := d.store.prune(p, from, epoch)
	if !found {
		return refuse(404, "snapshot_not_found", "the snapshot in keep is not stored any more")
	}
	return 200, map[string]any{"removed": removed, "failed": 0}
}

// merge brings what a branch holds now into files that were a change of what
// it held before. Files that are a JSON object are merged name by name, and the
// change wins; others are put one after the other.
func merge(before, changed, now string) string {
	switch {
	case now == before:
		return changed
	case changed == before:
		return now
	}
	var was, mine, theirs map[string]json.RawMessage
	if json.Unmarshal([]byte(changed), &mine) != nil || json.Unmarshal([]byte(now), &theirs) != nil {
		return changed + "+" + now
	}
	_ = json.Unmarshal([]byte(before), &was)
	for name, file := range mine {
		if old, there := was[name]; !there || string(old) != string(file) {
			theirs[name] = file
		}
	}
	for name := range was {
		if _, there := mine[name]; !there {
			delete(theirs, name)
		}
	}
	out, _ := json.Marshal(theirs)
	return string(out)
}

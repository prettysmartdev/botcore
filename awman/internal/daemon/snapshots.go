package daemon

import (
	"context"
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

const (
	// takeLimit is how much longer than another call a snapshot may take that
	// the caller waits for, because awman sends the files to the remote first.
	takeLimit = 10 * time.Minute
	// saveLimit is the same for a snapshot that is only saved on this machine,
	// and for removing snapshots. Either can be a lot of work.
	saveLimit = time.Minute
	// releaseLimit is for the answer to a release. awman takes up to two
	// minutes for it when the remote is slow.
	releaseLimit = 150 * time.Second
	// maxStateWait is the longest that awman waits for a final state.
	maxStateWait = 30 * time.Second
)

var errSnapshotID = errors.New("not an id of a snapshot")

var snapshotIDs = regexp.MustCompile(`^[A-Za-z0-9._-]{1,300}$`)

// snapshotID reports whether an id has the shape that awman's have. The two
// that are left out would lead to another path.
func snapshotID(id string) bool {
	return snapshotIDs.MatchString(id) && id != "." && id != ".."
}

// TakeSnapshot takes a snapshot. The request can be sent twice if a connection
// breaks. The second answer then has the same snapshot, and Changed is false.
func (c *Client) TakeSnapshot(ctx context.Context, session string, t TakeSnapshot) (Snapshot, error) {
	path, err := item("/worker/sessions/", session, "/snapshots")
	if err != nil {
		return Snapshot{}, err
	}
	limit := saveLimit
	if t.Wait {
		limit = takeLimit
	}
	var w wireSnapshot
	if _, err := c.call(ctx, request{
		method: "POST", path: path, header: repeatable(), wait: limit,
		body: wireTakeSnapshot{Epoch: t.Epoch, Wait: t.Wait, Stored: t.Stored},
	}, &w); err != nil {
		return Snapshot{}, err
	}
	return w.snapshot()
}

// SnapshotState asks for the state of a snapshot. A wait outside of what awman
// takes is cut to it. The state can still be SnapshotPending after the wait.
func (c *Client) SnapshotState(ctx context.Context, session, id string, wait time.Duration) (Snapshot, error) {
	if !snapshotID(id) {
		return Snapshot{}, errSnapshotID
	}
	path, err := item("/worker/sessions/", session, "/snapshots/"+id)
	if err != nil {
		return Snapshot{}, err
	}
	wait = min(max(wait, 0), maxStateWait)
	var w wireSnapshot
	if _, err := c.call(ctx, request{
		method: "GET", path: path, wait: wait,
		query: url.Values{"wait_ms": {strconv.FormatInt(wait.Milliseconds(), 10)}},
	}, &w); err != nil {
		return Snapshot{}, err
	}
	s, err := w.snapshot()
	s.Changed = false
	return s, err
}

// ReleaseSnapshots removes the snapshots that nobody needs. failed counts those
// that awman could not remove. NotFound(err) means that keep isn't stored any
// more, and then nothing was removed.
func (c *Client) ReleaseSnapshots(ctx context.Context, repo, key string, epoch uint64, keep string) (removed, failed int, err error) {
	body := wireRelease{Repo: repo, Key: key, Epoch: epoch}
	if keep != "" {
		body.Keep = &keep
	}
	var w wireReleased
	if _, err := c.call(ctx, request{
		method: "POST", path: "/worker/snapshots/release", header: repeatable(), wait: releaseLimit, body: body,
	}, &w); err != nil {
		return 0, 0, err
	}
	return w.Removed, w.Failed, nil
}

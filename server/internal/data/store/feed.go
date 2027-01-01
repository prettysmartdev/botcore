package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Feeds is the part of Store that reads the log across threads.
//
// Every event has a position in feed order, which is fixed when it is stored.
// The positions of a thread's events rise with their numbers. An event that
// a transaction stores while a reader has already read past it would be
// missed, so a page ends where that can't happen any more: on Postgres, at the
// oldest open transaction that may store events. Nothing at or before a page's End will
// ever be added.
//
// The events of a deleted thread are gone from the feed too, and nothing takes
// their place.
type Feeds interface {
	// Tail reads the events of all threads after a position, at most limit of
	// them. With 0, it only finds the end. A page ends before that, and has More, when
	// it has PageBytes of data, and so do those of Feed.
	Tail(ctx context.Context, after model.Position, limit int) (Page, error)
	// Feed reads the events of the threads that a selector covers. It looks at
	// about limit events and returns those that match, so a page can be empty
	// and still have More after it.
	//
	// Neither of the two writes anything. If the database shows that it isn't the one
	// that the generation belongs to, for example because it was restored, both return
	// a *HistoryChanged and no page. The caller passes that to NoteHistory, unless it
	// is Noted, and reads again.
	Feed(ctx context.Context, sel model.Selector, after model.Position, limit int) (Page, error)
	// CatchUps makes room for n calls of Feed at once, or with 0 for as many as
	// suit the store, and returns how many there may be. It counts only before
	// the first read.
	CatchUps(n int) int
	// RaiseGeneration makes every cursor that is out there an old one, and
	// returns the new number. It is for a database that has lost commits or
	// was moved: it also makes the order of what is stored from now on follow
	// that of what is there.
	RaiseGeneration(ctx context.Context) (int64, error)
	// History is the one that the database has now. tracked is false if it can't
	// tell all that would show a restore.
	History(ctx context.Context) (now History, tracked bool, err error)
	// NoteHistory writes down what a HistoryChanged says. If the log was moved to
	// another cluster, that is all, and feeds can't be read until RaiseGeneration.
	// Otherwise it raises the generation, unless that isn't c.Generation any more
	// because somebody else has raised it, and says whether it did.
	NoteHistory(ctx context.Context, c *HistoryChanged) (raised bool, err error)
}

// PageBytes is about how much data of events a page of a feed has at most, because a
// reader keeps a whole page in memory. One event more than that is possible.
const PageBytes = 16 << 20

// History tells one history of a database from another. Where two differ, commits
// can have been lost or taken back in between. On Postgres it has all but File,
// and on SQLite only that.
type History struct {
	Cluster  string    // empty: unknown
	Timeline int64     // 0: unknown
	Since    time.Time // when Postgres began its statistics. Zero: unknown
	// The oids of the events table and of the database.
	Table, Database uint32
	File            string // empty: unknown
}

// String is for the log.
func (h History) String() string {
	if h.Table == 0 {
		return cmp.Or(h.File, "a file that was not noted")
	}
	timeline, since := "?", "?"
	if h.Timeline != 0 {
		timeline = fmt.Sprint(h.Timeline)
	}
	if !h.Since.IsZero() {
		since = h.Since.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("cluster %s, timeline %s, statistics %s, table %d, database %d", cmp.Or(h.Cluster, "?"), timeline, since, h.Table, h.Database)
}

// HistoryChanged says that the generation belongs to another history of the
// database than the one it has now, so its cursors can't be trusted. Tail and Feed
// return it instead of a page.
type HistoryChanged struct {
	// Generation is the one that belongs to Was.
	Generation int64
	Was, Is    History
	// Moved says that the log comes from another cluster. Only an operator can go
	// on from there, with RaiseGeneration.
	Moved bool
	// Noted says that the store has that written down already.
	Noted bool
}

func (c *HistoryChanged) Error() string {
	if c.Moved {
		return "the database was moved to another Postgres cluster, where the places in its log mean nothing"
	}
	return fmt.Sprintf("the database has another history than its generation: it was (%s) and is (%s)", c.Was, c.Is)
}

// Page is a part of a feed.
type Page struct {
	// Generation is the store's when the page was read.
	Generation int64
	Events     []Fed
	// To is how far the page got: every event of the feed after the position
	// it was read from, up to and including To, is in it.
	To model.Position
	// End is how far one could read at that moment.
	End model.Position
	// More says that the limit ended the page, and not End.
	More bool
	// Stored is how far End has to come until everything can be read that was
	// stored when the page was. It is after End while a transaction is open that
	// began before the last events and may store some too.
	Stored model.Position
	// Deletes is how many times threads were deleted. When it changes, events
	// that were read before may be those of a thread that is gone.
	Deletes int64
}

// Waiting says that the page got to the End, but that there are events after it,
// which can't be read yet because of an open transaction. That is only so for the
// pages of Tail: MergePages can put pages together that were read at different
// times, and then this isn't defined.
func (p Page) Waiting() bool { return !p.More && p.End.Before(p.Stored) }

// Fed is an event in a feed, and what a selector asks about its thread.
type Fed struct {
	model.Event
	At    model.Position
	Scope model.Scope
	Root  string
}

// SplitSelector turns a selector into the ids it names and its scopes, without a
// scope that another one contains.
func SplitSelector(sel model.Selector) (threads, trees []string, scopes []model.Scope) {
	var all []model.Scope
	for _, p := range sel.Parts() {
		switch {
		case p.Thread != "":
			threads = append(threads, p.Thread)
		case p.Tree != "":
			trees = append(trees, p.Tree)
		case len(p.Under) > 0:
			all = append(all, p.Under)
		}
	}
	slices.SortFunc(all, func(a, b model.Scope) int { return slices.Compare(a, b) })
	for _, s := range all {
		// Sorted, so the one that contains it is the last that was kept.
		if n := len(scopes); n == 0 || !scopes[n-1].Contains(s) {
			scopes = append(scopes, s)
		}
	}
	return threads, trees, scopes
}

// MergePages makes one page of pages that were read from the same position
// for the parts of a selector. It goes as far as the one that got least far.
// Pages read one after the other end at different places, and that covers it
// too.
func MergePages(pages []Page) Page {
	out := pages[0]
	for _, p := range pages[1:] {
		if p.To.Before(out.To) {
			out.To = p.To
		}
		if p.End.Before(out.End) {
			out.End = p.End
		}
		if p.Generation != out.Generation {
			// Raised in between. The older one makes the reader notice.
			out.Generation = min(out.Generation, p.Generation)
		}
		out.More = out.More || p.More
		if out.Stored.Before(p.Stored) {
			out.Stored = p.Stored
		}
		out.Events = append(out.Events, p.Events...)
	}
	slices.SortFunc(out.Events, func(a, b Fed) int {
		switch {
		case a.At.Before(b.At):
			return -1
		case b.At.Before(a.At):
			return 1
		}
		return 0
	})
	// Several parts can cover the same thread.
	out.Events = slices.CompactFunc(out.Events, func(a, b Fed) bool { return a.At == b.At })
	n := len(out.Events)
	for n > 0 && out.To.Before(out.Events[n-1].At) {
		n--
	}
	out.Events = out.Events[:n]
	return out
}

// Notifier carries short messages between the botcore instances on one
// database, through the database. A message can be lost, and nothing says so
// but a new call of ready. Anyone who may use the database can send one too, and
// hear them all, so a payload must hold nothing that is secret or is believed.
type Notifier interface {
	// Listen calls fn for each message until ctx or the connection ends, and
	// returns why. It calls ready when it has begun to listen: messages before
	// that are lost. The connection is one of its own.
	Listen(ctx context.Context, ready func(), fn func(payload string)) error
	// Sender opens a connection to send with.
	Sender(ctx context.Context) (Sender, error)
}

// Sender sends messages on a connection of its own. One goroutine uses it.
type Sender interface {
	Send(ctx context.Context, payload string) error
	Close()
}

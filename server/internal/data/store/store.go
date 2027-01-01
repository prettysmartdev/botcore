// Package store is the Store interface: everything that is one
// transaction. Every difference between databases is in the implementations
// below it, postgres and sqlite. What a transaction does on both of them the
// same way, SQL included, is in internal/ops.
//
// Rules every implementation keeps:
//
//   - Fencing. The only way to append an event, write the journal, save a
//     ref, spawn a child, write the outbox or change a turn that has an
//     owner is a method on Fenced. Fenced locks the thread's row where id,
//     epoch and owner match. No row is model.ErrLeaseLost and the whole
//     transaction rolls back.
//   - One writer per log. Submit, Answer, Cancel and Delete never append
//     to events. Neither does MoveInbox.
//   - Callers' transactions. A method that joins a transaction of the caller's
//     locks no thread and no tenant, and writes nothing that a feed delivers.
//   - Locks. A transaction locks all threads that it writes to before it
//     writes, and the function that it runs locks none. It gets all of them or
//     none, and waits with nothing held. Where it has to insist, it waits for the
//     deepest first, and for threads of one depth in the order of their ids.
//     Where only one transaction writes at a time, nothing locks a thread.
//   - No nesting. While a function given to Fenced or FencedTree runs, it
//     uses the Fenced it was given and calls no method of Store: where only
//     one transaction writes at a time, that would wait for itself.
//   - All or nothing. A statement that fails fails its transaction, even if
//     the function that ran it returns nil.
//   - Time. Leases and ready times use the database's clock. For a database
//     in a file, that is the clock of the one host that has it.
//   - Outages. A failure to reach the database, a connection it closed, a
//     lock it waited for too long, a serialisation failure or a deadlock is
//     returned wrapped in model.ErrUnavailable, so callers know a retry may
//     work.
//   - Values. What one database can't store, every implementation refuses
//     with model.ErrInvalid: text with a zero byte or that is not UTF-8, JSON
//     that model.CheckJSON refuses, and keys that are too long to index. How
//     long that is differs, and 2600 bytes always fit. JSON comes back with
//     the same meaning, and not always as the same text: SQLite keeps the
//     text, and Postgres orders keys, keeps the last of two that are the
//     same, and writes spaces and numbers its own way.
//   - Announcing. After a commit, and never in the transaction, the store
//     calls the function that SetAnnouncer was given with what others have to
//     hear of: see Committed. A transaction that rolls back announces nothing.
//
// A thread is claimable when ready_at <= now and it has no owner or its
// lease has run out. ready_at is null when the thread has nothing to do.
// Input that is queued behind a parked turn leaves it as it is.
// It stays set while a turn runs, so a thread whose runner died becomes
// claimable when the lease runs out.
//
// A runner may hold a thread idle: it keeps the lease and no turn runs. New
// work makes the thread ready, and only the owner can take it while the
// lease lives. A thread whose owner died while idle becomes claimable once
// it has work.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// ErrLocked is what MoveInbox returns when another transaction has the thread
// locked. It is a model.ErrUnavailable.
var ErrLocked = fmt.Errorf("%w: another transaction has the thread locked", model.ErrUnavailable)

// ErrThreadsLocked is what a write returns that couldn't have its threads in
// time, because others had them locked. Nothing of it was stored. It is a
// model.ErrUnavailable, and not an outage: the database answers.
var ErrThreadsLocked = fmt.Errorf("%w: the thread, or another one of its tree, is busy with other writes, so nothing was stored", model.ErrUnavailable)

// ErrNoConnection is the same for a write that didn't get to the database, because
// others used all the connections that there are for writes.
var ErrNoConnection = fmt.Errorf("%w: other writes use all of botcore's connections to its database, so nothing was stored", model.ErrUnavailable)

// early is how much sooner than the call a wait ends. For a call with little time
// left, that is a quarter of it.
const early = 250 * time.Millisecond

// WaitFor is how long a call under ctx that began then may wait: for most, or
// less if its own time is up sooner. Then it still gets a definite answer to its
// caller, who otherwise can't tell this from a botcore that is gone.
func WaitFor(ctx context.Context, began time.Time, most time.Duration) time.Duration {
	if end, ok := ctx.Deadline(); ok {
		left := end.Sub(began)
		most = min(most, left-min(early, left/4))
	}
	return most
}

// Store holds all state and enforces ownership.
type Store interface {
	// SetAnnouncer has the store call fn after each commit that did something others
	// have to hear of. fn runs on the goroutine of the caller, and with its context,
	// after its connection and its locks are given back. It is called once, before
	// any other method. Without it, nobody hears.
	SetAnnouncer(fn func(context.Context, Committed))

	// SetLease says how long the leases last that Claim and Renew give out, here
	// and in the other instances. It is called before any other method.
	SetLease(ttl time.Duration)

	// SetLimits says how much unfinished input a thread may have when a row of the
	// inbox that came over the API is decided. Rows that still wait don't count then.
	// Instances may differ in it. 0 means no limit, and so does
	// never calling it. It is called before any other method.
	SetLimits(maxQueued int)

	// Now is the time by the database's clock, which leases go by.
	Now(ctx context.Context) (time.Time, error)

	// CreateThread stores a root thread. With Bot set and Runtime empty,
	// the newest version of that bot gives the runtime; an unknown bot is
	// model.ErrNotFound.
	CreateThread(ctx context.Context, t NewThread) (model.Thread, error)

	// PutBot stores a new version of a bot, one above the newest. If the
	// newest has the same runtime and refs, it stores nothing and returns
	// that version and false. A ref over model.MaxRefBytes is
	// model.ErrInvalid.
	PutBot(ctx context.Context, name, runtime string, refs map[string]string) (model.Bot, bool, error)
	// GetBot reads one version of a bot, or with 0 the newest.
	GetBot(ctx context.Context, name string, version int) (model.Bot, error)

	// CreateToken stores a token, which has everything but its times.
	CreateToken(ctx context.Context, t model.Token) (model.Token, error)
	// Token reads a token by its id, also a revoked one.
	Token(ctx context.Context, id string) (model.Token, error)
	// Tokens lists all tokens, oldest first.
	Tokens(ctx context.Context) ([]model.Token, error)
	// RevokeToken marks a token as revoked and returns it. A repeat keeps the
	// time of the first.
	RevokeToken(ctx context.Context, id string) (model.Token, error)

	// GoodTokens returns those of the ids whose tokens are there and not
	// revoked.
	GoodTokens(ctx context.Context, ids []string) ([]string, error)

	// Locate reads what access to a thread depends on. It names the thread by
	// its id, or if thread is empty, by one of its turns. The turn may still be
	// in the inbox. Neither value ever changes and ids are never used again, so
	// what it returns stays true.
	Locate(ctx context.Context, thread, turn string) (Place, error)

	// Beat writes down that an instance of botcore is alive, and where the others
	// reach its bus, which is empty if it has none. Then it lists the instances that
	// were seen within alive, by the database's clock, the caller among them. The
	// list is read after the row is written and committed, so of two instances that
	// start at the same moment, at least one finds the other. Rows that are much
	// older are deleted.
	Beat(ctx context.Context, id, address string, alive time.Duration) ([]Instance, error)
	// Leave deletes the row of an instance that stops.
	Leave(ctx context.Context, id string) error
	// Instances are those that Beat would return, and it writes nothing.
	Instances(ctx context.Context, alive time.Duration) ([]Instance, error)

	// KeyCheck stores the check value of the installation's key if the database has
	// none, and returns the one that it has then. The check value is derived from the
	// key, which itself never gets here, so the caller compares: an instance whose
	// own differs has another key than the installation and must not work. Of two
	// that store different ones at once, both get the one that won. Without a check
	// value it stores nothing, and returns nil if the database has none.
	KeyCheck(ctx context.Context, check []byte) ([]byte, error)
	// ReplaceKeyCheck stores the check value of a new key. It refuses, and
	// changes nothing, while instances were seen within alive, and returns how many.
	// An instance that starts at the same moment either is seen, or finds the new
	// value when it calls KeyCheck after its first Beat.
	ReplaceKeyCheck(ctx context.Context, check []byte, alive time.Duration) (running int, err error)

	// KnownNames lists up to limit names of tenants or runtimes, in the order of their
	// bytes, from the one after the given name on, each with its identifier. A name is
	// there from the commit that created the first thread that has it, or since NameIDs
	// added it, and stays when its threads are deleted. So does a runtime in the list of
	// a tenant.
	KnownNames(ctx context.Context, f NameFilter, after string, limit int) ([]model.KnownName, error)

	// NameIDs returns the identifiers of these names of a kind. They are random, made by
	// the database when it stores a name for the first time, and stay as they are. A name
	// that isn't stored is left out, or with add it is stored now. Add no name that only a
	// caller made up. names has no name twice.
	NameIDs(ctx context.Context, kind model.NameKind, names []string, add bool) (map[string]string, error)

	// ListThreads returns up to limit threads that fit the filter, and where to go
	// on. The order depends on the filter alone. A thread that is there and fits
	// all the time is in the list once. A page takes a bounded time, so it can have
	// fewer threads than the limit, or none, although more follow.
	ListThreads(ctx context.Context, f model.ThreadFilter, after ThreadPlace, limit int) (ThreadPage, error)
	// ListTurns returns up to limit turns of a thread, the newest first, each with up
	// to steps of its steps by their keys, and where to go on with both. Both numbers
	// are 1 or more.
	ListTurns(ctx context.Context, thread string, after TurnPlace, limit, steps int) (TurnPage, error)
	// PutRunners writes down that runners are connected, all or none. Of two
	// connections of one runner, the newer one is kept, until it hasn't been seen
	// for RunnerGone.
	PutRunners(ctx context.Context, runners []RunnerSeen) error
	// RemoveRunners deletes the rows of these connections. The row of another
	// connection of the same runner stays.
	RemoveRunners(ctx context.Context, conns []RunnerConn) error
	// ConnectedRunners lists up to limit runners that were seen within RunnerGone,
	// in the order of their owner names, from the one after the given name on.
	ConnectedRunners(ctx context.Context, after string, limit int) ([]model.ConnectedRunner, error)
	// PurgeRunners deletes the rows of runners that are no longer listed.
	PurgeRunners(ctx context.Context) error

	// Submit puts a row into the inbox and, if nobody has the thread locked,
	// decides what waits there, in the order of the rows, as MoveInbox does. It
	// never waits for a thread.
	//
	// Before that it looks, without a lock, whether there is anything to add.
	// With a key that a turn or a steer signal of the thread has, it changes
	// nothing and says where the first input went. That is never busy. A thread
	// that is not in Within is model.ErrNotFound, as if it weren't there. If the
	// thread already has MaxQueued turns that have not ended, steer signals that
	// nobody took and rows in the inbox, it is model.ErrBusy, and it is the error
	// of Room if that refuses the input. Neither is asked if a row with the key
	// waits, and Room isn't for steer while a turn runs that takes it. Limits are
	// back-pressure: those who look at the same time can all get in.
	//
	// own is what became of this submit. If its Turn is model.TurnPending, it
	// waits in the inbox under own.ID. Then it is not accepted yet: Decisions will
	// tell, and Withdraw takes it back. others are the submits of others that this
	// call has decided. There can be some with an error too, if that is the
	// decision on this submit.
	Submit(ctx context.Context, thread string, s Submission) (own Submitted, others []Submitted, err error)

	// SubmitIn takes input in a transaction on the same database that the
	// caller began and ends itself. It only puts a row into the inbox, with the
	// id that the turn will have, and locks nothing that another method waits
	// for. There is a turn exactly if that transaction commits, or the key leads to
	// an earlier one. If SubmitIn
	// fails, the transaction is as it was before the call and can go on, unless
	// the database cut it off. On SQLite, a transaction that has no write lock and
	// can't get it is ErrNoWriteLock. What tx holds must be what the implementation
	// works with, or it is model.ErrInvalid.
	//
	// It returns the turn as model.TurnPending. It looks at the same things as
	// Submit, in the same order, as far as the transaction can see them. Rows of
	// the inbox count, those of this transaction included. If the key is in a row
	// of another app, it adds nothing and returns that one. A row from Submit can
	// still be withdrawn or refused, so with the key of one of those it adds its
	// own.
	//
	// A commit is final: no limit refuses the row any more. So a thread or a tenant
	// can get past its limit, by at most the submits in other transactions that the
	// last one to be let in couldn't see, because they weren't committed yet.
	SubmitIn(ctx context.Context, tx driver.Tx, thread string, s Submission) (Submitted, error)

	// InboxThreads lists threads with committed rows in the inbox. If there are
	// more than limit, each has a chance to be among them.
	InboxThreads(ctx context.Context, limit int) ([]string, error)
	// MoveInbox decides up to limit of the thread's rows in the inbox, in one
	// transaction. It returns what became of each. Every row is decided once,
	// whoever calls this or Submit at the same time. Rows of one transaction are
	// decided in the order of their submits, and those of a transaction that had
	// committed before another one submitted come before its rows. For transactions
	// that overlap there is no order.
	//
	//   - If the key was used meanwhile, by a turn, by steer or by a row before it,
	//     the row leads to that input. It stays until PurgeInbox.
	//   - A row that Cancel has marked becomes a turn that is cancel-requested. If
	//     it is a repeat, the first input is cancelled as Cancel does it, unless a
	//     step has taken it, and Running names the runner that has to be told.
	//   - Steer goes to the turn that is running and can take it, and wakes nobody.
	//   - A row of the API is refused as model.ErrBusy if the thread has as much
	//     unfinished input as SetLimits says. A row of an app never is. A refused
	//     row stays until PurgeInbox, and its key was not used.
	//   - Every other row becomes a queued turn with the row's id, and the thread is
	//     made ready.
	//
	// If the thread is gone, the rows are refused as model.ErrNotFound. Then each is
	// a turn that has failed with Refused set.
	//
	// It never waits for a thread. If another transaction has it locked, it is
	// ErrLocked, and nothing has changed.
	MoveInbox(ctx context.Context, thread string, limit int) ([]Submitted, error)
	// Decisions returns, in one query and without a lock, what became of submits, by
	// the ids of their rows in the inbox. One that still waits is left out. One that
	// is found nowhere has model.ErrNotFound as Refused: it was withdrawn, or its
	// thread was deleted.
	Decisions(ctx context.Context, ids []string) (map[string]Submitted, error)
	// Withdraw removes a submit that still waits in the inbox, by its id. False
	// means that it was decided before, or never there. It is for whoever put the
	// row there and has told nobody that it was accepted.
	Withdraw(ctx context.Context, id string) (bool, error)
	// PurgeInbox forgets the submits that became no turn of their own longer ago
	// than app, for those from apps' transactions, or api, for those over the API:
	// those of deleted threads, those whose key had been used and those that were
	// refused. FindTurn doesn't find their ids after that. It removes PurgeBatch
	// of them at a time.
	PurgeInbox(ctx context.Context, app, api time.Duration) error
	// FindTurn reads, in a transaction as SubmitIn has it, what became of a
	// submit that returned this id. It is the turn of that id, pending ones
	// included, or the one that its input went to: with Steered the turn that
	// was running, and without Created the first one with the same key. It is
	// model.ErrNotFound if the transaction of the submit has not committed.
	FindTurn(ctx context.Context, tx driver.Tx, id string) (Found, error)

	// Answer stores the answer to a question as a signal and makes the
	// thread ready. The question is the ask step (turn, key), which must
	// exist on that thread, else model.ErrNotFound. Only the first answer
	// is stored. A later one is refused, and so is an answer to a question that
	// was given up or whose turn has ended. trace is the turn's Trace, if the
	// answer was taken.
	Answer(ctx context.Context, thread, turn, key string, answer json.RawMessage) (refused model.AnswerRefusal, trace string, err error)

	// Cancel marks turns that have not ended as cancel-requested, stores a
	// cancel signal for each, marks their threads for settling and makes
	// them ready. It ends nothing itself. It returns the marked turns that
	// are running under a live lease, so their runners can be told. The
	// cancel of a thread or a tree also covers its steer signals that
	// nobody took, and what it has in the inbox. That is only marked: it is
	// cancelled when it is decided.
	//
	// If the turn is one whose input went to a running turn as steer, it
	// cancels that input and leaves the running turn alone. If a step has
	// taken it, it is model.ErrInvalid. In a tree, a child is cancelled along with its parent,
	// so it doesn't report to it with a new turn.
	Cancel(ctx context.Context, target model.CancelTarget) ([]RunningTurn, error)

	// Delete removes a thread and everything it owns. A thread with
	// children is model.ErrHasChildren unless tree is set, which removes
	// every thread below it too. If the removed thread has a parent, the
	// parent is made ready, so a join that waits for it wakes up. A parent
	// that can't park hears of an unfinished child as NotifyParent tells
	// it, with a cancelled result. In the same transaction it writes a
	// deletion for each thread, with its last refs. The deletion of a thread
	// with a live lease is not due before that lease would have ended.
	Delete(ctx context.Context, thread string, tree bool) error

	// TakeDeletions lists the runtimes' deletions that are due and were never
	// taken, or were taken longer than their redelivery time ago, oldest
	// first. Each runtime stands for its tenant's deletions, whatever the
	// version. It marks them taken for that long, and twice as long each further
	// time, up to 1<<MaxDoublings as long: a clean-up may take longer than
	// expected, and must not be begun again and again. No two calls take the same
	// one: rows that another transaction is taking are skipped, or waited for
	// and then found taken. Each time gives the deletion another Take.
	TakeDeletions(ctx context.Context, runtimes []RuntimeVersion, redelivery time.Duration, limit int) ([]model.Deletion, error)
	// DeletionDone removes a deletion whose last Take is take. One that is gone
	// is no error. One that was taken again since then is left alone, because
	// whoever has it now may be at it, and with by set so is one of another
	// runtime or tenant. Neither is an error.
	DeletionDone(ctx context.Context, id int64, take string, by *model.Serves) error

	// TakeOutbox lists the queues' outbox entries that are due, oldest first,
	// and marks them taken for the redelivery time, so that nobody else sends
	// them meanwhile. One that is still there after that is due again. As
	// with TakeDeletions, no two calls take the same one.
	TakeOutbox(ctx context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error)
	// OutboxDone removes an entry that was accepted. e is what TakeOutbox
	// returned. If the entry is gone or was taken again since then, nothing
	// changes, and there is no error.
	OutboxDone(ctx context.Context, e model.OutboxEntry) error
	// OutboxRetry makes an entry that was not accepted due again after wait,
	// unless it was taken again.
	OutboxRetry(ctx context.Context, e model.OutboxEntry, wait time.Duration) error
	// OutboxReturn gives back an entry that was taken and then not sent: it is
	// due at once, and that attempt doesn't count. If someone else has taken it
	// since, it changes nothing.
	OutboxReturn(ctx context.Context, e model.OutboxEntry) error

	// Events reads a page of a thread's log after a sequence number, and
	// where the log ends now. An unknown thread is model.ErrNotFound.
	Events(ctx context.Context, thread string, after int64, limit int) ([]model.Event, int64, error)

	// EventsHeld is Events for the owner of a lease: of the thread under it, of
	// its parent and of its children, and of no other thread. The lease is
	// checked in the statement that reads. Like for a write, its time doesn't
	// count. If it is no longer held, that is model.ErrLeaseLost, and any other
	// thread is model.ErrNotFound.
	EventsHeld(ctx context.Context, l model.Lease, thread string, after int64, limit int) ([]model.Event, int64, error)

	Feeds

	Gauging

	// Threads reads the threads with these ids, without a lock. Those that
	// aren't there are left out.
	Threads(ctx context.Context, ids []string) ([]model.Thread, error)

	// TextSteps reads, without a lock, which of the steps may produce text now. The
	// answer has a state for each key, in the same order. All states of one answer
	// are from one look at the store, and have the same Seen.
	TextSteps(ctx context.Context, keys []TextKey) ([]TextState, error)

	// Notifier is how instances on this database can reach each other through
	// it. Nil if the database has no way.
	Notifier() Notifier

	// Ready lists threads to look at in groups, each of at most limit.
	//
	// Runnable threads: the runtime is in runtimes for the thread's tenant,
	// and the head turn has not started on another version of it (an empty
	// version on either side matches any). Oldest ready first, at most
	// perTenant for each tenant. Which tenants, if they don't all fit, and
	// their order is up to the store, but every one gets its turn within a
	// few looks. A look doesn't read all that is ready. A thread
	// nobody here can run is not listed, so it can't crowd out its tenant's
	// other threads.
	//
	// Threads that are marked for settling, whatever their runtime, and threads
	// still owned by a runner whose lease ran out, if one of the runtimes can go
	// on with them. Neither count against perTenant, and each has the limit for
	// itself, so that they don't keep each other out. Of the other threads whose
	// owner is gone, a few are listed, others each time: some can end without a
	// runner, and somebody has to notice those that wait for one.
	//
	// Threads held under a live lease by one of the runners, either idle and
	// with work, or marked for settling and with a cancelled turn in the
	// queue. They are not claimable: the owner has to be told, or what was
	// cancelled behind its turn has to end. A running turn that was cancelled
	// ends with its runner, so it is no reason to look at the thread.
	//
	// A look that would take too long ends early. If there may be more to find then,
	// the last of the list is a wake without a thread, which asks for another look at
	// once, as it does in a queue.
	//
	// It locks nothing and never waits for another transaction. A thread that
	// one is claiming may be listed: the list is a hint, and the claim decides.
	Ready(ctx context.Context, runtimes []RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error)

	// Peek reads what the dispatcher needs to pick a runner, without a
	// lock. It may be stale by the time of the claim.
	Peek(ctx context.Context, thread string) (Peeked, error)

	// Claim takes the thread for owner if it is claimable: it raises the
	// epoch, sets the owner and the lease, and clears the settle and idle
	// marks, in one statement. It returns nil if the thread is not claimable.
	// If another transaction has the thread, it returns nil too, or waits for
	// that transaction's end and then decides.
	Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error)

	// Renew extends each lease that still matches, and reports for each
	// whether it is lost, whether its running turn is cancel-requested, and
	// whether the thread is held idle and has work. A thread that another
	// transaction has locked doesn't keep the other leases from being extended
	// for long: its own is left as it is and
	// reported as NotRenewed. Where only one transaction writes at a time,
	// all of them wait for that one.
	//
	// A lease is not extended while a turn waits for its owner to accept it: at
	// all, if the thread was claimed for that turn, and for longer than ttl, if
	// the owner holds the thread idle. Such a lease is reported as NotRenewed
	// too. So an owner that is there and accepts nothing can't keep a turn from
	// the others.
	Renew(ctx context.Context, leases []model.Lease, ttl time.Duration) ([]model.LeaseState, error)

	// Held counts the threads an owner holds under a live lease, idle ones
	// too. One whose turn the owner has accepted counts for as long as nobody else
	// has claimed the thread, also after the lease has run out: the owner may be
	// about to store what the turn has done, and until then its slot is taken.
	Held(ctx context.Context, owner string) (int, error)
	// HeldBy is Held for many owners in one query. An owner that holds nothing
	// is not in the result.
	HeldBy(ctx context.Context, owners []string) (map[string]int, error)

	// CancelledOf lists the turns that the owners are running and that were
	// cancelled, in one query and without a lock.
	CancelledOf(ctx context.Context, owners []string) ([]RunningTurn, error)

	// Fenced runs fn in one transaction under the lease, once at most. If fn
	// returns an error, nothing is stored.
	Fenced(ctx context.Context, l model.Lease, fn func(Fenced) error) error

	// FencedTree is Fenced, and it also locks the thread's parent and those of its
	// children that have unfinished turns. So fn may call CancelChildren and
	// NotifyParent.
	FencedTree(ctx context.Context, l model.Lease, fn func(Fenced) error) error
}

// Start is what StartTurn has done.
type Start struct {
	// Attempt counts the starts since the turn was queued or parked, this one
	// included.
	Attempt int
	// First says that the turn had not started before, or only in ways that
	// UnstartTurn undid.
	First bool
	// QueuedAt is when the turn got into the queue, and StartedAt when it first
	// started, both by the database's clock.
	QueuedAt, StartedAt time.Time
}

// Fenced is one transaction under a lease. Every method that takes a turn
// refuses one that belongs to another thread with model.ErrNotFound.
type Fenced interface {
	// Thread is the thread as it was when the transaction locked it.
	Thread() model.Thread

	// HeadTurn is the turn the thread should work on: the running or
	// parked one if there is one, else the oldest queued. Nil if none.
	HeadTurn(ctx context.Context) (*model.Turn, error)
	Turn(ctx context.Context, id string) (model.Turn, error)
	// CancelledTurns lists the thread's queued turns that are
	// cancel-requested, oldest first.
	CancelledTurns(ctx context.Context) ([]model.Turn, error)

	// StartTurn sets the turn running, counts the attempt, and stores the
	// runtime version, whether it can park and steer, and the epoch. The
	// thread is no longer idle.
	StartTurn(ctx context.Context, turn, runtimeVersion string, caps model.Capabilities) (Start, error)
	// UnstartTurn undoes the start of a turn that runs under this lease and
	// has no journal row: it is queued again and the attempt doesn't count.
	// If that was its only one, the turn is as if it had never started, and
	// any runtime version can have it. For every other turn it changes
	// nothing.
	// It returns the number of the attempt it has undone, or 0. It and UncountTurn
	// together do so most times at most since the turn last parked, and change
	// nothing after that.
	UnstartTurn(ctx context.Context, turn string, most int) (int, error)
	// UncountTurn takes back the attempt of a turn that ran under this lease. The turn
	// stays running with the epoch 0, which says that its runner has handed it back.
	// For every other turn it changes nothing.
	UncountTurn(ctx context.Context, turn string, most int) error
	// ParkTurn sets a running turn parked, and its attempts and how often
	// UnstartTurn and UncountTurn took one back to zero. It clears the turn's Resume, which an
	// answer, the end or delete of a child sets.
	ParkTurn(ctx context.Context, turn string) error
	// EndTurn stores the turn's final status, result and error.
	EndTurn(ctx context.Context, turn string, status model.TurnStatus, result json.RawMessage, errMsg string) error

	// Step reads a journal row. Nil if the step never began.
	Step(ctx context.Context, turn, key string) (*model.Step, error)
	// PutStep inserts or replaces a journal row.
	PutStep(ctx context.Context, s model.Step) error
	// StepAge is how long ago a step's row was first stored, by the
	// database's clock. Replacing the row doesn't change it.
	StepAge(ctx context.Context, turn, key string) (time.Duration, error)

	// Append adds events to the log with the next numbers, and returns the
	// last number.
	Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error)
	// SaveRefs stores refs at the log's current position. A value over
	// model.MaxRefBytes is model.ErrInvalid.
	SaveRefs(ctx context.Context, refs map[string]string) error
	// Refs are the bot's default refs overlaid with the thread's.
	Refs(ctx context.Context) (map[string]model.Ref, error)
	// Outbox stores jobs to send after the commit, and gives each its id.
	// They outlive the thread.
	Outbox(ctx context.Context, turn string, jobs []model.OutboxJob) error

	// TakeAnswer returns the stored answer to the question (turn, key) and
	// marks its signal used. False if there is none yet.
	TakeAnswer(ctx context.Context, turn, key string) (json.RawMessage, bool, error)

	// TakeSteer returns the messages of the turn's steer signals that nobody
	// took yet and that are not cancelled, oldest first, and marks the signals
	// used.
	TakeSteer(ctx context.Context, turn string) ([]model.Message, error)
	// RequeueSteer turns each steer signal of the turn that nobody took
	// into a queued turn at the end of the queue, in order and with its
	// key. One that was cancelled becomes a turn that is
	// cancel-requested. Each has the Trace of its own submit. Rows of the inbox that repeated the input lead to its
	// new turn.
	RequeueSteer(ctx context.Context, turn string) error

	// TreeSize counts the thread's live children and the live threads in its tree.
	// A thread is live if it has a turn that has not ended. The root always
	// counts. The first number is exact, because only this lease can add to it.
	// The second can miss a child that another thread of the tree is spawning.
	TreeSize(ctx context.Context) (liveChildren, liveThreads int, err error)
	// Spawn creates a child thread one level deeper, with the parent's
	// scope and labels, the given refs, and one queued turn, and makes it
	// ready. It records which of the parent's turns spawned it. With a bot,
	// the child gets its newest version; an unknown one is
	// model.ErrNotFound.
	Spawn(ctx context.Context, c NewChild) (model.Thread, error)
	// Children reports, for each id, the turn its spawn gave it. A child
	// that this thread spawned and that has since been deleted is reported
	// as cancelled, with an error that says so. Any other id that is not a
	// child of this thread is model.ErrInvalid.
	Children(ctx context.Context, ids []string) ([]model.ChildResult, error)
	// CancelChildren does what Store.Cancel does, for every thread the
	// given turn spawned, and as in the cancel of a tree, those don't
	// report to the parent with a new turn. It needs FencedTree.
	CancelChildren(ctx context.Context, turn string) error
	// NotifyParent, on a child, tells the parent that the child's turn has
	// ended. A parked turn of the parent gets that as a reason to go on and
	// makes the parent ready, whatever turn spawned the child, because it may
	// join a child that an earlier one spawned. If the parent's turn that
	// spawned the child can park, it also stores a "child finished" signal and
	// makes the parent ready. If not, it queues a turn on the parent with the
	// child's result as input and the key "child/" and the child's id. It goes on
	// in the Trace of the child's turn. That
	// turn is queued only for the turn the spawn gave the child, and not if
	// the child was cancelled along with its parent's turn or tree. On a root
	// it does nothing. It needs FencedTree.
	NotifyParent(ctx context.Context, turn string) error

	// Changes says what the transaction has done so far, as it is announced after the
	// commit. It asks nobody.
	Changes() Committed

	// Settled clears the thread's mark for settling, unless a turn that has not ended is still
	// cancel-requested.
	Settled(ctx context.Context) error

	// Idle reports whether the owner holds the thread idle.
	Idle(ctx context.Context) (bool, error)
	// KeepIdle keeps the lease with no turn running: the thread is idle and not
	// marked for settling. With ready, a turn waits for its owner to accept it,
	// and has waited since the thread was held idle and ready, if it is already.
	// Without, the thread has no work until something makes it ready.
	KeepIdle(ctx context.Context, ready bool) error
	// Extend has the lease last for ttl from now.
	Extend(ctx context.Context, ttl time.Duration) error
	// Release gives the thread up: no owner, no lease, not idle. With
	// ready, the thread stays claimable now. So it does without, if it has a
	// turn that has not ended and is cancel-requested, or a parked turn with a
	// reason to go on. With the first it is marked for settling again, because
	// the claim cleared that. Otherwise it has nothing to do until something
	// makes it ready.
	Release(ctx context.Context, ready bool) error
}

// NewThread is a root thread to create. It has a runtime or a bot, and with both or
// neither it is model.ErrInvalid.
type NewThread struct {
	Scope   model.Scope
	Labels  map[string]string
	Runtime string
	Bot     string
}

// Submission is input for a thread.
type Submission struct {
	Input []model.Message
	// Key makes a repeat harmless. Empty means every call is new.
	Key string
	// Mode says whether the input can go to a running turn. Empty means
	// model.SubmitQueue.
	Mode model.SubmitMode
	// MaxQueued is the limit on the thread's unfinished input. 0 means none.
	MaxQueued int
	// Room refuses the input with model.ErrBusy if its tenant has no place for
	// it. It can call count, once or not at all, and only until it returns. In
	// SubmitIn count sees what the app's transaction sees, and if it fails, so does
	// the submit. Nil means no limit.
	Room func(ctx context.Context, tenant string, count CountTenant) error
	// Within is the scope that the thread has to be in. Nil means any.
	Within model.Scope
	// Stopping ends the wait for a connection when it is closed: the submit is
	// ErrNoConnection if there is none for it at once. One that has a connection
	// goes on. SQLite has no such wait. Nil means never.
	Stopping <-chan struct{}
	// Trace is the turn's Trace. Input that goes to a running turn as steer brings
	// it along only if it becomes a turn of its own after all.
	Trace string
}

// CountTenant counts the tenant's turns that have not ended and its rows that
// wait in the inbox, up to most.
type CountTenant func(ctx context.Context, most int) (int, error)

// Where a row of the inbox comes from. One of an app is final once it is
// committed, and nothing but the end of its thread refuses it.
const (
	OriginAPI = "api"
	OriginApp = "app"
)

// Why a row of the inbox was refused, as it is stored.
const (
	RefusedBusy     = "busy"
	RefusedNotFound = "not_found"
)

// Refusal is the error of a row that was refused, from what is stored: why, and
// the text. Nil if why is empty.
func Refusal(why, text string) error {
	switch why {
	case "":
		return nil
	case RefusedBusy:
		return &refusal{model.ErrBusy, text}
	}
	return &refusal{model.ErrNotFound, text}
}

type refusal struct {
	kind error
	text string
}

func (r *refusal) Error() string { return r.text }
func (r *refusal) Unwrap() error { return r.kind }

// Submitted says where submitted input went.
type Submitted struct {
	// ID is the submit's own, that of its row in the inbox. Turn.ID is another one
	// for steer that went to a running turn, and for a repeat. SubmitIn doesn't set
	// it, and it is empty if Submit put no row in, because the key had been used.
	ID string
	// Origin is where the row came from, OriginAPI or OriginApp. MoveInbox and
	// Submit set it: with an API row, somebody waits for the decision.
	Origin string
	// Tenant is the thread's. MoveInbox and Submit set it, as Origin.
	Tenant string
	// The new turn, or with Steered, the running turn that gets the input.
	Turn model.Turn
	// False when the key had been used and nothing was stored.
	Created bool
	Steered bool
	// Refused is why a row of the inbox led to nothing: model.ErrBusy or
	// model.ErrNotFound. Submit returns that as its error instead.
	Refused error
	// Running is set if the submit was cancelled while it waited, and led to a
	// turn of its key that a runner has. Then that runner has to be told.
	Running *RunningTurn
}

// MoveRows is how many rows of the inbox Submit decides at most. The thread is
// locked meanwhile. If its own is behind more than that, it waits.
const MoveRows = 16

// Found is what became of a submit.
type Found struct {
	Submitted
	// Scope is the thread's.
	Scope model.Scope
}

// NewChild is a child thread to spawn. It has a runtime or a bot.
type NewChild struct {
	Turn    string // the parent's turn
	Key     string // the spawn step's key
	Runtime string
	Bot     string
	Input   []model.Message
	Refs    map[string]string
	Trace   string // the Trace of the child's first turn
}

// ErrNoWriteLock is for a transaction of an app on SQLite that began without the
// write lock and couldn't get it later.
var ErrNoWriteLock = fmt.Errorf("%w: the transaction began without SQLite's write lock, and somebody else has it or has written since", model.ErrUnavailable)

// MaxDoublings is how often the redelivery time of a deletion doubles.
const MaxDoublings = 5

// callTimeout is longer than a call waits for a lock.
const callTimeout = 15 * time.Second

// Within is a context for what a background loop asks the store. Nobody else
// ends such a call, and one that hangs would stop its loop for good. To the loop
// it is an outage: the store's error is then model.ErrUnavailable.
func Within(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, callTimeout, errHangs)
}

var errHangs = fmt.Errorf("%w: the database did not answer in time", model.ErrUnavailable)

// Outage gives an error of a call under ctx its reason, if the call ended because
// its time was up and Within had set it.
func Outage(ctx context.Context, err error) error {
	why := context.Cause(ctx)
	if errors.Is(why, model.ErrUnavailable) && !errors.Is(err, model.ErrUnavailable) && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return fmt.Errorf("%w: %w", why, err)
	}
	return err
}

// PurgeBatch is how many rows of the inbox one transaction removes.
const PurgeBatch = 1000

// SteerTakenError is a cancel that comes too late for steer input.
type SteerTakenError struct {
	Turn string // the submit's
	To   string // the running turn that has taken the input
}

func (e *SteerTakenError) Error() string {
	return fmt.Sprintf("%v: a running turn has already taken the input: that of turn %s went to turn %s", model.ErrInvalid, e.Turn, e.To)
}

// Unwrap returns model.ErrInvalid.
func (e *SteerTakenError) Unwrap() error { return model.ErrInvalid }

// RunningTurn is a turn running under a live lease.
type RunningTurn struct {
	Thread string
	Turn   string
	Owner  string
	Trace  string // the turn's
}

// Committed is what one transaction of the store did that others have to hear of.
type Committed struct {
	// Wakes are the threads that became ready, each once.
	Wakes []driver.Wake
	// Events says that events were stored, and Tenants for which tenants, each
	// once.
	Events  bool
	Tenants []string
	// Deleted says that threads were deleted, and their runtimes have to be told.
	Deleted bool
	// Running are the turns that a runner has under a live lease and that were
	// cancelled, each once.
	Running []RunningTurn
	// Jobs are the queues that got jobs, each once.
	Jobs []string
	// Decided are the rows of the inbox that came over the API and were decided.
	// Their calls may wait at another instance. A submit that is decided in the
	// transaction that stores it isn't one of them.
	Decided []string
	// Turns is what a runner's transactions did with its turns, in their order. It is
	// for the log and for telemetry.
	Turns []TurnChange
	// Steered counts the turns that RequeueSteer has queued, and Results those with a
	// child's result that were queued on a parent. They are for telemetry, and always
	// come with something else.
	Steered, Results int
}

// TurnChange says that a turn started, parked or ended.
type TurnChange struct {
	Thread model.Thread
	Turn   string
	Trace  string           // the turn's
	Status model.TurnStatus // running, parked or how it ended
	Start  Start            // if it started
	// ErrorBytes is the size of its error, which is the runtime's and in no log.
	ErrorBytes int
	// Ran says of a turn that ended that it had started, and Took is how long ago that
	// was then.
	Ran  bool
	Took time.Duration
}

// StoredFor notes that events were stored for a tenant.
func (c *Committed) StoredFor(tenant string) {
	c.Events = true
	if !slices.Contains(c.Tenants, tenant) {
		c.Tenants = append(c.Tenants, tenant)
	}
}

// Nothing reports whether nobody has to hear of the transaction.
func (c *Committed) Nothing() bool {
	return len(c.Wakes)+len(c.Running)+len(c.Jobs)+len(c.Decided)+len(c.Turns) == 0 && !c.Events && !c.Deleted
}

// Wake adds a thread that became ready.
func (c *Committed) Wake(thread, tenant string) {
	c.Wakes = once(c.Wakes, driver.Wake{Thread: thread, Tenant: tenant})
}

// Cancelled adds a running turn that was cancelled.
func (c *Committed) Cancelled(r RunningTurn) { c.Running = once(c.Running, r) }

// Job adds the queue of a job.
func (c *Committed) Job(queue string) { c.Jobs = once(c.Jobs, queue) }

// Decide notes the rows of the inbox that were decided. own is the row that the same
// transaction has stored, if there is one: its caller hears of it from here.
func (c *Committed) Decide(rows []Submitted, own string) {
	for _, d := range rows {
		if d.Origin == OriginAPI && d.ID != own {
			c.Decided = append(c.Decided, d.ID)
		}
	}
}

// once adds v to those that are there, unless it is one of them.
func once[T comparable](all []T, v T) []T {
	if slices.Contains(all, v) {
		return all
	}
	return append(all, v)
}

// TextKey names a step and the lease under which it produces text.
type TextKey struct {
	Lease model.Lease
	Turn  string
	Step  string
}

// TextState says whether a step may produce text.
type TextState struct {
	// Held says that the lease holds the thread, as Fenced would find it.
	Held bool
	// Attempt is the step's, if it has begun under the lease and not finished, in
	// a running turn. Else it is 0.
	Attempt int
	// Scope and Root are the thread's, if it is held.
	Scope model.Scope
	Root  string
	// Seen is what the read knew of the store, if the thread is held.
	Seen Seen
}

// Instance is a running instance of botcore, as the table of instances has it.
type Instance struct {
	ID string
	// Address is where others reach its bus, or empty.
	Address string
	// Seen is its last sign of life, by the database's clock. It is only good for
	// telling one sign from the next.
	Seen time.Time
}

// InstancesKept is how many times the time that an instance counts as alive its
// row is kept, for whoever looks at the table by hand.
const InstancesKept = 20

// Seen is how much of the store a read that found a step running had before it.
// Whoever gets the step's text later, at any instance, can tell by it whether that
// read could have missed something that they know: nothing that was stored before At
// was hidden from it, and it saw every delete up to Deletes. No clock is in it.
type Seen struct {
	// Generation is the store's. In another one, At means nothing.
	Generation int64
	// At is a place in the log. The read saw every event before it, so the end of a
	// turn that it found running, and the next attempt of a step, are not before it.
	At model.Position
	// Deletes is the store's count of deletes. A thread that the read found was not
	// deleted by one of these.
	Deletes int64
}

// Place is what access to a thread depends on.
type Place struct {
	Scope   model.Scope
	Runtime string
}

// Peeked is what the dispatcher needs to know about a thread.
type Peeked struct {
	Tenant  string
	Runtime string
	// Epoch is the thread's.
	Epoch int64
	// Head is the head turn, if there is one, and RuntimeVersion the version it
	// started on, if it has started.
	Head           string
	RuntimeVersion string
	// Accepted says that the thread's epoch is the one that the head turn was
	// last started under.
	Accepted bool
	// Attempts is how often the head turn was started, and Cancelled says that
	// its cancel was asked for.
	Attempts  int
	Cancelled bool
	// The thread is marked for settling: a cancel is waiting.
	Settle bool
	// The thread has an owner, whether or not the lease is still live.
	Owned bool
	// The owner, and whether its lease has run out.
	Owner        string
	LeaseExpired bool
	// ExpiredFor is how long ago the lease ran out, and zero if it hasn't.
	ExpiredFor time.Duration
	// The owner holds the thread and runs no turn.
	Idle bool
	// The thread has something to do now. Without it, a wake was a repeat, or
	// came too late or too early.
	Ready bool
}

// ReadyUnserved is how many threads Ready lists at most whose owner is gone and
// that no runtime here can go on with.
const ReadyUnserved = 8

// RuntimeVersion names a runtime, at one version, that an instance can
// hand work to.
type RuntimeVersion struct {
	Name    string
	Version string
	// Tenant is whose threads. Empty means everyone's.
	Tenant string
}

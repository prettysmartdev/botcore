// Package submit lets a Go program that shares botcore's database submit a
// turn in a transaction of its own. The turn exists exactly if that
// transaction commits, so it can't be lost between the program's own write
// and a call to botcore, and a rollback leaves nothing behind.
//
//	s, err := submit.New(submit.Options{})
//	...
//	tx, err := pool.Begin(ctx)
//	// the program's own writes, and then:
//	_, err = s.Submit(ctx, submit.Postgres(tx), submit.Input{
//		Thread:   thread,
//		Messages: []submit.Message{{Role: "user", Text: "hello"}},
//		Key:      order.ID,
//	})
//	err = tx.Commit(ctx)
//
// Submit puts the input into an inbox, together with the id that its turn will
// have, and returns that id. The turn is pending then. Once the transaction is
// committed, a botcore instance moves the input to the thread's queue in a
// transaction of its own. An instance looks for such input every 100 ms at the
// latest. The program needs no instance in its process, but one has to run
// somewhere.
//
// If Submit fails, the transaction is as it was before the call and can go
// on. Two errors mean that it can't: CodeUnavailable, after which the program
// should run the whole transaction again, and a context that ended.
//
// # A commit is final
//
// Submit checks the input, the grant, that the thread exists, whether the key
// has been used, and the limits. If the thread or the tenant is full, it fails
// with CodeBusy, and the program can roll back or do without the turn. Once the
// transaction is committed, the input is queued, also if others have filled the
// thread or the tenant up by then.
//
// One thing can undo that: the thread was deleted before the input was queued.
// Then the turn has failed, and Submitter.Turn says so with CodeNotFound, for
// seven days. The id of a submit whose key had been used, which leads to the turn
// that has it, can be read for as long.
//
// Submit can't see what other transactions have not committed. So two more
// things are only known once the input is queued. Neither is an error:
//
//   - The key was used meanwhile, by a submit over the API or in another
//     transaction. Then this input adds nothing, although Created was true. The
//     id leads to the turn of the input that was queued first, and Submitter.Turn
//     returns that one with Created false.
//   - With Steer, the input goes to the turn that is running when the input is
//     queued, if that can steer, and the id leads to that turn. It need not be
//     the one that was running when Submit was called. If none is running that
//     can take it, the input is a turn of its own, with this id. The same goes
//     for input that the running turn ends without taking.
//
// Submitter.Turn reads what became of a submit, by its id. API calls that take a
// turn, such as cancel, know the id as soon as the transaction is committed. A
// cancel of input that went to a running turn takes back that input, or is
// refused if the turn has read it. It leaves the running turn alone.
//
// # Limits
//
// The limits are back-pressure and no quotas. Submit checks them once, before the
// commit, and what is committed is never refused for one.
//
// For a thread, Submit counts what the transaction can see: turns that have not
// ended, input that is committed and not queued yet, and what the transaction
// itself has submitted. For a tenant, the Submitter does that about once a second,
// or ten times a second if the tenant has more than half of what it may. In
// between it adds what it has let in itself. So use one Submitter for all
// transactions, and not a new one for each.
//
// What Submit can't see can take a thread or a tenant past its limit: input in
// transactions that are not committed yet, what botcore's instances and other
// programs let in at the same time, and in a transaction above read committed,
// whatever its snapshot doesn't have. One transaction can hold many submits, so a
// program that keeps many large ones open can go far past a limit.
//
// What is let in counts for the tenant even if the transaction is rolled back,
// until the next count. So a tenant that is nearly full can stay busy for a moment
// longer than it is. A Submit whose key had been used is never busy.
//
// Input with Steer needs no place in the tenant's limit if a turn is running
// that can take it. If that turn ends first, the turn that the input becomes is
// not refused, and comes on top. So do the turns that botcore stores itself, such
// as those of children.
//
// # Order
//
// Submits to one thread in one transaction are queued in their order. If a
// transaction was committed before another one called Submit, its input comes
// first. The same goes for a submit over the API that began after the commit. If
// two transactions overlap, either can come first, whichever commits first.
//
// # Long transactions
//
// On Postgres, Submit locks neither the thread nor the tenant. While the
// transaction is open, runners go on writing to the thread, and cancels,
// answers and other submits go through, also one with the same key.
//
// A long transaction doesn't hold back the readers of botcore's event feeds
// either. The turn itself can't start before the commit.
//
// # Postgres
//
// The transaction is a pgx.Tx. Another library has to give access to one, and
// a *sql.Tx on Postgres will not do. Any isolation level works.
//
// botcore's tables are found with the transaction's search_path. If they are
// in a schema that isn't on it, or if a schema before theirs has tables of the
// same names, such as threads or events, name theirs in Options.Schema.
//
// # SQLite
//
// The transaction is a *sql.Tx of the driver modernc.org/sqlite, on the file
// that botcore has open. SQLite lets one transaction write at a time, so open
// the file like this:
//
//		sql.Open("sqlite", "file:/var/lib/botcore.db?_txlock=immediate&_pragma=busy_timeout(10000)")
//
//	  - _txlock=immediate makes a transaction wait for its turn as it begins.
//	    Without it, one that reads first and then writes fails with
//	    CodeUnavailable if anyone else wrote in between, and the Fix of the
//	    error names this setting. Submit can only tell when that happens: a
//	    transaction that got the lock later looks the same as one that began
//	    with it.
//	  - busy_timeout is how long, in milliseconds, it waits. The driver's own
//	    default is not to wait at all, and then the first write that meets
//	    another one fails. This is the longest wait for all the transactions
//	    ahead, not for one, so don't set it much lower.
//	  - Add _pragma=synchronous(full) if a commit must survive a power cut, as
//	    botcore's own do. Add _pragma=foreign_keys(1) if the program's own tables
//	    count on it: botcore's tables don't need it for a submit.
//
// The settings belong to a connection, so every *sql.DB on the file that writes
// needs them, also one that only touches the program's own tables.
//
// SQLite's lock has no queue. A transaction that waits looks again every 100 ms
// at the latest, and gets the lock if it is free just then. While others write to
// the file, botcore leaves it free for about a fifth of the time even when it
// writes without a break. While it seems to have the file to itself, that is a
// tenth of a second every two seconds, so the first transaction after a while
// can wait that long. A program that writes a lot in many short transactions has
// to leave such gaps too, or put the writes in fewer transactions. Otherwise
// botcore and other programs can wait until their time is up, although no
// transaction is long.
//
// While the program's transaction is open, everything botcore writes waits for
// it, for up to 10 seconds, and then fails as if the database were away. So a
// program must not call botcore's API, or its own botcore instance, from inside
// the transaction: that call would wait for the transaction, and the
// transaction for the call.
package submit

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Options configure a Submitter. The zero value will do.
type Options struct {
	// MaxQueued is how many unfinished turns a thread may hold. Past it, a
	// submit fails with CodeBusy. It should be what botcore's instances have as
	// BOTCORE_MAX_QUEUED. 0 means their default.
	MaxQueued int
	// MaxTenant is about how many unfinished turns a tenant may have, over all its
	// threads. Past it, a submit fails with CodeBusy. It should be what
	// botcore's instances have as BOTCORE_MAX_TENANT_TURNS. 0 means their
	// default.
	MaxTenant int
	// Grant is what the program may do. A submit needs the verb Write, reading
	// a turn needs Read, and both need a thread in the grant's scope. Nil means that it may do
	// both with every thread.
	Grant *Grant
	// Schema is the Postgres schema that botcore's tables are in. Empty means
	// that the transaction's search_path finds them.
	Schema string
	// Logger gets the details of internal errors. Nil means slog.Default().
	Logger *slog.Logger
	// TracerProvider gets a span for each submit, below the one in the context if
	// that has one. The spans of the turn are below it, also those that botcore's
	// instances and the runner make. Nil means that there is no such span, and that
	// those of the turn are below the one in the context.
	TracerProvider trace.TracerProvider
}

// Submitter submits turns. It is safe for concurrent use.
type Submitter struct{ op *command.InAppTx }

// New checks the options. It doesn't touch the database: the first Submit
// checks that botcore's tables have the version this package was built for.
func New(o Options) (*Submitter, error) {
	op, err := command.NewInAppTx(command.InAppTxOptions(o))
	if err != nil {
		return nil, err
	}
	return &Submitter{op: op}, nil
}

// Grant is what a caller may do: a Scope to stay within, whose first tier is
// the tenant, and Verbs.
type Grant = command.Grant

// Verb is something a grant allows.
type Verb = command.Verb

const (
	// Write is the verb that a submit needs.
	Write = command.VerbWrite
	// Read is the verb that Turn needs.
	Read = command.VerbRead
)

// Message is one piece of input to a turn, with a Role, such as "user", and
// a Text.
type Message = model.Message

// Input is what to submit.
type Input struct {
	Thread   string
	Messages []Message
	// Key makes a repeat harmless: a second submit to the thread with the
	// same key adds nothing. Use an id that the program gives the work, such
	// as that of a job. Empty means that every call is new.
	Key string
	// Steer gives the input to the turn that is running when the input is
	// queued, if there is one and its runtime can steer. Otherwise the input is a new turn, as without it.
	Steer bool
}

// Result says where the input went.
type Result struct {
	// Turn is the id of the input's turn, for Submitter.Turn. If the key had
	// been used, it is the turn that the first input went to.
	Turn string
	// Created is false if the transaction saw that the key had been used, and
	// nothing was added.
	Created bool
	// Steered is true if the key had been used and that input went to a turn
	// that was running. For new input nobody knows yet.
	Steered bool
}

// Postgres is a transaction on Postgres for Submit and Turn.
func Postgres(tx pgx.Tx) driver.Tx { return appTx{tx} }

// SQLite is a transaction on SQLite for Submit and Turn.
func SQLite(tx *sql.Tx) driver.Tx {
	if tx == nil {
		return appTx{}
	}
	return appTx{tx}
}

type appTx struct{ tx any }

func (a appTx) Driver() any { return a.tx }

// Submit adds a turn to a thread once tx is committed. Its errors are of the type *Error.
func (s *Submitter) Submit(ctx context.Context, tx driver.Tx, in Input) (Result, error) {
	mode := model.SubmitQueue
	if in.Steer {
		mode = model.SubmitSteer
	}
	out, e := s.op.Submit(ctx, tx, in.Thread, in.Messages, in.Key, mode)
	if e != nil {
		return Result{}, e
	}
	return Result(out), nil
}

// Status is where a turn is.
type Status = model.TurnStatus

const (
	// Pending: the transaction of the submit is committed, or it is the one
	// that asks, and botcore has not moved the input to the queue yet.
	Pending   = model.TurnPending
	Queued    = model.TurnQueued
	Running   = model.TurnRunning
	Parked    = model.TurnParked
	Done      = model.TurnDone
	Failed    = model.TurnFailed
	Cancelled = model.TurnCancelled
)

// Turn is what became of a submit.
type Turn struct {
	// ID is the turn that has the input. It is another one than was asked for
	// if the input went to a turn that was running, or if the key had been used.
	ID     string
	Thread string
	Status Status
	// Result is the JSON that a turn that is done returned, if any.
	Result json.RawMessage
	// Error is why the turn failed.
	Error string
	// Refused is set if the thread was deleted before the input was queued. Its
	// Code is CodeNotFound, and the Status is Failed.
	Refused *Error
	// Created is false if the key had been used and nothing was added.
	Created bool
	// Steered is true if the input went to a turn that was running.
	Steered bool
}

// Turn reads what became of a submit, by the id that Submit returned. It reads
// in tx, so it sees what tx does. Until the submit is committed, others get
// CodeNotFound. It reads any other turn too. Its errors are of the type *Error.
func (s *Submitter) Turn(ctx context.Context, tx driver.Tx, id string) (Turn, error) {
	t, e := s.op.Turn(ctx, tx, id)
	if e != nil {
		return Turn{}, e
	}
	return Turn{ID: t.ID, Thread: t.ThreadID, Status: t.Status, Result: t.Result, Error: t.Error,
		Refused: t.Refused, Created: t.Created, Steered: t.Steered}, nil
}

// Error is a failure of Submit or Turn: a Code, a Message and, where there is one, a
// Fix.
type Error = command.Error

// Code names a kind of failure.
type Code = command.Code

const (
	// CodeInternal: botcore failed. The detail is in the log.
	CodeInternal = command.CodeInternal
	// CodeBusy: the thread or its tenant has as many unfinished turns as it
	// may.
	CodeBusy = command.CodeBusy
	// CodeDenied: the grant doesn't have the verb.
	CodeDenied = command.CodeDenied
	// CodeNotFound: there is no such thread or turn in the grant's scope.
	CodeNotFound = command.CodeNotFound
	// CodeInvalid: the input is wrong and a retry won't help.
	CodeInvalid = command.CodeInvalid
	// CodeUnsupportedVersion: botcore's tables are not there, or are of a
	// version this package doesn't know.
	CodeUnsupportedVersion = command.CodeUnsupportedVersion
	// CodeUnavailable: the database gave the transaction up or couldn't be
	// reached. Run the transaction again.
	CodeUnavailable = command.CodeUnavailable
)

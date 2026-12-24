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
// It is the same operation as submit over the API, with the same key, limits
// and errors. The program needs no botcore instance in its process. botcore
// can't see the transaction commit, so nothing wakes an instance: one finds
// the turn with its next sweep, by default within a second.
//
// If Submit fails, the transaction is as it was before the call and can go
// on. Two errors mean that it can't: CodeUnavailable, after which the program
// should run the whole transaction again, and a context that ended.
//
// # Keep the transaction short
//
// The thread is locked from Submit to the end of the transaction. Until then
// botcore can't store anything for it or extend the lease of the runner that
// has it. A transaction that lasts for half of a lease (BOTCORE_LEASE_TTL)
// can cost that runner the turn it is running. On Postgres this is about the
// one thread, and the runner's others go on. Other submits for the same tenant
// wait too, because they count its turns, and botcore gives them up as unavailable
// after 10 seconds. So submit last, then commit.
//
// A program that submits for several tenants, or to several threads, in one
// transaction should do so in one order everywhere, or two of them can
// deadlock. The database then ends one with CodeUnavailable.
//
// # Postgres
//
// The transaction is a pgx.Tx. Another library has to give access to one, and
// a *sql.Tx on Postgres will not do. Any isolation level works. Above read
// committed, a submit fails with CodeUnavailable if another write to the thread,
// or another submit for the tenant, was committed since the transaction began.
// Run the transaction again then. Read committed has none of that.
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
//	    CodeUnavailable if anyone else wrote in between.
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
// at the latest, and gets the lock if it is free just then. botcore leaves it
// free for about a fifth of the time even when it writes without a break. A
// program that writes a lot in many short transactions has to leave such gaps
// too, or put the writes in fewer transactions. Otherwise botcore and other
// programs can wait until their time is up, although no transaction is long.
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
	"log/slog"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Options configure a Submitter. The zero value will do.
type Options struct {
	// MaxQueued is how many unfinished turns a thread may hold. Past it, a
	// submit fails with CodeBusy. It should be what botcore's instances have
	// as BOTCORE_MAX_QUEUED. 0 means their default.
	MaxQueued int
	// MaxTenant is how many unfinished turns a tenant may have, over all its
	// threads. Past it, a submit fails with CodeBusy. It should be what
	// botcore's instances have as BOTCORE_MAX_TENANT_TURNS. 0 means their
	// default.
	MaxTenant int
	// Grant is what the program may do. A submit needs the verb Write and a
	// thread in the grant's scope. Nil means that it may submit to every
	// thread.
	Grant *Grant
	// Schema is the Postgres schema that botcore's tables are in. Empty means
	// that the transaction's search_path finds them.
	Schema string
	// Logger gets the details of internal errors. Nil means slog.Default().
	Logger *slog.Logger
}

// Submitter submits turns. It is safe for concurrent use.
type Submitter struct{ op *command.Joined }

// New checks the options. It doesn't touch the database: the first Submit
// checks that botcore's tables have the version this package was built for.
func New(o Options) (*Submitter, error) {
	op, err := command.NewJoined(command.JoinedOptions(o))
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

// Write is the verb that a submit needs.
const Write = command.VerbWrite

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
	// Steer gives the input to the turn that is running, if there is one and
	// its runtime can steer. Otherwise the input is a new turn, as without it.
	Steer bool
}

// Result says where the input went.
type Result struct {
	// Turn is the new turn, or with Steered, the running one that gets the
	// input.
	Turn string
	// Created is false if the key had been used and nothing was added.
	Created bool
	Steered bool
}

// Postgres is a transaction on Postgres for Submit.
func Postgres(tx pgx.Tx) driver.Tx { return joined{tx} }

// SQLite is a transaction on SQLite for Submit.
func SQLite(tx *sql.Tx) driver.Tx {
	if tx == nil {
		return joined{}
	}
	return joined{tx}
}

type joined struct{ tx any }

func (j joined) Driver() any { return j.tx }

// Submit adds a turn to a thread in tx. Its errors are of the type *Error.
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

// Error is a failure of Submit: a Code, a Message and, where there is one, a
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
	// CodeDenied: the grant doesn't have the verb Write.
	CodeDenied = command.CodeDenied
	// CodeNotFound: there is no such thread in the grant's scope.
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

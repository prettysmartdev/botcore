// Package ops is what a transaction of the store does, once for both databases:
// what it reads, what it decides from that, and what it writes. A store begins the
// transaction, locks the threads, calls an operation and announces what it did.
//
// A statement is here if one text means the same to Postgres and to SQLite. The
// few places where they need other words are in braces; see Query. A statement that
// differs in more than that is a field of Dialect, and its text is in the store. No
// operation asks which database it is on.
//
// What stays in each store is what differs in kind: the feed and the append to it,
// how threads are locked and claimed, leases, the jobs and deletions that are taken
// from their tables, and the tokens.
package ops

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Reader reads, in a transaction or outside of one.
type Reader interface {
	// Get reads the one row of a query into dst. Without a row it is ErrNoRow,
	// which is an answer and fails nothing.
	Get(ctx context.Context, dst []any, query string, args ...any) error
	// Each calls row after it has read a row into dst.
	Each(ctx context.Context, dst []any, row func(), query string, args ...any) error
	Dialect() *Dialect
}

// Tx is a transaction. If a statement in it fails, or one of its arguments is
// refused, it can't commit.
type Tx interface {
	Reader
	// Do runs a statement and returns how many rows it changed.
	Do(ctx context.Context, query string, args ...any) (int64, error)
	// All runs statements in their order. On Postgres they are one round trip.
	All(ctx context.Context, stmts ...Stmt) error
	// Did is what the transaction has to announce.
	Did() *store.Committed
}

// InTx runs fn in a transaction, commits it, and announces what it did.
type InTx func(ctx context.Context, fn func(Tx) error) error

// ErrNoRow is what Get returns if there is no row.
var ErrNoRow = errors.New("the query found no row")

// Stmt is a statement for All. With Dst it is a query for one row.
type Stmt struct {
	Query string
	Args  []any
	Dst   []any
}

// Dialect is what a database needs other words for.
type Dialect struct {
	// Now is the time, for {now}.
	Now string
	// Began is the time at which a statement began, for {began}. In all of a statement
	// it is the same.
	Began string
	// In is what makes "id {in $1}" true for the ids in a parameter of []string, and
	// Rows a query for them, in a column id. %s is the parameter.
	In, Rows string
	// Lock is what a query for the table or alias %s ends with to lock its rows.
	Lock string
	// IsUnique reports whether err says that a row would be the second one in a
	// unique index. These are the indexes' names, as the schema for Postgres has them.
	IsUnique func(err error, index string) bool
	// Err gives an error of the database, from a call under ctx, its meaning for the
	// callers of the store.
	Err func(ctx context.Context, err error) error

	// StepAge reads for how many microseconds the turn $1 has had the step $2.
	StepAge string
	// Extend makes the lease of the thread $1 end $2 microseconds from now.
	Extend string
	// MarkCancelled are the statements of MarkCancelled for the threads $1 and, if it
	// is not null, the turn $2. The last one lists the turns: the thread, its tenant, its
	// owner or "", the turn, and whether that one runs under a live lease.
	MarkCancelled []string
	// LeaveDeletions adds a deletion for each of the threads $1, deepest first, with
	// the thread's refs over those of its bot.
	LeaveDeletions string
	// NameThread gives the names of a new thread their identifiers. It is nil if the
	// database does that itself.
	NameThread func(ctx context.Context, t Tx, th model.Thread) error

	texts []string
}

// The unique indexes that IsUnique is asked for.
const (
	BotVersions   = "bots_pkey"
	OneActiveTurn = "turns_one_active"
	SpawnKeys     = "threads_spawn_key"
)

// New returns the dialect with the texts of all queries, which are made once.
func New(d Dialect) *Dialect {
	d.texts = make([]string, len(queries))
	for i, q := range queries {
		d.texts[i] = d.render(q)
	}
	return &d
}

// Query is a statement for both databases. In its text,
//
//   - {now} is the time, and {began} the one at which the statement began, which is the
//     same all over it;
//   - {in $1} compares an id with those in a parameter of []string, and {rows $1} is
//     a query for these ids, in a column id;
//   - {lock t} ends a query and locks the rows of t, where that needs words.
//
// All ids are made here and all times are written out, because SQLite has no
// defaults for them. An id is cast to text where it is read.
type Query int

var queries []string

// SQL makes a query. It is for variables of this package: New has to find them all.
func SQL(text string) Query {
	queries = append(queries, text)
	return Query(len(queries) - 1)
}

// Text is the query in the words of the database.
func (d *Dialect) Text(q Query) string { return d.texts[q] }

var fragment = regexp.MustCompile(`\{(\w+)(?: ([$\w]+))?\}`)

func (d *Dialect) render(text string) string {
	return fragment.ReplaceAllStringFunc(text, func(f string) string {
		m := fragment.FindStringSubmatch(f)
		switch m[1] {
		case "now":
			return d.Now
		case "began":
			return d.Began
		case "in":
			return fmt.Sprintf(d.In, m[2])
		case "rows":
			return fmt.Sprintf(d.Rows, m[2])
		case "lock":
			if d.Lock == "" {
				return ""
			}
			return fmt.Sprintf(d.Lock, m[2])
		}
		panic("ops: a query has " + f)
	})
}

// The types of arguments that a store does more with than to pass them on. Other
// arguments are nil, booleans, integers, strings and lists of strings. A
// json.RawMessage has to be valid, and is null if it is empty. Anything else is
// passed as JSON.
type (
	// Ident names a thread or a turn. Text that can't be an id names nothing, so it
	// is no error: it becomes a value that no row has.
	Ident string
	// Key goes into an index, which has no room for a long one.
	Key string
	// Optional is a Key that is null if it is empty.
	Optional string
)

// JSON reads a column of JSON into what To points to. Null makes that empty.
type JSON struct{ To any }

// Scan implements sql.Scanner, for text. Each row gets memory of its own.
func (j JSON) Scan(src any) error {
	var text string
	switch src := src.(type) {
	case nil:
	case string:
		text = src
	case []byte:
		text = string(src)
	default:
		return fmt.Errorf("a JSON column holds a %T", src)
	}
	// Unmarshal would add to the last row's map and write over its slice.
	switch to := j.To.(type) {
	case *json.RawMessage:
		*to = nil
		if text != "" {
			*to = json.RawMessage(text)
		}
		return nil
	case *map[string]string:
		*to = nil
	case *map[string]model.Ref:
		*to = nil
	case *[]model.Message:
		*to = nil
	case *[]model.Verb:
		*to = nil
	case *[]string:
		*to = nil
	default:
		return fmt.Errorf("no way to read JSON into a %T", j.To)
	}
	if text == "" {
		return nil
	}
	return json.Unmarshal([]byte(text), j.To)
}

// Time reads a column with a time into To, or microseconds since 1970, which is what
// SQLite has. Null makes it zero.
type Time struct{ To *time.Time }

// Scan implements sql.Scanner.
func (t Time) Scan(src any) error {
	switch src := src.(type) {
	case nil:
		*t.To = time.Time{}
	case time.Time:
		*t.To = src
	case int64:
		*t.To = time.UnixMicro(src)
	default:
		return fmt.Errorf("a column with a time holds a %T", src)
	}
	return nil
}

// NewID returns a random UUID, version 4.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // it never fails
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// NotFound is the error for something that isn't there.
func NotFound(what, id string) error {
	return fmt.Errorf("%w: there is no %s %q", model.ErrNotFound, what, id)
}

func get(ctx context.Context, r Reader, dst []any, q Query, args ...any) error {
	return r.Get(ctx, dst, r.Dialect().Text(q), args...)
}

func each(ctx context.Context, r Reader, dst []any, row func(), q Query, args ...any) error {
	return r.Each(ctx, dst, row, r.Dialect().Text(q), args...)
}

func do(ctx context.Context, t Tx, q Query, args ...any) (int64, error) {
	return t.Do(ctx, t.Dialect().Text(q), args...)
}

package command

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/tenants"
)

// Submitted says where submitted input went.
type Submitted struct {
	// The new turn, or with Steered, the running turn that gets the input. For
	// a submit in the caller's transaction it is the id that the turn will have,
	// and Steered is false until that is known.
	Turn string
	// False when the key had been used and nothing was added.
	Created bool
	Steered bool
}

func submitted(s store.Submitted) Submitted {
	return Submitted{Turn: s.Turn.ID, Created: s.Created, Steered: s.Steered}
}

// submission checks who submits and what, but for the key and the limits. Every
// way to submit goes through it. The store checks the thread's scope, because a program
// without an instance has only its transaction to read it with.
func submission(id Identity, thread string, input []model.Message, key string, mode model.SubmitMode) (store.Submission, *Error) {
	if e := id.can(model.VerbWrite); e != nil {
		return store.Submission{}, e
	}
	if thread == "" {
		return store.Submission{}, invalid("submit needs a thread")
	}
	if len(input) == 0 {
		return store.Submission{}, invalid("submit needs at least one message")
	}
	if mode != model.SubmitQueue && mode != model.SubmitSteer {
		return store.Submission{}, invalid("submit mode %q is not one botcore knows", mode)
	}
	s := store.Submission{Input: input, Key: key, Mode: mode}
	if id.kind == model.TokenService {
		s.Within = id.grant.Scope
	}
	return s, nil
}

// callersKey refuses the keys that botcore gives turns itself. With one, a
// caller could keep a child's result or a job out.
func callersKey(key string) *Error {
	for _, prefix := range []string{model.ChildKeyPrefix, model.JobKeyPrefix} {
		if strings.HasPrefix(key, prefix) {
			e := invalid("submit key %q starts with %q, which is botcore's own", key, prefix)
			e.Fix = "use a key with another prefix"
			return e
		}
	}
	return nil
}

// Submit queues a turn, or steers the running one if mode asks for it and
// the turn can be steered. A repeat with the same key adds nothing and
// returns where the first input went.
func (c *Commands) Submit(ctx context.Context, id Identity, thread string, input []model.Message, key string, mode model.SubmitMode) (Submitted, *Error) {
	return c.SubmitIn(ctx, id, nil, thread, input, key, mode)
}

// SubmitIn puts the input into the inbox, in a transaction on the store's
// database that the caller began. The engine queues it after the commit. With
// tx nil, it is Submit, which returns once the input is queued.
func (c *Commands) SubmitIn(ctx context.Context, id Identity, tx driver.Tx, thread string, input []model.Message, key string, mode model.SubmitMode) (Submitted, *Error) {
	if e := id.can(model.VerbWrite); e != nil {
		return Submitted{}, e
	}
	if e := callersKey(key); e != nil {
		return Submitted{}, e
	}
	return c.submit(ctx, id, tx, thread, input, key, mode)
}

// submit is SubmitIn with any key.
func (c *Commands) submit(ctx context.Context, id Identity, tx driver.Tx, thread string, input []model.Message, key string, mode model.SubmitMode) (Submitted, *Error) {
	in, e := submission(id, thread, input, key, mode)
	if e != nil {
		return Submitted{}, e
	}
	in.MaxQueued, in.Room = c.o.MaxQueued, c.tenants.Room
	var s store.Submitted
	var err error
	if tx == nil {
		s, err = c.eng.Submit(ctx, thread, in)
	} else if s, err = c.st.SubmitIn(ctx, tx, thread, in); err == nil {
		c.eng.ExpectSubmit()
	}
	if err != nil {
		return Submitted{}, c.fail(ctx, "submit", err)
	}
	return submitted(s), nil
}

// InAppTxOptions configure InAppTx.
type InAppTxOptions struct {
	// MaxQueued is the limit on a thread's unfinished turns. 0 means the
	// default of the setting max-queued.
	MaxQueued int
	// MaxTenant is the limit on a tenant's unfinished turns. 0 means the
	// default of the setting max-tenant-turns.
	MaxTenant int
	// Grant is what the program may do. Nil means everything.
	Grant *Grant
	// Schema is the Postgres schema of botcore's tables, if the
	// transaction's search_path doesn't have it.
	Schema string
	Logger *slog.Logger
}

// InAppTx is the submit operation in an app's own transaction, for a program that
// shares the store's database and runs no instance.
type InAppTx struct {
	o       InAppTxOptions
	id      Identity
	db      database.InAppTx
	tenants *tenants.Gauge
}

// NewInAppTx checks the options.
func NewInAppTx(o InAppTxOptions) (*InAppTx, error) {
	if o.MaxQueued < 0 {
		return nil, fmt.Errorf("the queue limit must be at least 1")
	}
	if o.MaxQueued == 0 {
		o.MaxQueued = config.DefaultMaxQueued
	}
	if o.MaxTenant < 0 {
		return nil, fmt.Errorf("the limit on a tenant's turns must be at least 1")
	}
	if o.MaxTenant == 0 {
		o.MaxTenant = config.DefaultMaxTenantTurns
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	id, err := localWith(o.Grant)
	if err != nil {
		return nil, err
	}
	return &InAppTx{o: o, id: id, db: database.InAppTx{Schema: o.Schema}, tenants: tenants.New(o.MaxTenant)}, nil
}

// localWith is Local with a grant, if there is one.
func localWith(g *Grant) (Identity, error) {
	if g == nil {
		return Local(), nil
	}
	id, e := Local().Narrow(*g)
	if e != nil {
		return Identity{}, e
	}
	return id, nil
}

// Submit does what Commands.SubmitIn does, under the grant in the options.
func (a *InAppTx) Submit(ctx context.Context, tx driver.Tx, thread string, input []model.Message, key string, mode model.SubmitMode) (Submitted, *Error) {
	if tx == nil {
		return Submitted{}, invalid("submit needs the transaction to join")
	}
	if e := callersKey(key); e != nil {
		return Submitted{}, e
	}
	in, e := submission(a.id, thread, input, key, mode)
	if e != nil {
		return Submitted{}, e
	}
	in.MaxQueued, in.Room = a.o.MaxQueued, a.tenants.Room
	s, err := a.db.Submit(ctx, tx, thread, in)
	if err != nil {
		return Submitted{}, errorFrom(ctx, a.o.Logger, "submit", err)
	}
	return submitted(s), nil
}

// Found is what became of a submit in the caller's transaction.
type Found struct {
	// Turn is the turn that has the input. Its id is another one than was asked
	// for if the input went to a running turn, or if the key had been used.
	model.Turn
	Created, Steered bool
	// Refused is set if the thread was deleted before the input got to the queue.
	Refused *Error
}

// Turn reads what became of a submit by the id that it returned.
func (a *InAppTx) Turn(ctx context.Context, tx driver.Tx, turn string) (Found, *Error) {
	if e := a.id.can(model.VerbRead); e != nil {
		return Found{}, e
	}
	if tx == nil {
		return Found{}, invalid("reading a turn needs a transaction to read it in")
	}
	if turn == "" {
		return Found{}, invalid("reading a turn needs its id")
	}
	found, err := a.db.FindTurn(ctx, tx, turn)
	if err == nil && !a.id.Allows(model.VerbRead, found.Scope) {
		err = fmt.Errorf("%w: turn %q", model.ErrNotFound, turn)
	}
	if err != nil {
		return Found{}, errorFrom(ctx, a.o.Logger, "read turn", err)
	}
	out := Found{Turn: found.Turn, Created: found.Created, Steered: found.Steered}
	if found.Turn.Refused {
		out.Refused = &Error{Code: CodeNotFound, Message: found.Turn.Error}
	}
	return out, nil
}

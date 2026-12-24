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
)

// Submitted says where submitted input went.
type Submitted struct {
	// The new turn, or with Steered, the running turn that gets the input.
	Turn string
	// False when the key had been used and nothing was added.
	Created bool
	Steered bool
}

func submitted(s store.Submitted) Submitted {
	return Submitted{Turn: s.Turn.ID, Created: s.Created, Steered: s.Steered}
}

// limits are those that a submit is checked against.
type limits struct{ queued, tenant int }

// submission checks who submits and what, but for the key. Every way to submit
// goes through it. The store checks the thread's scope, because a program
// without an instance has only its transaction to read it with.
func submission(id Identity, thread string, input []model.Message, key string, mode model.SubmitMode, most limits) (store.Submission, *Error) {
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
	s := store.Submission{Input: input, Key: key, Steer: mode == model.SubmitSteer, MaxQueued: most.queued, MaxTenant: most.tenant}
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

// SubmitIn is Submit in a transaction on the store's database that the
// caller began. With tx nil, it is Submit.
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
	in, e := submission(id, thread, input, key, mode, limits{c.o.MaxQueued, c.o.MaxTenant})
	if e != nil {
		return Submitted{}, e
	}
	var s store.Submitted
	var err error
	if tx == nil {
		s, err = c.st.Submit(ctx, thread, in)
	} else {
		s, err = c.st.SubmitIn(ctx, tx, thread, in)
	}
	if err != nil {
		return Submitted{}, c.fail(ctx, "submit", err)
	}
	return submitted(s), nil
}

// JoinedOptions configure Joined.
type JoinedOptions struct {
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

// Joined is the submit operation for a program that shares the store's
// database and runs no instance.
type Joined struct {
	o  JoinedOptions
	id Identity
	db database.Joined
}

// NewJoined checks the options.
func NewJoined(o JoinedOptions) (*Joined, error) {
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
	return &Joined{o: o, id: id, db: database.Joined{Schema: o.Schema}}, nil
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
func (j *Joined) Submit(ctx context.Context, tx driver.Tx, thread string, input []model.Message, key string, mode model.SubmitMode) (Submitted, *Error) {
	if tx == nil {
		return Submitted{}, invalid("submit needs the transaction to join")
	}
	if e := callersKey(key); e != nil {
		return Submitted{}, e
	}
	in, e := submission(j.id, thread, input, key, mode, limits{j.o.MaxQueued, j.o.MaxTenant})
	if e != nil {
		return Submitted{}, e
	}
	s, err := j.db.Submit(ctx, tx, thread, in)
	if err != nil {
		return Submitted{}, errorFrom(ctx, j.o.Logger, "submit", err)
	}
	return submitted(s), nil
}

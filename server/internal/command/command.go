// Package command is what botcore does, independent of how it was asked.
// Every operation takes an Identity, which only Access hands out. The compiler
// doesn't see whether it is checked: operations_test.go does, for every
// operation that there is. Validation, defaults, limits and error text live
// here and below, so the same input gets the same answer through every
// frontend.
package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/names"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/tenants"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Options are the command layer's limits. All of them are needed.
type Options struct {
	// MaxQueued is the limit on a thread's unfinished turns.
	MaxQueued int
	// MaxTenant is the limit on a tenant's unfinished turns.
	MaxTenant int
	// PageSize is how many events a page holds when the caller names no
	// limit, and the most it may ask for.
	PageSize int
	Logger   *slog.Logger
	// tracer and metrics are off if they are nil.
	tracer  *telemetry.Tracer
	metrics *telemetry.Metrics
	// installation is made if it is nil.
	installation *installation
	// names is made if it is nil.
	names *names.IDs
}

// Commands runs operations.
type Commands struct {
	st      store.Store
	eng     *engine.Engine
	o       Options
	log     *slog.Logger
	tenants *tenants.Gauge
	install *installation
}

// newCommands checks the options.
func newCommands(st store.Store, eng *engine.Engine, o Options) (*Commands, error) {
	if o.MaxQueued < 1 {
		return nil, fmt.Errorf("the queue limit must be at least 1")
	}
	if o.MaxTenant < 1 {
		return nil, fmt.Errorf("the limit on a tenant's turns must be at least 1")
	}
	if o.PageSize < 1 {
		return nil, fmt.Errorf("the size of a page of events must be at least 1")
	}
	if o.Logger == nil {
		return nil, errors.New("the operations need a logger")
	}
	if o.installation == nil {
		o.installation = &installation{}
	}
	if o.names == nil {
		o.names = names.New(st, o.Logger)
	}
	o.metrics.TenantLimit(context.Background(), o.MaxTenant)
	return &Commands{st: st, eng: eng, o: o, log: o.Logger, tenants: tenants.New(o.MaxTenant), install: o.installation}, nil
}

// reach refuses a thread, or the thread of a turn, that is outside of what the
// caller may use the verb on. That is "not found" with the same words as for
// one that isn't there, so nobody learns which ids other tenants have. The
// caller has the verb.
//
// A thread's scope and runtime never change and its id is never used again, so
// what is checked here still holds when the operation runs.
func (c *Commands) reach(ctx context.Context, id Identity, op string, v Verb, thread, turn string) *Error {
	if id.kind == model.TokenAdmin {
		return nil // the operation itself says if there is none
	}
	p, err := c.st.Locate(ctx, thread, turn)
	if err != nil {
		return c.fail(ctx, op, err)
	}
	if id.Allows(v, p.Scope) {
		return nil
	}
	what, name := "thread", thread
	if thread == "" {
		what, name = "turn", turn
	}
	return c.fail(ctx, op, fmt.Errorf("%w: there is no %s %q", model.ErrNotFound, what, name))
}

func (c *Commands) fail(ctx context.Context, op string, err error) *Error {
	return counted(ctx, c.o.metrics, err, errorFrom(ctx, c.log, op, err))
}

func invalid(format string, args ...any) *Error {
	return &Error{Code: CodeInvalid, Message: fmt.Sprintf(format, args...)}
}

// ---- client operations ----

// CreateThread stores a new root thread for a runtime or a bot.
func (c *Commands) CreateThread(ctx context.Context, id Identity, scope []string, labels map[string]string, runtime, bot string) (string, *Error) {
	if e := id.can(model.VerbWrite); e != nil {
		return "", e
	}
	sc, err := model.NewScope(scope)
	if err != nil {
		return "", c.fail(ctx, "create thread", err)
	}
	if !id.Allows(model.VerbWrite, sc) {
		return "", &Error{Code: CodeDenied, Message: fmt.Sprintf("the scope %q is outside of the grant, which is for %q", sc, id.grant.Scope),
			Fix: "create the thread in the grant's scope or below it"}
	}
	if err := model.CheckAgent(runtime, bot); err != nil {
		return "", c.fail(ctx, "create thread", err)
	}
	th, err := c.st.CreateThread(ctx, store.NewThread{Scope: sc, Labels: labels, Runtime: runtime, Bot: bot})
	if err != nil {
		return "", c.fail(ctx, "create thread", err)
	}
	return th.ID, nil
}

// PutBot stores a new version of a bot. A bot belongs to no tenant, so only an
// administrator can. If the newest version is the same, it stores nothing and
// returns that one and false.
func (c *Commands) PutBot(ctx context.Context, id Identity, name, runtime string, refs map[string]string) (model.Bot, bool, *Error) {
	if e := id.admin("putting a bot"); e != nil {
		return model.Bot{}, false, e
	}
	if err := model.CheckBot(name, runtime); err != nil {
		return model.Bot{}, false, c.fail(ctx, "put bot", err)
	}
	b, created, err := c.st.PutBot(ctx, name, runtime, refs)
	return b, created, c.fail(ctx, "put bot", err)
}

// GetBot reads a version of a bot. 0 is the newest. Refs are for runners and
// administrators, so for anyone else they are left out.
func (c *Commands) GetBot(ctx context.Context, id Identity, name string, version int) (model.Bot, *Error) {
	if e := id.can(model.VerbRead); e != nil {
		return model.Bot{}, e
	}
	if name == "" || version < 0 {
		return model.Bot{}, invalid("reading a bot needs its name and a version, or 0 for the newest")
	}
	b, err := c.st.GetBot(ctx, name, version)
	if id.kind != model.TokenAdmin {
		b.Refs = nil
	}
	return b, c.fail(ctx, "get bot", err)
}

// Answer stores the answer to a question. Only the first answer stands.
// It returns why the answer was refused, or nothing if it was taken.
func (c *Commands) Answer(ctx context.Context, id Identity, thread, turnID, key string, answer json.RawMessage) (model.AnswerRefusal, *Error) {
	if e := id.can(model.VerbDecide); e != nil {
		return "", e
	}
	if thread == "" || turnID == "" || key == "" {
		return "", invalid("an answer names the thread, the turn and the key of its question")
	}
	if err := model.CheckAnswer(answer); err != nil {
		return "", c.fail(ctx, "answer", err)
	}
	if e := c.reach(ctx, id, "answer", model.VerbDecide, thread, ""); e != nil {
		return "", e
	}
	began := c.o.tracer.Now()
	refused, trace, err := c.st.Answer(ctx, thread, turnID, key, answer)
	if err != nil {
		return "", c.fail(ctx, "answer", err)
	}
	c.traceAnswer(ctx, began, trace, thread, turnID)
	return refused, nil
}

// Cancel stops a turn, a thread's turns or a tree's turns. Logs are kept.
func (c *Commands) Cancel(ctx context.Context, id Identity, target model.CancelTarget) *Error {
	if e := id.can(model.VerbWrite); e != nil {
		return e
	}
	if err := target.Check(); err != nil {
		return c.fail(ctx, "cancel", err)
	}
	if e := c.reach(ctx, id, "cancel", model.VerbWrite, target.Thread+target.Tree, target.Turn); e != nil {
		return e
	}
	return c.fail(ctx, "cancel", c.eng.Cancel(ctx, target))
}

// Delete removes a thread, or with tree, the thread and all below it.
func (c *Commands) Delete(ctx context.Context, id Identity, thread string, tree bool) *Error {
	if e := id.can(model.VerbWrite); e != nil {
		return e
	}
	if thread == "" {
		return invalid("delete needs a thread")
	}
	if e := c.reach(ctx, id, "delete", model.VerbWrite, thread, ""); e != nil {
		return e
	}
	return c.fail(ctx, "delete", c.eng.Delete(ctx, thread, tree))
}

// ListEvents reads a page of a thread's log, and where the log ends. With a
// lease, the thread is the one under it, its parent or one of its children. A
// runner token needs one, since it names the threads that its runners could
// get, and a runner reads only what it has.
func (c *Commands) ListEvents(ctx context.Context, id Identity, thread string, after int64, limit int, lease *model.Lease) ([]model.Event, int64, *Error) {
	var held model.Lease
	switch {
	case lease != nil:
		held = *lease
		if e := id.lease(&held); e != nil {
			return nil, 0, e
		}
	case id.kind == model.TokenRunner:
		return nil, 0, &Error{Code: CodeDenied, Message: "a runner token reads events only under a lease",
			Fix: "send the lease of a thread that the runner holds"}
	default:
		if e := id.can(model.VerbRead); e != nil {
			return nil, 0, e
		}
	}
	if thread == "" {
		return nil, 0, invalid("reading events needs a thread")
	}
	if after < 0 || limit < 0 {
		return nil, 0, invalid("after_seq and limit can't be negative")
	}
	if limit == 0 || limit > c.o.PageSize {
		limit = c.o.PageSize
	}
	if lease != nil {
		evs, last, err := c.st.EventsHeld(ctx, held, thread, after, limit)
		return evs, last, c.fail(ctx, "list events", err)
	}
	if e := c.reach(ctx, id, "list events", model.VerbRead, thread, ""); e != nil {
		return nil, 0, e
	}
	evs, last, err := c.st.Events(ctx, thread, after, limit)
	if err != nil {
		return nil, 0, c.fail(ctx, "list events", err)
	}
	return evs, last, nil
}

// ---- runtime operations ----

// RunnerHello is what a runner says when it dials in.
type RunnerHello struct {
	RunnerID string
	Runtimes map[string]model.RuntimeInfo
	MaxTurns int
	// Connected is called once the runner isn't refused any more. It may be nil.
	Connected func()
}

// Work registers a connected runner until ctx ends or its token is revoked.
// Offers, cancels, wakes and deletions go to conn. A runner token gets only
// those of the tenants it names, and may offer only the runtimes it names.
func (c *Commands) Work(ctx context.Context, id Identity, h RunnerHello, conn RunnerConn) (e *Error) {
	// It runs beside the call, where nothing else would catch it.
	if err := pace.Caught(c.log, "serving a runner's stream", func() error { e = c.work(ctx, id, h, conn); return nil }); err != nil {
		return c.fail(ctx, "work", err)
	}
	return e
}

func (c *Commands) work(ctx context.Context, id Identity, h RunnerHello, conn RunnerConn) *Error {
	if e := id.runs(); e != nil {
		return e
	}
	if h.RunnerID == "" || len(h.RunnerID) > 200 {
		return invalid("a runner needs an id of at most 200 bytes")
	}
	// The database refuses such a text. One query looks for work for all runners
	// of an instance, so it would fail for all of them.
	if model.CheckText(h.RunnerID) != nil {
		return invalid("the runner's id contains a zero byte or text that is not UTF-8")
	}
	if len(h.Runtimes) == 0 {
		return invalid("a runner needs at least one runtime")
	}
	for name, rt := range h.Runtimes {
		if name == "" {
			return invalid("a runtime needs a name")
		}
		if model.CheckText(name) != nil || model.CheckText(rt.Version) != nil {
			return invalid("the name or the version of the runtime %q contains a zero byte or text that is not UTF-8", name)
		}
		if e := checkCaps(fmt.Sprintf("runtime %q", name), rt.Caps); e != nil {
			return e
		}
		if id.kind == model.TokenRunner && !slices.Contains(id.serves.Runtimes, name) {
			return &Error{Code: CodeDenied, Message: fmt.Sprintf("the runner token doesn't name the runtime %q", name),
				Fix: "offer only runtimes that the token names, or create a token that names this one"}
		}
	}
	if h.MaxTurns < 1 {
		return invalid("max_turns must be at least 1")
	}
	var tenants []string
	if id.kind == model.TokenRunner {
		tenants = id.serves.Tenants
	}
	leave, e := id.stream()
	if e != nil {
		return e
	}
	defer leave()
	ctx, drop := id.Watch(ctx)
	defer drop()
	remove := c.eng.Connect(ctx, &dispatch.Runner{ID: id.owner(h.RunnerID), Runtimes: h.Runtimes, Tenants: tenants,
		MaxTurns: h.MaxTurns, Conn: ownConn{conn, id}, Name: h.RunnerID, Token: id.token, Protocol: ProtocolVersion, Drop: drop})
	defer remove()
	if h.Connected != nil {
		h.Connected()
	}
	log := c.log.With("runner", h.RunnerID, "token", id.tokenName())
	began := time.Now()
	log.InfoContext(ctx, "a runner has connected", "runtimes", slices.Sorted(maps.Keys(h.Runtimes)), "tenants", tenants, "max_turns", h.MaxTurns)
	<-ctx.Done()
	left := []any{"after", time.Since(began).Round(time.Millisecond)}
	var why *Error
	if errors.As(context.Cause(ctx), &why) { // the token was revoked, or nothing is wrong
		left = append(left, "why", why.Message)
	}
	log.InfoContext(ctx, "a runner has left", left...)
	return why
}

func checkCaps(who string, caps model.Capabilities) *Error {
	if caps.Park && !caps.Replay {
		return invalid("%s declares park without replay; a parked turn resumes by running again from the top", who)
	}
	return nil
}

// AcceptTurn starts a turn that the runner was offered under the lease, and
// returns it. A repeat returns the same. Without an assignment, the turn is not to
// be run any more, and another one may be offered in its place.
func (c *Commands) AcceptTurn(ctx context.Context, id Identity, l model.Lease, turnID string, rt model.RuntimeInfo) (*model.Assignment, *model.Offer, *Error) {
	if e := id.lease(&l); e != nil {
		return nil, nil, e
	}
	if e := checkCaps("the runtime", rt.Caps); e != nil {
		return nil, nil, e
	}
	a, next, err := c.eng.Accept(ctx, l, turnID, rt)
	if err != nil {
		return nil, nil, c.fail(ctx, "accept turn", err)
	}
	if a = id.own(a); a != nil {
		a.TenantID, a.RuntimeID = c.o.names.Tenant(a.Thread.Scope.Tenant()), c.o.names.Runtime(a.Thread.Runtime)
	}
	return a, id.ownOffer(next), nil
}

// WithdrawOffer takes back an offer that the runner may never have got, because
// its stream has ended. If the runner has accepted the turn, it keeps it.
func (c *Commands) WithdrawOffer(ctx context.Context, id Identity, l model.Lease) *Error {
	if e := id.lease(&l); e != nil {
		return e
	}
	return c.fail(ctx, "withdraw offer", c.eng.Withdraw(ctx, l))
}

// BeginStep records the intent to run a step, or returns its stored
// outcome. A runner token starts children only on the runtimes that it names.
func (c *Commands) BeginStep(ctx context.Context, id Identity, l model.Lease, turnID, key string, spec model.StepSpec) (model.Outcome, *Error) {
	runner := l.Owner
	if e := id.lease(&l); e != nil {
		return model.Outcome{}, e
	}
	var spawnable func(runtime string) bool // all
	if id.kind == model.TokenRunner {
		spawnable = id.serves.MaySpawn
	}
	out, err := c.eng.BeginStep(ctx, l, turnID, key, spec, spawnable)
	var no *turn.NotSpawnable
	if errors.As(err, &no) {
		c.log.WarnContext(inTurn(ctx, no.Trace), "a spawn was refused; to allow it, give the runner a token that names the runtime with --spawn",
			"runtime", no.On, "bot", no.Bot, "step", no.Key, "thread", l.Thread, "turn", turnID, "runner", runner, "token", id.tokenName())
	}
	if err != nil {
		return model.Outcome{}, c.fail(ctx, "begin step", err)
	}
	return out, nil
}

// StepCommit is a step's outcome and what commits with it.
type StepCommit struct {
	Value   json.RawMessage
	Failure *string
	Events  []model.NewEvent
	Refs    map[string]string
	Outbox  []model.OutboxJob
}

// CommitStep stores a step's outcome, events, refs and outbox jobs
// together.
func (c *Commands) CommitStep(ctx context.Context, id Identity, l model.Lease, turnID, key string, sc StepCommit) (int64, *Error) {
	if e := id.lease(&l); e != nil {
		return 0, e
	}
	last, err := c.eng.Turns.Commit(ctx, l, turnID, key, sc.Value, sc.Failure, sc.Events, sc.Refs, sc.Outbox)
	if err != nil {
		return 0, c.fail(ctx, "commit step", err)
	}
	return last, nil
}

// StreamText stores a piece of a step's text, or with early, only passes it on
// to live readers.
func (c *Commands) StreamText(ctx context.Context, id Identity, l model.Lease, turnID, key string, offset int64, text string, early bool) (int64, *Error) {
	if e := id.lease(&l); e != nil {
		return 0, e
	}
	if offset < 0 {
		return 0, invalid("a text offset can't be negative")
	}
	if early {
		return 0, c.fail(ctx, "stream early text", c.eng.EarlyText(ctx, l, turnID, key, offset, text))
	}
	last, err := c.eng.Turns.Text(ctx, l, turnID, key, offset, text)
	return last, c.fail(ctx, "stream text", err)
}

// TurnEnd is how a turn ended and what commits with that.
type TurnEnd struct {
	Status model.TurnStatus
	Result json.RawMessage
	Error  string
	Outbox []model.OutboxJob
}

// EndTurn ends a turn and offers the thread's next one. Without one, the
// runner goes on holding the thread.
func (c *Commands) EndTurn(ctx context.Context, id Identity, l model.Lease, turnID string, te TurnEnd) (*model.Offer, *Error) {
	if e := id.lease(&l); e != nil {
		return nil, e
	}
	next, err := c.eng.Turns.End(ctx, l, turnID, te.Status, te.Result, te.Error, te.Outbox)
	if err != nil {
		return nil, c.fail(ctx, "end turn", err)
	}
	return id.ownOffer(next), nil
}

// NextTurn offers the next turn of a thread the runner holds between turns.
// Without one, the runner goes on holding the thread.
func (c *Commands) NextTurn(ctx context.Context, id Identity, l model.Lease, rt model.RuntimeInfo) (*model.Offer, *Error) {
	if e := id.lease(&l); e != nil {
		return nil, e
	}
	if e := checkCaps("the runtime", rt.Caps); e != nil {
		return nil, e
	}
	next, err := c.eng.Turns.Next(ctx, l, rt)
	return id.ownOffer(next), c.fail(ctx, "next turn", err)
}

// DeletionDone confirms that a deleted thread's runtime has cleaned up. A
// repeat changes nothing. Neither does one for a deletion that was handed out
// again since then, which take tells, or one that the runner's token doesn't
// name.
func (c *Commands) DeletionDone(ctx context.Context, id Identity, runner string, deletion int64, take string) *Error {
	if e := id.runs(); e != nil {
		return e
	}
	if runner == "" || deletion < 1 || take == "" {
		return invalid("a confirmation names the runner, the deletion and the take that its notice had")
	}
	var by *model.Serves
	if id.kind == model.TokenRunner {
		by = &id.serves
	}
	return c.fail(ctx, "deletion done", c.st.DeletionDone(ctx, deletion, take, by))
}

// Heartbeat renews a runner's leases and reports lost ones, cancelled
// turns, and idle threads that have a turn waiting.
func (c *Commands) Heartbeat(ctx context.Context, id Identity, runner string, leases []model.Lease) ([]model.LeaseState, *Error) {
	if e := id.runs(); e != nil {
		return nil, e
	}
	own := make([]model.Lease, len(leases))
	for i, l := range leases {
		if l.Owner != "" && l.Owner != runner {
			return nil, invalid("a heartbeat renews only its own runner's leases")
		}
		if e := id.lease(&l); e != nil {
			return nil, e
		}
		own[i] = l
	}
	states, err := c.eng.Turns.Renew(ctx, own)
	return states, c.fail(ctx, "heartbeat", err)
}

// SaveRefs stores refs outside a step, under the lease. With release, it
// gives the thread up in the same transaction, and hands back unstarted, a
// turn the runner never began to run.
func (c *Commands) SaveRefs(ctx context.Context, id Identity, l model.Lease, refs map[string]string, release bool, unstarted string) (int64, *Error) {
	if e := id.lease(&l); e != nil {
		return 0, e
	}
	if unstarted != "" && !release {
		return 0, invalid("an unstarted turn can only be handed back with release")
	}
	last, err := c.eng.SaveRefs(ctx, l, refs, release, unstarted)
	if err != nil {
		return 0, c.fail(ctx, "save refs", err)
	}
	return last, nil
}

// GiveUp is SaveRefs with release, for a runner that has to stop and has stopped the
// turn that it ran. That start of the turn doesn't count as an attempt.
func (c *Commands) GiveUp(ctx context.Context, id Identity, l model.Lease, refs map[string]string, stopped string) (int64, *Error) {
	if e := id.lease(&l); e != nil {
		return 0, e
	}
	last, err := c.eng.Turns.GiveUp(ctx, l, refs, stopped)
	if err != nil {
		return 0, c.fail(ctx, "save refs", err)
	}
	c.eng.SlotFreed(ctx, l.Owner)
	return last, nil
}

// Package command is what botcore does, independent of how it was asked.
// Every operation takes an Identity, which only Access hands out, so none
// can forget the check. Validation, defaults, limits and error text live
// here and below, so the same input gets the same answer through every
// frontend.
package command

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// Identity is a caller that Access has let in. In this version there is
// one shared service token, which may do everything; scopes and grants
// narrow it later, and every operation already takes the identity they
// will check.
type Identity struct {
	ok bool
}

// Access turns a token into an Identity.
type Access struct {
	tokenHash [sha256.Size]byte
}

// NewAccess takes the one service token. It keeps only a hash.
func NewAccess(token string) (*Access, error) {
	if token == "" {
		return nil, fmt.Errorf("a service token is required: set BOTCORE_TOKEN")
	}
	return &Access{tokenHash: sha256.Sum256([]byte(token))}, nil
}

// Identify checks a token and a protocol version. An empty version means
// the current one. The rule is to accept the previous version too, but
// version 1 can't be served: its EndTurn gave the thread up, and a runner
// that counts on that would hold every thread it ever ran until the lease
// runs out.
func (a *Access) Identify(token, version string) (Identity, *Error) {
	if version != "" && version != ProtocolVersion {
		return Identity{}, UnsupportedVersion(version)
	}
	h := sha256.Sum256([]byte(token))
	if token == "" || subtle.ConstantTimeCompare(h[:], a.tokenHash[:]) != 1 {
		return Identity{}, Denied("the service token is missing or wrong")
	}
	return Identity{ok: true}, nil
}

// Options are the command layer's limits and defaults.
type Options struct {
	MaxQueued int
	// PageSize is how many events a page holds when the caller names no
	// limit, and the most it may ask for.
	PageSize int
	Logger   *slog.Logger
}

// Commands runs operations.
type Commands struct {
	st  store.Store
	eng *engine.Engine
	o   Options
	log *slog.Logger
}

// New checks the options.
func New(st store.Store, eng *engine.Engine, o Options) (*Commands, error) {
	if o.MaxQueued < 1 {
		return nil, fmt.Errorf("command: the queue limit must be at least 1")
	}
	if o.PageSize < 1 {
		o.PageSize = 500
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Commands{st: st, eng: eng, o: o, log: o.Logger}, nil
}

func (c *Commands) check(id Identity) *Error {
	if !id.ok {
		return Denied("the call carries no identity")
	}
	return nil
}

func (c *Commands) fail(ctx context.Context, op string, err error) *Error {
	return errorFrom(ctx, c.log, op, err)
}

func invalid(format string, args ...any) *Error {
	return &Error{Code: CodeInvalid, Message: fmt.Sprintf(format, args...)}
}

// ---- client operations ----

// CreateThread stores a new root thread for a runtime or a bot.
func (c *Commands) CreateThread(ctx context.Context, id Identity, scope []string, labels map[string]string, runtime, bot string) (string, *Error) {
	if e := c.check(id); e != nil {
		return "", e
	}
	sc, err := model.NewScope(scope)
	if err != nil {
		return "", c.fail(ctx, "create thread", err)
	}
	if (runtime == "") == (bot == "") {
		return "", invalid("a thread needs a runtime or a bot, and not both")
	}
	th, err := c.st.CreateThread(ctx, store.NewThread{Scope: sc, Labels: labels, Runtime: runtime, Bot: bot})
	if err != nil {
		return "", c.fail(ctx, "create thread", err)
	}
	return th.ID, nil
}

// Submitted says where submitted input went.
type Submitted struct {
	// The new turn, or with Steered, the running turn that gets the input.
	Turn string
	// False when the key had been used and nothing was added.
	Created bool
	Steered bool
}

// Submit queues a turn, or steers the running one if mode asks for it and
// the turn can be steered. A repeat with the same key adds nothing and
// returns where the first input went.
func (c *Commands) Submit(ctx context.Context, id Identity, thread string, input []model.Message, key string, mode model.SubmitMode) (Submitted, *Error) {
	if e := c.check(id); e != nil {
		return Submitted{}, e
	}
	if thread == "" {
		return Submitted{}, invalid("submit needs a thread")
	}
	if len(input) == 0 {
		return Submitted{}, invalid("submit needs at least one message")
	}
	if mode != model.SubmitQueue && mode != model.SubmitSteer {
		return Submitted{}, invalid("submit mode %q is not one botcore knows", mode)
	}
	if strings.HasPrefix(key, model.ChildKeyPrefix) {
		// With such a key, a client could keep a child's result out.
		e := invalid("submit key %q starts with %q, which is botcore's own", key, model.ChildKeyPrefix)
		e.Fix = "use a key with another prefix"
		return Submitted{}, e
	}
	s, err := c.st.Submit(ctx, thread, store.Submission{Input: input, Key: key,
		Steer: mode == model.SubmitSteer, MaxQueued: c.o.MaxQueued})
	if err != nil {
		return Submitted{}, c.fail(ctx, "submit", err)
	}
	return Submitted{Turn: s.Turn.ID, Created: s.Created, Steered: s.Steered}, nil
}

// PutBot stores a new version of a bot. If the newest version is the same,
// it stores nothing and returns that one and false.
func (c *Commands) PutBot(ctx context.Context, id Identity, name, runtime string, refs map[string]string) (model.Bot, bool, *Error) {
	if e := c.check(id); e != nil {
		return model.Bot{}, false, e
	}
	if name == "" || runtime == "" {
		return model.Bot{}, false, invalid("a bot needs a name and a runtime")
	}
	b, created, err := c.st.PutBot(ctx, name, runtime, refs)
	return b, created, c.fail(ctx, "put bot", err)
}

// GetBot reads a version of a bot. 0 is the newest.
func (c *Commands) GetBot(ctx context.Context, id Identity, name string, version int) (model.Bot, *Error) {
	if e := c.check(id); e != nil {
		return model.Bot{}, e
	}
	if name == "" || version < 0 {
		return model.Bot{}, invalid("reading a bot needs its name and a version, or 0 for the newest")
	}
	b, err := c.st.GetBot(ctx, name, version)
	return b, c.fail(ctx, "get bot", err)
}

// Answer stores the answer to a question. Only the first answer stands.
func (c *Commands) Answer(ctx context.Context, id Identity, thread, turnID, key string, answer json.RawMessage) (bool, *Error) {
	if e := c.check(id); e != nil {
		return false, e
	}
	if thread == "" || turnID == "" || key == "" {
		return false, invalid("an answer names the thread, the turn and the key of its question")
	}
	if !json.Valid(answer) {
		return false, invalid("the answer is not JSON")
	}
	ok, err := c.st.Answer(ctx, thread, turnID, key, answer)
	if err != nil {
		return false, c.fail(ctx, "answer", err)
	}
	return ok, nil
}

// Cancel stops a turn, a thread's turns or a tree's turns. Logs are kept.
func (c *Commands) Cancel(ctx context.Context, id Identity, target store.CancelTarget) *Error {
	if e := c.check(id); e != nil {
		return e
	}
	set := 0
	for _, v := range []string{target.Turn, target.Thread, target.Tree} {
		if v != "" {
			set++
		}
	}
	if set != 1 {
		return invalid("cancel names one turn, one thread or one tree")
	}
	return c.fail(ctx, "cancel", c.eng.Cancel(ctx, target))
}

// Delete removes a thread, or with tree, the thread and all below it.
func (c *Commands) Delete(ctx context.Context, id Identity, thread string, tree bool) *Error {
	if e := c.check(id); e != nil {
		return e
	}
	if thread == "" {
		return invalid("delete needs a thread")
	}
	return c.fail(ctx, "delete", c.eng.Delete(ctx, thread, tree))
}

// ListEvents reads a page of a thread's log, and where the log ends.
func (c *Commands) ListEvents(ctx context.Context, id Identity, thread string, after int64, limit int) ([]model.Event, int64, *Error) {
	if e := c.check(id); e != nil {
		return nil, 0, e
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
	Runtimes map[string]RuntimeInfo
	MaxTurns int
}

// Work registers a connected runner until ctx ends. Turns, cancels, wakes
// and deletions go to conn.
func (c *Commands) Work(ctx context.Context, id Identity, h RunnerHello, conn dispatch.RunnerConn) *Error {
	if e := c.check(id); e != nil {
		return e
	}
	if h.RunnerID == "" || len(h.RunnerID) > 200 {
		return invalid("a runner needs an id of at most 200 bytes")
	}
	if len(h.Runtimes) == 0 {
		return invalid("a runner needs at least one runtime")
	}
	for name, rt := range h.Runtimes {
		if name == "" {
			return invalid("a runtime needs a name")
		}
		if e := checkCaps(fmt.Sprintf("runtime %q", name), rt.Caps); e != nil {
			return e
		}
	}
	if h.MaxTurns < 1 {
		return invalid("max_turns must be at least 1")
	}
	ctx, drop := context.WithCancel(ctx)
	defer drop()
	remove := c.eng.Connect(ctx, &dispatch.Runner{ID: h.RunnerID, Runtimes: h.Runtimes, MaxTurns: h.MaxTurns, Conn: conn, Drop: drop})
	defer remove()
	<-ctx.Done()
	return nil
}

func checkCaps(who string, caps model.Capabilities) *Error {
	if caps.Park && !caps.Replay {
		return invalid("%s declares park without replay; a parked turn resumes by running again from the top", who)
	}
	return nil
}

func checkLease(l model.Lease) *Error {
	if l.Thread == "" || l.Owner == "" || l.Epoch < 1 {
		return invalid("the call carries no lease")
	}
	return nil
}

// BeginStep records the intent to run a step, or returns its stored
// outcome.
func (c *Commands) BeginStep(ctx context.Context, id Identity, l model.Lease, turnID, key string, spec turn.Spec) (turn.Outcome, *Error) {
	if e := c.check(id); e != nil {
		return turn.Outcome{}, e
	}
	if e := checkLease(l); e != nil {
		return turn.Outcome{}, e
	}
	out, err := c.eng.Turns.Begin(ctx, l, turnID, key, spec)
	if err != nil {
		return turn.Outcome{}, c.fail(ctx, "begin step", err)
	}
	if out.Parked {
		// The runner's slot is free again.
		c.eng.Nudge(ctx)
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
	if e := c.check(id); e != nil {
		return 0, e
	}
	if e := checkLease(l); e != nil {
		return 0, e
	}
	last, err := c.eng.Turns.Commit(ctx, l, turnID, key, sc.Value, sc.Failure, sc.Events, sc.Refs, sc.Outbox)
	return last, c.fail(ctx, "commit step", err)
}

// StreamText stores a piece of a step's text.
func (c *Commands) StreamText(ctx context.Context, id Identity, l model.Lease, turnID, key string, offset int64, text string) (int64, *Error) {
	if e := c.check(id); e != nil {
		return 0, e
	}
	if e := checkLease(l); e != nil {
		return 0, e
	}
	if offset < 0 {
		return 0, invalid("a text offset can't be negative")
	}
	last, err := c.eng.Turns.Text(ctx, l, turnID, key, offset, text)
	return last, c.fail(ctx, "stream text", err)
}

// EndTurn ends a turn and returns the thread's next one. Without one, the
// runner goes on holding the thread.
func (c *Commands) EndTurn(ctx context.Context, id Identity, l model.Lease, turnID string, status model.TurnStatus, result json.RawMessage, errMsg string) (*turn.Assignment, *Error) {
	if e := c.check(id); e != nil {
		return nil, e
	}
	if e := checkLease(l); e != nil {
		return nil, e
	}
	next, err := c.eng.Turns.End(ctx, l, turnID, status, result, errMsg)
	return next, c.fail(ctx, "end turn", err)
}

// NextTurn returns the next turn of a thread the runner holds between
// turns, after last, the last turn it ran. Without one, the runner goes on
// holding the thread.
func (c *Commands) NextTurn(ctx context.Context, id Identity, l model.Lease, last string, rt RuntimeInfo) (*turn.Assignment, *Error) {
	if e := c.check(id); e != nil {
		return nil, e
	}
	if e := checkLease(l); e != nil {
		return nil, e
	}
	if e := checkCaps("the runtime", rt.Caps); e != nil {
		return nil, e
	}
	next, err := c.eng.Turns.Next(ctx, l, last, rt)
	return next, c.fail(ctx, "next turn", err)
}

// DeletionDone confirms that a deleted thread's runtime has cleaned up. A
// repeat changes nothing.
func (c *Commands) DeletionDone(ctx context.Context, id Identity, runner string, deletion int64) *Error {
	if e := c.check(id); e != nil {
		return e
	}
	if runner == "" || deletion < 1 {
		return invalid("a confirmation names the runner and the deletion")
	}
	return c.fail(ctx, "deletion done", c.st.DeletionDone(ctx, deletion))
}

// Heartbeat renews a runner's leases and reports lost ones, cancelled
// turns, and idle threads that have a turn waiting.
func (c *Commands) Heartbeat(ctx context.Context, id Identity, runner string, leases []model.Lease) ([]store.LeaseState, *Error) {
	if e := c.check(id); e != nil {
		return nil, e
	}
	for _, l := range leases {
		if e := checkLease(l); e != nil {
			return nil, e
		}
		if l.Owner != runner {
			return nil, invalid("a heartbeat renews only its own runner's leases")
		}
	}
	states, err := c.eng.Turns.Renew(ctx, leases)
	return states, c.fail(ctx, "heartbeat", err)
}

// SaveRefs stores refs outside a step, under the lease. With release, it
// gives the thread up in the same transaction, and hands back unstarted, a
// turn the runner never began to run.
func (c *Commands) SaveRefs(ctx context.Context, id Identity, l model.Lease, refs map[string]string, release bool, unstarted string) (int64, *Error) {
	if e := c.check(id); e != nil {
		return 0, e
	}
	if e := checkLease(l); e != nil {
		return 0, e
	}
	if unstarted != "" && !release {
		return 0, invalid("an unstarted turn can only be handed back with release")
	}
	last, err := c.eng.Turns.SaveRefs(ctx, l, refs, release, unstarted)
	if err != nil {
		return 0, c.fail(ctx, "save refs", err)
	}
	if release {
		// The runner's slot is free again.
		c.eng.Nudge(ctx)
	}
	return last, nil
}

package runtimetest

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

const (
	threadID = core.ThreadID("thread-1")
	// leaseTTL is long enough for a slow machine, and shorter than patience, so
	// that a runner that lets go without a word doesn't fail the test.
	leaseTTL    = 5 * time.Second
	maxAttempts = 5
	// maxHandbacks is how often a runner that stops can hand a turn back uncounted.
	maxHandbacks = 10
	maxRefBytes  = 4 << 10
	eventsPage   = 100
)

// The statuses of a turn that hasn't ended.
const (
	queued    = "queued"
	isRunning = "running"
	parked    = "parked"
)

// The states of a step.
const (
	begun    = "begun"
	stepDone = "done"
	failed   = "failed"
	unknown  = "unknown"
)

// botcore is the stand-in: one thread with its turns, journal, log and refs. It
// answers the runner as wiretest.Backend.
type botcore struct {
	runtime string
	cfg     Config

	mu      sync.Mutex
	changed chan struct{} // closed and replaced with each change
	expiry  *time.Timer   // fires when the lease has run out

	runners  map[string]*runner
	epoch    int64
	owner    string // the runner that holds the thread, or empty
	idle     bool   // it holds the thread between turns
	expires  time.Time
	refs     map[string]wire.Ref
	events   []core.Event
	turns    []*turn
	children []*child
	jobs     []Job
	deleted  bool
	cleaned  bool // the deletion was confirmed
}

type runner struct {
	id      string
	notices chan wiretest.Notice
	rt      *wire.RuntimeInfo // nil until it has dialled in
	// retired runners get no more work. The calls of killed ones are refused.
	retired, killed bool
}

type turn struct {
	id     core.TurnID
	input  []core.Message
	status string
	// rt is the runtime that started the turn last, under epoch.
	rt        wire.RuntimeInfo
	epoch     int64
	attempts  int
	handbacks int
	cancelled bool
	woken     bool // what a parked turn waits for has arrived
	steps     []*step
	steer     [][]core.Message // not yet taken
	result    json.RawMessage
	err       string
}

type step struct {
	Step
	epoch    int64
	question json.RawMessage
	asked    time.Time
	answer   json.RawMessage
	join     []core.ThreadID
	text     int64 // how many bytes of text are stored
}

type child struct {
	Child
	end *End
}

func newBotcore(name string, cfg Config) *botcore {
	b := &botcore{runtime: name, cfg: cfg, changed: make(chan struct{}), runners: make(map[string]*runner), refs: make(map[string]wire.Ref)}
	for k, v := range cfg.Refs {
		b.refs[k] = wire.Ref{Value: v}
	}
	b.expiry = time.AfterFunc(time.Hour, b.expire)
	b.expiry.Stop()
	return b
}

func (b *botcore) close() { b.expiry.Stop() }

func (t *turn) ended() bool { return t.status == Done || t.status == Failed || t.status == Cancelled }

func (t *turn) step(key string) *step {
	for _, s := range t.steps {
		if s.Key == key {
			return s
		}
	}
	return nil
}

func invalid(format string, args ...any) error {
	return &core.Error{Code: core.CodeInvalid, Message: fmt.Sprintf(format, args...)}
}

// update runs fn with the lock held and then hands out what there is to do.
func (b *botcore) update(fn func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	fn()
	b.dispatch()
	close(b.changed)
	b.changed = make(chan struct{})
}

// fenced is update for a write under a lease, which is refused if it is stale.
func (b *botcore) fenced(l wire.Lease, fn func() error) (err error) {
	b.update(func() {
		if !b.held(l) {
			err = core.ErrLeaseLost
			return
		}
		err = fn()
	})
	return err
}

// The methods from here to the handlers need the lock.

// held reports whether a lease is the thread's.
func (b *botcore) held(l wire.Lease) bool {
	r := b.runners[l.RunnerID]
	return !b.deleted && r != nil && !r.killed && l.Thread == threadID && l.Epoch == b.epoch && l.RunnerID == b.owner
}

func (b *botcore) turn(id core.TurnID) *turn {
	for _, t := range b.turns {
		if t.id == id {
			return t
		}
	}
	return nil
}

// head is the turn the thread is at, or nil.
func (b *botcore) head() *turn {
	for _, t := range b.turns {
		if !t.ended() {
			return t
		}
	}
	return nil
}

// accepted reports whether the runner that has the thread has accepted the turn.
func (b *botcore) accepted(t *turn) bool {
	return t.status == isRunning && b.owner != "" && t.epoch == b.epoch
}

// running is the turn that a runner says it runs, or an error if it doesn't run
// there.
func (b *botcore) running(id core.TurnID) (*turn, error) {
	t := b.turn(id)
	switch {
	case t == nil:
		return nil, &core.Error{Code: core.CodeNotFound, Message: fmt.Sprintf("there is no turn %s", id)}
	case t.status != isRunning:
		return nil, invalid("turn %s is %s, not running", id, t.status)
	case !b.accepted(t):
		return nil, invalid("turn %s has not been accepted under this lease", id)
	}
	return t, nil
}

func (b *botcore) append(turn core.TurnID, stepKey, typ, id string, data json.RawMessage) int64 {
	seq := int64(len(b.events) + 1)
	b.events = append(b.events, core.Event{
		Thread: threadID, Seq: seq, Turn: turn, StepKey: stepKey, Type: typ, ID: id, Data: data, Time: time.Now(),
	})
	return seq
}

// write appends one of botcore's own events.
func (b *botcore) write(t *turn, stepKey, typ string, data map[string]any) {
	raw, _ := json.Marshal(data)
	b.append(t.id, stepKey, typ, "", raw)
}

func (b *botcore) queue(input []core.Message) core.TurnID {
	id := core.TurnID("turn-" + strconv.Itoa(len(b.turns)+1))
	b.turns = append(b.turns, &turn{id: id, input: input, status: queued})
	return id
}

func (b *botcore) release() {
	b.owner, b.idle = "", false
	b.expiry.Stop()
}

func (b *botcore) renew() {
	b.expires = time.Now().Add(leaseTTL)
	b.expiry.Reset(leaseTTL)
}

func (b *botcore) expire() {
	b.update(func() {
		if b.owner != "" && !time.Now().Before(b.expires) {
			b.release()
		}
	})
}

// dispatch offers the thread's turn to a runner if nobody holds it and there is
// something to run. If a runner holds it between turns, it is told to ask.
func (b *botcore) dispatch() {
	for !b.deleted {
		t := b.head()
		if t == nil || (t.status == parked && !t.woken && !t.cancelled) {
			return
		}
		if b.owner != "" {
			if b.idle {
				b.runners[b.owner].send(wiretest.Notice{Wake: threadID})
			}
			return
		}
		r := b.available(t)
		var rt wire.RuntimeInfo
		switch {
		case r != nil:
			rt = *r.rt
		case !t.cancelled:
			return
		}
		if b.settle(t, rt) {
			continue
		}
		b.epoch++
		b.owner = r.id
		b.renew()
		r.send(wiretest.Notice{Offer: b.offer(t)})
		return
	}
}

// settle ends a turn that nobody has accepted if it must not run any more, and
// reports whether it did.
func (b *botcore) settle(t *turn, rt wire.RuntimeInfo) bool {
	switch {
	case b.accepted(t):
		return false
	case t.cancelled:
		b.end(t, End{Status: Cancelled, Error: "cancelled"})
	case t.status == isRunning && t.attempts >= maxAttempts:
		b.end(t, End{Status: Failed, Error: fmt.Sprintf("the turn lost its runner %d times, which is the limit", t.attempts)})
	case t.status == isRunning && !rt.Replay:
		b.end(t, End{Status: Failed, Error: "the turn lost its runner and its runtime can't replay"})
	default:
		return false
	}
	return true
}

// available finds a runner for a turn. One that has started before resumes only
// on the same version of the runtime.
func (b *botcore) available(t *turn) *runner {
	for _, r := range b.runners {
		if r.rt != nil && !r.retired && (t.status == queued || t.rt.Version == r.rt.Version) {
			return r
		}
	}
	return nil
}

func (r *runner) send(n wiretest.Notice) {
	select {
	case r.notices <- n:
	default: // It doesn't read them. It hears the same from its heartbeat.
	}
}

func (b *botcore) start(t *turn, rt wire.RuntimeInfo) *wire.Assignment {
	t.status, t.rt, t.woken = isRunning, rt, false
	t.attempts++
	t.epoch, b.idle = b.epoch, false
	b.write(t, "", "turn.started", map[string]any{"attempt": t.attempts, "input": t.input})
	return b.assignment(t)
}

func (b *botcore) offer(t *turn) *wire.Offer {
	return &wire.Offer{Lease: b.lease(), Turn: t.id, Runtime: b.runtime, TTL: leaseTTL}
}

func (b *botcore) lease() wire.Lease {
	return wire.Lease{Thread: threadID, Epoch: b.epoch, RunnerID: b.owner}
}

func (b *botcore) assignment(t *turn) *wire.Assignment {
	refs := make(map[string]wire.Ref, len(b.refs))
	for k, r := range b.refs {
		refs[k] = r
	}
	return &wire.Assignment{
		Lease: b.lease(),
		TTL:   leaseTTL,
		Thread: wire.ThreadInfo{
			ID: threadID, Scope: b.cfg.Scope, Runtime: b.runtime, Refs: refs, LastSeq: int64(len(b.events)),
		},
		Turn: wire.TurnInfo{ID: t.id, Input: t.input},
	}
}

// next lets the runner hold the thread between turns, and offers it the turn that
// waits, if there is one. If a turn runs, the request comes too late and changes
// nothing.
func (b *botcore) next(rt wire.RuntimeInfo) *wire.Offer {
	t := b.settled(rt)
	if t != nil && b.accepted(t) {
		return nil
	}
	b.idle = true
	if t == nil {
		return nil
	}
	return b.offer(t)
}

// settled is head after settle.
func (b *botcore) settled(rt wire.RuntimeInfo) *turn {
	t := b.head()
	for t != nil && b.settle(t, rt) {
		t = b.head()
	}
	return t
}

func (b *botcore) end(t *turn, e End) {
	t.status, t.result, t.err = e.Status, e.Result, e.Error
	data := map[string]any{"status": e.Status}
	if len(e.Result) > 0 {
		data["result"] = e.Result
	}
	if e.Error != "" {
		data["error"] = e.Error
	}
	b.write(t, "", "turn.ended", data)
	// Children outlive only a turn that couldn't have waited for them.
	if t.rt.Park || e.Status != Done {
		for _, c := range b.children {
			if c.Turn == t.id && c.end == nil {
				c.end = &End{Status: Cancelled, Error: "cancelled"}
			}
		}
	}
	// Nothing that was sent is lost.
	for _, input := range t.steer {
		b.queue(input)
	}
	t.steer = nil
}

func checkRefs(refs map[string]string) error {
	for k, v := range refs {
		if len(v) > maxRefBytes {
			return invalid("ref %q is %d bytes; the limit is %d", k, len(v), maxRefBytes)
		}
	}
	return nil
}

func (b *botcore) saveRefs(refs map[string]string) {
	for k, v := range refs {
		b.refs[k] = wire.Ref{Value: v, Seq: int64(len(b.events))}
	}
}

func (b *botcore) openQuestion(id core.TurnID) *step {
	t := b.turn(id)
	if t == nil || t.ended() {
		return nil
	}
	for _, s := range t.steps {
		if s.Kind == "ask" && s.State == begun && s.answer == nil {
			return s
		}
	}
	return nil
}

func (b *botcore) child(id core.ThreadID) *child {
	for _, c := range b.children {
		if c.ID == id {
			return c
		}
	}
	return nil
}

// joined returns the results of children, and whether all have ended.
func (b *botcore) joined(ids []core.ThreadID) (results []json.RawMessage, all bool) {
	for _, id := range ids {
		c := b.child(id)
		if c == nil || c.end == nil {
			return nil, false
		}
		results = append(results, c.report())
	}
	return results, true
}

// report is how a parent learns of a child's end.
func (c *child) report() json.RawMessage {
	raw, _ := json.Marshal(struct {
		Thread core.ThreadID   `json:"thread_id"`
		Status string          `json:"status"`
		Result json.RawMessage `json:"result,omitempty"`
		Error  string          `json:"error,omitempty"`
	}{c.ID, c.end.Status, c.end.Result, c.end.Error})
	return raw
}

// What the test does.

func (b *botcore) addRunner(id string) {
	b.update(func() { b.runners[id] = &runner{id: id, notices: make(chan wiretest.Notice, 64)} })
}

func (b *botcore) retire(id string, kill bool) {
	b.update(func() {
		r := b.runners[id]
		r.retired, r.killed = true, kill
		if kill && b.owner == id {
			b.release()
		}
	})
}

func (b *botcore) submit(input []core.Message) (id core.TurnID) {
	b.update(func() { id = b.queue(input) })
	return id
}

func (b *botcore) steer(input []core.Message) (id core.TurnID, steered bool) {
	b.update(func() {
		// As in botcore, one that has lost its runner can still be steered.
		if t := b.head(); t != nil && t.status == isRunning && t.rt.Steer {
			t.steer = append(t.steer, input)
			id, steered = t.id, true
			return
		}
		id = b.queue(input)
	})
	return id, steered
}

func (b *botcore) cancel(id core.TurnID) {
	b.update(func() {
		t := b.turn(id)
		if t == nil || t.ended() {
			return
		}
		t.cancelled = true
		if b.accepted(t) {
			b.runners[b.owner].send(wiretest.Notice{Cancel: &wiretest.Cancel{Thread: threadID, Turn: id}})
			return
		}
		b.end(t, End{Status: Cancelled, Error: "cancelled"})
	})
}

func (b *botcore) answer(id core.TurnID, key string, answer json.RawMessage) (ok bool) {
	b.update(func() {
		t := b.turn(id)
		if t == nil || t.ended() {
			return
		}
		if s := t.step(key); s != nil && s.Kind == "ask" && s.State == begun && s.answer == nil {
			s.answer, t.woken, ok = answer, true, true
		}
	})
	return ok
}

func (b *botcore) endChild(id core.ThreadID, end End) (ok bool) {
	b.update(func() {
		c := b.child(id)
		if c == nil || c.end != nil {
			return
		}
		c.end, ok = &end, true
		parent := b.turn(c.Turn)
		if !parent.rt.Park {
			b.queue([]core.Message{{Role: "child", Text: string(c.report())}})
			return
		}
		for _, s := range parent.steps {
			if s.Kind == "join" && s.State == begun {
				_, all := b.joined(s.join)
				parent.woken = parent.woken || all
			}
		}
	})
	return ok
}

// delete deletes the thread, if it is still there, and tells a runner.
func (b *botcore) delete() {
	b.update(func() {
		b.deleted = true
		b.release()
		for _, r := range b.runners {
			if r.rt != nil && !r.retired {
				r.send(wiretest.Notice{Deleted: &wire.Deletion{
					ID: 1, Take: "1", Thread: threadID, Runtime: b.runtime, Scope: b.cfg.Scope, Refs: b.refs,
				}})
			}
		}
	})
}

// isCleaned reports whether the runtime has confirmed the deletion, and returns
// a channel that is closed when that may have changed.
func (b *botcore) isCleaned() (bool, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cleaned, b.changed
}

// describe says where things stand, for a test that failed.
func (b *botcore) describe() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var s strings.Builder
	fmt.Fprintf(&s, "held by %q under epoch %d\n", b.owner, b.epoch)
	for _, t := range b.turns {
		fmt.Fprintf(&s, "%s: %s %s\n", t.id, t.status, t.err)
	}
	for _, e := range b.events[max(0, len(b.events)-20):] {
		fmt.Fprintf(&s, "%4d %s %s %s %s\n", e.Seq, e.Turn, e.Type, e.StepKey, e.Data)
	}
	return s.String()
}

// What the runner calls.

func (b *botcore) Work(ctx context.Context, h wire.Hello, send func(wiretest.Notice) error) error {
	b.mu.Lock()
	r := b.runners[h.RunnerID]
	b.mu.Unlock()
	if r == nil {
		return core.ErrDenied
	}
	if err := send(wiretest.Notice{}); err != nil {
		return err
	}
	b.update(func() { r.rt = &h.Runtimes[0] })
	for {
		select {
		case <-ctx.Done():
			return nil
		case n := <-r.notices:
			if err := send(n); err != nil {
				return err
			}
		}
	}
}

func (b *botcore) AcceptTurn(l wire.Lease, id core.TurnID, rt wire.RuntimeInfo) (a *wire.Assignment, next *wire.Offer, err error) {
	err = b.fenced(l, func() error {
		t := b.settled(rt)
		switch {
		case t == nil || t.id != id:
			next = b.next(rt)
		case b.accepted(t): // a repeat
			b.renew()
			a = b.assignment(t)
		case t.status != queued && t.rt.Version != rt.Version:
			b.release()
			return core.ErrLeaseLost
		default:
			b.renew()
			a = b.start(t, rt)
		}
		return nil
	})
	return a, next, err
}

func (b *botcore) BeginStep(l wire.Lease, req wire.Begin) (o wire.Outcome, err error) {
	err = b.fenced(l, func() (err error) { o, err = b.begin(req); return err })
	return o, err
}

func (b *botcore) begin(req wire.Begin) (wire.Outcome, error) {
	t, err := b.running(req.Turn)
	if err != nil {
		return wire.Outcome{}, err
	}
	if req.Key == "" {
		return wire.Outcome{}, invalid("a step needs a key")
	}
	kind := "step"
	switch {
	case req.Ask != nil:
		kind = "ask"
	case req.Spawn != nil:
		kind = "spawn"
	case req.Join != nil:
		kind = "join"
	case req.Steer:
		kind = "steer"
	case req.Effect < wire.Pure || req.Effect > wire.Once:
		return wire.Outcome{}, invalid("step %q needs an effect: pure, idempotent or once", req.Key)
	}
	s := t.step(req.Key)
	if s != nil && s.Kind != kind {
		return wire.Outcome{}, invalid("step %q was a %s step before and is a %s step now; a rerun must ask for the same steps", req.Key, s.Kind, kind)
	}
	if s != nil && s.State != begun {
		return s.outcome(), nil
	}
	fresh := s == nil
	if fresh {
		s = &step{Step: Step{Key: req.Key, Kind: kind, State: begun, Attempts: 1}, epoch: b.epoch, join: req.Join}
	}
	var o wire.Outcome
	switch kind {
	case "ask":
		o = b.ask(t, s, fresh, req.Ask)
	case "spawn":
		o, err = b.spawn(t, s, req.Spawn)
	case "join":
		o, err = b.join(t, s)
	case "steer":
		o = b.takeSteer(t, s)
	default:
		o, err = b.work(t, s, fresh, req)
	}
	if err == nil && fresh {
		t.steps = append(t.steps, s)
	}
	return o, err
}

func (s *step) outcome() wire.Outcome {
	switch s.State {
	case unknown:
		return wire.Outcome{Decision: wire.Unknown}
	case failed:
		return wire.Outcome{Decision: wire.Done, Result: wire.Result{Failed: true, Error: s.Error}}
	}
	return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: s.Result}}
}

func (s *step) finish(result any) wire.Outcome {
	s.State = stepDone
	s.Result, _ = json.Marshal(result)
	return s.outcome()
}

func (b *botcore) work(t *turn, s *step, fresh bool, req wire.Begin) (wire.Outcome, error) {
	effect := req.Effect
	if fresh {
		s.Effect = runtime.Effect(effect)
	}
	switch {
	case s.Effect != runtime.Effect(effect):
		return wire.Outcome{}, invalid("step %q changed its effect between runs", s.Key)
	case s.epoch == b.epoch && (fresh || !req.Rerun):
	case s.Effect == runtime.Once:
		s.State = unknown
		b.write(t, s.Key, "step.unknown", map[string]any{})
		return s.outcome(), nil
	default:
		s.epoch = b.epoch
		s.Attempts++
		s.text = 0
		b.write(t, s.Key, "step.retried", map[string]any{"attempt": s.Attempts})
	}
	return wire.Outcome{Decision: wire.Run, Attempt: s.Attempts}, nil
}

func (b *botcore) ask(t *turn, s *step, fresh bool, question json.RawMessage) wire.Outcome {
	if fresh {
		s.question, s.asked = question, time.Now()
		b.write(t, s.Key, "question", map[string]any{"key": s.Key, "question": question})
	}
	switch {
	case s.answer != nil:
		b.write(t, s.Key, "answer", map[string]any{"key": s.Key, "answer": s.answer})
		return s.finish(s.answer)
	case !t.rt.Park && time.Since(s.asked) >= b.cfg.AskLimit:
		s.State, s.Error = failed, "nobody answered within the limit of "+b.cfg.AskLimit.String()
		b.write(t, s.Key, "question.expired", map[string]any{"key": s.Key, "error": s.Error})
		return s.outcome()
	}
	return b.park(t, s)
}

// park stops a turn, or tells a runtime that can't park to ask again.
func (b *botcore) park(t *turn, s *step) wire.Outcome {
	if !t.rt.Park {
		return wire.Outcome{Decision: wire.Wait, RetryAfter: 5 * time.Millisecond}
	}
	t.status, t.attempts, t.handbacks, t.woken = parked, 0, 0, false
	b.write(t, s.Key, "turn.parked", map[string]any{"on": s.Kind, "key": s.Key})
	b.release()
	return wire.Outcome{Decision: wire.Parked}
}

func (b *botcore) spawn(t *turn, s *step, sp *wire.Spawn) (wire.Outcome, error) {
	if (sp.Runtime == "") == (sp.Bot == "") {
		return wire.Outcome{}, invalid("spawn %q needs a runtime or a bot, and not both", s.Key)
	}
	if err := checkRefs(sp.Refs); err != nil {
		return wire.Outcome{}, err
	}
	if name := sp.Runtime + sp.Bot; b.cfg.Spawns != nil && sp.Runtime != b.runtime && !slices.Contains(b.cfg.Spawns, name) {
		what := fmt.Sprintf("the runtime %q", sp.Runtime)
		if sp.Bot != "" {
			what = fmt.Sprintf("the runtime of the bot %q", sp.Bot)
		}
		return wire.Outcome{}, &core.Error{Code: core.CodeDenied, Message: fmt.Sprintf("denied: spawn %q: %s may not be spawned by this runner", s.Key, what)}
	}
	c := &child{Child: Child{
		ID: core.ThreadID("child-" + strconv.Itoa(len(b.children)+1)), Turn: t.id, Key: s.Key,
		Child: runtime.Child{Runtime: sp.Runtime, Bot: sp.Bot, Refs: sp.Refs},
	}}
	for _, m := range sp.Input {
		c.Input += m.Text
	}
	b.children = append(b.children, c)
	b.write(t, s.Key, "child.spawned", map[string]any{"key": s.Key, "thread_id": c.ID})
	return s.finish(map[string]any{"thread_id": c.ID}), nil
}

func (b *botcore) join(t *turn, s *step) (wire.Outcome, error) {
	if !t.rt.Park {
		return wire.Outcome{}, &core.Error{
			Code: core.CodeInvalid, Message: "this runtime can't park, so it can't join",
			Fix: "child results arrive as a new turn",
		}
	}
	for _, id := range s.join {
		if b.child(id) == nil {
			return wire.Outcome{}, invalid("thread %s is not a child of this one", id)
		}
	}
	results, all := b.joined(s.join)
	if !all {
		return b.park(t, s), nil
	}
	b.write(t, s.Key, "child.joined", map[string]any{"results": results})
	return s.finish(results), nil
}

func (b *botcore) takeSteer(t *turn, s *step) wire.Outcome {
	input := slices.Concat(t.steer...)
	t.steer = nil
	if len(input) == 0 {
		return s.finish([]core.Message{})
	}
	b.write(t, s.Key, "turn.steered", map[string]any{"key": s.Key, "input": input})
	return s.finish(input)
}

func (b *botcore) CommitStep(l wire.Lease, c wire.Commit) error {
	return b.fenced(l, func() error {
		t := b.turn(c.Turn)
		if t == nil || t.step(c.Key) == nil || t.step(c.Key).Kind != "step" {
			return invalid("step %q of turn %s has not begun", c.Key, c.Turn)
		}
		s := t.step(c.Key)
		if s.State != begun {
			return nil
		}
		if _, err := b.running(c.Turn); err != nil {
			return err
		}
		if !c.Result.Failed && !json.Valid(c.Result.Value) {
			return invalid("the result of step %q is not JSON", c.Key)
		}
		for _, e := range c.Events {
			if e.Type == "" || reserved(e.Type) {
				return invalid("event type %q is empty or one of botcore's own", e.Type)
			}
		}
		if err := checkRefs(c.Refs); err != nil {
			return err
		}
		if err := checkJobs(c.Outbox); err != nil {
			return err
		}
		for _, e := range c.Events {
			b.append(t.id, s.Key, e.Type, e.ID, e.Data)
		}
		b.saveRefs(c.Refs)
		b.saveJobs(t.id, s.Key, c.Outbox)
		if c.Result.Failed {
			s.State, s.Error = failed, c.Result.Error
		} else {
			s.State, s.Result = stepDone, c.Result.Value
		}
		return nil
	})
}

func checkJobs(jobs []wire.Job) error {
	for _, j := range jobs {
		if j.Queue == "" {
			return invalid("a job needs a queue")
		}
	}
	return nil
}

func (b *botcore) saveJobs(id core.TurnID, step string, jobs []wire.Job) {
	for _, j := range jobs {
		b.jobs = append(b.jobs, Job{Turn: id, Step: step, Queue: j.Queue, Kind: j.Kind, Data: j.Data})
	}
}

func reserved(typ string) bool {
	for _, p := range []string{"turn.", "step.", "child.", "question."} {
		if strings.HasPrefix(typ, p) {
			return true
		}
	}
	return typ == "question" || typ == "answer"
}

func (b *botcore) StreamText(l wire.Lease, id core.TurnID, text wiretest.Text) error {
	return b.fenced(l, func() error {
		t := b.turn(id)
		if t == nil || !b.accepted(t) || t.step(text.Key) == nil || t.step(text.Key).State != begun {
			return invalid("text belongs to a step that has begun and not finished, in a running turn")
		}
		s := t.step(text.Key)
		if text.Early {
			return nil
		}
		if text.Offset < 0 || text.Offset > s.text {
			return invalid("the text starts at byte %d, and step %q has stored %d", text.Offset, text.Key, s.text)
		}
		if end := text.Offset + int64(len(text.Text)); end > s.text {
			b.write(t, text.Key, "step.text", map[string]any{"attempt": s.Attempts, "offset": s.text, "text": text.Text[s.text-text.Offset:]})
			s.text = end
		}
		return nil
	})
}

func (b *botcore) EndTurn(l wire.Lease, e wire.End) (next *wire.Offer, err error) {
	err = b.fenced(l, func() error {
		t := b.turn(e.Turn)
		if t == nil || !t.ended() { // one that has ended may be the turn of a repeated call
			var err error
			if t, err = b.running(e.Turn); err != nil {
				return err
			}
			if err := checkJobs(e.Outbox); err != nil {
				return err
			}
			b.saveJobs(t.id, "", e.Outbox)
			status := map[wire.Status]string{wire.TurnDone: Done, wire.TurnFailed: Failed, wire.TurnCancelled: Cancelled}[e.Status]
			b.end(t, End{Status: status, Result: nonEmpty(e.Result), Error: e.Error})
		}
		next = b.next(t.rt)
		return nil
	})
	return next, err
}

func nonEmpty(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	return raw
}

func (b *botcore) NextTurn(l wire.Lease, rt wire.RuntimeInfo) (next *wire.Offer, err error) {
	err = b.fenced(l, func() error { next = b.next(rt); return nil })
	return next, err
}

func (b *botcore) SaveRefs(l wire.Lease, s wire.Save) error {
	return b.fenced(l, func() error {
		if err := checkRefs(s.Refs); err != nil {
			return err
		}
		b.saveRefs(s.Refs)
		if s.Release {
			if t := b.turn(cmp.Or(s.Unstarted, s.Stopped)); t != nil && b.accepted(t) && t.handbacks < maxHandbacks {
				if s.Unstarted != "" && len(t.steps) == 0 {
					b.write(t, "", "turn.requeued", map[string]any{"attempt": t.attempts})
					t.status = queued
				}
				t.attempts--
				t.handbacks++
			}
			b.release()
		}
		return nil
	})
}

func (b *botcore) Heartbeat(leases []wire.Lease) ([]wire.LeaseState, error) {
	var states []wire.LeaseState
	for _, l := range leases {
		st := wire.LeaseState{Thread: l.Thread}
		err := b.fenced(l, func() error {
			t := b.head()
			running := t != nil && b.accepted(t)
			// Nobody waits for ever for a runner that doesn't accept.
			if st.NotRenewed = !running && !b.idle; !st.NotRenewed {
				b.renew()
			}
			st.Waiting = t != nil && b.idle
			if running && t.cancelled {
				st.Cancelled = t.id
			}
			return nil
		})
		st.Lost = err != nil
		states = append(states, st)
	}
	return states, nil
}

func (b *botcore) DeletionDone(string, int64, string) error {
	b.update(func() { b.cleaned = true })
	return nil
}

// ListEvents reads as botcore lets a runner's token: under a lease, the thread
// itself and its children. The thread here has no parent.
func (b *botcore) ListEvents(l wire.Lease, th core.ThreadID, after int64, limit int) ([]core.Event, int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case l == wire.Lease{}:
		return nil, 0, &core.Error{Code: core.CodeDenied, Message: "a runner token reads events only under a lease"}
	case after < 0 || limit < 0:
		return nil, 0, invalid("after_seq and limit can't be negative")
	case !b.held(l):
		return nil, 0, core.ErrLeaseLost
	case th == threadID:
	case b.child(th) != nil:
		return nil, 0, nil // the children here have no log
	default:
		return nil, 0, &core.Error{Code: core.CodeNotFound, Message: fmt.Sprintf("there is no thread %q", th)}
	}
	if limit == 0 || limit > eventsPage {
		limit = eventsPage
	}
	last := int64(len(b.events))
	from := min(after, last)
	return slices.Clone(b.events[from:min(from+int64(limit), last)]), last, nil
}

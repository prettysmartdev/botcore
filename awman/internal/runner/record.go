package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// record is the journal.Log of one attempt. It keeps the calls as steps of the
// turn. While a call runs, its step is open, and a goroutine waits in the step's
// function for what comes of it.
type record struct {
	a    Attempt
	log  *slog.Logger
	keep *keeper // nil if a tool's output needs no snapshot
	// token is the attempt's. Nothing that has it is stored.
	token string
	// steps is what the steps get as their context. The SDK ends a step's own
	// one with the turn, and nothing else may end it: a function that returned
	// earlier would have its step stored as failed.
	steps context.Context
	// attempt is the server's, once there is one.
	attempt *journal.Attempt

	mu sync.Mutex
	// changed is closed and replaced when anything below changes.
	changed chan struct{}
	// broken is why nothing is stored any more, or nil.
	broken error
	// why is what the turn fails with once all that aw was told is taken is
	// stored, or nil.
	why error
	// ended counts the stored outputs of tool calls in the turn, those of
	// earlier attempts included.
	ended int
	// fresh are messages that aren't in the thread's log yet, and told are the
	// names of those that are.
	fresh map[string]link
	told  map[string]bool
	// answered says that the log has an answer of the model in this turn.
	answered bool
	// logged is how many bytes the turn has stored for the next one's history.
	logged, maxLogged int
	// asks are the conversations that the log has as about to be asked.
	asks map[string]bool
	// stricter are the calls that began with a stricter effect than the
	// recorded one.
	stricter map[string]bool
	// uses counts how often a tool call's id came in the answers.
	uses map[string]int
	// began are the keys of the tool calls that the agent asked for.
	began map[string]bool
	// history is the conversation before the turn, and given says that the agent
	// has asked for it.
	history []json.RawMessage
	given   bool
	// last is the text of the last answer.
	last string
}

var (
	_ journal.Log  = (*record)(nil)
	_ journal.Call = (*openCall)(nil)
)

// errOver is why something isn't done any more: the turn has to stop, or the
// journal has failed.
var errOver = errors.New("the journal takes nothing more")

// stored is the result of a call's step.
type stored struct {
	// Unknown says that the call may have run, and that no output of it counts.
	Unknown bool `json:"unknown,omitempty"`
	// Asked is what the output of a model call answers.
	Asked *names `json:"asked,omitempty"`
	// Output is the output's JSON, as a string so that botcore gives back the
	// same bytes.
	Output string `json:"output,omitempty"`
}

// names are journal.Names as a step has them.
type names struct {
	Messages string `json:"messages"`
	System   string `json:"system"`
	Tools    string `json:"tools"`
	Params   string `json:"params"`
	Meta     string `json:"meta"`
}

func written(n journal.Names) *names {
	return &names{n.Messages.String(), n.System.String(), n.Tools.String(), n.Params.String(), n.Meta.String()}
}

func (n *names) read() (journal.Names, error) {
	var out journal.Names
	if n == nil {
		return out, errors.New("the stored answer of a model call doesn't say what it answers")
	}
	ok := true
	read := func(text string) journal.Hash {
		h, good := journal.ParseHash(text)
		ok = ok && good
		return h
	}
	out = journal.Names{Messages: read(n.Messages), System: read(n.System), Tools: read(n.Tools), Params: read(n.Params), Meta: read(n.Meta)}
	if !ok {
		return out, errors.New("the stored answer of a model call names what it answers in a way that can't be read")
	}
	return out, nil
}

// askedStep is the result of the step awman/asked/<key>.
type askedStep struct {
	Name      string         `json:"name"`
	Arguments string         `json:"arguments"`
	Effect    journal.Effect `json:"effect"`
	Ended     int            `json:"ended"`
}

func newRecord(a Attempt, token string, log *slog.Logger) *record {
	return &record{
		a: a, log: log, token: token, steps: context.WithoutCancel(a.turn),
		changed: make(chan struct{}), fresh: map[string]link{}, told: map[string]bool{},
		asks: map[string]bool{}, stricter: map[string]bool{}, uses: map[string]int{}, began: map[string]bool{},
	}
}

// change runs fn with the lock and wakes everyone who waits.
func (r *record) change(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fn()
	close(r.changed)
	r.changed = make(chan struct{})
}

// wait returns once ok holds, which is called with the lock. It fails when ctx or
// the turn is over, or the journal broken.
func (r *record) wait(ctx context.Context, ok func() bool) error {
	for {
		r.mu.Lock()
		good, broken, changed := ok(), r.broken, r.changed
		r.mu.Unlock()
		switch {
		case broken != nil:
			return errOver
		case good:
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-r.a.turn.Done():
			return errOver
		}
	}
}

// fail ends the attempt and fails the turn. The steps that are open stay so until
// the turn is over: what comes out of their functions before that would be
// stored, as the failure of a call that may be done.
func (r *record) fail(err error) {
	first := false
	r.change(func() {
		if r.broken == nil {
			r.broken, first = err, true
		}
	})
	if first && r.a.turn.Err() == nil {
		r.log.Error("the journal has failed", "error", err)
	}
	r.attempt.End()
	r.a.Fail(err)
}

// refuse has the turn fail for something that aw asks or gives. What aw was told is
// taken before that is still stored: the work is done, and nothing is wrong with
// it. The token is refused at once.
func (r *record) refuse(err error) {
	r.change(func() {
		if r.why == nil {
			r.why = err
		}
	})
	r.attempt.End()
	go r.rest()
}

// rest waits until the server has let go of the attempt, and what aw was told is
// taken is stored, or can't be. Then it fails the turn, if refuse was called.
func (r *record) rest() {
	select {
	case <-r.attempt.Idle():
	case <-r.a.turn.Done():
	}
	if r.keep != nil {
		r.keep.rest()
	}
	r.mu.Lock()
	why := r.why
	r.mu.Unlock()
	if why != nil {
		r.fail(why)
	}
}

func (r *record) isBroken() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.broken != nil
}

// read reads what the thread's log has of the turn, and of the last one before it
// that had a journal. Each is nil if there is nothing. at is the last event.
func (r *record) read(ctx context.Context) (now, before *said, at int64, err error) {
	turn := r.a.Turn.ID()
	at = r.a.session.since
	var last core.TurnID // whose events before are
	for e, err := range r.a.Turn.History(ctx, at) {
		if err != nil {
			return nil, nil, 0, fmt.Errorf("reading the thread's log: %w", err)
		}
		at = e.Seq
		into := before
		if e.Turn == turn {
			into = now
		}
		if into == nil || e.Turn != turn && e.Turn != last {
			into = newSaid()
		}
		switch ours, err := into.note(e); {
		case err != nil:
			err = fmt.Errorf("the event %d of the thread (%s) can't be read: %w", e.Seq, e.Type, err)
			if e.Turn == turn {
				// What is missing may have been done, so the turn must not go on.
				return nil, nil, 0, err
			}
			r.log.Error("the conversation goes on without a part of it", "error", err)
		case !ours:
			// A turn that never came as far as the journal has nothing to go on
			// from.
		case e.Turn == turn:
			now = into
		default:
			before, last = into, e.Turn
		}
	}
	return now, before, at, nil
}

// begin reads what the thread's log has of the turn and of the one before, and
// fixes the conversation before the turn.
func (r *record) begin(ctx context.Context) error {
	now, before, at, err := r.read(ctx)
	if err != nil {
		return err
	}
	var history []string
	if now != nil {
		r.ended, r.answered, r.logged = len(now.results), now.answer != nil, now.logged
		for name := range now.messages {
			r.told[name.String()] = true
		}
		for _, asked := range now.asks {
			r.asks[asked.String()] = true
		}
	} else if before != nil {
		// The first events of the turn come with its history. So it has none yet.
		messages, err := before.conversation(func(after int64) iter.Seq2[core.Event, error] { return r.a.Turn.History(ctx, after) })
		if err != nil {
			return fmt.Errorf("reading the thread's conversation: %w", err)
		}
		history = shorten(messages, maxHistory)
	}
	// Pure: it depends on nothing but the log up to here. Its result is what
	// counts when the turn runs again.
	ran := false
	raw, err := r.a.Turn.Step(r.steps, "awman/history", runtime.Pure, func(_ context.Context, st *runtime.Step) (any, error) {
		if ran = true; now != nil {
			return nil, errors.New("the thread's log has events of the turn, and not what they go on from")
		}
		// Each has its name before anything that is too large for the log is
		// left out of it.
		var name journal.Hash
		var links []named
		for _, m := range history {
			next := named{link: link{name.String(), m}}
			name = journal.Chain(name, []byte(m))
			next.name = name.String()
			links = append(links, next)
		}
		st.Emit(EventJournalBegin, "", journalBegin{Prompt: r.a.Prompt, History: name.String()})
		for _, e := range r.events(links) {
			st.Emit(EventJournalMessages, "", e)
		}
		if history == nil {
			history = []string{}
		}
		// The next turn needs no event from before this.
		st.SetRef(RefJournal, fmt.Sprint(at))
		return encode(history), nil
	})
	if err != nil {
		return err
	}
	if ran {
		r.a.session.since = at
	}
	var text string
	history = nil
	if err := json.Unmarshal(raw, &text); err != nil {
		return fmt.Errorf("reading the turn's history: %w", err)
	}
	if err := json.Unmarshal([]byte(text), &history); err != nil {
		return fmt.Errorf("reading the turn's history: %w", err)
	}
	r.history = make([]json.RawMessage, len(history))
	var name journal.Hash
	for i, m := range history {
		r.history[i] = json.RawMessage(m)
		name = journal.Chain(name, r.history[i])
		r.told[name.String()] = true
	}
	return nil
}

// History implements journal.Log.
func (r *record) History(context.Context) ([]json.RawMessage, error) {
	r.change(func() { r.given = true })
	return r.history, nil
}

// Ended implements journal.Log. An output that aw was told is taken counts, also
// while it waits for its snapshot.
func (r *record) Ended() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.keep != nil {
		return r.ended + r.keep.taken - r.keep.done
	}
	return r.ended
}

// Asked implements journal.Log.
func (r *record) Asked(ctx context.Context, key string, now journal.Asked) (journal.Asked, bool, error) {
	none := journal.Asked{}
	r.a.Heard()
	r.change(func() { r.began[key] = true })
	if strings.HasPrefix(key, "model/") {
		return none, false, &journal.Refusal{Status: http.StatusBadRequest,
			Text: fmt.Sprintf("tool call %s cannot be recorded: keys that begin with `model/` are for model calls", key)}
	}
	if e, ok := r.a.Runtime.Effects[now.Name]; ok {
		now.Effect = journal.Effect(e)
	}
	if now.Effect != journal.Pure {
		if err := r.settled(ctx); err != nil {
			return none, false, err
		}
	}
	first := false
	raw, err := r.a.Turn.Step(r.steps, "awman/asked/"+key, runtime.Pure, func(_ context.Context, st *runtime.Step) (any, error) {
		first = true
		r.mu.Lock()
		defer r.mu.Unlock()
		st.Emit(EventJournalCall, "", journalCall{key})
		return askedStep{now.Name, now.Arguments.String(), now.Effect, r.ended}, nil
	})
	if err != nil {
		return none, false, err
	}
	var was askedStep
	if err := json.Unmarshal(raw, &was); err != nil {
		return none, false, err
	}
	arguments, ok := journal.ParseHash(was.Arguments)
	if !ok {
		return none, false, errors.New("the stored hash of a call's arguments can't be read")
	}
	if was.Name != now.Name || arguments != now.Arguments {
		// The journal refuses it, and aw gives up. The turn says why.
		r.refuse(fmt.Errorf("the agent asks for something else than when the turn ran before: tool call %s differs", key))
	}
	if now.Effect.Stricter(was.Effect) {
		// The step can't be changed. So the call doesn't run at all. See Open.
		r.change(func() { r.stricter[key] = true })
	}
	return journal.Asked{Name: was.Name, Arguments: arguments, Effect: was.Effect, Ended: was.Ended}, first, nil
}

// settled waits until every output that was taken by now is stored.
func (r *record) settled(ctx context.Context) error {
	if r.keep == nil {
		return r.wait(ctx, func() bool { return true })
	}
	r.mu.Lock()
	taken := r.keep.taken
	r.mu.Unlock()
	return r.wait(ctx, func() bool { return r.keep.done >= taken })
}

// has reports whether JSON of the agent's has the attempt's token, however it is
// written.
func (r *record) has(raw json.RawMessage) bool {
	text := string(raw)
	if strings.Contains(text, r.token) {
		return true
	}
	if !strings.Contains(text, `\`) {
		return false
	}
	v, err := decode(text)
	return err == nil && strings.Contains(encode(v), r.token)
}

func (r *record) asksWithToken(q journal.Request) bool {
	if r.has(q.Input) {
		return true
	}
	return q.Asks != nil && slices.ContainsFunc(q.Asks.New, func(m journal.Message) bool { return r.has(m.JSON) })
}

// withToken refuses a call in which the attempt's token is. It must not be
// stored, and the bytes can't be changed: a rerun would then ask for something
// else.
func (r *record) withToken(status int, key, what string) error {
	refusal := &journal.Refusal{Status: status, Text: fmt.Sprintf("the %s of call %s has the token of the journal, which is never stored", what, key)}
	r.refuse(errors.New(refusal.Text))
	return refusal
}

func effectOf(e journal.Effect) runtime.Effect {
	switch e {
	case journal.Pure:
		return runtime.Pure
	case journal.Idempotent:
		return runtime.Idempotent
	}
	return runtime.Once
}

// unrecorded says why the agent can't go on, if its manifest has the journal and
// doesn't use all of it. Without the history the agent forgets what was said
// before the turn. And a tool that the journal isn't asked for works again each
// time the turn runs again. The model's next question shows that: it has a result
// with its content, of a call that never began. Only a call that aw itself refused
// is like that too, and its result is a failure.
func (r *record) unrecorded(q journal.Request) error {
	manifest := fmt.Sprintf("aw's manifest %q on awman's machine", r.a.Runtime.Manifest)
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.given {
		return errors.New("the agent did not ask for the conversation before this turn: the journal in " + manifest + " needs history = true")
	}
	for _, m := range q.Asks.New {
		if r.told[m.Name.String()] {
			continue // of the history, or looked at before
		}
		message, _ := decodeObject(string(m.JSON))
		for _, p := range partsOf(message) {
			part, _ := p.(object)
			id, _ := part["call-id"].(string)
			if part["type"] != "tool-result" || part["stored"] != nil || part["is-error"] == true || r.uses[id] == 0 || r.beganWith(id) {
				continue
			}
			return fmt.Errorf("the agent ran the tool call %s without asking the journal, so an interrupted turn would do it again: the journal in %s has to be the first hook, and to record tool calls", id, manifest)
		}
	}
	return nil
}

// beganWith reports whether the agent has asked for a call with an id. r.mu is
// held.
func (r *record) beganWith(id string) bool {
	for n := 1; n <= r.uses[id]; n++ {
		if key := numberedCall(id, n); r.began[key] {
			return true
		}
	}
	return false
}

// Open implements journal.Log.
func (r *record) Open(ctx context.Context, q journal.Request) (journal.Opened, error) {
	r.a.Heard()
	if q.Kind == journal.Model {
		if err := r.unrecorded(q); err != nil {
			r.refuse(err)
			return journal.Opened{}, &journal.Refusal{Status: http.StatusConflict, Text: err.Error()}
		}
	}
	if r.asksWithToken(q) {
		return journal.Opened{}, r.withToken(http.StatusBadRequest, q.Key, "input")
	}
	c := &openCall{r: r, kind: q.Kind, key: q.Key, effect: runtime.Pure}
	if q.Kind == journal.Tool {
		c.effect = effectOf(q.Effect)
		if c.effect != runtime.Pure {
			if err := r.settled(ctx); err != nil {
				return journal.Opened{}, err
			}
		}
	} else if err := r.learn(q); err != nil {
		return journal.Opened{}, err
	}
	c.step = r.open(c.key, c.effect)
	select {
	case <-c.step.began:
		if r.isStricter(q) {
			// It may have done its work under the recorded effect, and must not
			// be repeated under the new one.
			c.Abandon(journal.ErrUnknown)
			return journal.Opened{Decision: journal.Unknown}, nil
		}
		return journal.Opened{Decision: journal.Run, Call: c}, nil
	case <-c.step.done:
	}
	var failed *runtime.StepError
	switch err := c.step.err; {
	case err == nil:
	case q.Kind == journal.Tool && (errors.Is(err, core.ErrOutcomeUnknown) || errors.As(err, &failed)):
		// A failure is stored only of a call that was cut off, or whose output
		// botcore refused.
		return journal.Opened{Decision: journal.Unknown}, nil
	default:
		return journal.Opened{}, err
	}
	var was stored
	if err := json.Unmarshal(c.step.value, &was); err != nil {
		return journal.Opened{}, err
	}
	if was.Unknown {
		return journal.Opened{Decision: journal.Unknown}, nil
	}
	out := journal.Output{JSON: json.RawMessage(was.Output)}
	if q.Kind == journal.Model {
		var err error
		if out.Asked, err = was.Asked.read(); err != nil {
			return journal.Opened{}, err
		}
		if out.Asked.Messages != q.Asks.Names.Messages {
			r.refuse(fmt.Errorf("the agent asks for something else than when the turn ran before: the conversation of call %s differs", q.Key))
		}
		events, err := decode(string(out.JSON))
		if err != nil {
			return journal.Opened{}, err
		}
		r.note(r.readAnswer(events))
	}
	return journal.Opened{Decision: journal.Replay, Output: out}, nil
}

func (r *record) isStricter(q journal.Request) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return q.Kind == journal.Tool && r.stricter[q.Key]
}

// heldStep is a step whose function waits.
type heldStep struct {
	began   chan struct{} // closed when the function runs
	done    chan struct{} // closed when Step has returned
	outcome chan outcome  // has room for the one that ends it
	// value and err are what Step returned, once it is done.
	value json.RawMessage
	err   error
}

// outcome is what a step's function returns.
type outcome struct {
	value stored
	// fill adds the events and refs that go with the result, or is nil.
	fill func(*runtime.Step)
	err  error
}

func (o outcome) give(st *runtime.Step) (any, error) {
	if o.err != nil {
		return nil, o.err
	}
	if o.fill != nil {
		o.fill(st)
	}
	return o.value, nil
}

func (r *record) open(key string, effect runtime.Effect) *heldStep {
	h := &heldStep{began: make(chan struct{}), done: make(chan struct{}), outcome: make(chan outcome, 1)}
	go func() {
		defer close(h.done)
		h.value, h.err = r.a.Turn.Step(r.steps, key, effect, func(ctx context.Context, st *runtime.Step) (any, error) {
			close(h.began)
			select {
			case o := <-h.outcome:
				return o.give(st)
			case <-ctx.Done():
				// The turn is over, so nothing is stored.
				return nil, context.Cause(ctx)
			}
		})
	}()
	return h
}

// openCall is a call that was let through to run.
type openCall struct {
	r      *record
	kind   journal.Kind
	key    string
	effect runtime.Effect
	step   *heldStep
}

// finish has the step's function return an outcome, unless it has returned
// already, and waits until the step is done. It returns false if the turn is over
// before that: the SDK may still be at it, and nobody can wait for that.
func (c *openCall) finish(o outcome) bool {
	select {
	case c.step.outcome <- o:
	case <-c.step.done:
	case <-c.r.a.turn.Done():
	}
	select {
	case <-c.step.done:
		return true
	case <-c.r.a.turn.Done():
		return false
	}
}

// store ends the call's step and returns once that is stored. If it can't be,
// the attempt is over.
func (c *openCall) store(o outcome) error {
	r := c.r
	if r.isBroken() {
		return errOver
	}
	if !c.finish(o) {
		return errOver
	}
	err := c.step.err
	// The SDK sends the result of a Once step until botcore has said something.
	// Another one can be stored again: botcore keeps the first.
	for end := time.Now().Add(r.a.session.rt.o.SnapshotWait); c.effect != runtime.Once && passing(err) && time.Now().Before(end); {
		if sleep(r.a.turn, r.a.session.rt.o.Poll) != nil {
			return errOver
		}
		_, err = r.a.Turn.Step(r.steps, c.key, c.effect, func(_ context.Context, st *runtime.Step) (any, error) { return o.give(st) })
	}
	switch {
	case err == nil:
		return nil
	case r.a.turn.Err() != nil:
		return errOver
	}
	r.fail(fmt.Errorf("the output of call %s could not be stored: %w", c.key, err))
	return errOver
}

// passing reports whether botcore gave no answer.
func passing(err error) bool { return errors.Is(err, core.ErrUnavailable) }

// Store implements journal.Call.
func (c *openCall) Store(ctx context.Context, o journal.Output) error {
	if c.kind == journal.Model {
		return c.storeAnswer(ctx, o)
	}
	return c.storeResult(o)
}

func (c *openCall) storeResult(o journal.Output) error {
	r := c.r
	if err := checkResult(o.JSON); err != nil {
		// Neither a rerun nor the next turn could read it.
		return &journal.Refusal{Status: http.StatusConflict, Text: fmt.Sprintf("the output of call %s is not that of a tool: %v", c.key, err)}
	}
	value := stored{Output: string(o.JSON)}
	var problem string
	switch {
	case r.has(o.JSON):
		problem = fmt.Sprintf("the output of call %s has the token of the journal, which is never stored", c.key)
	case weight(value) > maxResult:
		problem = fmt.Sprintf("the output of call %s is larger than the 4 MiB that can be stored", c.key)
	}
	if problem != "" {
		// The work is done, and must not be done again. So the step says that
		// nobody knows, whatever the effect. That the turn goes on is not
		// possible: a rerun would tell the model something else.
		problem += "; the call counts as one whose outcome is unknown"
		r.refuse(errors.New(problem))
		if err := r.settled(r.a.turn); err != nil {
			return err
		}
		if err := c.store(outcome{value: stored{Unknown: true}}); err != nil {
			return err
		}
		return &journal.Refusal{Status: http.StatusConflict, Text: problem}
	}
	failed := false
	if result, err := decodeObject(value.Output); err == nil {
		failed, _ = result["is-error"].(bool)
	}
	result := r.result(c.key, value.Output)
	fill := func(st *runtime.Step) {
		st.Emit(EventJournalResult, "", result)
		status := "completed"
		if failed {
			status = "failed"
		}
		st.Emit(EventToolCall, c.key, ToolCall{ID: c.key, Status: status})
	}
	if r.keep != nil {
		return r.keep.take(c, value, fill)
	}
	if err := c.store(outcome{value: value, fill: fill}); err != nil {
		return err
	}
	r.change(func() { r.ended++ })
	return nil
}

// Abandon implements journal.Call.
func (c *openCall) Abandon(reason error) {
	if c.r.isBroken() {
		return // the step's function waits for the end of the turn
	}
	if errors.Is(reason, journal.ErrUnknown) {
		// It is the step's result, so that it stays so whatever comes.
		_ = c.store(outcome{value: stored{Unknown: true}})
		return
	}
	// A Pure or Idempotent step is as if it had not run. For a Once step this is
	// stored, and read as unknown. If the turn is over, nothing is.
	c.finish(outcome{err: errors.New("the agent's command ended before this call did, so its outcome is unknown")})
}

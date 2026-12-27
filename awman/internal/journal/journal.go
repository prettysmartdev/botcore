package journal

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
)

// How much a journal keeps in memory. What it forgets, aw sends again when it
// is asked for the whole call.
const (
	// maxMessages is of how many messages the names are kept.
	maxMessages = 1 << 18
	// maxSetups is the same for each `system` and `tools`.
	maxSetups = 1 << 12
	// maxQuestions is with how many conversations a model call can be asked
	// while it is open. aw asks again only after an answer that failed.
	maxQuestions = 64
)

// How much one attempt may do in all. Each call is kept in memory until the attempt
// ends, and what it asks and gives is stored for good. Over a limit no further call
// begins, but the output of one that is open is still taken: its work is done.
const (
	// maxCalls is of model and tool calls, those that are replayed included. At one
	// in a second, which is fast for an agent, these take more than a day.
	maxCalls = 100_000
	// maxStored is of the bytes of inputs and outputs. It is 40 KiB for each of
	// that many calls, and a call sends only what is new in the conversation.
	maxStored = 4 << 30
	// maxLate is what the outputs of the calls that are open then can add. An
	// honest agent has far fewer open than would fill it: 512 of the largest.
	maxLate = 4 << 30
)

const (
	answerRun     = `{"action":"run"}`
	answerUnknown = `{"action":"unknown"}`
	answerWhole   = `{"action":"whole"}`
)

// shortToken is the length below which a token is no secret, but a word that
// can be in any text. Only tests have such.
const shortToken = 16

// Journal answers the requests of one attempt of a run. It is safe for
// concurrent use, and a call that has to wait for its Log holds up no other.
//
// What it knows by itself it could lose at any time without harm. It decides
// by what its Log has recorded.
type Journal struct {
	log    Log
	logger *slog.Logger
	// ctx is that of every call of the Log. It ends with the attempt.
	ctx    context.Context
	cancel context.CancelCauseFunc
	idle   chan struct{}

	mu sync.Mutex
	// active is how many requests are being answered.
	active int
	closed bool
	// messages has, for each conversation that aw may build on, how many
	// messages it has.
	messages map[Hash]int
	// setups has the name of each `system` and `tools`.
	setups map[Hash]struct{}
	calls  map[id]*call
	// stored is how many bytes of inputs and outputs came for the Log.
	stored int64
	// outputs are the keys of the tool calls that have an output.
	outputs map[string]struct{}
	// history is the name of the whole history, once it was asked for.
	history *Hash
}

type id struct {
	kind Kind
	key  string
}

// call is what a journal knows of a call. lock guards it, and is held while the
// Log works on the call: a request for a call waits for the one before it.
type call struct {
	lock chan struct{}
	// open is the call while it may run.
	open Call
	// questions are what a model call was asked, by conversation.
	questions map[Hash]Names
	// output is the one that is stored.
	output *answer
	// tried is the one that could not be stored. It may be stored all the same,
	// so no other output can take its place.
	tried *answer
	// unknown says that aw was told so. That stays the answer.
	unknown bool
}

// answer is enough of an output to tell it from another one.
type answer struct {
	// messages is the conversation that it answers, for a model call.
	messages Hash
	sum      Hash
}

// New makes the journal of an attempt that keeps its records in log.
func New(log Log, logger *slog.Logger) *Journal {
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Journal{
		log: log, logger: logger, ctx: ctx, cancel: cancel, idle: make(chan struct{}),
		messages: map[Hash]int{},
		setups:   map[Hash]struct{}{},
		calls:    map[id]*call{},
		outputs:  map[string]struct{}{},
	}
}

// Close ends the attempt. Requests that come later fail with ErrEnded, and so
// do those that are being answered. Close doesn't wait for them, so the Log may
// call it. Idle says when the Log is left alone.
func (j *Journal) Close() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return
	}
	j.closed = true
	j.cancel(ErrEnded)
	if j.active == 0 {
		go j.abandon()
	}
}

// Idle is closed when the journal was closed, every method of its Log has
// returned, and each call without an output was abandoned.
func (j *Journal) Idle() <-chan struct{} { return j.idle }

func (j *Journal) abandon() {
	defer close(j.idle)
	// Nobody else has the calls any more.
	for _, c := range j.calls {
		if c.open != nil {
			c.open.Abandon(ErrEnded)
			c.open = nil
		}
	}
}

func (j *Journal) enter() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return ErrEnded
	}
	j.active++
	return nil
}

func (j *Journal) leave() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.active--; j.active == 0 && j.closed {
		go j.abandon()
	}
}

// Begin answers a `begin` with the body of a success. Its errors are a
// *Refusal, ErrEnded, or that of ctx, which is the request's.
func (j *Journal) Begin(ctx context.Context, body []byte) ([]byte, error) {
	return j.begin(ctx, body, "", func() {})
}

// begin is Begin for a request that came with token. A call must not be named
// after it: names are logged and shown to everyone who can read the thread. read
// is called once all of the body was looked at.
func (j *Journal) begin(ctx context.Context, body []byte, token string, read func()) ([]byte, error) {
	if err := j.enter(); err != nil {
		return nil, err
	}
	defer j.leave()
	b, err := readBegin(body)
	if err != nil {
		return nil, err
	}
	if len(token) >= shortToken && (strings.Contains(b.key, token) || strings.Contains(b.name, token)) {
		return nil, refuse(http.StatusBadRequest, "a call cannot be named after the run's token")
	}
	if b.kind == Model {
		q, err := j.question(b)
		if err != nil {
			return nil, err
		}
		if q == nil {
			return []byte(answerWhole), nil
		}
		read()
		return j.beginModel(ctx, b, q)
	}
	read()
	return j.beginTool(ctx, b)
}

func (j *Journal) beginTool(ctx context.Context, b *begin) ([]byte, error) {
	c, err := j.take(ctx, b.kind, b.key)
	if err != nil {
		return nil, err
	}
	defer c.release()
	if err := j.spend(c, b); err != nil {
		return nil, err
	}
	asked, first, err := j.log.Asked(j.ctx, b.key, Asked{Name: b.name, Arguments: b.arguments, Effect: b.effect})
	if err != nil {
		return nil, j.failed(b.key, err)
	}
	if asked.Name != b.name || asked.Arguments != b.arguments {
		return nil, refuse(http.StatusConflict, "this run asks for something else than the recorded one: the tool or its arguments of call %s (%s) differs", b.key, shorten(b.name))
	}
	if c.unknown {
		return []byte(answerUnknown), nil
	}
	// late says that the call would do its work after another one that came
	// later. Writing a whole file again would undo an edit made since.
	late := func() bool { return asked.Effect == Idempotent && j.log.Ended() > asked.Ended }
	if c.open != nil && c.tried == nil {
		// It is under way in this attempt, or aw lost it: a second process with
		// the same token, or an answer that didn't arrive. It isn't let through
		// under a stricter effect than it began with: a later attempt could go by
		// the first one and repeat it.
		if !b.effect.Stricter(asked.Effect) && (asked.Effect == Pure || asked.Effect == Idempotent && !late()) {
			return []byte(answerRun), nil
		}
		c.giveUp()
		return []byte(answerUnknown), nil
	}
	opened, err := j.open(ctx, c, Request{Kind: b.kind, Key: b.key, Effect: asked.Effect, Input: b.input})
	if err != nil {
		return nil, err
	}
	switch opened.Decision {
	case Run:
		// Only now is it known that the call has no output.
		if !first && late() {
			c.giveUp()
			return []byte(answerUnknown), nil
		}
		return []byte(answerRun), nil
	case Replay:
		j.mu.Lock()
		j.outputs[b.key] = struct{}{}
		j.mu.Unlock()
		return replay(opened.Output.JSON), nil
	default:
		c.unknown = true
		return []byte(answerUnknown), nil
	}
}

func (j *Journal) beginModel(ctx context.Context, b *begin, q *Question) ([]byte, error) {
	c, err := j.take(ctx, b.kind, b.key)
	if err != nil {
		return nil, err
	}
	defer c.release()
	if err := j.spend(c, b); err != nil {
		return nil, err
	}
	r := Request{Kind: b.kind, Key: b.key, Input: b.input, Asks: q}
	if c.open != nil && c.tried == nil {
		// Either the answer to the first one failed, or its `begin` was late.
		// Only `end` can tell which conversation went on.
		if _, again := c.questions[q.Names.Messages]; !again && len(c.questions) >= maxQuestions {
			return nil, refuse(http.StatusTooManyRequests, "call %s was asked with too many conversations", b.key)
		}
		if err := c.open.Ask(j.ctx, r); err != nil {
			return nil, j.failed(b.key, err)
		}
		c.questions[q.Names.Messages] = q.Names
		j.learn(q)
		return []byte(answerRun), nil
	}
	opened, err := j.open(ctx, c, r)
	if err != nil {
		return nil, err
	}
	switch opened.Decision {
	case Run:
		c.questions = map[Hash]Names{q.Names.Messages: q.Names}
		j.learn(q)
		return []byte(answerRun), nil
	case Replay:
		was := opened.Output.Asked
		if _, ok := c.questions[was.Messages]; !ok {
			c.questions = map[Hash]Names{was.Messages: was}
		}
		// However each was split, an equal chain is an equal conversation.
		if was.Messages != q.Names.Messages {
			return nil, refuse(http.StatusConflict, "this run asks for something else than the recorded one: the conversation of call %s differs", b.key)
		}
		// A system prompt can hold the date, or a file that the run has changed
		// since. The stored answer still belongs to the conversation.
		for _, part := range []struct {
			name string
			same bool
		}{
			{"system", was.System == q.Names.System},
			{"tools", was.Tools == q.Names.Tools},
			{"params", was.Params == q.Names.Params},
			{"meta", was.Meta == q.Names.Meta},
		} {
			if !part.same {
				j.logger.Warn(fmt.Sprintf("%s: `%s` differs from the recorded call; replaying it", b.key, part.name))
			}
		}
		j.learn(q)
		return replay(opened.Output.JSON), nil
	default:
		return nil, j.failed(b.key, errors.New("the log says of a model call that its outcome is unknown"))
	}
}

// question is what the model call b asks. It is nil if the call leaves out
// something that the journal doesn't have. The checks are in the order that the
// protocol gives them.
func (j *Journal) question(b *begin) (*Question, error) {
	m := &b.model
	q := &Question{System: m.system, Tools: m.tools, Names: Names{Params: m.params, Meta: m.meta}}
	missing := false
	for _, part := range []struct {
		name string
		json json.RawMessage
		sum  string
		hash *Hash
	}{
		{"system", m.system, m.systemName, &q.Names.System},
		{"tools", m.tools, m.toolsName, &q.Names.Tools},
	} {
		if part.json == nil {
			var ok bool
			if *part.hash, ok = ParseHash(part.sum); !ok || !j.hasSetup(*part.hash) {
				missing = true
			}
			continue
		}
		if *part.hash = sha256.Sum256(part.json); part.hash.String() != part.sum {
			return nil, refuse(http.StatusBadRequest, "the `%s_sha256` of call %s is not the SHA-256 of its `%s`", part.name, b.key, part.name)
		}
	}
	var last Hash
	if m.based {
		var ok bool
		if last, ok = ParseHash(m.baseName); !ok || !j.hasMessages(last, m.baseCount) {
			missing = true
		}
	}
	if missing {
		return nil, nil
	}
	// What is kept of each message is only made once it is known that they are
	// the right ones.
	q.Names.Messages = last
	for _, message := range m.messages {
		q.Names.Messages = Chain(q.Names.Messages, message)
	}
	if q.Names.Messages.String() != m.name {
		return nil, refuse(http.StatusBadRequest, "the conversation of call %s is not the one its `sha256` names", b.key)
	}
	for _, message := range m.messages {
		keys, err := references(message)
		if err != nil {
			return nil, unreadableInput(b.key, err)
		}
		for _, key := range keys {
			if !j.hasOutput(key) {
				return nil, refuse(http.StatusConflict, "the conversation of call %s has the result of call %s, which is not stored in this run", b.key, shorten(key))
			}
		}
	}
	q.New = make([]Message, 0, len(m.messages))
	for _, message := range m.messages {
		next := Chain(last, message)
		q.New = append(q.New, Message{Name: next, Before: last, JSON: message})
		last = next
	}
	return q, nil
}

func (j *Journal) hasSetup(name Hash) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	_, ok := j.setups[name]
	return ok
}

// hasMessages says whether name is known and names count messages.
func (j *Journal) hasMessages(name Hash, count int) bool {
	if name == (Hash{}) {
		return count == 0
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	known, ok := j.messages[name]
	return ok && known == count
}

func (j *Journal) hasOutput(key string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	_, ok := j.outputs[key]
	return ok
}

// learn keeps what came with a call that was answered with `run` or `replay`,
// since the calls after it leave that out.
func (j *Journal) learn(q *Question) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if len(q.New) > 0 {
		// The base may have been forgotten since it was checked. Then nothing
		// can build on this call either.
		if known, ok := j.messages[q.New[0].Before]; ok || q.New[0].Before == (Hash{}) {
			j.keep(q.New, known)
		}
	}
	if len(j.setups)+2 > maxSetups {
		clear(j.setups)
	}
	j.setups[q.Names.System] = struct{}{}
	j.setups[q.Names.Tools] = struct{}{}
}

// keep notes messages that follow the first count ones of a conversation.
func (j *Journal) keep(messages []Message, count int) {
	if len(j.messages)+len(messages) > maxMessages {
		clear(j.messages)
	}
	for i, m := range messages {
		// Of more than fit, the last ones are of use.
		if len(messages)-i <= maxMessages {
			j.messages[m.Name] = count + i + 1
		}
	}
}

// open asks the Log to begin the call.
func (j *Journal) open(ctx context.Context, c *call, r Request) (Opened, error) {
	// Nobody would get the answer, and the call would count as begun.
	if ctx.Err() != nil {
		return Opened{}, ctx.Err()
	}
	if c.open != nil {
		// Its output could not be stored. The Log knows what is.
		c.open.Abandon(errors.New("the call begins again after its output could not be stored"))
		c.open, c.tried = nil, nil
	}
	opened, err := j.log.Open(j.ctx, r)
	if err != nil {
		return Opened{}, j.failed(r.Key, err)
	}
	switch opened.Decision {
	case Run:
		if opened.Call == nil {
			return Opened{}, j.failed(r.Key, errors.New("the log let a call run without a Call"))
		}
		c.open, c.output = opened.Call, nil
	case Replay:
		c.output = &answer{messages: opened.Output.Asked.Messages, sum: sha256.Sum256(opened.Output.JSON)}
	case Unknown:
	default:
		return Opened{}, j.failed(r.Key, fmt.Errorf("the log made the decision %d", opened.Decision))
	}
	return opened, nil
}

// End answers an `end`: without an error, the output is stored, or its Log
// allows to say so. The errors are those of Begin.
func (j *Journal) End(ctx context.Context, body []byte) error {
	return j.end(ctx, body, func() {})
}

// end is End. read is as for begin.
func (j *Journal) end(ctx context.Context, body []byte, read func()) error {
	if err := j.enter(); err != nil {
		return err
	}
	defer j.leave()
	e, err := readEnd(body)
	if err != nil {
		return err
	}
	read()
	never := refuse(http.StatusConflict, "call %s never began in this run", e.key)
	if !j.has(id{e.kind, e.key}) {
		return never
	}
	c, err := j.take(ctx, e.kind, e.key)
	if err != nil {
		return err
	}
	defer c.release()
	if c.unknown {
		// The model was told that nobody knows how the call ended.
		return refuse(http.StatusConflict, "call %s was already given up as `unknown` in this run", e.key)
	}
	if c.open == nil && c.output == nil {
		return never
	}
	o := Output{JSON: e.output}
	if e.kind == Model {
		if e.messages == nil {
			return refuse(http.StatusBadRequest, "the `end` of model call %s has no `messages_sha256`", e.key)
		}
		// Not whether it is the last one asked: a `begin` that aw gave up on can
		// arrive after the one that went on.
		name, ok := ParseHash(*e.messages)
		if o.Asked, ok = c.question(name, ok); !ok {
			return refuse(http.StatusConflict, "call %s was never asked with this conversation in this run", e.key)
		}
	}
	// The same bytes for another conversation are another output.
	given := answer{messages: o.Asked.Messages, sum: sha256.Sum256(o.JSON)}
	for _, had := range []*answer{c.output, c.tried} {
		if had != nil && *had != given {
			return refuse(http.StatusConflict, "call %s already has another output in this run", e.key)
		}
	}
	if c.output != nil {
		// It is sent again when the answer was lost.
		return nil
	}
	if !j.count(len(e.output), maxStored+maxLate) {
		return refuse(http.StatusConflict, "the output of call %s cannot be stored: this attempt of the run has stored over %d bytes", e.key, int64(maxStored+maxLate))
	}
	if err := c.open.Store(j.ctx, o); err != nil {
		c.tried = &given
		return j.failed(e.key, err)
	}
	c.open, c.tried, c.output = nil, nil, &given
	if e.kind == Tool {
		j.mu.Lock()
		j.outputs[e.key] = struct{}{}
		j.mu.Unlock()
	}
	return nil
}

// History answers with the conversation before the run.
func (j *Journal) History(ctx context.Context) ([]byte, error) {
	if err := j.enter(); err != nil {
		return nil, err
	}
	defer j.leave()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	given, err := j.log.History(j.ctx)
	if err != nil {
		return nil, j.failed("", err)
	}
	size := 0
	messages := make([]Message, 0, len(given))
	var last Hash
	for _, raw := range given {
		// aw hashes a message from its first brace to its last.
		message, err := whole(raw, false)
		if err != nil || message[0] != '{' {
			return nil, j.failed("", fmt.Errorf("a message of the history is not a JSON object: %v", err))
		}
		next := Chain(last, message)
		messages = append(messages, Message{Name: next, Before: last, JSON: message})
		last = next
		size += len(message) + 1
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.history != nil && *j.history != last {
		return nil, j.failed("", errors.New("the log gave another history than before"))
	}
	j.history = &last
	j.keep(messages, 0)
	answer := make([]byte, 0, size+len(`{"messages":[]}`))
	answer = append(answer, `{"messages":[`...)
	for i, m := range messages {
		if i > 0 {
			answer = append(answer, ',')
		}
		answer = append(answer, m.JSON...)
	}
	return append(answer, `]}`...), nil
}

// failed is the answer to a request that the Log could not help with. What
// went wrong is only in the runner's log.
func (j *Journal) failed(key string, err error) error {
	var refusal *Refusal
	switch {
	case j.ctx.Err() != nil:
		return ErrEnded
	case errors.As(err, &refusal):
		return refusal
	case key == "":
		j.logger.Error("the history of a run could not be read or stored", "error", err)
		return refuse(http.StatusInternalServerError, "the history of this run could not be read or stored")
	default:
		j.logger.Error("the record of a call could not be read or stored", "call", key, "error", err)
		return refuse(http.StatusInternalServerError, "the record of call %s could not be read or stored", key)
	}
}

// spend counts the input of a call that may run, or says why it can't.
func (j *Journal) spend(c *call, b *begin) error {
	if c.output != nil || c.unknown || j.count(len(b.input), maxStored) {
		return nil
	}
	return refuse(http.StatusTooManyRequests, "call %s cannot run: the calls of this attempt of the run may have %d bytes of inputs and outputs in all, and it would have more", b.key, int64(maxStored))
}

// count adds to what was stored, unless it would be more than most then.
func (j *Journal) count(size int, most int64) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.stored+int64(size) > most {
		return false
	}
	j.stored += int64(size)
	return true
}

func (j *Journal) has(call id) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.calls[call] != nil
}

// take finds a call and waits until no other request has it. It has to be
// released.
func (j *Journal) take(ctx context.Context, kind Kind, key string) (*call, error) {
	j.mu.Lock()
	c := j.calls[id{kind, key}]
	if c == nil {
		if len(j.calls) >= maxCalls {
			j.mu.Unlock()
			return nil, refuse(http.StatusTooManyRequests, "call %s cannot run: this attempt of the run has begun %d calls, and may not have more", key, maxCalls)
		}
		c = &call{lock: make(chan struct{}, 1)}
		j.calls[id{kind, key}] = c
	}
	j.mu.Unlock()
	select {
	case c.lock <- struct{}{}:
		if j.ctx.Err() != nil {
			c.release()
			return nil, ErrEnded
		}
		return c, nil
	case <-j.ctx.Done():
		return nil, ErrEnded
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *call) release() { <-c.lock }

// giveUp notes that aw is told `unknown`.
func (c *call) giveUp() {
	c.open.Abandon(ErrUnknown)
	c.open, c.unknown = nil, true
}

func (c *call) question(name Hash, ok bool) (Names, bool) {
	if !ok {
		return Names{}, false
	}
	names, ok := c.questions[name]
	return names, ok
}

func replay(output json.RawMessage) []byte {
	const before, after = `{"action":"replay","output":`, `}`
	answer := make([]byte, 0, len(before)+len(output)+len(after))
	return append(append(append(answer, before...), output...), after...)
}

// shorten keeps what aw sent from filling an error.
func shorten(text string) string {
	const most = 200
	if len(text) <= most {
		return text
	}
	return strings.ToValidUTF8(text[:most], "") + "…"
}

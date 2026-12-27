// Package fakeaw plays aw towards a journal service: it is a client that sends
// what aw's journal hook sends, to the byte, and does with the answers what aw
// does. The model is a function, and so is each tool.
//
// It is for tests. The runner must not import it: like daemontest, it stays out
// of the runner's binary because only tests and their programs do.
//
// The protocol is version 1, as docs/10-journal-protocol.md of aw describes it.
package fakeaw

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// Options say who talks to which service.
type Options struct {
	// URL is where the service listens, without the paths of the protocol.
	URL string
	// Token goes with each request, and tells the service which run this is.
	Token string
	// Timeout is that of the hook, for one request with all its tries. The
	// default is 30 seconds, as aw's.
	Timeout time.Duration
	// History has the service asked for what was said before this run.
	History bool

	// System, Tools, Params and Meta go with each model call. The value of the
	// parameter "model" is also the call's name.
	System       []string
	Tools        []Tool
	Params, Meta []Pair
	// Model gives the next answer to a conversation, which has the history in
	// it. Answer makes one. If it fails, or its events have no Stop, nothing is
	// stored and the turn fails, as with a real model whose answer breaks off.
	Model func(ctx context.Context, conversation []Message) ([]Event, error)
	// Parallel runs the calls of one answer at the same time. Otherwise they
	// run one after another, as with aw's own driver.
	Parallel bool
	// Steps is how often the model is asked in one turn, at most. The default
	// is 100, as aw's.
	Steps int
	// On is told of each thing that happens to a call, before the next one
	// does. Calls at the same time are told of at the same time. A test can
	// wait in it, or end the agent by ending ctx: then the call goes no
	// further.
	On func(Moment)
}

// Tool is a tool that the model can call.
type Tool struct {
	Name, Description string
	// Schema is JSON text.
	Schema string
	// Effect is what the tool declares, or empty if it declares nothing. That
	// counts as Once.
	Effect Effect
	// Run does the work. An error is told to the model as a failed result.
	Run func(ctx context.Context, c Call) (Result, error)
}

// What happened to a call.
const (
	// Began: the service let the call run, and it has not run yet.
	Began = "began"
	// Ran: the tool or the model is done, and the service doesn't know yet.
	Ran = "ran"
	// Stored: the service has taken the output.
	Stored = "stored"
	// Replayed: the service had the output, and the call did not run.
	Replayed = "replayed"
	// Unknown: nobody knows how the call ended, and it did not run again.
	Unknown = "unknown"
	// Whole: the service asked for all of a model call.
	Whole = "whole"
	// Refused: the call, its output or the token was refused, or there was no
	// answer. Err says why.
	Refused = "refused"
)

// Moment is one thing that happened to a call.
type Moment struct {
	What string
	// Tool says that it is a tool call, and not a model call.
	Tool bool
	// Key is the call's key in the journal.
	Key string
	// Call is the tool call.
	Call Call
	Err  error
}

// cutOff is what the model is told of a call whose outcome nobody knows.
const cutOff = "This call was cut off before its result was stored. It may have taken effect. Check before you try it again."

// Session is one run of aw: its conversation, and what the journal hook knows.
// The run after a crash is a new Session with the same prompts.
type Session struct {
	o       Options
	service *service

	mu sync.Mutex // for all below
	// messages are the session's own, without the history.
	messages []Message
	// given is the history as it came, and nil until it was asked for. closing
	// has a result for each call that it left open.
	given   []sent
	asked   bool
	closing []Message
	// models are the positions of model calls that are used up or taken.
	models map[int]bool
	// calls are the tool calls with each id. Each has the result that the
	// service has for it, or nothing.
	calls map[string][]string
	// accepted are the conversations that the service has, the last one first.
	// system and tools are the hashes of those that it has.
	accepted      [][]sent
	system, tools []string
	// lost says why the journal was lost around a tool call. Then every later
	// call is refused.
	lost error
}

// sent is a message as it was sent, or as it came in the history.
type sent struct {
	message Message
	same    string // equal for messages that are equal for the model
	json    string
	chain   chain // up to this message
}

// New starts a session.
func New(o Options) *Session {
	if o.Steps <= 0 {
		o.Steps = 100
	}
	return &Session{o: o, service: newService(o), models: map[int]bool{}, calls: map[string][]string{}}
}

// Restart has the journal hook begin anew within the session, as after a
// reload: it keeps the keys, and forgets what the service has.
func (s *Session) Restart() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.given, s.asked, s.closing = nil, false, nil
	s.accepted, s.system, s.tools = nil, nil, nil
}

// Messages are the session's own messages, without the history.
func (s *Session) Messages() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.messages)
}

// Edit changes the session's messages, as a hook does that makes the
// conversation shorter. It must not change what it is given, but return other
// messages.
func (s *Session) Edit(edit func([]Message) []Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = edit(slices.Clone(s.messages))
}

// SetSystem changes the system prompt from the next model call on.
func (s *Session) SetSystem(system ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.o.System = system
}

func (s *Session) add(m Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, m)
}

// Run is a whole run of aw with one prompt. It returns the text of the last
// answer.
func Run(ctx context.Context, o Options, prompt string) (string, error) {
	return New(o).Turn(ctx, prompt)
}

// Turn gives the session a prompt, and asks the model and runs its tools until
// it answers without a tool call. It returns the text of that answer.
//
// If ctx ends, the turn stops where it is, as an aw that is killed: nothing
// more is sent.
func (s *Session) Turn(ctx context.Context, prompt string) (string, error) {
	s.add(Says(User, prompt))
	for range s.o.Steps {
		if err := s.history(ctx); err != nil {
			return "", err
		}
		events, err := s.Ask(ctx, s.conversation())
		if err != nil {
			return "", err
		}
		answer, calls := assemble(events)
		if len(answer.Parts) > 0 {
			s.add(answer)
		}
		if len(calls) == 0 {
			return answer.Text(), nil
		}
		results, err := s.run(ctx, calls)
		if err != nil {
			return "", err
		}
		s.add(Message{Role: ToolRole, Parts: results})
	}
	return "", fmt.Errorf("the model called tools %d times in one turn", s.o.Steps)
}

// run runs the calls of one answer. An error is only that the agent was ended:
// the model is told of any other.
func (s *Session) run(ctx context.Context, calls []Call) ([]Part, error) {
	results := make([]Part, len(calls))
	var wg sync.WaitGroup
	for i, c := range calls {
		at := slices.IndexFunc(s.o.Tools, func(t Tool) bool { return t.Name == c.Name })
		if at < 0 {
			// aw's driver refuses it, and the journal never hears of it.
			r := failed(c.ID, fmt.Sprintf("the call was refused: there is no tool named `%s`", c.Name))
			results[i] = Part{Type: ToolResult, Result: &r}
			continue
		}
		if s.o.Parallel {
			// Each has its number before the next one begins, so that a rerun
			// gives them the same.
			n, lost := s.number(c.ID)
			wg.Go(func() { results[i] = s.told(s.tool(ctx, s.o.Tools[at], c, n, lost)) })
			continue
		}
		n, lost := s.number(c.ID)
		results[i] = s.told(s.tool(ctx, s.o.Tools[at], c, n, lost))
		if ctx.Err() != nil {
			break
		}
	}
	wg.Wait()
	return results, ctx.Err()
}

func (s *Session) told(r Result) Part { return Part{Type: ToolResult, Result: &r} }

// number gives a tool call its number among those with its id. It has it for
// good, whatever becomes of it.
func (s *Session) number(id string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lost != nil {
		return 0, s.lost
	}
	s.calls[id] = append(s.calls[id], "")
	return len(s.calls[id]), nil
}

func toolKey(id string, n int) string {
	if n < 2 {
		return id
	}
	return fmt.Sprintf("%s#%d", id, n)
}

func (s *Session) on(ctx context.Context, m Moment) error {
	if s.o.On != nil {
		s.o.On(m)
	}
	return ctx.Err()
}

// tool runs or replays one tool call, and returns what the model is told.
func (s *Session) tool(ctx context.Context, t Tool, c Call, n int, lost error) Result {
	if lost != nil {
		return failed(c.ID, lost.Error())
	}
	m := Moment{Tool: true, Key: toolKey(c.ID, n), Call: c}
	at := func(what string, err error) error {
		m.What, m.Err = what, err
		return s.on(ctx, m)
	}
	// lose ends the session's use of the journal. A session that was ended
	// itself has not lost it.
	lose := func(err error) Result {
		if ctx.Err() == nil {
			s.mu.Lock()
			if s.lost == nil {
				s.lost = fmt.Errorf("the journal was lost during an earlier tool call, so this run cannot go on: %w", err)
			}
			s.mu.Unlock()
			_ = at(Refused, err)
		}
		return failed(c.ID, err.Error())
	}
	effect := t.Effect
	if effect == "" {
		effect = Once
	}
	d, err := s.service.begin(ctx, beginTool(m.Key, c, effect))
	if err != nil {
		return lose(fmt.Errorf("the call did not run, because the journal did not accept it: %w", err))
	}
	switch d.action {
	case "whole":
		return lose(errors.New("the call did not run: the journal answered `whole`, which is an answer for model calls only"))
	case "unknown":
		_ = at(Unknown, nil)
		return failed(c.ID, cutOff)
	case "replay":
		r, err := readResult(d.output)
		if err != nil {
			return lose(fmt.Errorf("the output that the journal has for %s cannot be read: %w", m.Key, err))
		}
		s.stored(c.ID, n, r)
		status := "replayed"
		if r.Status != nil && *r.Status != "" {
			status = *r.Status + ", replayed"
		}
		r.Status = &status
		_ = at(Replayed, nil)
		return r
	}
	if err := at(Began, nil); err != nil {
		return failed(c.ID, err.Error())
	}
	r, err := t.Run(ctx, c)
	if err != nil {
		r = failed(c.ID, err.Error())
	}
	r.CallID = c.ID
	if err := at(Ran, nil); err != nil {
		return failed(c.ID, err.Error())
	}
	if err := s.service.end(ctx, endTool(m.Key, r)); err != nil {
		return lose(fmt.Errorf("the tool ran, but its result could not be stored, so it is not passed on: %w", err))
	}
	s.stored(c.ID, n, r)
	_ = at(Stored, nil)
	return r
}

// stored notes the result that the service has for a call.
func (s *Session) stored(id string, n int, r Result) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[id][n-1] = r.same()
}

// history asks for what was said before this run, once.
func (s *Session) history(ctx context.Context) error {
	s.mu.Lock()
	skip, lost := !s.o.History || s.asked, s.lost
	s.mu.Unlock()
	if skip || lost != nil {
		return lost
	}
	given, err := s.service.history(ctx)
	if err != nil {
		return fmt.Errorf("the journal did not give the history: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.given, s.asked = given, true
	if open := unfinished(given); len(open) > 0 {
		s.closing = []Message{{Role: ToolRole, Parts: open}}
	}
	return nil
}

// unfinished has a result for each call of the last answer that has none, if
// nothing but results comes after that answer.
func unfinished(given []sent) []Part {
	last := len(given) - 1
	answered := map[string]bool{}
	for ; last >= 0 && given[last].message.Role == ToolRole; last-- {
		for _, p := range given[last].message.Parts {
			if p.Type == ToolResult {
				answered[p.Result.CallID] = true
			}
		}
	}
	if last < 0 || given[last].message.Role != Assistant {
		return nil
	}
	var out []Part
	for _, p := range given[last].message.Parts {
		if p.Type == ToolCall && !answered[p.Call.ID] {
			r := failed(p.Call.ID, cutOff)
			out = append(out, Part{Type: ToolResult, Result: &r})
		}
	}
	return out
}

// conversation is what the model is asked: the history and then the session's
// own messages.
func (s *Session) conversation() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Message
	for _, g := range s.given {
		out = append(out, g.message)
	}
	return append(append(out, s.closing...), s.messages...)
}

// Ask makes one model call through the journal, with a conversation that need
// not be the session's, as a hook does that has a model write a summary. It
// adds nothing to the session.
func (s *Session) Ask(ctx context.Context, conversation []Message) ([]Event, error) {
	s.mu.Lock()
	if s.lost != nil {
		defer s.mu.Unlock()
		return nil, s.lost
	}
	position := 1
	for s.models[position] {
		position++
	}
	s.models[position] = true
	s.mu.Unlock()
	used := false
	defer func() {
		if !used { // the next call has the same key
			s.mu.Lock()
			delete(s.models, position)
			s.mu.Unlock()
		}
	}()
	m := Moment{Key: fmt.Sprintf("model/%d", position)}
	at := func(what string, err error) error {
		m.What, m.Err = what, err
		return s.on(ctx, m)
	}
	refused := func(err error) ([]Event, error) {
		if ctx.Err() == nil {
			_ = at(Refused, err)
		}
		return nil, err
	}

	b := s.beginModel(m.Key, conversation)
	d, err := s.service.begin(ctx, b.body)
	if err == nil && d.action == "whole" && !b.whole {
		if err := at(Whole, nil); err != nil {
			return nil, err
		}
		b.body, b.whole = s.wholeModel(m.Key, b.messages), true
		d, err = s.service.begin(ctx, b.body)
	}
	if err != nil {
		return refused(fmt.Errorf("the call did not run, because the journal did not accept it: %w", err))
	}
	switch d.action {
	case "whole":
		return refused(errors.New("the call did not run: the journal asked for the whole of a call that it was sent whole"))
	case "unknown":
		return refused(errors.New("the call did not run: the journal answered `unknown`, which is an answer for tool calls only"))
	}
	s.accept(b)
	if d.action == "replay" {
		events, err := readEvents(d.output)
		if err != nil {
			return refused(fmt.Errorf("the output that the journal has for %s cannot be read: %w", m.Key, err))
		}
		used = true
		return events, at(Replayed, nil)
	}
	if err := at(Began, nil); err != nil {
		return nil, err
	}
	events, err := s.o.Model(ctx, conversation)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(events, func(e Event) bool { return e.Type == Stop }) {
		return nil, errors.New("the model's answer ended early")
	}
	if err := at(Ran, nil); err != nil {
		return nil, err
	}
	used = true // the service can have it from now on, whatever it says
	if err := s.service.end(ctx, endModel(m.Key, last(b.messages), events)); err != nil {
		return refused(fmt.Errorf("the model answered, but its answer could not be stored, so the run cannot act on it: %w", err))
	}
	return events, at(Stored, nil)
}

// asking is a model call that the service is asked about.
type asking struct {
	body     []byte
	whole    bool // nothing was left out
	messages []sent
}

func last(messages []sent) chain {
	if len(messages) == 0 {
		return chain{}
	}
	return messages[len(messages)-1].chain
}

// beginModel leaves out what the service has.
func (s *Session) beginModel(key string, conversation []Message) asking {
	s.mu.Lock()
	defer s.mu.Unlock()
	same := make([]string, len(conversation))
	for i, m := range conversation {
		same[i] = m.same()
	}
	// The base is the longest beginning that the conversation shares with the
	// history or with a call that the service accepted.
	var base []sent
	for _, known := range append([][]sent{s.given}, s.accepted...) {
		n := 0
		for n < min(len(known), len(same)) && known[n].same == same[n] {
			n++
		}
		if n >= len(base) {
			base = known[:n]
		}
	}
	messages := slices.Clone(base)
	for i, m := range conversation[len(base):] {
		next := sent{message: m, same: same[len(base)+i]}
		if g := slices.IndexFunc(s.given, func(g sent) bool { return g.same == next.same }); g >= 0 {
			// It is one of the history, and has the bytes that it came in.
			next.json = s.given[g].json
		} else {
			next.json = m.write(s.reference)
		}
		next.chain = last(messages).then(next.json)
		messages = append(messages, next)
	}
	b := asking{messages: messages}
	system, tools := s.settings()
	hasSystem, hasTools := slices.Contains(s.system, hash(system)), slices.Contains(s.tools, hash(tools))
	b.whole = len(base) == 0 && !hasSystem && !hasTools
	b.body = s.model(key, messages, len(base), !hasSystem, !hasTools)
	return b
}

// wholeModel is the same call with nothing left out.
func (s *Session) wholeModel(key string, messages []sent) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.model(key, messages, 0, true, true)
}

func (s *Session) settings() (system, tools string) {
	return list(s.o.System, quoted), list(s.o.Tools, Tool.write)
}

func (s *Session) model(key string, messages []sent, base int, withSystem, withTools bool) []byte {
	system, tools := s.settings()
	from := "null"
	if base > 0 {
		from = object("count", fmt.Sprint(base), "sha256", quoted(messages[base-1].chain.String()))
	}
	var f []string
	if withSystem {
		f = append(f, "system", system)
	}
	f = append(f, "system_sha256", quoted(hash(system)), "messages", object(
		"base", from,
		"new", list(messages[base:], func(m sent) string { return m.json }),
		"sha256", quoted(last(messages).String()),
	))
	if withTools {
		f = append(f, "tools", tools)
	}
	f = append(f, "tools_sha256", quoted(hash(tools)), "params", pairs(s.o.Params), "meta", pairs(s.o.Meta))
	name := "null"
	for _, p := range s.o.Params {
		if p[0] == "model" {
			name = quoted(p[1])
			break
		}
	}
	return begin("model", key, name, "null", object(f...))
}

// reference is the key of the first call with the result's id whose stored
// result equals it. A result that the history has too is never referred to: it
// could be the one from there.
func (s *Session) reference(r Result) string {
	same := r.same()
	for _, g := range s.given {
		for _, p := range g.message.Parts {
			if p.Type == ToolResult && p.Result.same() == same {
				return ""
			}
		}
	}
	if n := slices.Index(s.calls[r.CallID], same); n >= 0 {
		return toolKey(r.CallID, n+1)
	}
	return ""
}

// remembered is how many conversations, and values of system and of tools, the
// hook knows the service to have.
const remembered = 4

// accept notes that the service has what was in a call. A conversation takes
// the place of those that it goes on from.
func (s *Session) accept(b asking) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keep := func(known []string, value string) []string {
		value = hash(value)
		known = slices.DeleteFunc(known, func(k string) bool { return k == value })
		known = slices.Insert(known, 0, value)
		return known[:min(len(known), remembered)]
	}
	system, tools := s.settings()
	s.system, s.tools = keep(s.system, system), keep(s.tools, tools)
	s.accepted = slices.DeleteFunc(s.accepted, func(known []sent) bool {
		n := len(known)
		return n == 0 || n <= len(b.messages) && b.messages[n-1].chain == last(known)
	})
	s.accepted = slices.Insert(s.accepted, 0, b.messages)
	s.accepted = s.accepted[:min(len(s.accepted), remembered)]
}

// String shows a conversation, for the errors of a test.
func String(conversation []Message) string {
	return strings.Join(slices.Collect(func(yield func(string) bool) {
		for _, m := range conversation {
			if !yield(m.same()) {
				return
			}
		}
	}), "\n")
}

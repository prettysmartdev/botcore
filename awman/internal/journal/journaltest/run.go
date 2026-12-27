package journaltest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
)

const (
	// cutOff is what a history says of a tool call that began and has no output.
	// aw tells the model the same of a call answered `unknown`.
	cutOff = "This call was cut off before its result was stored. It may have taken effect. Check before you try it again."
	// notRun is what it says of a tool call that never began.
	notRun = "not run: the session ended before this call finished"
)

// run is what the records of a run say. This and all that is below stands in
// for what the runner does with botcore's log. It follows the example service of
// aw's repository closely, so that the same tests hold for it.
type run struct {
	records []record
	asked   map[string]journal.Asked
	calls   []*recorded
	ended   int // outputs of tool calls
	// messages has each message of the history and the model calls under the
	// chain after it.
	messages map[journal.Hash]journal.Message
	setups   map[journal.Hash]json.RawMessage
	history  *[]json.RawMessage
}

// recorded is a call of a run, in the order they first began.
type recorded struct {
	kind  journal.Kind
	key   string
	input json.RawMessage // of a tool call
	// asks is the attempt that the output answers. Without an output, it is the
	// last to arrive. others are the rest, the last with each conversation.
	asks   attempt
	others []attempt
	// began and answered are numbers of records.
	began, answered int
	output          json.RawMessage
	unknown         bool
}

// attempt is one time that a model call was asked.
type attempt struct {
	names journal.Names
	input json.RawMessage
}

func newRun() run {
	return run{
		asked:    map[string]journal.Asked{},
		messages: map[journal.Hash]journal.Message{},
		setups:   map[journal.Hash]json.RawMessage{},
	}
}

func (r *run) find(kind journal.Kind, key string) *recorded {
	for _, c := range r.calls {
		if c.kind == kind && c.key == key {
			return c
		}
	}
	return nil
}

func (r *run) hasSetup(name journal.Hash) bool {
	_, ok := r.setups[name]
	return ok
}

// note adds what a record says.
func (r *run) note(rec record) {
	number := len(r.records)
	r.records = append(r.records, rec)
	switch {
	case rec.Asked != nil:
		asked, known := r.asked[rec.Asked.Key]
		if !known {
			hash, _ := journal.ParseHash(rec.Asked.Arguments)
			asked = journal.Asked{Name: rec.Asked.Name, Arguments: hash, Ended: r.ended}
		}
		asked.Effect = rec.Asked.Effect
		r.asked[rec.Asked.Key] = asked
	case rec.Begin != nil:
		r.keep(rec.Begin)
		c := r.find(rec.Begin.Kind, rec.Begin.Key)
		if c == nil {
			c = &recorded{kind: rec.Begin.Kind, key: rec.Begin.Key, began: number, input: rec.Begin.Input}
			c.asks = attempt{rec.Begin.Names.read(), rec.Begin.Input}
			r.calls = append(r.calls, c)
			return
		}
		c.ask(attempt{rec.Begin.Names.read(), rec.Begin.Input})
	case rec.Replayed != nil:
		r.keep(rec.Replayed)
	case rec.End != nil:
		c := r.find(rec.End.Kind, rec.End.Key)
		if c == nil {
			return
		}
		if c.kind == journal.Tool {
			r.ended++
		}
		answers := rec.End.Names.read()
		for _, other := range c.others {
			if c.kind == journal.Model && other.names.Messages == answers.Messages {
				c.ask(other)
				break
			}
		}
		c.output, c.answered = rec.End.Output, number
	case rec.Unknown != nil:
		if c := r.find(journal.Tool, *rec.Unknown); c != nil {
			c.unknown = true
		}
	case rec.History != nil:
		r.history = rec.History
		r.chain(journal.Hash{}, *rec.History)
	}
}

func (c *recorded) ask(now attempt) {
	others := append(c.others, c.asks)
	c.asks, c.others = now, nil
	for _, other := range others {
		if other.names.Messages != now.names.Messages {
			c.others = append(c.others, other)
		}
	}
}

// keep notes what a model call brought.
func (r *run) keep(b *beginRecord) {
	if b.Kind != journal.Model {
		return
	}
	var input struct {
		System   json.RawMessage `json:"system"`
		Tools    json.RawMessage `json:"tools"`
		Messages struct {
			Base *struct {
				SHA256 string `json:"sha256"`
			} `json:"base"`
			New []json.RawMessage `json:"new"`
		} `json:"messages"`
	}
	// The journal has read it before.
	_ = json.Unmarshal(b.Input, &input)
	n := b.Names.read()
	if input.System != nil {
		r.setups[n.System] = input.System
	}
	if input.Tools != nil {
		r.setups[n.Tools] = input.Tools
	}
	var last journal.Hash
	if input.Messages.Base != nil {
		last, _ = journal.ParseHash(input.Messages.Base.SHA256)
	}
	r.chain(last, input.Messages.New)
}

func (r *run) chain(last journal.Hash, messages []json.RawMessage) {
	for _, m := range messages {
		name := journal.Chain(last, m)
		r.messages[name] = journal.Message{Name: name, Before: last, JSON: m}
		last = name
	}
}

// questions are the conversations of each attempt at a model call. Without an
// output, they are in the order that they arrived.
func (c *recorded) questions() []journal.Hash {
	var all []journal.Hash
	for _, other := range c.others {
		all = append(all, other.names.Messages)
	}
	return append(all, c.asks.names.Messages)
}

// object is a JSON object that is put together again. Its numbers keep their
// digits.
type object = map[string]any

func decode(raw json.RawMessage) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	err := d.Decode(&v)
	return v, err
}

func encode(v any) (json.RawMessage, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	err := e.Encode(v)
	return bytes.TrimSpace(b.Bytes()), err
}

// told is the conversation that ends with the message last, with every tool
// result in it.
func (r *run) told(last journal.Hash) ([]any, error) {
	var messages []any
	for last != (journal.Hash{}) {
		m, ok := r.messages[last]
		if !ok {
			return nil, fmt.Errorf("message %s is missing", last)
		}
		message, err := decode(m.JSON)
		if err != nil {
			return nil, err
		}
		if err := r.fill(message); err != nil {
			return nil, err
		}
		messages = append([]any{message}, messages...)
		last = m.Before
	}
	return messages, nil
}

// fill puts the stored results in the place of the references to them.
func (r *run) fill(message any) error {
	m, _ := message.(object)
	parts, _ := m["parts"].([]any)
	for i := range parts {
		part, _ := parts[i].(object)
		stored, ok := part["stored"].(string)
		if !ok || part["type"] != "tool-result" {
			continue
		}
		c := r.find(journal.Tool, stored)
		if c == nil || c.output == nil {
			return fmt.Errorf("the result of call %s is missing", stored)
		}
		result, err := decode(c.output)
		if err != nil {
			return err
		}
		if result, ok := result.(object); ok {
			// It was for the user: the model never sees it.
			delete(result, "status")
			result["type"] = "tool-result"
		}
		parts[i] = result
	}
	return nil
}

// request is the whole request of the model call key.
func (r *run) request(key string) (json.RawMessage, error) {
	c := r.find(journal.Model, key)
	if c == nil {
		return nil, &journal.Refusal{Status: http.StatusNotFound, Text: fmt.Sprintf("call %s never began in this run", key)}
	}
	messages, err := r.told(c.asks.names.Messages)
	if err != nil {
		return nil, err
	}
	if messages == nil {
		messages = []any{}
	}
	var input struct{ Params, Meta json.RawMessage }
	if err := json.Unmarshal(c.asks.input, &input); err != nil {
		return nil, err
	}
	return encode(object{
		"system": r.setups[c.asks.names.System], "tools": r.setups[c.asks.names.Tools],
		"messages": messages, "params": input.Params, "meta": input.Meta,
	})
}

// conversation is all that was said up to the end of the run: what the last
// model call was asked, its answer, and a result for each tool call in that. It
// is nil if there was no model call.
//
// A last model call without an answer is what the run was about to ask. But a
// `begin` can be left over from before that, and the history would end too early
// with it.
func (r *run) conversation() ([]json.RawMessage, error) {
	var call *recorded
	var asked journal.Hash
	for i := len(r.calls) - 1; i >= 0 && call == nil; i-- {
		if c := r.calls[i]; c.kind == journal.Model {
			var ok bool
			if asked, ok = r.wentOn(c); ok {
				call = c
			}
		}
	}
	if call == nil {
		return nil, nil
	}
	messages, err := r.told(asked)
	if err != nil {
		return nil, err
	}
	if call.output != nil {
		more, err := r.closing(call)
		if err != nil {
			return nil, err
		}
		messages = append(messages, more...)
	}
	history := make([]json.RawMessage, len(messages))
	for i, m := range messages {
		if history[i], err = encode(m); err != nil {
			return nil, err
		}
	}
	return history, nil
}

// closing is the answer of a model call as messages: one of the model, and one
// with the results of its tool calls.
func (r *run) closing(call *recorded) ([]any, error) {
	events, err := decode(call.output)
	if err != nil {
		return nil, err
	}
	parts := answerParts(events)
	// An id can come again, so only a call that began after the answer was
	// stored can be one that it asked for.
	type begun struct {
		id any
		*recorded
	}
	var calls []begun
	for _, c := range r.calls {
		if c.kind == journal.Tool && c.began > call.answered {
			input, err := decode(c.input)
			if err != nil {
				return nil, err
			}
			o, _ := input.(object)
			calls = append(calls, begun{o["id"], c})
		}
	}
	var results []any
	for _, p := range parts {
		part, _ := p.(object)
		if part["type"] != "tool-call" {
			continue
		}
		result := failed(part["id"], notRun)
		for i, c := range calls {
			if c.id != part["id"] {
				continue
			}
			if result = failed(c.id, cutOff); c.output != nil {
				stored, err := decode(c.output)
				if err != nil {
					return nil, err
				}
				if o, ok := stored.(object); ok {
					o["type"] = "tool-result"
					result = o
				}
			}
			// An answer may use an id twice.
			calls = append(calls[:i], calls[i+1:]...)
			break
		}
		results = append(results, result)
	}
	var messages []any
	if len(parts) > 0 {
		messages = append(messages, object{"role": "assistant", "parts": parts})
	}
	if len(results) > 0 {
		messages = append(messages, object{"role": "tool", "parts": results})
	}
	return messages, nil
}

func failed(id any, text string) object {
	return object{
		"type": "tool-result", "call-id": id, "is-error": true,
		"content": []any{object{"type": "text", "text": text}},
	}
}

// wentOn is the conversation that the run went on with in a model call: the
// one that its output answers, or else that of the last attempt to arrive that
// isn't left over.
func (r *run) wentOn(c *recorded) (journal.Hash, bool) {
	if c.output != nil {
		return c.asks.names.Messages, true
	}
	all := c.questions()
	for i := len(all) - 1; i >= 0; i-- {
		if !r.leftOver(all[i]) {
			return all[i], true
		}
	}
	return journal.Hash{}, false
}

// leftOver says whether an attempt without an output is one that aw gave up
// on: the run has an answer to the same conversation, or asked another, under
// any key, that goes on from it.
func (r *run) leftOver(asked journal.Hash) bool {
	for _, c := range r.calls {
		if c.kind != journal.Model {
			continue
		}
		if c.output != nil && c.asks.names.Messages == asked {
			return true
		}
		for _, other := range c.questions() {
			if other != asked && r.begins(asked, other) {
				return true
			}
		}
	}
	return false
}

// begins says whether the conversation whole begins with all of beginning.
func (r *run) begins(beginning, whole journal.Hash) bool {
	for whole != beginning {
		m, ok := r.messages[whole]
		if !ok {
			return false
		}
		whole = m.Before
	}
	return true
}

// answerParts are the parts of the message that a model call's events make. The
// pieces of a text or a thought in a row are one part, and a tool call,
// redacted thinking and custom data are parts as they are.
func answerParts(events any) []any {
	list, _ := events.([]any)
	var parts []any
	for _, e := range list {
		event, _ := e.(object)
		var kind string
		switch event["type"] {
		case "text-delta":
			kind = "text"
		case "thinking-delta", "thinking-signature":
			kind = "thinking"
		case "tool-call", "redacted-thinking", "custom":
			parts = append(parts, event)
			continue
		default:
			// `usage` and `stop` are not part of the message.
			continue
		}
		var part object
		if len(parts) > 0 {
			part, _ = parts[len(parts)-1].(object)
		}
		// A thought ends with its signature.
		if part["type"] != kind || part["signature"] != nil {
			part = object{"type": kind, "text": ""}
			if kind == "thinking" {
				part["signature"] = nil
			}
			parts = append(parts, part)
		}
		if signature, ok := event["signature"].(string); ok {
			part["signature"] = signature
		}
		if more, ok := event["text"].(string); ok {
			part["text"] = part["text"].(string) + more
		}
	}
	kept := make([]any, 0, len(parts))
	for _, p := range parts {
		// Model providers refuse an empty text.
		if part := p.(object); part["type"] != "text" || part["text"] != "" {
			kept = append(kept, part)
		}
	}
	return kept
}

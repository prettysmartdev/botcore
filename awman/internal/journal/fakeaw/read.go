package fakeaw

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// aw reads what the service gives back strictly. encoding/json by itself takes
// a field in other letters, twice, or not at all, and null for a string, so the
// objects are read field by field.

// fields is an object that is being read. The first error stays.
type fields struct {
	of   map[string]json.RawMessage
	what string
	err  error
}

func read(data []byte, what string) *fields {
	f := &fields{of: map[string]json.RawMessage{}, what: what}
	if !json.Valid(data) {
		f.fail("is not JSON")
		return f
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		f.fail("is not an object")
		return f
	}
	for d.More() {
		name, err := d.Token()
		if err != nil {
			f.fail("cannot be read: %v", err)
			return f
		}
		var value json.RawMessage
		if err := d.Decode(&value); err != nil {
			f.fail("cannot be read: %v", err)
			return f
		}
		if _, twice := f.of[name.(string)]; twice {
			f.fail("has the field %q twice", name)
		}
		f.of[name.(string)] = value
	}
	return f
}

func (f *fields) fail(format string, args ...any) {
	if f.err == nil {
		f.err = fmt.Errorf(f.what+" "+format, args...)
	}
}

// take reads a field that has to be there and can't be null.
func take[T any](f *fields, name string) T {
	v := maybe[T](f, name)
	if v == nil {
		f.fail("has no %q", name)
		return *new(T)
	}
	return *v
}

// maybe reads a field that can be null, or missing.
func maybe[T any](f *fields, name string) *T {
	raw, ok := f.of[name]
	delete(f.of, name)
	if !ok || string(raw) == "null" {
		return nil
	}
	v := new(T)
	if err := json.Unmarshal(raw, v); err != nil {
		f.fail("has a %q that cannot be read: %v", name, err)
	}
	if s, ok := any(v).(*string); ok {
		f.check(name, *s, raw)
	}
	return v
}

// check refuses half of a pair of surrogates, for which encoding/json puts
// another character.
func (f *fields) check(name, s string, raw []byte) {
	const replaced = "\uFFFD"
	written := strings.Count(string(raw), replaced) + strings.Count(strings.ToLower(string(raw)), `\ufffd`)
	if strings.Count(s, replaced) > written {
		f.fail("has a %q that is not text", name)
	}
}

func (f *fields) items(name string) []json.RawMessage { return take[[]json.RawMessage](f, name) }

// ext reads the pairs of a field that can be missing, but not null.
func (f *fields) ext() []Pair {
	if _, ok := f.of["ext"]; !ok {
		return nil
	}
	var out []Pair
	for _, item := range f.items("ext") {
		var p []*string
		if err := json.Unmarshal(item, &p); err != nil || len(p) != 2 || p[0] == nil || p[1] == nil {
			f.fail("has an \"ext\" that is not made of pairs")
			return nil
		}
		out = append(out, Pair{*p[0], *p[1]})
	}
	return out
}

// done refuses the fields that nothing took.
func (f *fields) done() error {
	for name := range f.of {
		f.fail("has the unknown field %q", name)
	}
	return f.err
}

func (f *fields) call() *Call {
	return &Call{ID: take[string](f, "id"), Name: take[string](f, "name"), Arguments: take[string](f, "arguments")}
}

// result reads the fields of a result. The status can only be missing, and
// then is null.
func (f *fields) result() *Result {
	r := &Result{CallID: take[string](f, "call-id"), IsError: take[bool](f, "is-error"), Status: maybe[string](f, "status")}
	for _, item := range f.items("content") {
		p, err := readPart(item, Text, Blob, Custom)
		if err != nil {
			f.fail("has a content that cannot be read: %v", err)
		}
		r.Content = append(r.Content, p)
	}
	r.Ext = f.ext()
	return r
}

func readPart(data []byte, allowed ...PartType) (Part, error) {
	f := read(data, "a part")
	p := Part{Type: PartType(take[string](f, "type"))}
	if len(allowed) > 0 && !slices.Contains(allowed, p.Type) {
		f.fail("has the unknown type %q", p.Type)
	}
	switch p.Type {
	case Text:
		p.Text = take[string](f, "text")
	case Thinking:
		p.Text, p.Signature = take[string](f, "text"), maybe[string](f, "signature")
	case RedactedThinking:
		p.Data = take[string](f, "data")
	case Blob:
		p.Mime, p.Data = take[string](f, "mime"), take[string](f, "data")
		if _, err := base64.StdEncoding.Strict().DecodeString(p.Data); err != nil || strings.ContainsAny(p.Data, "\r\n") {
			f.fail("has a \"data\" that is not base64")
		}
	case Custom:
		p.CustomType, p.Data = take[string](f, "custom-type"), take[string](f, "data")
	case ToolCall:
		p.Call = f.call()
	case ToolResult:
		p.Result = f.result()
	default:
		f.fail("has the unknown type %q", p.Type)
	}
	return p, f.done()
}

func readMessage(data []byte) (Message, error) {
	f := read(data, "a message")
	m := Message{Role: Role(take[string](f, "role"))}
	if m.Role != User && m.Role != Assistant && m.Role != ToolRole {
		f.fail("has the unknown role %q", m.Role)
	}
	for _, item := range f.items("parts") {
		p, err := readPart(item)
		if err != nil {
			return m, err
		}
		m.Parts = append(m.Parts, p)
	}
	return m, f.done()
}

// readHistory reads the service's answer. Each message stays with the bytes
// that it came in, since those are what is hashed.
func readHistory(body []byte) ([]sent, error) {
	if !utf8.Valid(body) {
		return nil, errors.New("it is not text")
	}
	f := read(body, "the answer")
	var out []sent
	c := chain{}
	for _, item := range f.items("messages") {
		m, err := readMessage(item)
		if err != nil {
			return nil, err
		}
		raw := string(bytes.TrimSpace(item))
		c = c.then(raw)
		out = append(out, sent{same: m.same(), message: m, json: raw, chain: c})
	}
	return out, f.err // other fields don't count
}

func readResult(output []byte) (Result, error) {
	f := read(output, "the output")
	r := f.result()
	return *r, f.done()
}

func readEvents(output []byte) ([]Event, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(output, &items); err != nil {
		return nil, err
	}
	var out []Event
	stopped := false
	for _, item := range items {
		e, err := readEvent(item)
		if err != nil {
			return nil, err
		}
		stopped = stopped || e.Type == Stop
		out = append(out, e)
	}
	if !stopped {
		return nil, errors.New("it has no `stop` event, so it is not a whole answer")
	}
	return out, nil
}

func readEvent(data []byte) (Event, error) {
	f := read(data, "an event")
	e := Event{Type: EventType(take[string](f, "type"))}
	switch e.Type {
	case TextDelta, ThinkingDelta:
		e.Text = take[string](f, "text")
	case Signature:
		e.Text = take[string](f, "signature")
	case RedactedEvent:
		e.Data = take[string](f, "data")
	case CustomEvent:
		e.CustomType, e.Data = take[string](f, "custom-type"), take[string](f, "data")
	case CallEvent:
		e.Call = f.call()
	case UsageEvent:
		e.Usage = &Usage{
			Input: take[uint64](f, "input-tokens"), Output: take[uint64](f, "output-tokens"),
			CacheRead: maybe[uint64](f, "cache-read-tokens"), CacheWrite: maybe[uint64](f, "cache-write-tokens"),
			Reasoning: maybe[uint64](f, "reasoning-tokens"), Model: maybe[string](f, "model"),
		}
		maybe[float64](f, "cost-usd")
		e.Usage.Ext = f.ext()
	case Stop:
		e.Reason = f.reason()
	default:
		f.fail("has the unknown type %q", e.Type)
	}
	return e, f.done()
}

// reason is one of the known words, or an object with another.
func (f *fields) reason() string {
	raw := bytes.TrimSpace(f.of["reason"])
	if bytes.HasPrefix(raw, []byte("{")) {
		delete(f.of, "reason")
		o := read(raw, "the reason of a stop")
		other := take[string](o, "other")
		if err := o.done(); err != nil {
			f.fail("has a reason that cannot be read: %v", err)
		}
		return other
	}
	word := take[string](f, "reason")
	if !slices.Contains(reasons, word) {
		f.fail("has the unknown reason %q", word)
	}
	return word
}

// doing is what the service has the client do with a call.
type doing struct {
	action string
	output []byte
}

func readDoing(body []byte) (doing, error) {
	if !utf8.Valid(body) {
		return doing{}, errors.New("its answer is not text")
	}
	f := read(body, "its answer")
	d := doing{action: take[string](f, "action")}
	if out := maybe[json.RawMessage](f, "output"); out != nil {
		d.output = *out
	}
	switch {
	case f.err != nil:
		return d, f.err // other fields don't count
	case d.action == "replay" && d.output == nil:
		return d, errors.New("it answered `replay` without an `output`")
	case !slices.Contains([]string{"run", "replay", "unknown", "whole"}, d.action):
		return d, fmt.Errorf("it answered with the action `%s`, which this aw does not know", d.action)
	}
	return d, nil
}

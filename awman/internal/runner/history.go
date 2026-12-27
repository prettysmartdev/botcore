package runner

import (
	"bytes"
	"encoding/json"
	"errors"
	"iter"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// The results of steps can't be read from a thread's log, and events can. So
// each step of a journaled turn also stores, as events, what the next turn needs
// to know of the conversation. All JSON that the agent sent is inside of strings:
// botcore's database may give back other bytes for a value than it was given.
const (
	// EventJournalBegin is the first of a turn. Its data is a journalBegin.
	EventJournalBegin = "awman.journal.begin"
	// EventJournalMessages has messages that follow each other. Its data is a
	// journalMessages.
	EventJournalMessages = "awman.journal.messages"
	// EventJournalAsk says what the model was about to be asked before the turn
	// had any answer of it. Its data is a journalAsk.
	EventJournalAsk = "awman.journal.ask"
	// EventJournalAnswer is an answer of the model. Its data is a
	// journalAnswer.
	EventJournalAnswer = "awman.journal.answer"
	// EventJournalCall says that a tool call began. Its data is a journalCall.
	EventJournalCall = "awman.journal.call"
	// EventJournalResult is what a tool call gave. Its data is a journalResult.
	EventJournalResult = "awman.journal.result"
)

type journalBegin struct {
	// Prompt is what the agent was given, for a turn that never asked its model.
	Prompt string `json:"prompt"`
	// History names the conversation before the turn.
	History string `json:"history"`
}

type journalMessages struct {
	// Before names the conversation that the first message follows, and Names the
	// one up to each message. The names are those of the journal's protocol,
	// over the bytes that the agent sent.
	Before   string   `json:"before"`
	Names    []string `json:"names"`
	Messages []string `json:"messages"`
}

type journalAsk struct {
	Asked string `json:"asked"`
}

type journalAnswer struct {
	Key string `json:"key"`
	// Asked names the conversation that this answers.
	Asked string `json:"asked"`
	// Message is the answer as one message.
	Message string `json:"message"`
}

type journalCall struct {
	Key string `json:"key"`
}

type journalResult struct {
	Key    string `json:"key"`
	Output string `json:"output"`
}

// What the model is told in the place of a result. The first two are the
// protocol's, to the letter.
const (
	cutOff  = "This call was cut off before its result was stored. It may have taken effect. Check before you try it again."
	notRun  = "not run: the session ended before this call finished"
	tooBig  = "This was too large to be kept in the conversation."
	leftOut = "The call finished. Its result was left out here, because the conversation has grown too long."
	unread  = "A part of the conversation was left out here, because it could not be read."
)

const (
	// maxHistory is how many bytes the messages have that a turn begins with.
	maxHistory = 256 << 10
	// maxRead is how many bytes of messages, and as many of results, are read again
	// to make a history. JSON can have six bytes for one that a history needs, so
	// there is nothing in a history that is older than this.
	maxRead = 6 * maxHistory
	// maxLogged is how many bytes one turn stores as events for the next one's
	// history. The next turn reads all of them, and needs the last maxHistory. So
	// this is plenty, and still read in about a second.
	maxLogged = 64 << 20
	// maxSpare is what a message or an output can have after that. What is larger
	// is left out of the history. The steps have it all the same.
	maxSpare = 1 << 10
	// maxEvent is how large an event's data may be. botcore's limit is 1 MiB.
	maxEvent = 1<<20 - 4<<10
	// maxResult is the same for the result of a step, of which botcore stores
	// 4 MiB.
	maxResult = 4<<20 - 4<<10
)

// object is a JSON object that is put together again. Its numbers keep their
// digits.
type object = map[string]any

func decode(raw string) (any, error) {
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	var v any
	err := d.Decode(&v)
	return v, err
}

func decodeObject(raw string) (object, error) {
	v, err := decode(raw)
	if err != nil {
		return nil, err
	}
	o, ok := v.(object)
	if !ok {
		return nil, errors.New("not a JSON object")
	}
	return o, nil
}

// encode writes what decode has read, or what is made of strings alone. It can't
// fail on those.
func encode(v any) string {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	_ = e.Encode(v)
	return string(bytes.TrimSpace(b.Bytes()))
}

// weight is how many bytes a value has when the SDK sends it to botcore.
func weight(v any) int {
	b, _ := json.Marshal(v)
	return len(b)
}

func textPart(text string) object { return object{"type": "text", "text": text} }

// failedResult is a tool's result that isn't one.
func failedResult(id any, text string) object {
	return object{"type": "tool-result", "call-id": id, "is-error": true, "content": []any{textPart(text)}}
}

func partsOf(message object) []any {
	parts, _ := message["parts"].([]any)
	return parts
}

// said is what a journaled turn has in the thread's log. A turn can have far more
// of messages and results than a history does. So it has their names and sizes,
// and only what a history needs is read once more.
type said struct {
	prompt   string
	history  journal.Hash
	messages map[journal.Hash]heard // by the name of the conversation up to it
	asks     []journal.Hash
	answer   *journalAnswer // the last one
	asked    journal.Hash   // what it answers
	// calls are the keys of the tool calls that began after that answer, in
	// their order.
	calls []string
	// results has every output of a tool call in the turn, by key.
	results map[string]place
	// logged is how many bytes the events have.
	logged int
}

// place is where a message or a result is in the thread's log.
type place struct {
	seq  int64
	at   int // in the event
	size int
}

// heard is a message in the log.
type heard struct {
	place
	before journal.Hash
	// user says that an exchange begins with it, and results are the keys of
	// the results that it refers to.
	user    bool
	results []string
}

// link is a message of a conversation.
type link struct{ before, json string }

func newSaid() *said {
	return &said{messages: map[journal.Hash]heard{}, results: map[string]place{}}
}

var errName = errors.New("the name of a conversation can't be read")

// note reads one event. It reports whether the event is of the journal. One that
// can't be read changes nothing.
func (r *said) note(e core.Event) (ours bool, err error) {
	name := func(text string) journal.Hash {
		h, ok := journal.ParseHash(text)
		if !ok && err == nil {
			err = errName
		}
		return h
	}
	switch e.Type {
	case EventJournalBegin:
		var d journalBegin
		if err = json.Unmarshal(e.Data, &d); err != nil {
			break
		}
		if h := name(d.History); err == nil {
			r.prompt, r.history = d.Prompt, h
		}
	case EventJournalMessages:
		var d journalMessages
		if err = json.Unmarshal(e.Data, &d); err != nil {
			break
		}
		if len(d.Names) != len(d.Messages) {
			err = errors.New("the messages and their names don't match")
			break
		}
		before := name(d.Before)
		names := make([]journal.Hash, len(d.Names))
		for i := range names {
			names[i] = name(d.Names[i])
		}
		if err != nil {
			break
		}
		for i, m := range d.Messages {
			h := heard{place: place{e.Seq, i, len(m)}, before: before}
			whole, _ := decodeObject(m)
			h.user = readMessage(whole)["role"] == "user"
			for _, p := range partsOf(whole) {
				if part, _ := p.(object); part["type"] == "tool-result" {
					if key, ok := part["stored"].(string); ok {
						h.results = append(h.results, key)
					}
				}
			}
			r.messages[names[i]], before = h, names[i]
		}
	case EventJournalAsk:
		var d journalAsk
		if err = json.Unmarshal(e.Data, &d); err != nil {
			break
		}
		if h := name(d.Asked); err == nil {
			r.asks = append(r.asks, h)
		}
	case EventJournalAnswer:
		var d journalAnswer
		if err = json.Unmarshal(e.Data, &d); err != nil {
			break
		}
		if h := name(d.Asked); err == nil {
			// An id can come again, so only a call that began after the answer
			// can be one that it asked for.
			r.answer, r.asked, r.calls = &d, h, nil
		}
	case EventJournalCall:
		var d journalCall
		if err = json.Unmarshal(e.Data, &d); err == nil {
			r.calls = append(r.calls, d.Key)
		}
	case EventJournalResult:
		var d journalResult
		if err = json.Unmarshal(e.Data, &d); err == nil {
			r.results[d.Key] = place{seq: e.Seq, size: len(d.Output)}
		}
	default:
		return false, nil
	}
	r.logged += len(e.Data)
	return true, err
}

// none names a conversation without a message.
var none = journal.Hash{}.String()

// events reads the thread's log after an event.
type events func(after int64) iter.Seq2[core.Event, error]

// conversation is all that was said up to the end of the turn, as far as a
// history can need it: what the last answer of the model answers, the answer
// itself, and a result for each tool call in it. Without an answer, it is what the
// model was about to be asked. It fails only if the log can't be reached: every
// later turn would have to read the same.
func (r *said) conversation(log events) ([]object, error) {
	from, never := r.asked, false // whether the model was never asked
	if r.answer == nil {
		last, ok := r.lastAsked()
		if from, never = last, !ok; never {
			from = r.history
		}
	}
	names, whole := r.back(from)
	b, err := r.read(log, names)
	if err != nil {
		return nil, err
	}
	var messages []object
	if !whole {
		messages = append(messages, object{"role": "user", "parts": []any{textPart(unread)}})
	}
	for _, name := range names {
		message, _ := decodeObject(b.texts[r.messages[name].place]) // of what can't be read it says so
		for i, p := range partsOf(message) {
			part, _ := p.(object)
			key, ok := part["stored"].(string)
			id, hasID := part["call-id"].(string)
			if ok && hasID && part["type"] == "tool-result" {
				partsOf(message)[i] = b.result(key, id)
			}
		}
		messages = append(messages, readMessage(message))
	}
	if r.answer == nil {
		messages = pair(messages)
		if never && r.prompt != "" {
			messages = append(messages, object{"role": "user", "parts": []any{textPart(r.prompt)}})
		}
		return messages, nil
	}
	said, _ := decodeObject(r.answer.Message)
	answer := readMessage(said)
	if len(partsOf(answer)) == 0 {
		return pair(messages), nil
	}
	messages = append(messages, answer)
	calls := slices.Clone(r.calls)
	var results []any
	for _, p := range partsOf(answer) {
		part, _ := p.(object)
		if part["type"] != "tool-call" {
			continue
		}
		id, _ := part["id"].(string)
		at := callWith(calls, id)
		if at < 0 {
			results = append(results, failedResult(id, notRun))
			continue
		}
		results = append(results, b.result(calls[at], id))
		calls = slices.Delete(calls, at, at+1) // an answer may use an id twice
	}
	if len(results) > 0 {
		messages = append(messages, object{"role": "tool", "parts": results})
	}
	return pair(messages), nil
}

// back goes back from the end of a conversation as far as a history can need it,
// and returns the names of its messages, in their order. The first is one of the
// user, and there can be a gap after it. whole is false if the log has a hole.
func (r *said) back(name journal.Hash) (names []journal.Hash, whole bool) {
	size := 0
	for name != (journal.Hash{}) {
		m, ok := r.messages[name]
		if !ok || len(names) > len(r.messages) {
			slices.Reverse(names)
			return names, false
		}
		if size <= maxRead || m.user {
			names = append(names, name)
		}
		if size += m.size; size > maxRead && m.user {
			break
		}
		name = m.before
	}
	slices.Reverse(names)
	return names, true
}

// bodies are the messages and results that a history needs.
type bodies struct {
	r     *said
	texts map[place]string
}

// read reads messages, and the results that go with them, from the log. Of the
// results it is the last ones.
func (r *said) read(log events, names []journal.Hash) (*bodies, error) {
	b := &bodies{r, map[place]string{}}
	size := 0
	need := func(key string) {
		at, ok := r.results[key]
		if _, had := b.texts[at]; ok && !had && size <= maxRead {
			b.texts[at] = ""
			size += at.size
		}
	}
	for _, key := range slices.Backward(r.calls) {
		need(key)
	}
	for _, name := range slices.Backward(names) {
		b.texts[r.messages[name].place] = ""
		for _, key := range slices.Backward(r.messages[name].results) {
			need(key)
		}
	}
	if len(b.texts) == 0 {
		return b, nil
	}
	first, last := int64(math.MaxInt64), int64(0)
	for at := range b.texts {
		first, last = min(first, at.seq), max(last, at.seq)
	}
	put := func(seq int64, at int, text string) {
		p := place{seq, at, len(text)}
		if _, ok := b.texts[p]; ok {
			b.texts[p] = text
		}
	}
	for e, err := range log(first - 1) {
		if err != nil {
			return nil, err
		}
		switch e.Type {
		case EventJournalMessages:
			var d journalMessages
			_ = json.Unmarshal(e.Data, &d) // it could be read before
			for i, m := range d.Messages {
				put(e.Seq, i, m)
			}
		case EventJournalResult:
			var d journalResult
			_ = json.Unmarshal(e.Data, &d)
			put(e.Seq, 0, d.Output)
		}
		if e.Seq >= last {
			break
		}
	}
	return b, nil
}

// callWith finds the first call with an id. The key of a call is its id, or the
// id, "#" and a number if the id came before.
func callWith(keys []string, id string) int {
	if at := slices.Index(keys, id); at >= 0 {
		return at
	}
	return slices.IndexFunc(keys, func(key string) bool {
		number, ok := strings.CutPrefix(key, id+"#")
		n, err := strconv.Atoi(number)
		return ok && err == nil && n > 1
	})
}

// result is the stored output of a call as the model is told of it.
func (b *bodies) result(key string, id any) object {
	at, ok := b.r.results[key]
	if !ok {
		return failedResult(id, cutOff)
	}
	output, ok := b.texts[at]
	if !ok {
		return object{"type": "tool-result", "call-id": id, "is-error": false, "content": []any{textPart(leftOut)}}
	}
	whole, err := decodeObject(output)
	if err == nil {
		whole, err = readResult(whole)
	}
	if err != nil {
		// Nothing says what the call gave.
		return failedResult(id, cutOff)
	}
	// The status was for the user: the model never sees it.
	delete(whole, "status")
	whole["call-id"] = id
	return whole
}

// lastAsked is the last conversation that the model was about to be asked and
// that isn't left over. aw can give a call up and ask another that goes on from
// it, and the first can arrive after the second.
func (r *said) lastAsked() (journal.Hash, bool) {
	// These are the beginning of another one.
	begin := map[journal.Hash]bool{}
	for _, asked := range r.asks {
		for name, first := asked, true; !begin[name]; first = false {
			if !first {
				begin[name] = true
			}
			m, ok := r.messages[name]
			if !ok {
				break
			}
			name = m.before
		}
	}
	for _, asked := range slices.Backward(r.asks) {
		if !begin[asked] {
			return asked, true
		}
	}
	return journal.Hash{}, false
}

// shorten makes a conversation fit into limit bytes. It leaves out what is
// oldest, and what is left begins with a message of the user. If the last such
// message and all after it are still too much, results of tools give way
// first, the oldest first, because the model should know which calls it has made.
// Only then whole exchanges go. No tool call is ever parted from its result.
func shorten(messages []object, limit int) []string {
	isUser := func(m object) bool { return m["role"] == "user" }
	texts := make([]string, len(messages))
	size := 0
	for i, m := range messages {
		texts[i] = encode(m)
		size += len(texts[i])
	}
	drop := func(from, to int) {
		for _, t := range texts[from:to] {
			size -= len(t)
		}
		texts, messages = slices.Delete(texts, from, to), slices.Delete(messages, from, to)
	}
	first := slices.IndexFunc(messages, isUser)
	if first < 0 {
		return nil
	}
	drop(0, first)
	for size > limit {
		next := slices.IndexFunc(messages[1:], isUser)
		if next < 0 {
			break
		}
		drop(0, next+1)
	}
	for i := 0; i < len(messages) && size > limit; i++ {
		for _, p := range partsOf(messages[i]) {
			if part, _ := p.(object); part["type"] == "tool-result" && weight(part["content"]) > len(leftOut)+40 {
				part["content"] = []any{textPart(leftOut)}
			}
		}
		size -= len(texts[i])
		texts[i] = encode(messages[i])
		size += len(texts[i])
	}
	for size > limit && len(messages) > 1 {
		// The first after the user's is an answer, and its results follow it.
		next := slices.IndexFunc(messages[2:], func(m object) bool { return m["role"] != "tool" })
		if next < 0 {
			next = len(messages) - 2
		}
		drop(1, next+2)
	}
	return texts
}

// slim makes a message or an output small enough for an event. What is too large
// in it is replaced by a text that says so. The calls and their results stay,
// so that each still has the other.
func slim(raw string, limit int) string {
	if weight(raw) <= limit {
		return raw
	}
	whole, err := decodeObject(raw)
	if err != nil {
		return encode(object{"role": "user", "parts": []any{textPart(tooBig)}})
	}
	for most := limit / 4; most > 16; most /= 4 {
		if content, ok := whole["content"]; ok && weight(content) > most {
			whole["content"] = []any{textPart(tooBig)}
		}
		parts := partsOf(whole)
		for i, p := range parts {
			part, _ := p.(object)
			switch {
			case weight(part) <= most:
			case part["type"] == "tool-result":
				part["content"] = []any{textPart(tooBig)}
				delete(part, "ext")
			case part["type"] == "tool-call":
				part["arguments"] = encode(object{"left_out": tooBig})
			default:
				parts[i] = textPart(tooBig)
			}
		}
		if text := encode(whole); weight(text) <= limit {
			return text
		}
	}
	return encode(whole)
}

// answerMessage is the message that a model call's events make. The pieces of a
// text or a thought in a row are one part. It does what aw's driver and the
// example service of its repository do.
func answerMessage(events any) object {
	list, _ := events.([]any)
	parts := []any{}
	// text is that of the last part, which can come in very many pieces.
	var text strings.Builder
	end := func() {
		if len(parts) > 0 && text.Len() > 0 {
			parts[len(parts)-1].(object)["text"] = text.String()
		}
		text.Reset()
	}
	for _, e := range list {
		event, _ := e.(object)
		var kind string
		switch event["type"] {
		case "text-delta":
			kind = "text"
		case "thinking-delta", "thinking-signature":
			kind = "thinking"
		case "tool-call", "redacted-thinking", "custom":
			end()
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
			end()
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
			text.WriteString(more)
		}
	}
	end()
	// Model providers refuse an empty text.
	parts = slices.DeleteFunc(parts, func(p any) bool {
		part, _ := p.(object)
		return part["type"] == "text" && part["text"] == ""
	})
	return object{"role": "assistant", "parts": parts}
}

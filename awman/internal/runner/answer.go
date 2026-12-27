package runner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// named is a message with its name.
type named struct {
	name string
	link
}

const (
	// maxTold is how much of a conversation goes with the answer to it. What is
	// more has steps of its own, since botcore takes 8 MiB at once.
	maxTold = 1 << 20
	// maxAsk is the same for one of those steps.
	maxAsk = 4 << 20
	// maxTitle is how many characters say what a tool call is, as in the
	// summaries that awman makes.
	maxTitle = 200
)

// events makes events of messages that follow each other. Each is of a size that
// botcore stores. All of them have to be stored.
func (r *record) events(messages []named) []journalMessages {
	var out []journalMessages
	size := 0
	for _, m := range messages {
		text := slim(m.json, r.room(m.json))
		w := weight(text)
		if len(out) == 0 || size+w > maxEvent/2 {
			out, size = append(out, journalMessages{Before: m.before}), 0
		}
		size += w
		last := &out[len(out)-1]
		last.Names, last.Messages = append(last.Names, m.name), append(last.Messages, text)
	}
	return out
}

// room is how much of a message or an output may be in an event for the next
// turn's history. It counts that as stored, since the next turn has to read all of
// them.
func (r *record) room(text string) int {
	size := weight(text)
	r.mu.Lock()
	defer r.mu.Unlock()
	room := maxEvent
	if r.logged+min(size, room) > r.maxLogged {
		room = maxSpare
	}
	r.logged += min(size, room)
	return room
}

// result is the event for the output of a tool call.
func (r *record) result(key, output string) journalResult {
	room := r.room(output)
	if room == maxSpare && weight(output) > room {
		whole, _ := decodeObject(output)
		output = encode(object{"call-id": whole["call-id"], "is-error": whole["is-error"], "content": []any{textPart(leftOut)}})
	}
	return journalResult{key, slim(output, room)}
}

// untold are the messages of a conversation that aren't in the thread's log.
// r.mu is held.
func (r *record) untold(name string) (out []named) {
	for !r.told[name] {
		m, ok := r.fresh[name]
		if !ok {
			break
		}
		out = append(out, named{name, m})
		name = m.before
	}
	slices.Reverse(out)
	return out
}

// tell notes that messages are in the thread's log.
func (r *record) tell(messages []named) {
	r.change(func() {
		for _, m := range messages {
			r.told[m.name] = true
			delete(r.fresh, m.name)
		}
	})
}

// learn notes what a model call brought. If the turn has no answer yet, what is
// asked is stored now, so that the thread remembers it if none ever comes.
func (r *record) learn(q journal.Request) error {
	asked := q.Asks.Names.Messages.String()
	r.mu.Lock()
	for _, m := range q.Asks.New {
		if name := m.Name.String(); !r.told[name] {
			r.fresh[name] = link{m.Before.String(), string(m.JSON)}
		}
	}
	messages := r.untold(asked)
	first := !r.answered && !r.asks[asked]
	r.mu.Unlock()
	size := 0
	for _, m := range messages {
		size += weight(m.json)
	}
	if !first && size <= maxTold {
		return nil
	}
	events := r.events(messages)
	n := 1
	for {
		some, size := 0, 0
		for some < len(events) && size < maxAsk {
			size += weight(events[some])
			some++
		}
		last := some == len(events)
		ran := false
		// Pure steps with one key can't add to each other, so each has its own
		// number. One that an earlier attempt stored is passed over.
		_, err := r.a.Turn.Step(r.steps, numbered("awman/asked/"+q.Key, n), runtime.Pure, func(_ context.Context, st *runtime.Step) (any, error) {
			ran = true
			for _, e := range events[:some] {
				st.Emit(EventJournalMessages, "", e)
			}
			if last && first {
				st.Emit(EventJournalAsk, "", journalAsk{asked})
			}
			return nil, nil
		})
		if err != nil {
			return err
		}
		if n++; !ran {
			continue
		}
		if events = events[some:]; last {
			break
		}
	}
	r.tell(messages)
	r.change(func() { r.asks[asked] = true })
	return nil
}

// Ask implements journal.Call.
func (c *openCall) Ask(_ context.Context, q journal.Request) error {
	if c.r.asksWithToken(q) {
		return c.r.withToken(http.StatusBadRequest, q.Key, "input")
	}
	return c.r.learn(q)
}

// answer is what a model said, as the thread's log has it.
type answer struct {
	message        object
	text, thinking string
	calls          []object
}

// readAnswer reads the events of a model call's output.
func (r *record) readAnswer(events any) answer {
	a := answer{message: answerMessage(events)}
	var text, thinking []string
	for _, p := range partsOf(a.message) {
		part, _ := p.(object)
		t, _ := part["text"].(string)
		switch part["type"] {
		case "text":
			text = append(text, t)
		case "thinking":
			if t != "" {
				thinking = append(thinking, t)
			}
		case "tool-call":
			a.calls = append(a.calls, part)
		}
	}
	a.text, a.thinking = strings.Join(text, "\n\n"), strings.Join(thinking, "\n\n")
	return a
}

// note keeps what later calls and the end of the turn need of an answer, and
// returns the keys that its tool calls will have.
func (r *record) note(a answer) (keys []string) {
	r.change(func() {
		r.answered, r.last = true, a.text
		for _, c := range a.calls {
			id, _ := c["id"].(string)
			r.uses[id]++
			keys = append(keys, numberedCall(id, r.uses[id]))
		}
	})
	return keys
}

// numberedCall is the key of the n-th tool call with an id, as aw numbers them.
func numberedCall(id string, n int) string {
	if n > 1 {
		return fmt.Sprintf("%s#%d", id, n)
	}
	return id
}

// storeAnswer stores the output of a model call. That waits until the results that
// aw was told are taken are stored: the answer can be to them.
func (c *openCall) storeAnswer(ctx context.Context, o journal.Output) error {
	r := c.r
	if r.has(o.JSON) {
		return r.withToken(http.StatusConflict, c.key, "output")
	}
	events, err := decode(string(o.JSON))
	if err == nil {
		err = checkEvents(events)
	}
	if err != nil {
		return &journal.Refusal{Status: http.StatusConflict, Text: fmt.Sprintf("the output of call %s is not that of a model: %v", c.key, err)}
	}
	a := r.readAnswer(events)
	value := stored{Asked: written(o.Asked), Output: string(o.JSON)}
	// The pieces of a text make the token only once they are one.
	if strings.Contains(encode(a.message), r.token) {
		return r.withToken(http.StatusConflict, c.key, "output")
	}
	if weight(value) > maxResult {
		refusal := &journal.Refusal{Status: http.StatusConflict, Text: fmt.Sprintf("the output of call %s is larger than the 4 MiB that can be stored", c.key)}
		r.refuse(errors.New(refusal.Text))
		return refusal
	}
	if err := r.settled(r.a.turn); err != nil {
		return err
	}
	asked := o.Asked.Messages.String()
	r.mu.Lock()
	messages := r.untold(asked)
	r.mu.Unlock()
	keys := r.note(a)
	told, message := r.events(messages), encode(a.message)
	message = slim(message, r.room(message))
	fill := func(st *runtime.Step) {
		for _, e := range told {
			st.Emit(EventJournalMessages, "", e)
		}
		if a.thinking != "" {
			st.Emit(EventThinking, "", Text{clip(a.thinking)})
		}
		st.Text(a.text)
		st.Emit(EventJournalAnswer, "", journalAnswer{c.key, asked, message})
		for i, call := range a.calls {
			st.Emit(EventToolCall, keys[i], ToolCall{ID: keys[i], Title: title(call), Status: "in_progress"})
		}
	}
	if err := c.store(outcome{value: value, fill: fill}); err != nil {
		return err
	}
	r.tell(messages)
	return nil
}

// title says what a tool call is: the tool and the beginning of its arguments. All
// of them are in the EventJournalAnswer.
func title(call object) string {
	name, _ := call["name"].(string)
	arguments, _ := call["arguments"].(string)
	text := []rune(plain(strings.TrimSpace(name + " " + arguments)))
	if len(text) > maxTitle {
		text = append(text[:maxTitle-1], '…')
	}
	return string(text)
}

// plain takes out what botcore doesn't store in a string.
func plain(text string) string { return strings.ReplaceAll(text, "\x00", "\uFFFD") }

// clip cuts a text to what an event of its own can have.
func clip(text string) string {
	text = plain(text)
	if weight(text) <= maxEvent {
		return text
	}
	const most = maxEvent / 6 // any byte can need that many
	return strings.ToValidUTF8(text[:most], "") + "…"
}

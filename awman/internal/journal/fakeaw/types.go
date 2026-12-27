package fakeaw

import (
	"encoding/base64"
	"strings"
)

// Role is who a message is from.
type Role string

// The roles.
const (
	User      Role = "user"
	Assistant Role = "assistant"
	ToolRole  Role = "tool"
)

// Message is one message of a conversation.
type Message struct {
	Role  Role
	Parts []Part
}

// PartType is what a part of a message is.
type PartType string

// The parts. A tool's result can have those of Text, Blob and Custom.
const (
	Text             PartType = "text"
	ToolCall         PartType = "tool-call"
	ToolResult       PartType = "tool-result"
	Blob             PartType = "blob"
	Thinking         PartType = "thinking"
	RedactedThinking PartType = "redacted-thinking"
	Custom           PartType = "custom"
)

// Part is a part of a message. Its Type says which of the other fields count.
type Part struct {
	Type PartType
	// Text is that of Text and Thinking.
	Text string
	// Signature is that of Thinking.
	Signature *string
	Call      *Call
	Result    *Result
	// Mime is that of Blob.
	Mime string
	// CustomType is that of Custom.
	CustomType string
	// Data is that of RedactedThinking, that of Custom, or the bytes of Blob in
	// base64.
	Data string
}

// Call is a tool call of the model. Arguments are what the model wrote, which
// should be JSON.
type Call struct{ ID, Name, Arguments string }

// Result is what a tool returned.
type Result struct {
	// CallID is set by the client.
	CallID  string
	Content []Part
	IsError bool
	// Status is for the user. The model is never told it.
	Status *string
	Ext    []Pair
}

// Pair is a name with its value.
type Pair [2]string

// Effect says what repeating a tool call does.
type Effect string

// The effects.
const (
	Pure       Effect = "pure"
	Idempotent Effect = "idempotent"
	Once       Effect = "once"
)

// EventType is what an event of a model's answer is.
type EventType string

// The events.
const (
	TextDelta     EventType = "text-delta"
	ThinkingDelta EventType = "thinking-delta"
	Signature     EventType = "thinking-signature"
	RedactedEvent EventType = "redacted-thinking"
	CallEvent     EventType = "tool-call"
	UsageEvent    EventType = "usage"
	CustomEvent   EventType = "custom"
	Stop          EventType = "stop"
)

// reasons are why a model can stop. Any other is written as {"other": …}.
var reasons = []string{"end-turn", "tool-use", "max-tokens", "refusal"}

// Event is an event of a model's answer. Its Type says which of the other
// fields count.
type Event struct {
	Type EventType
	// Text is that of a delta, or a signature.
	Text       string
	Call       *Call
	Usage      *Usage
	CustomType string
	Data       string
	Reason     string
}

// Usage is what a model call used. A cost that was stored is read and dropped.
type Usage struct {
	Input, Output                    uint64
	CacheRead, CacheWrite, Reasoning *uint64
	Model                            *string
	Ext                              []Pair
}

// Says is a message of one text.
func Says(role Role, text string) Message {
	return Message{Role: role, Parts: []Part{{Type: Text, Text: text}}}
}

// Returns is a tool's result of one text.
func Returns(text string) Result {
	return Result{Content: []Part{{Type: Text, Text: text}}}
}

// failed is a result that tells the model of a failure.
func failed(id, text string) Result {
	r := Returns(text)
	r.CallID, r.IsError = id, true
	return r
}

// Image is a part with bytes.
func Image(mime string, data []byte) Part {
	return Part{Type: Blob, Mime: mime, Data: base64.StdEncoding.EncodeToString(data)}
}

// Answer is a whole answer of a model: some text, and then tool calls. Either
// can be left out.
func Answer(text string, calls ...Call) []Event {
	var out []Event
	if text != "" {
		out = append(out, Event{Type: TextDelta, Text: text})
	}
	reason := "end-turn"
	for _, c := range calls {
		out = append(out, Event{Type: CallEvent, Call: &c})
		reason = "tool-use"
	}
	return append(out, Event{Type: UsageEvent, Usage: &Usage{}}, Event{Type: Stop, Reason: reason})
}

// Text is all the text in the message, that of tool results included.
func (m Message) Text() string {
	var b strings.Builder
	for _, p := range m.Parts {
		b.WriteString(p.Text)
		if p.Result != nil {
			b.WriteString(p.Result.Text())
		}
	}
	return b.String()
}

// Text is all the text in the result.
func (r Result) Text() string {
	var b strings.Builder
	for _, p := range r.Content {
		b.WriteString(p.Text)
	}
	return b.String()
}

// assemble makes the assistant's message of a model's answer, as aw's driver
// does: deltas run together, and usage and stop are in no message.
func assemble(events []Event) (m Message, calls []Call) {
	m.Role = Assistant
	var text, thinking string
	flushText := func() {
		if text != "" {
			m.Parts = append(m.Parts, Part{Type: Text, Text: text})
			text = ""
		}
	}
	flushThinking := func(signature *string) {
		if thinking != "" || signature != nil {
			m.Parts = append(m.Parts, Part{Type: Thinking, Text: thinking, Signature: signature})
			thinking = ""
		}
	}
	for _, e := range events {
		switch e.Type {
		case TextDelta:
			flushThinking(nil)
			text += e.Text
			continue
		case ThinkingDelta:
			flushText()
			thinking += e.Text
			continue
		case Signature:
			flushThinking(&e.Text)
			continue
		case UsageEvent, Stop:
			continue
		}
		flushThinking(nil)
		flushText()
		switch e.Type {
		case CallEvent:
			m.Parts = append(m.Parts, Part{Type: ToolCall, Call: e.Call})
			calls = append(calls, *e.Call)
		case RedactedEvent:
			m.Parts = append(m.Parts, Part{Type: RedactedThinking, Data: e.Data})
		case CustomEvent:
			m.Parts = append(m.Parts, Part{Type: Custom, CustomType: e.CustomType, Data: e.Data})
		}
	}
	flushThinking(nil)
	flushText()
	return m, calls
}

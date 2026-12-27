package fakeaw

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The bytes that aw writes are part of the protocol, since they are hashed. So
// they are written here by hand: encoding/json escapes more characters than aw
// does, and would order nothing for us.

// text writes a string of JSON with only the escapes that JSON asks for.
func text(b *strings.Builder, s string) {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD") // aw's strings can't be anything else
	}
	b.WriteByte('"')
	for i := range len(s) {
		switch c := s[i]; c {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < 0x20 {
				b.WriteString(`\u00`)
				b.WriteString(hex.EncodeToString([]byte{c}))
				continue
			}
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
}

// object writes the fields of an object in the order they come. The first
// thing given for each is its name, and the second its value, as JSON.
func object(fields ...string) string {
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i < len(fields); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`"` + fields[i] + `":` + fields[i+1])
	}
	b.WriteByte('}')
	return b.String()
}

func quoted(s string) string {
	var b strings.Builder
	text(&b, s)
	return b.String()
}

func optional(s *string) string {
	if s == nil {
		return "null"
	}
	return quoted(*s)
}

func list[T any](items []T, write func(T) string) string {
	all := make([]string, len(items))
	for i, item := range items {
		all[i] = write(item)
	}
	return "[" + strings.Join(all, ",") + "]"
}

// pairs writes a list of names with their values.
func pairs(p []Pair) string {
	return list(p, func(p Pair) string { return list(p[:], quoted) })
}

func hash(b string) string {
	h := sha256.Sum256([]byte(b))
	return hex.EncodeToString(h[:])
}

// A chain names the messages of a conversation: 32 zero bytes over none, and
// with each message the hash of the chain before it and of the message's hash.
type chain [sha256.Size]byte

func (c chain) then(message string) chain {
	h := sha256.Sum256([]byte(message))
	return sha256.Sum256(append(c[:], h[:]...))
}

func (c chain) String() string { return hex.EncodeToString(c[:]) }

// write is a message as aw sends it. stored gives the key of the tool call
// whose stored result a result equals, or nothing.
func (m Message) write(stored func(Result) string) string {
	return object("role", quoted(string(m.Role)), "parts", list(m.Parts, func(p Part) string {
		if p.Type == ToolResult && stored != nil {
			if key := stored(*p.Result); key != "" {
				return object("type", `"tool-result"`, "call-id", quoted(p.Result.CallID), "stored", quoted(key))
			}
		}
		return p.write()
	}))
}

func (p Part) write() string {
	typ := quoted(string(p.Type))
	switch p.Type {
	case Text:
		return object("type", typ, "text", quoted(p.Text))
	case Thinking:
		return object("type", typ, "text", quoted(p.Text), "signature", optional(p.Signature))
	case RedactedThinking:
		return object("type", typ, "data", quoted(p.Data))
	case Blob:
		return object("type", typ, "mime", quoted(p.Mime), "data", quoted(p.Data))
	case Custom:
		return object("type", typ, "custom-type", quoted(p.CustomType), "data", quoted(p.Data))
	case ToolCall:
		return object("type", typ, "id", quoted(p.Call.ID), "name", quoted(p.Call.Name), "arguments", quoted(p.Call.Arguments))
	case ToolResult:
		return object(append([]string{"type", typ}, p.Result.told()...)...)
	}
	panic("fakeaw: a part of the type " + typ)
}

// told are the fields of a result that the model is told: all but the status.
func (r Result) told() []string {
	f := []string{"call-id", quoted(r.CallID), "content", list(r.Content, Part.write), "is-error", strconv.FormatBool(r.IsError)}
	if len(r.Ext) > 0 {
		f = append(f, "ext", pairs(r.Ext))
	}
	return f
}

// output is the result as the output of its call.
func (r Result) output() string {
	f := r.told()
	f = append(f[:6:6], append([]string{"status", optional(r.Status)}, f[6:]...)...)
	return object(f...)
}

// same names all that makes two messages, or two results, equal for the model.
func (m Message) same() string { return m.write(nil) }
func (r Result) same() string  { return object(r.told()...) }

func (e Event) write() string {
	typ := quoted(string(e.Type))
	switch e.Type {
	case TextDelta, ThinkingDelta:
		return object("type", typ, "text", quoted(e.Text))
	case CallEvent:
		return object("type", typ, "id", quoted(e.Call.ID), "name", quoted(e.Call.Name), "arguments", quoted(e.Call.Arguments))
	case UsageEvent:
		count := func(n uint64) string { return strconv.FormatUint(n, 10) }
		maybe := func(n *uint64) string {
			if n == nil {
				return "null"
			}
			return count(*n)
		}
		u := e.Usage
		f := []string{"type", typ, "input-tokens", count(u.Input), "output-tokens", count(u.Output),
			"cache-read-tokens", maybe(u.CacheRead), "cache-write-tokens", maybe(u.CacheWrite),
			"model", optional(u.Model), "cost-usd", "null", "reasoning-tokens", maybe(u.Reasoning)}
		if len(u.Ext) > 0 {
			f = append(f, "ext", pairs(u.Ext))
		}
		return object(f...)
	case Stop:
		reason := quoted(e.Reason)
		if !slices.Contains(reasons, e.Reason) {
			reason = object("other", reason)
		}
		return object("type", typ, "reason", reason)
	case Signature:
		return object("type", typ, "signature", quoted(e.Text))
	case RedactedEvent:
		return object("type", typ, "data", quoted(e.Data))
	case CustomEvent:
		return object("type", typ, "custom-type", quoted(e.CustomType), "data", quoted(e.Data))
	}
	panic("fakeaw: an event of the type " + typ)
}

func (t Tool) write() string {
	f := []string{"name", quoted(t.Name), "description", quoted(t.Description), "input-schema", quoted(t.Schema)}
	if t.Effect != "" {
		// The value is a string that holds JSON.
		f = append(f, "ext", pairs([]Pair{{"aw.effect", quoted(string(t.Effect))}}))
	}
	return object(f...)
}

// arguments are what the model wrote if that is JSON, without the white space
// around it, and otherwise a string that holds it.
func arguments(s string) string {
	if json.Valid([]byte(s)) {
		return strings.Trim(s, " \t\r\n")
	}
	return quoted(s)
}

func begin(kind, key, name, effect, input string) []byte {
	return []byte(object("kind", quoted(kind), "key", quoted(key), "name", name, "effect", effect, "input", input, "input_sha256", quoted(hash(input))))
}

func beginTool(key string, c Call, effect Effect) []byte {
	input := object("id", quoted(c.ID), "name", quoted(c.Name), "arguments", arguments(c.Arguments))
	return begin("tool", key, quoted(c.Name), quoted(string(effect)), input)
}

func endTool(key string, r Result) []byte {
	return []byte(object("kind", `"tool"`, "key", quoted(key), "output", r.output()))
}

func endModel(key string, asked chain, events []Event) []byte {
	return []byte(object("kind", `"model"`, "key", quoted(key), "messages_sha256", quoted(asked.String()), "output", list(events, Event.write)))
}

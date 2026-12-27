package journal

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// Refusal is an answer other than success, and why. aw shows the text to the
// user, and to the model if it is about a tool call. So it names the call, and
// nothing that is a secret or that only the runner knows.
type Refusal struct {
	Status int
	Text   string
}

func (r *Refusal) Error() string { return r.Text }

func refuse(status int, format string, args ...any) *Refusal {
	return &Refusal{Status: status, Text: fmt.Sprintf(format, args...)}
}

// maxKey is how long a key may be, in bytes. It ends up in an index of botcore's
// database.
const maxKey = 512

// maxNew is how many messages may come with one call. The first call after a
// restart brings the whole conversation, and no model takes one with nearly as
// many.
const maxNew = 1 << 16

// begin is the body of a `begin`.
type begin struct {
	kind   Kind
	key    string
	effect Effect
	input  json.RawMessage
	// name and arguments are of a tool call.
	name      string
	arguments Hash
	// model is the input of a model call.
	model modelInput
}

// modelInput is the `input` of a model call.
type modelInput struct {
	// system and tools are nil when they were left out.
	system, tools         json.RawMessage
	systemName, toolsName string
	params, meta          Hash
	// based says that there is a base.
	based     bool
	baseCount int
	baseName  string
	messages  []json.RawMessage
	name      string
}

// end is the body of an `end`.
type end struct {
	kind     Kind
	key      string
	messages *string
	output   json.RawMessage
}

func unreadableBody(err error) *Refusal {
	return refuse(http.StatusBadRequest, "the body cannot be read: %v", err)
}

func unreadableInput(key string, err error) *Refusal {
	return refuse(http.StatusBadRequest, "the `input` of call %s cannot be read: %v", key, err)
}

func readBegin(body []byte) (*begin, error) {
	if _, err := whole(body, false); err != nil {
		return nil, unreadableBody(err)
	}
	f, err := readFields(body, "kind", "key", "name", "effect", "input", "input_sha256")
	if err != nil {
		return nil, unreadableBody(err)
	}
	b := &begin{effect: Once}
	if b.kind, b.key, err = readCall(f); err != nil {
		return nil, err
	}
	for _, name := range []string{"name", "effect"} {
		if f[name] == nil {
			continue
		}
		text, err := f.text(name)
		if err != nil {
			return nil, unreadableBody(err)
		}
		if e := Effect(text); name == "effect" && (e == Pure || e == Idempotent) {
			b.effect = e
		}
	}
	input, err := f.need("input")
	if err != nil {
		return nil, unreadableBody(err)
	}
	sum, err := f.text("input_sha256")
	if err != nil {
		return nil, unreadableBody(err)
	}
	if Hash(sha256.Sum256(input)).String() != sum {
		return nil, refuse(http.StatusBadRequest, "the `input_sha256` of call %s is not the SHA-256 of its `input`", b.key)
	}
	// All of it, also what isn't compared now: a rerun has to be compared with it.
	if _, err := whole(input, true); err != nil {
		return nil, unreadableInput(b.key, err)
	}
	b.input = input
	if b.kind == Model {
		err = b.readModel()
	} else {
		err = b.readTool()
	}
	if err != nil {
		return nil, unreadableInput(b.key, err)
	}
	return b, nil
}

func readEnd(body []byte) (*end, error) {
	if _, err := whole(body, false); err != nil {
		return nil, unreadableBody(err)
	}
	f, err := readFields(body, "kind", "key", "messages_sha256", "output")
	if err != nil {
		return nil, unreadableBody(err)
	}
	e := &end{}
	if e.kind, e.key, err = readCall(f); err != nil {
		return nil, err
	}
	if f["messages_sha256"] != nil {
		text, err := f.text("messages_sha256")
		if err != nil {
			return nil, unreadableBody(err)
		}
		e.messages = &text
	}
	if e.output, err = f.need("output"); err != nil {
		return nil, unreadableBody(err)
	}
	return e, nil
}

func readCall(f fields) (Kind, string, error) {
	kind, err := f.text("kind")
	if err != nil {
		return "", "", unreadableBody(err)
	}
	if Kind(kind) != Model && Kind(kind) != Tool {
		return "", "", refuse(http.StatusBadRequest, "the body cannot be read: its `kind` is neither `model` nor `tool`")
	}
	key, err := f.text("key")
	if err != nil {
		return "", "", unreadableBody(err)
	}
	// The key is not repeated: it is too long, or could break what shows it.
	control := func(c rune) bool { return c < ' ' || c == 0x7f }
	switch {
	case key == "":
		return "", "", refuse(http.StatusBadRequest, "the body cannot be read: its `key` is empty")
	case len(key) > maxKey:
		return "", "", refuse(http.StatusBadRequest, "the body cannot be read: its `key` is over %d bytes", maxKey)
	case strings.ContainsFunc(key, control):
		return "", "", refuse(http.StatusBadRequest, "the body cannot be read: its `key` has a control character")
	}
	// The runner keeps its own records under these.
	for _, reserved := range []string{"awman/", "join/"} {
		if strings.HasPrefix(key, reserved) {
			return "", "", refuse(http.StatusBadRequest, "call %s cannot be recorded: keys that begin with `%s` are not for calls", key, reserved)
		}
	}
	return Kind(kind), key, nil
}

func (b *begin) readTool() error {
	f, err := readFields(b.input, "name", "arguments")
	if err != nil {
		return err
	}
	if b.name, err = f.text("name"); err != nil {
		return err
	}
	arguments := f["arguments"]
	if arguments == nil {
		arguments = []byte("null")
	}
	b.arguments, err = valueHash(arguments)
	return err
}

func (b *begin) readModel() error {
	m := &b.model
	f, err := readFields(b.input, "system", "system_sha256", "tools", "tools_sha256", "messages", "params", "meta")
	if err != nil {
		return err
	}
	m.system, m.tools = json.RawMessage(f["system"]), json.RawMessage(f["tools"])
	if m.systemName, err = f.text("system_sha256"); err != nil {
		return err
	}
	if m.toolsName, err = f.text("tools_sha256"); err != nil {
		return err
	}
	for name, hash := range map[string]*Hash{"params": &m.params, "meta": &m.meta} {
		raw := f[name]
		if raw == nil {
			raw = []byte("null")
		}
		if *hash, err = valueHash(raw); err != nil {
			return err
		}
	}
	raw, err := f.need("messages")
	if err != nil {
		return err
	}
	messages, err := readFields(raw, "base", "new", "sha256")
	if err != nil {
		return fmt.Errorf("its `messages`: %w", err)
	}
	if m.name, err = messages.text("sha256"); err != nil {
		return fmt.Errorf("its `messages`: %w", err)
	}
	if raw, err = messages.need("new"); err != nil {
		return fmt.Errorf("its `messages`: %w", err)
	}
	err = items(raw, func(message []byte) error {
		if len(m.messages) == maxNew {
			return fmt.Errorf("it has more than %d messages", maxNew)
		}
		if message[0] != '{' {
			return errors.New("one of its messages is not an object")
		}
		m.messages = append(m.messages, message)
		return nil
	})
	if err != nil {
		return fmt.Errorf("its `new`: %w", err)
	}
	if messages["base"] == nil {
		return nil
	}
	base, err := readFields(messages["base"], "count", "sha256")
	if err != nil {
		return fmt.Errorf("its `base`: %w", err)
	}
	if raw, err = base.need("count"); err != nil {
		return fmt.Errorf("its `base`: %w", err)
	}
	var ok bool
	if m.baseCount, ok = count(raw); !ok {
		return fmt.Errorf("its `base`: its `count` is not a number of messages")
	}
	if m.baseName, err = base.text("sha256"); err != nil {
		return fmt.Errorf("its `base`: %w", err)
	}
	m.based = true
	return nil
}

// references are the keys of the tool calls whose stored results a message
// names.
func references(message json.RawMessage) ([]string, error) {
	f, err := readFields(message, "parts")
	if err != nil || f["parts"] == nil || f["parts"][0] != '[' {
		return nil, err
	}
	var keys []string
	err = items(f["parts"], func(part []byte) error {
		if part[0] != '{' {
			return nil
		}
		f, err := readFields(part, "type", "stored")
		if err != nil {
			return err
		}
		if f["type"] == nil || f["stored"] == nil || f["type"][0] != '"' || f["stored"][0] != '"' {
			return nil
		}
		if unquote(f["type"]) == "tool-result" {
			keys = append(keys, unquote(f["stored"]))
		}
		return nil
	})
	return keys, err
}

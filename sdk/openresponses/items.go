package openresponses

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The events of this package. The package comment describes their data.
const (
	eventItems      = "openresponses.items"
	eventMessage    = "message"
	eventReasoning  = "reasoning"
	eventToolCall   = "tool.call"
	eventToolResult = "tool.result"
	eventUsage      = "usage"
	eventExtension  = "x." // followed by the type
)

// Botcore's own events that say what people sent.
const (
	eventTurnStarted = "turn.started"
	eventTurnSteered = "turn.steered"
)

// noResult is the output of a call whose turn ended before it had one. Whether
// the tool ran isn't known here, so it doesn't claim either.
const noResult = "The turn ended before this call had a result. The tool may or may not have run."

type itemsData struct {
	Items []json.RawMessage `json:"items"`
}

// item is what the package reads of an item. The rest stays in the raw form.
type item struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
	Summary   []part          `json:"summary"`
	CallID    string          `json:"call_id"`
	Name      string          `json:"name"`
	Arguments string          `json:"arguments"`
}

type part struct {
	Type    string `json:"type"`
	Text    string `json:"text"`
	Refusal string `json:"refusal"`
}

func parseItem(raw json.RawMessage) (item, error) {
	// The type decides how to read the rest: an item the package doesn't know
	// can use the same field names for something else.
	var kind struct{ Type, Role string }
	if err := json.Unmarshal(raw, &kind); err != nil {
		return item{}, fmt.Errorf("openresponses: reading an item: %w", err)
	}
	if kind.Type == "" && kind.Role != "" {
		kind.Type = "message"
	}
	it := item{Type: kind.Type}
	switch kind.Type {
	case "message", "reasoning", "function_call", "function_call_output":
		if err := json.Unmarshal(raw, &it); err != nil {
			return item{}, fmt.Errorf("openresponses: reading a %s item: %w", kind.Type, err)
		}
		it.Type = kind.Type
	default:
		var v struct{ ID json.RawMessage }
		if json.Unmarshal(raw, &v) == nil {
			_ = json.Unmarshal(v.ID, &it.ID) // only a label, so another type is no error
		}
	}
	if it.Type == "function_call" && (it.CallID == "" || it.Name == "") {
		return item{}, fmt.Errorf("openresponses: a function_call item has no call_id or no name")
	}
	return it, nil
}

// text returns what a message says, and why the model refused, if it did.
func (it item) text() (text, refusal string) {
	var parts []part
	if json.Unmarshal(it.Content, &parts) != nil {
		_ = json.Unmarshal(it.Content, &text)
		return text, ""
	}
	for _, p := range parts {
		switch p.Type {
		case "output_text", "text":
			text += p.Text
		case "refusal":
			refusal += p.Refusal
		}
	}
	return text, refusal
}

func (it item) summary() string {
	var texts []string
	for _, p := range it.Summary {
		if p.Text != "" {
			texts = append(texts, p.Text)
		}
	}
	return strings.Join(texts, "\n\n")
}

// mustMarshal is for values made of strings, which always encode.
func mustMarshal(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("null")
	}
	return raw
}

// messageItem makes an input item. The protocol knows only four roles, so a
// message with any other, such as "child", comes from the user.
func messageItem(m core.Message) json.RawMessage {
	role, typ := m.Role, "input_text"
	switch role {
	case "user", "system", "developer":
	case "assistant":
		typ = "output_text"
	default:
		role = "user"
	}
	return mustMarshal(map[string]any{
		"type": "message", "role": role,
		"content": []any{map[string]string{"type": typ, "text": m.Text}},
	})
}

func messageItems(msgs []core.Message) []json.RawMessage {
	out := make([]json.RawMessage, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, messageItem(m))
	}
	return out
}

func outputItem(callID, output string) json.RawMessage {
	return mustMarshal(map[string]string{"type": "function_call_output", "call_id": callID, "output": output})
}

// conversation is the items of the turns that ended, rebuilt from the log.
type conversation struct {
	seq   int64 // the last event taken in
	turn  core.TurnID
	items []json.RawMessage
	open  []string // calls without an output, oldest first
}

// read takes in what was added to the log before the turn with the given id.
// Events of that turn itself, which earlier attempts wrote, are left for later:
// the turn gets the same from its journal. No other turn of the thread writes
// items once it has started, so reading can stop there.
func (c *conversation) read(ctx context.Context, t runtime.Turn) error {
	for e, err := range t.History(ctx, c.seq) {
		if err != nil {
			return fmt.Errorf("openresponses: reading the thread's log: %w", err)
		}
		if e.Turn == t.ID() {
			break
		}
		if err := c.add(e); err != nil {
			return err
		}
		c.seq = e.Seq
	}
	c.closeCalls()
	return nil
}

func (c *conversation) add(e core.Event) error {
	unreadable := func(err error) error {
		return fmt.Errorf("openresponses: reading event %d (%s): %w", e.Seq, e.Type, err)
	}
	switch e.Type {
	case eventTurnStarted:
		if e.Turn == c.turn {
			return nil // another attempt, with the same input
		}
		var data struct{ Input *[]core.Message }
		if err := json.Unmarshal(e.Data, &data); err != nil {
			return unreadable(err)
		}
		if data.Input == nil {
			return unreadable(fmt.Errorf("it doesn't say what the input was, so the conversation can't be rebuilt"))
		}
		c.closeCalls()
		c.turn = e.Turn
		c.items = append(c.items, messageItems(*data.Input)...)
	case eventTurnSteered:
		var data struct{ Input []core.Message }
		if err := json.Unmarshal(e.Data, &data); err != nil {
			return unreadable(err)
		}
		c.items = append(c.items, messageItems(data.Input)...)
	case eventItems:
		var data itemsData
		if err := json.Unmarshal(e.Data, &data); err != nil {
			return unreadable(err)
		}
		open := slices.Clone(c.open)
		for _, raw := range data.Items {
			it, err := parseItem(raw)
			if err != nil {
				return unreadable(err)
			}
			switch it.Type {
			case "function_call":
				open = append(open, it.CallID)
			case "function_call_output":
				if i := slices.Index(open, it.CallID); i >= 0 {
					open = slices.Delete(open, i, i+1)
				}
			}
		}
		c.items, c.open = append(c.items, data.Items...), open
	}
	return nil
}

// closeCalls gives an output to the calls that a turn left without one.
func (c *conversation) closeCalls() {
	for _, id := range c.open {
		c.items = append(c.items, outputItem(id, noResult))
	}
	c.open = nil
}

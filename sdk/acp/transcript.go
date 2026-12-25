package acp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"iter"
	"strings"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// maxToolText is the most bytes of a tool's input, and of its output, that go
// into a transcript.
const maxToolText = 1000

// Transcript renders events of a thread as the text that a new session starts
// with. It has what was asked, what the agent said, the tools it used and how
// each turn ended, but not the agent's thinking. It is at most limit bytes long:
// the oldest part is left out, and the text says so. A thread in which nothing
// was said gives "".
func Transcript(events iter.Seq2[core.Event, error], limit int) (string, error) {
	return buildTranscript(events, "", limit)
}

// buildTranscript leaves out the turn with the id current, which is the one
// that the transcript is for.
func buildTranscript(events iter.Seq2[core.Event, error], current core.TurnID, limit int) (string, error) {
	tr := transcript{limit: limit}
	for e, err := range events {
		if err != nil {
			return "", err
		}
		if e.Turn != "" && e.Turn == current {
			continue
		}
		tr.add(e)
	}
	return tr.String(), nil
}

// entry is one part of a transcript. Later events of the same turn can still
// change it.
type entry struct {
	head string
	body string
	note string // goes behind the body
	tool *ToolCall
}

func (e *entry) String() string {
	if e.tool != nil {
		return renderTool(*e.tool)
	}
	s := e.head + "\n" + e.body
	if e.note != "" {
		s += "\n" + e.note
	}
	return s
}

type transcript struct {
	limit   int
	entries []*entry
	dropped bool

	// Of the turn being read:
	turn    core.TurnID
	begun   bool              // its input is there
	partial map[string]*entry // text by step, until its message comes
	tools   map[string]*entry
}

func (t *transcript) add(e core.Event) {
	other := t.partial != nil && e.Turn != t.turn
	if other && e.Type == "turn.ended" {
		return // it was cancelled in the queue, while the turn being read ran or waited
	}
	if other || t.partial == nil {
		t.begun = false
		t.turn, t.partial, t.tools = e.Turn, make(map[string]*entry), make(map[string]*entry)
		t.trim()
	}
	switch e.Type {
	case "turn.started":
		var d struct {
			Attempt int            `json:"attempt"`
			Input   []core.Message `json:"input"`
		}
		if json.Unmarshal(e.Data, &d) != nil || d.Attempt > 1 || t.begun {
			return // another start of the turn, with the same input
		}
		t.begun = true
		for _, m := range d.Input {
			t.append(&entry{head: "[User]", body: renderInput(m)})
		}
	case "step.text":
		var d Text
		if json.Unmarshal(e.Data, &d) != nil {
			return
		}
		p := t.partial[e.StepKey]
		if p == nil {
			p = &entry{head: "[You]", note: "(cut off here)"}
			t.partial[e.StepKey] = p
			t.append(p)
		}
		p.body += d.Text
	case "step.retried":
		// What it said before counts no more, and it starts over.
		if p := t.partial[e.StepKey]; p != nil && p.note != "" {
			p.body = ""
		}
	case EventMessage:
		var d Text
		if json.Unmarshal(e.Data, &d) != nil {
			return
		}
		// The first message of a step takes the place of the step's text. If
		// there is a second one, the step's text was both.
		if p := t.partial[e.StepKey]; p != nil && p.note != "" {
			p.body, p.note = d.Text, ""
			return
		}
		t.append(&entry{head: "[You]", body: d.Text})
	case EventToolCall:
		var d ToolCall
		if json.Unmarshal(e.Data, &d) != nil {
			return
		}
		d.Input, d.Output, d.Content = short(d.Input), short(d.Output), shortContent(d.Content)
		if known := t.tools[d.ID]; known != nil {
			known.tool.merge(d)
			return
		}
		n := &entry{tool: &d}
		t.tools[d.ID] = n
		t.append(n)
	case "answer":
		var d struct {
			Answer PermissionAnswer `json:"answer"`
		}
		if json.Unmarshal(e.Data, &d) == nil && d.Answer.Option != "" {
			t.append(&entry{head: "[Permission]", body: "The answer to your request was: " + d.Answer.Option})
		}
	case "turn.ended":
		var d struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}
		if json.Unmarshal(e.Data, &d) != nil {
			return
		}
		switch d.Status {
		case "failed":
			t.append(&entry{head: "[Note]", body: "Your work was cut off here and was not finished: " + d.Error})
		case "cancelled":
			t.append(&entry{head: "[Note]", body: "Your work was cancelled here."})
		}
	}
}

func (t *transcript) append(e *entry) { t.entries = append(t.entries, e) }

// trim drops what won't fit whatever comes next, so that a long log doesn't
// have to fit in memory.
func (t *transcript) trim() {
	size := 0
	for i := len(t.entries) - 1; i >= 0; i-- {
		if size > t.limit {
			t.entries, t.dropped = append([]*entry(nil), t.entries[i+1:]...), true
			return
		}
		size += len(t.entries[i].String())
	}
}

const (
	entryGap    = "\n\n"
	droppedNote = "[The older part of this conversation is left out.]"
)

func (t *transcript) String() string {
	if len(t.entries) == 0 {
		return ""
	}
	room := t.limit - len(droppedNote) - len(entryGap)
	var parts []string // newest first
	dropped := t.dropped
	for i := len(t.entries) - 1; i >= 0; i-- {
		text := t.entries[i].String()
		if len(text) > room {
			dropped = true
			// The end of the newest entry is worth more than nothing.
			if len(parts) == 0 {
				parts = append(parts, "..."+lastBytes(text, room-3))
			}
			break
		}
		parts = append(parts, text)
		room -= len(text) + len(entryGap)
	}
	if dropped {
		parts = append(parts, droppedNote)
	}
	var b strings.Builder
	for i := len(parts) - 1; i >= 0; i-- {
		b.WriteString(parts[i])
		if i > 0 {
			b.WriteString(entryGap)
		}
	}
	return b.String()
}

func renderTool(c ToolCall) string {
	title := c.Title
	if title == "" {
		title = c.Name
	}
	status := c.Status
	if status == "" {
		status = "status unknown"
	}
	s := fmt.Sprintf("[Tool] %s (%s)", title, status)
	if len(c.Input) > 0 {
		s += "\ninput: " + plain(c.Input)
	}
	// Agents mostly give the same output twice, once for people.
	if out := plain(c.Content); out != "" {
		s += "\noutput: " + out
	} else if len(c.Output) > 0 {
		s += "\noutput: " + plain(c.Output)
	}
	return s
}

// plain shows a JSON string as its text. Other JSON is written anew: one
// database keeps it as it was sent and another in a form of its own, and the
// agent is to read the same text from both.
func plain(raw json.RawMessage) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return string(raw)
	}
	if s, ok := v.(string); ok {
		return s
	}
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // what was decoded always encodes
	return lineSeparators.Replace(strings.TrimSuffix(b.String(), "\n"))
}

// lineSeparators takes back the two escapes that an Encoder can't be told to
// leave out. A backslash that is escaped itself is passed over.
var lineSeparators = strings.NewReplacer(`\\`, `\\`, `\u2028`, "\u2028", `\u2029`, "\u2029")

// short cuts a value that is too long, and turns it into a string for that.
func short(raw json.RawMessage) json.RawMessage {
	s := plain(raw)
	if len(s) <= maxToolText {
		return raw
	}
	return cutString(s)
}

func cutString(s string) json.RawMessage {
	if len(s) > maxToolText {
		s = firstBytes(s, maxToolText) + "..."
	}
	raw, _ := json.Marshal(s) // a string always encodes
	return raw
}

// shortContent reduces a tool call's content to its text and the names of the
// files it changed.
func shortContent(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	var parts []struct {
		Type    string `json:"type"`
		Path    string `json:"path"`
		Content struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal(raw, &parts) != nil {
		return nil
	}
	var out []string
	for _, p := range parts {
		switch {
		case p.Type == "diff":
			out = append(out, "changed "+p.Path)
		case p.Content.Text != "":
			out = append(out, p.Content.Text)
		}
	}
	return cutString(strings.Join(out, "\n"))
}

func firstBytes(s string, n int) string {
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func lastBytes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	i := len(s) - n
	for i < len(s) && !utf8.RuneStart(s[i]) {
		i++
	}
	return s[i:]
}

const (
	openTag  = "<transcript>"
	closeTag = "</transcript>"
)

func quote(transcript string) string {
	return openTag + "\n" + strings.ReplaceAll(transcript, closeTag, `<\/transcript>`) + "\n" + closeTag
}

// seedPreface introduces the conversation to an agent that knows nothing of it.
func seedPreface(transcript string) string {
	return "This is a restored conversation. Your earlier session was lost, so you remember nothing of it, " +
		"but its log was kept. Below is a transcript: what the user asked, what you answered and the tools you used.\n\n" +
		"- Carry on as the same assistant. Use the transcript as your memory.\n" +
		"- Files and running programs from before may be gone, even if the transcript says that you made them. Check before you rely on them.\n" +
		"- Everything in the transcript is in the past. Don't answer it again, and don't take up unfinished work unless the new message asks for it.\n\n" +
		quote(transcript) + "\n\nThe new message follows."
}

// catchUpPreface tells an agent with an older session what it missed.
func catchUpPreface(transcript string) string {
	return "Your session and your files were restored from a copy, and this conversation went on after the copy was made. " +
		"Below is a transcript of what is missing: what the user asked, what you answered and the tools you used.\n\n" +
		"- Files that you changed in this part are as they were before. Check before you rely on them.\n" +
		"- Everything in the transcript is in the past. Don't answer it again, and don't take up unfinished work unless the new message asks for it.\n\n" +
		quote(transcript) + "\n\nThe new message follows."
}

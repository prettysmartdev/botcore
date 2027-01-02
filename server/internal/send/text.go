package send

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"github.com/charmbracelet/x/ansi"
)

const (
	// mark begins each line of a question.
	mark = "botcore asks |"
	// columns is how wide a line of a question gets behind the mark. A longer one would
	// go on at the edge of the terminal, without the mark.
	columns = 64
)

// reply is text of the agent as it is, without what gives orders to the terminal or
// turns around the text beside it.
func reply(s string) string {
	return strings.Map(func(r rune) rune {
		if r != '\n' && r != '\t' && (unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r)) {
			return -1
		}
		return r
	}, s)
}

// visible is text on one line in which every character that can't be seen shows as its
// number, so that somebody who is asked sees all of it.
func visible(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\t':
			b.WriteString(`\t`)
		case unicode.IsPrint(r) && !unicode.In(r, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector):
			b.WriteRune(r)
		case r > 0xffff:
			fmt.Fprintf(&b, `\U%08x`, r)
		default:
			fmt.Fprintf(&b, `\u%04x`, r)
		}
	}
	return b.String()
}

// paragraph is text of others for a question. Each of its own lines after the first one
// begins with "| ", and what goes on because a line is too long with "> ".
func paragraph(indent, text string) []string {
	var out []string
	for i, line := range strings.Split(text, "\n") {
		begin := indent
		if i > 0 {
			begin += "  | "
		}
		for j, part := range wrap(visible(line), columns-len(indent)-4) {
			if j > 0 {
				begin = indent + "  > "
			}
			out = append(out, begin+part)
		}
	}
	return out
}

// wrap breaks a line into pieces of at most w columns, and keeps every character.
func wrap(s string, w int) []string {
	var out []string
	from, wide := 0, 0
	for i, r := range s {
		n := ansi.StringWidth(string(r))
		if wide+n > w {
			out = append(out, s[from:i])
			from, wide = i, 0
		}
		wide += n
	}
	return append(out, s[from:])
}

// field is a part of a question with its name. Text is shown as it is and all else as
// JSON.
func field(name string, raw json.RawMessage) []string {
	var text *string // nil for a null too
	if json.Unmarshal(raw, &text) != nil || text == nil {
		var b bytes.Buffer
		if json.Compact(&b, raw) != nil {
			b.Write(raw)
		}
		s := b.String()
		text = &s
	}
	return paragraph("  ", visible(name)+": "+*text)
}

type member struct {
	key   string
	value json.RawMessage
}

// members are those of a JSON object in their order. One that is there twice comes
// twice: nobody knows which one counts for the agent. Nil for anything else.
func members(raw json.RawMessage) []member {
	d := json.NewDecoder(bytes.NewReader(raw))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return nil
	}
	var out []member
	for d.More() {
		var m member
		t, err := d.Token()
		if err != nil {
			return nil
		}
		m.key, _ = t.(string)
		if d.Decode(&m.value) != nil {
			return nil
		}
		out = append(out, m)
	}
	return out
}

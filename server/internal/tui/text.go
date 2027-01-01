package tui

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/charmbracelet/x/ansi"
)

// style is how a piece of text looks.
type style ansi.Style

func (s style) Render(text string) string {
	if len(s) == 0 || text == "" {
		return text
	}
	return ansi.Style(s).Styled(text)
}

// theme is how things look. What a colour says, the text says too.
type theme struct {
	bold, dim, chosen, good, busy, warn, bad style
	// parts has the colour of each component that writes the log. It is empty
	// without colours: the names are in the lines anyway.
	parts map[string]style
	plain bool
}

// with gives each component of the log a colour, in the order that "botcore dev"
// has for them in a terminal without the view.
func (t theme) with(components []string) theme {
	if t.plain {
		return t
	}
	colours := []ansi.BasicColor{ansi.Cyan, ansi.Green, ansi.Yellow, ansi.Magenta, ansi.Blue, ansi.Red}
	t.parts = map[string]style{}
	for i, name := range components {
		t.parts[name] = style(ansi.NewStyle().ForegroundColor(colours[i%len(colours)]))
	}
	return t
}

// components colours the name that a line of the log begins with, up to the bar
// behind it.
func (t theme) components(lines []string) []string {
	if len(t.parts) == 0 {
		return lines
	}
	for i, line := range lines {
		name, _, ok := strings.Cut(line, " | ")
		if s, known := t.parts[strings.TrimRight(name, " ")]; ok && known {
			lines[i] = s.Render(line[:len(name)+3]) + line[len(name)+3:]
		}
	}
	return lines
}

func newTheme(plain bool) theme {
	s := ansi.NewStyle
	t := theme{plain: plain, bold: style(s().Bold()), dim: style(s().Faint()), chosen: style(s().Reverse(true)), warn: style(s().Bold()), bad: style(s().Bold())}
	if !plain {
		// The colours of the terminal's own palette, so they fit its background.
		t.good, t.busy = style(s().ForegroundColor(ansi.Green)), style(s().ForegroundColor(ansi.Cyan))
		t.warn, t.bad = style(s().Bold().ForegroundColor(ansi.Yellow)), style(s().Bold().ForegroundColor(ansi.Red))
	}
	return t
}

// clean makes text of others safe to show: it stays on its line, gives no orders
// to the terminal, and can't turn around the text beside it.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case unicode.Is(unicode.Bidi_Control, r):
			return -1
		case unicode.IsControl(r), r == 0x2028, r == 0x2029:
			return ' '
		}
		return r
	}, s)
}

// inline is JSON of others on one line. What no line could hold is left out.
func inline(raw json.RawMessage) string {
	const most = 2 << 10
	if len(raw) > most {
		return clean(string(raw[:whole(raw, most)])) + "…"
	}
	return clean(string(raw))
}

// whole is the last place at or before i that isn't inside of a character.
func whole[T ~string | ~[]byte](s T, i int) int {
	for i > 0 && i < len(s) && !utf8.RuneStart(s[i]) {
		i--
	}
	return i
}

func cut(s string, w int) string {
	if w <= 0 {
		return ""
	}
	return ansi.Truncate(s, w, "…")
}

// cell is s in exactly w columns.
func cell(s string, w int) string {
	s = cut(s, w)
	return s + strings.Repeat(" ", max(0, w-ansi.StringWidth(s)))
}

// wrap breaks text of others into lines of at most w columns.
func wrap(s string, w int) []string {
	var out []string
	for line := range strings.SplitSeq(strings.TrimRight(s, "\r\n"), "\n") {
		out = append(out, strings.Split(ansi.Wrap(clean(strings.TrimSuffix(line, "\r")), max(w, 1), ""), "\n")...)
	}
	return out
}

// fit makes lines fill exactly h rows, none wider than w.
func fit(lines []string, w, h int) []string {
	out := make([]string, max(h, 0))
	for i := range out {
		if i < len(lines) {
			out[i] = cut(lines[i], w)
		}
	}
	return out
}

// short is the part of an id that is enough to tell it from others.
func short(id string) string {
	id = clean(id)
	if len(id) > 8 {
		return id[:whole(id, 8)]
	}
	return id
}

// ago is how long something took, or how long it is since then.
func ago(d time.Duration) string {
	switch d = max(d, 0); {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

func count(n int, one, more string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, more)
}

// scroll is a place in lines that grow at their end. It stays at the end until
// somebody goes up.
type scroll struct {
	top  int
	away bool // not at the end
}

// from is the first line that shows.
func (s scroll) from(lines, h int) int {
	end := max(0, lines-max(h, 0))
	if !s.away {
		return end
	}
	return min(max(s.top, 0), end)
}

// move goes by some lines, and reports whether it would have gone past the first.
func (s *scroll) move(by, lines, h int) (above bool) {
	to := s.from(lines, h) + by
	s.top, s.away = max(to, 0), to < max(0, lines-max(h, 0))
	return to < 0
}

func (s scroll) show(lines []string, h int) []string {
	return lines[s.from(len(lines), h):]
}

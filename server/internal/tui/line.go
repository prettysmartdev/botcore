package tui

import (
	"strings"
	"unicode"

	"github.com/charmbracelet/x/ansi"
)

// line is a line of text that somebody types, with the cursor between its parts.
type line struct{ before, after string }

func (l *line) text() string { return l.before + l.after }

func (l *line) insert(s string) { l.before += strings.ReplaceAll(s, "\r\n", "\n") }

// key takes a key by its name, and the text that it stands for, if any.
func (l *line) key(name, text string) {
	switch name {
	case "left", "ctrl+b":
		i := lastCharacter(l.before)
		l.before, l.after = l.before[:i], l.before[i:]+l.after
	case "right", "ctrl+f":
		i := firstCharacter(l.after)
		l.before, l.after = l.before+l.after[:i], l.after[i:]
	case "home", "ctrl+a":
		l.before, l.after = "", l.before+l.after
	case "end", "ctrl+e":
		l.before, l.after = l.before+l.after, ""
	case "backspace", "ctrl+h":
		l.before = l.before[:lastCharacter(l.before)]
	case "delete", "ctrl+d":
		l.after = l.after[firstCharacter(l.after):]
	case "ctrl+u":
		l.before = ""
	case "ctrl+k":
		l.after = ""
	case "ctrl+w", "alt+backspace":
		word := strings.TrimRightFunc(l.before, unicode.IsSpace)
		l.before = word[:strings.LastIndexFunc(word, unicode.IsSpace)+1]
	default:
		l.insert(text)
	}
}

// firstCharacter is how many bytes the first character has, as people count them.
func firstCharacter(s string) int {
	c, _ := ansi.FirstGraphemeCluster(s, ansi.GraphemeWidth)
	return len(c)
}

// lastCharacter is where the last one begins.
func lastCharacter(s string) int {
	at := 0
	for at < len(s) {
		n := firstCharacter(s[at:])
		if n == 0 || at+n >= len(s) {
			break
		}
		at += n
	}
	return at
}

// show is the line in at most w columns, with the part around the cursor.
func (l *line) show(w int, cursor style) string {
	visible := func(s string) string { return clean(strings.ReplaceAll(s, "\n", "⏎")) }
	before, under, after := visible(l.before), " ", ""
	if n := firstCharacter(l.after); n > 0 {
		under, after = visible(l.after[:n]), visible(l.after[n:])
	}
	if room := max(w-ansi.StringWidth(under), 0); ansi.StringWidth(before) > room {
		before = ansi.TruncateLeft(before, ansi.StringWidth(before)-room, "")
	}
	return cut(before+cursor.Render(under)+after, w)
}

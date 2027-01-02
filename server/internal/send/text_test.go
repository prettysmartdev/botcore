package send

import (
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/server/internal/await"
)

func TestVisible(t *testing.T) {
	for in, want := range map[string]string{
		"plain ünï 漢": "plain ünï 漢", "a\nb\tc": `a\nb\tc`, "\x1b[2K\r": `\u001b[2K\u000d`, "\u202e\u200b\u00a0": `\u202e\u200b\u00a0`,
		"\u3164\ufe0f": `\u3164\ufe0f`, "\U000e0041": `\U000e0041`,
	} {
		if got := visible(in); got != want {
			t.Errorf("%q shows as %q, want %q", in, got, want)
		}
	}
}

func TestParagraphKeepsAll(t *testing.T) {
	long := strings.Repeat("ab 漢", 60)
	lines := paragraph("  ", long+"\n"+long)
	got := ""
	for i, l := range lines {
		rest := l[2:]
		if i > 0 {
			if !strings.HasPrefix(rest, "  | ") && !strings.HasPrefix(rest, "  > ") {
				t.Errorf("line %d is %q", i, l)
			}
			rest = rest[4:]
		}
		if w := len([]rune(l)); w > columns {
			t.Errorf("line %d has %d characters", i, w)
		}
		got += rest
	}
	if got != long+long {
		t.Errorf("something is missing: %q", got)
	}
}

// What isn't a permission as expected shows whole and takes any answer.
func TestOddQuestions(t *testing.T) {
	for raw, want := range map[string]string{
		`"why?"`:       "question: why?",
		`{"text":"x"}`: "x",
		`{"text":"x","data":{"kind":"permission","options":[]}}`:                                              `"options":[]`,
		`{"text":"x","data":{"kind":"permission","options":[{"id":"a","name":"n1"},{"id":"a","name":"n2"}]}}`: `n2`,
		`{"text":"x","data":["a",1]}`: `data: ["a",1]`,
	} {
		q := &question{raw: json.RawMessage(raw)}
		if text := strings.Join(q.lines(), "\n"); !strings.Contains(text, want) || len(q.options) > 0 {
			t.Errorf("%s shows as\n%s", raw, text)
		}
	}
	q := &question{raw: json.RawMessage(`{"text":"x","data":{"kind":"permission","why":null,"tool_call":{"input":{"command":"ls","command":["rm","-rf"]},"content":[{"d":1}]},"options":[{"id":"a"}]}}`)}
	want := []string{"The agent asks:", "  x", "  why: null", "  input command: ls", `  input command: ["rm","-rf"]`, `  content: [{"d":1}]`, "The choices:", "  1) [kind not given] a"}
	if got := q.lines(); !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
}

func TestStepsAndCharacters(t *testing.T) {
	var out, log buffer
	f := &follower{o: Options{Stdout: &out, Stderr: &log}, live: true}
	show := func(key string, attempt int, text string, all bool) {
		f.step(key).shows(client.StepText{Attempt: attempt, Text: text})
		if err := f.write(all); err != nil {
			t.Fatal(err)
		}
	}
	show("a", 1, "x\xc3", false)
	if out.String() != "x" {
		t.Errorf("half a character: %q", out.String())
	}
	show("a", 1, "xü", false)
	show("b", 1, "next", false)
	show("b", 2, "other", true)
	f.endLine()
	if out.String() != "xü\nnext\nother\n" || !strings.Contains(log.String(), "began this part again") {
		t.Errorf("%q, %q", out.String(), log.String())
	}
}

// What is typed before a question is thrown away when it shows.
func TestTypedBefore(t *testing.T) {
	in, keys := io.Pipe()
	f := &follower{o: Options{Stdout: io.Discard, Stderr: io.Discard, Input: in}, live: true, keys: listen(in)}
	for range 3 { // a write returns when the line before it is kept
		if _, err := io.WriteString(keys, "1\n"); err != nil {
			t.Fatal(err)
		}
	}
	await.Until(t, "the lines", func() bool {
		f.keys.mu.Lock()
		defer f.keys.mu.Unlock()
		return len(f.keys.lines) == 3
	})
	f.questions = []*question{{key: "q", raw: json.RawMessage(`{"text":"x"}`)}}
	if err := f.next(); err != nil || f.shown == nil {
		t.Fatalf("%v, %v", err, f.shown)
	}
	if err := f.typed(t.Context()); err != nil || f.shown == nil { // it would call botcore
		t.Errorf("an early line was taken: %v", err)
	}
	_ = keys.Close()
}

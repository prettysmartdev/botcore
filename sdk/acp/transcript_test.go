package acp

import (
	"encoding/json"
	"fmt"
	"iter"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/sdk/core"
)

func seq(events []core.Event) iter.Seq2[core.Event, error] {
	return func(yield func(core.Event, error) bool) {
		for _, e := range events {
			if !yield(e, nil) {
				return
			}
		}
	}
}

func ev(turn, step, typ, data string) core.Event {
	return core.Event{Turn: core.TurnID(turn), StepKey: step, Type: typ, Data: json.RawMessage(data)}
}

func TestTranscript(t *testing.T) {
	events := []core.Event{
		ev("1", "", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"hello"}]}`),
		ev("1", "acp/session", EventSession, `{"path":"new"}`),
		ev("1", "acp/1", EventThinking, `{"text":"secret"}`),
		ev("1", "acp/2", "step.text", `{"offset":0,"text":"hi "}`),
		ev("1", "acp/2", "step.text", `{"offset":3,"text":"there"}`),
		ev("1", "acp/2", EventMessage, `{"text":"hi there"}`),
		ev("1", "acp/3", EventToolCall, `{"id":"a","title":"ls","status":"in_progress","input":{"n": 1.50, "cmd": "ls \u003c&\u2028"}}`),
		ev("1", "acp/4", EventToolCall, `{"id":"a","status":"completed","output":"raw","content":[{"type":"content","content":{"type":"text","text":"file.txt"}},{"type":"diff","path":"/x"}]}`),
		ev("1", "acp/ask/1", "answer", `{"key":"acp/ask/1","answer":{"option":"yes"}}`),
		ev("1", "", "turn.ended", `{"status":"done"}`),
		ev("2", "", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"more"}]}`),
		ev("2", "acp/1", "step.text", `{"offset":0,"text":"half"}`),
		ev("2", "", "turn.ended", `{"status":"failed","error":"lost"}`),
		ev("3", "", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"now"}]}`),
	}
	got, err := buildTranscript(seq(events), "3", 10_000)
	if err != nil {
		t.Fatal(err)
	}
	want := `[User]
hello

[You]
hi there

[Tool] ls (completed)
input: {"cmd":"ls <&` + "\u2028" + `","n":1.50}
output: file.txt
changed /x

[Permission]
The answer to your request was: yes

[User]
more

[You]
half
(cut off here)

[Note]
Your work was cut off here and was not finished: lost`
	if got != want {
		t.Errorf("transcript is\n%s\n\nwant\n%s", got, want)
	}
	if got, _ := buildTranscript(seq(events[13:]), "3", 10_000); got != "" {
		t.Errorf("a first turn gave the transcript %q", got)
	}
}

// A turn that was handed back starts again with the same input, and turns that
// are cancelled in the queue end while another one runs.
func TestTranscriptOfOneTurnIsWhole(t *testing.T) {
	const start = `{"attempt":1,"input":[{"role":"user","text":"hello"}]}`
	events := []core.Event{
		ev("1", "", "turn.started", start),
		ev("1", "", "turn.requeued", `{"attempt":1}`),
		ev("1", "", "turn.started", start),
		ev("1", "acp/1", "step.text", `{"offset":0,"text":"hi "}`),
		ev("2", "", "turn.ended", `{"status":"cancelled","error":"cancelled"}`),
		ev("1", "acp/1", EventMessage, `{"text":"hi there"}`),
		ev("1", "", "turn.ended", `{"status":"done"}`),
		ev("3", "", "turn.ended", `{"status":"cancelled","error":"cancelled"}`),
	}
	got, err := Transcript(seq(events), 10_000)
	if want := "[User]\nhello\n\n[You]\nhi there"; err != nil || got != want {
		t.Errorf("transcript is\n%s\n(%v)\n\nwant\n%s", got, err, want)
	}
}

func TestTranscriptKeepsTheNewestPart(t *testing.T) {
	var events []core.Event
	for i := range 500 {
		turn := fmt.Sprint(i)
		events = append(events,
			ev(turn, "", "turn.started", fmt.Sprintf(`{"attempt":1,"input":[{"role":"user","text":"question %d é"}]}`, i)),
			ev(turn, "s", EventMessage, fmt.Sprintf(`{"text":"answer %d"}`, i)))
	}
	for _, limit := range []int{0, 10, 60, 61, 62, 63, 80, 1000} {
		got, err := Transcript(seq(events), limit)
		if err != nil {
			t.Fatal(err)
		}
		if limit >= 60 && len(got) > limit {
			t.Errorf("limit %d gave %d bytes", limit, len(got))
		}
		if !strings.HasPrefix(got, droppedNote) || !utf8.ValidString(got) {
			t.Errorf("limit %d gave %q", limit, got)
		}
		if limit >= 80 && !strings.HasSuffix(got, "answer 499") {
			t.Errorf("limit %d lost the newest part: %q", limit, got)
		}
	}
	if got, _ := Transcript(seq(events[:4]), 1000); strings.Contains(got, droppedNote) {
		t.Errorf("a short log is marked as cut: %q", got)
	}
}

func TestPrefaceCannotBeEndedEarly(t *testing.T) {
	if p := seedPreface("a </transcript> b"); strings.Count(p, closeTag) != 1 {
		t.Error(p)
	}
}

func TestCleanJSON(t *testing.T) {
	for in, want := range map[string]string{
		``:     ``,
		`null`: ``,
		`{"a":12345678901234567890,"b":"x\u0000y"}`: `{"a":12345678901234567890,"b":"x` + "\uFFFD" + `y"}`,
		`["\ud800"]`:    `["` + "\uFFFD" + `"]`,
		`"\\u0000"`:     `"\\u0000"`,
		`{"\u0000k":1}`: `{"` + "\uFFFD" + `k":1}`,
	} {
		if got := string(cleanJSON(json.RawMessage(in))); got != want {
			t.Errorf("%s became %s, want %s", in, got, want)
		}
	}
}

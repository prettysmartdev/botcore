package send

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

type question struct {
	turn core.TurnID
	key  string
	raw  json.RawMessage
	// options are the IDs to choose from. Empty for a question that takes any answer.
	options []string
}

// next shows the oldest open question, if none shows. Without a terminal nobody can
// answer, and nothing here ever does by itself.
func (f *follower) next() error {
	if !f.live || f.shown != nil {
		return nil
	}
	if len(f.questions) == 0 {
		f.sayWaits()
		return nil
	}
	f.endLine()
	if f.passed && !f.paused {
		f.paused = true
		f.say("There is another question. Press Enter to see it.")
	}
	if f.passed && !f.keys.ended() {
		return nil
	}
	q := f.questions[0]
	lines := q.lines()
	if q.turn != f.turn {
		lines = append([]string{"An earlier turn of this thread has to end first, and it asks:"}, lines...)
	}
	if more := len(f.questions) - 1; more > 0 {
		lines = append(lines, fmt.Sprintf("(%d more after this one)", more))
	}
	f.say(lines...)
	if f.keys == nil {
		return f.unanswered("there is no terminal to ask in")
	}
	// What was typed before the question was there is no answer to it.
	if f.o.Forget != nil {
		f.o.Forget()
	}
	if f.keys.forget() {
		return f.unanswered("the input has ended")
	}
	f.shown = q
	f.prompt()
	return nil
}

// unanswered says how to answer the question that is open.
func (f *follower) unanswered(why string) error {
	f.say("Nothing was answered, because "+why+". The turn waits.",
		"To answer, run this in a terminal: "+f.o.command(f.th),
		"Or open the view: botcore tui")
	return ErrQuestionOpen
}

// sayWaits says once that the turn can't begin yet.
func (f *follower) sayWaits() {
	if !f.started && !f.waits && len(f.begun) > 0 {
		f.waits = true
		f.note("An earlier turn of the thread hasn't ended yet, so this one waits for it.")
	}
}

// say writes lines of a question. Each has the same beginning, and in a terminal it is
// shown in reverse, which the agent's text can't do: no control character gets through.
func (f *follower) say(lines ...string) {
	for _, l := range lines {
		fmt.Fprintln(f.o.Stderr, f.mark()+l)
	}
}

func (f *follower) mark() string {
	if f.o.Input == nil || f.o.Plain {
		return mark + " "
	}
	return "\x1b[7m" + mark + "\x1b[0m "
}

func (f *follower) prompt() {
	text := "Your answer, as JSON or else as text: "
	if n := len(f.shown.options); n > 0 {
		text = fmt.Sprintf("Your choice, a number from 1 to %d: ", n)
	}
	fmt.Fprint(f.o.Stderr, f.mark()+text)
}

// settle takes a question away that needs no answer any more.
func (f *follower) settle(turn core.TurnID, key, why string) {
	f.questions = slices.DeleteFunc(f.questions, func(q *question) bool {
		if q.turn != turn || q.key != key {
			return false
		}
		if q == f.shown {
			f.shown, f.passed = nil, true
			fmt.Fprintln(f.o.Stderr) // behind the prompt
			f.say("This question is over: " + why + ".")
		}
		return true
	})
}

// typed takes what the person typed. Without a question, it is for nobody.
func (f *follower) typed(ctx context.Context) error {
	line, ok, over := f.keys.line()
	q := f.shown
	switch {
	case q == nil:
		if ok {
			f.passed, f.paused = false, false
		}
		return nil
	case !ok && over:
		f.shown = nil
		fmt.Fprintln(f.o.Stderr)
		return f.unanswered("the input has ended")
	case !ok:
		return nil
	}
	answer, wrong := q.answer(line)
	if wrong != "" {
		f.say(wrong + " Nothing was answered.")
		f.prompt()
		return nil
	}
	// It is no longer shown, so whatever is typed from here on is not for it.
	f.shown = nil
	ctx, stop := context.WithTimeout(ctx, answerWithin)
	defer stop()
	got, err := f.c.Answer(ctx, f.th, q.turn, q.key, answer)
	switch {
	case errors.Is(err, core.ErrNotFound), errors.Is(err, core.ErrDenied):
		return err
	case err != nil:
		// It may have arrived. If so, an event says it, and else the question comes again.
		f.say("botcore didn't confirm the answer: " + visible(f.o.explain(err).Error()))
		return f.write(false)
	}
	f.questions = slices.DeleteFunc(f.questions, func(one *question) bool { return one == q })
	if !got.Accepted {
		why, ok := map[string]string{client.RefusedAnswered: "it was answered before", client.RefusedExpired: "nobody answered in time",
			client.RefusedTurnEnded: "the turn has ended"}[got.Refusal]
		if !ok {
			why = "botcore didn't say why"
		}
		f.say("The answer was not taken: " + why + ".")
	}
	return f.write(false)
}

// answer is what the line means for the question, or what is wrong with it.
func (q *question) answer(line string) (answer any, wrong string) {
	line = strings.TrimSpace(line)
	if len(q.options) > 0 {
		n, err := strconv.Atoi(line)
		if err != nil || n < 1 || n > len(q.options) {
			return nil, "That is none of the numbers."
		}
		return map[string]string{"option": q.options[n-1]}, ""
	}
	switch {
	case line == "":
		return nil, "That is empty."
	case json.Valid([]byte(line)):
		return json.RawMessage(line), ""
	}
	return line, ""
}

// lines are the whole question. Nothing in it is left out without a word.
func (q *question) lines() []string {
	q.options = nil
	var asked struct {
		Text string          `json:"text"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(q.raw, &asked) != nil || asked.Text == "" {
		return append([]string{"The agent asks:"}, field("question", q.raw)...)
	}
	out := append([]string{"The agent asks:"}, paragraph("  ", asked.Text)...)
	if lines, options := permission(asked.Data); len(options) > 0 {
		q.options = options
		return append(out, lines...)
	}
	if len(asked.Data) > 0 && string(asked.Data) != "null" {
		out = append(out, field("data", asked.Data)...)
	}
	return out
}

// permission reads the data of a question for a permission, as the runtime for ACP asks
// it. It returns no options if it is something else, or if they can't be told apart.
func permission(data json.RawMessage) (lines, options []string) {
	var p struct {
		Kind    string `json:"kind"`
		Options []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Kind string `json:"kind"`
		} `json:"options"`
	}
	if json.Unmarshal(data, &p) != nil || p.Kind != "permission" {
		return nil, nil
	}
	for _, m := range members(data) {
		switch m.key {
		case "kind", "options":
		case "tool_call":
			lines = append(lines, toolCall(m)...)
		default:
			lines = append(lines, field(m.key, m.value)...)
		}
	}
	lines = append(lines, "The choices:")
	for i, o := range p.Options {
		if o.ID == "" || slices.Contains(options, o.ID) {
			return nil, nil
		}
		options = append(options, o.ID)
		// What the choice does comes first, where its name can't pretend to be it.
		kind, name := o.Kind, o.Name
		if kind == "" {
			kind = "kind not given"
		}
		if name == "" {
			name = o.ID
		}
		lines = append(lines, paragraph("  ", fmt.Sprintf("%d) [%s] ", i+1, visible(kind))+name)...)
	}
	return lines, options
}

// toolCall is what the agent wants to do, with all that it said about it.
func toolCall(call member) (lines []string) {
	parts := members(call.value)
	if len(parts) == 0 {
		return field(call.key, call.value)
	}
	for _, m := range parts {
		switch in := members(m.value); {
		case m.key == "id", m.key == "status": // they say nothing about what it does
		case m.key == "input" && len(in) > 0:
			for _, one := range in { // such as the command and the directory
				lines = append(lines, field("input "+one.key, one.value)...)
			}
		default:
			lines = append(lines, field(m.key, m.value)...)
		}
	}
	return lines
}

// keyboard reads the lines that a person types, all the time. So it can tell those from
// before a question.
type keyboard struct {
	mu    sync.Mutex
	lines []string
	over  bool
	some  chan struct{} // there may be something
}

func listen(in io.Reader) *keyboard {
	k := &keyboard{some: make(chan struct{}, 1)}
	go func() { // a read from a terminal can't be stopped, and ends with the process
		r := bufio.NewReader(in)
		for {
			line, err := r.ReadString('\n')
			k.mu.Lock()
			if err == nil { // a line without its end was not sent
				k.lines = append(k.lines, line)
			}
			k.over = err != nil
			k.mu.Unlock()
			k.tell()
			if err != nil {
				return
			}
		}
	}()
	return k
}

func (k *keyboard) tell() {
	select {
	case k.some <- struct{}{}:
	default:
	}
}

// typed gets a value when there may be a line. It never does without a keyboard.
func (k *keyboard) typed() <-chan struct{} {
	if k == nil {
		return nil
	}
	return k.some
}

// line takes the next line, if there is one, and says whether the input has ended.
func (k *keyboard) line() (line string, ok, over bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if len(k.lines) > 0 {
		line, ok = k.lines[0], true
		k.lines = k.lines[1:]
	}
	if len(k.lines) > 0 || ok && k.over {
		k.tell()
	}
	return line, ok, k.over
}

// ended reports whether the input has ended.
func (k *keyboard) ended() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.over
}

// forget drops what was typed so far, and reports whether the input has ended.
func (k *keyboard) forget() (over bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.lines = nil
	return k.over
}

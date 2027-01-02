package send

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// answerWithin is how long botcore may take to accept an answer.
const answerWithin = 30 * time.Second

// follower writes the reply of one turn as it comes, and puts its questions to the
// person at the terminal.
type follower struct {
	o    Options
	c    *client.Client
	th   core.ThreadID
	turn core.TurnID

	texts client.Texts
	steps []*step
	// last is the step whose text was written last, and open says that its line has no
	// end yet.
	last *step
	open bool
	// live says that everything from before has come. Until then nothing is written or
	// asked: a later event can have settled it.
	live bool
	// begun are the turns that have begun and not ended, and started says that the one
	// to follow has begun.
	begun   map[core.TurnID]bool
	started bool
	waits   bool // it was said that the turn waits for another

	questions []*question // the open ones, the oldest first
	// shown is the question that the person sees now. Only it can get an answer, and no
	// text of the agent is written while it is there.
	shown *question
	// passed says that a question went away while the person could be typing. So the next
	// one only shows after a line, which can be the answer that came too late, and paused
	// that this line was asked for.
	passed, paused bool
	keys           *keyboard // nil without a terminal
}

type step struct {
	key     string
	attempt int
	text    string
	written int // how many bytes of the text
	again   bool
}

func newFollower(o Options, c *client.Client, th core.ThreadID, turn core.TurnID) *follower {
	f := &follower{o: o, c: c, th: th, turn: turn, begun: map[core.TurnID]bool{}}
	if o.Input != nil {
		f.keys = listen(o.Input)
	}
	return f
}

// got is an update or why there are no more.
type got struct {
	update client.Update
	err    error
}

// updates sends what happens in the thread, from its first event on, until ctx ends. So
// it doesn't matter what came first, this or the turn.
func (f *follower) updates(ctx context.Context) <-chan got {
	out := make(chan got)
	send := func(g got) bool {
		select {
		case out <- g:
			return true
		case <-ctx.Done():
			return false
		}
	}
	go func() {
		for {
			reload := false
			for u, err := range f.c.Subscribe(client.Thread(f.th), client.Beginning()).Updates(ctx) {
				if !send(got{u, err}) || err != nil {
					return
				}
				if reload = u.Reload; reload {
					break // read all of it again
				}
			}
			if !reload {
				send(got{err: errors.New("botcore ended the stream of the thread")})
				return
			}
		}
	}()
	return out
}

// follow works until the turn ends.
func (f *follower) follow(ctx context.Context) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	defer f.endLine()
	updates := f.updates(ctx)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case g := <-updates:
			if g.err != nil {
				if errors.Is(g.err, core.ErrNotFound) {
					return &Error{Message: "the thread was deleted"}
				}
				return g.err
			}
			if over, err := f.take(g.update); over || err != nil {
				return err
			}
		case <-f.keys.typed():
			if err := f.typed(ctx); err != nil {
				return err
			}
		}
		if err := f.next(); err != nil {
			return err
		}
	}
}

// take works off an update, and reports whether the turn has ended and how.
func (f *follower) take(u client.Update) (over bool, err error) {
	if u.Reload {
		f.texts, f.questions, f.begun, f.live = client.Texts{}, nil, map[core.TurnID]bool{}, false
	}
	f.live = f.live || u.Live
	if text, ok := f.texts.Add(u); ok && text.Turn == f.turn {
		f.step(text.StepKey).shows(text)
	}
	if u.Event != nil {
		over, err = f.event(*u.Event)
	}
	if over {
		f.live = true
	}
	return over, errors.Join(f.write(over), err)
}

// event keeps what an event changes.
func (f *follower) event(e core.Event) (over bool, err error) {
	var d struct {
		Key      string          `json:"key"`
		Question json.RawMessage `json:"question"`
		Status   string          `json:"status"`
		Error    string          `json:"error"`
	}
	switch e.Type {
	case "turn.started", "question", "question.expired", "answer", "turn.ended":
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return false, fmt.Errorf("can't read an event of the type %s: %w", e.Type, err)
		}
	}
	switch e.Type {
	case "turn.started":
		f.begun[e.Turn] = true
		f.started = f.started || e.Turn == f.turn
	case "question":
		f.questions = append(f.questions, &question{turn: e.Turn, key: d.Key, raw: d.Question})
	case "question.expired":
		f.settle(e.Turn, d.Key, "nobody answered in time")
	case "answer":
		f.settle(e.Turn, d.Key, "it has an answer")
	case "turn.ended":
		delete(f.begun, e.Turn)
		for _, q := range append([]*question(nil), f.questions...) {
			if q.turn == e.Turn {
				f.settle(q.turn, q.key, "the turn has ended")
			}
		}
		if e.Turn == f.turn {
			return true, outcome(d.Status, d.Error)
		}
	}
	return false, nil
}

// ended is a turn that didn't end well.
type ended struct{ text string }

func (e *ended) Error() string { return e.text }

func outcome(status, why string) error {
	if status == "done" {
		return nil
	}
	text := "the turn " + visible(status)
	if status == "cancelled" {
		text = "the turn was cancelled"
	}
	if why != "" {
		text += ": " + reply(why)
	}
	return &ended{text}
}

func (f *follower) step(key string) *step {
	for _, s := range f.steps {
		if s.key == key {
			return s
		}
	}
	f.steps = append(f.steps, &step{key: key})
	return f.steps[len(f.steps)-1]
}

// shows takes the text that the step has now. A new attempt begins with none.
func (s *step) shows(text client.StepText) {
	if text.Attempt > s.attempt {
		s.again = s.again || s.written > 0
		s.attempt, s.written = text.Attempt, 0
	}
	s.text = text.Text
}

// write writes the text that has come. all is for the end of the turn: before that, a
// character of which a part is missing waits for the rest.
func (f *follower) write(all bool) error {
	if !f.live || f.shown != nil {
		return nil
	}
	for _, s := range f.steps {
		part := s.text[min(s.written, len(s.text)):]
		if !all {
			part = part[:complete(part)]
		}
		if part == "" {
			continue
		}
		s.written += len(part)
		if f.last != s || s.again {
			f.endLine()
		}
		if s.again {
			f.note("The agent began this part again, so what it wrote before doesn't count:")
		}
		f.last, s.again = s, false
		if part = reply(part); part == "" {
			continue
		}
		f.open = !strings.HasSuffix(part, "\n")
		if _, err := io.WriteString(f.o.Stdout, part); err != nil {
			return fmt.Errorf("can't write the reply, and the turn goes on: %w", err)
		}
	}
	return nil
}

// complete is how much of the text has whole characters only.
func complete(s string) int {
	for i := len(s) - 1; i >= 0 && i >= len(s)-utf8.UTFMax; i-- {
		if utf8.RuneStart(s[i]) {
			if utf8.FullRuneInString(s[i:]) {
				return len(s)
			}
			return i
		}
	}
	return len(s)
}

// endLine ends the line of the reply.
func (f *follower) endLine() {
	if f.open {
		f.open = false
		fmt.Fprintln(f.o.Stdout)
	}
}

// note says something that isn't from the agent.
func (f *follower) note(text string) { fmt.Fprintln(f.o.Stderr, text) }

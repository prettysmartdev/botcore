package client

import (
	"context"
	"encoding/json"
	"iter"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// Selector says which threads a subscription covers. It is a rule and not a
// list: a thread that is created later is covered at once. Make one with
// Thread, Tree, Under or AnyOf.
type Selector struct{ s wire.Selector }

// Thread selects one thread.
func Thread(id core.ThreadID) Selector { return Selector{wire.Selector{Thread: id}} }

// Tree selects the root of a tree and every thread below it.
func Tree(root core.ThreadID) Selector { return Selector{wire.Selector{Tree: root}} }

// Under selects every thread at or below a path of tiers. The first is the
// tenant, and there must be one.
func Under(tiers ...string) Selector { return Selector{wire.Selector{Under: tiers}} }

// AnyOf selects every thread that one of the selectors does, as one stream.
func AnyOf(selectors ...Selector) Selector {
	out := wire.Selector{AnyOf: []wire.Selector{}}
	for _, s := range selectors {
		out.AnyOf = append(out.AnyOf, s.s)
	}
	return Selector{out}
}

// From says where a subscription starts. The zero value is Now.
type From struct {
	cursor    string
	beginning bool
}

// Now starts with what is stored from now on.
func Now() From { return From{} }

// Beginning starts with the first event of every thread.
func Beginning() From { return From{beginning: true} }

// After starts right after a cursor that an earlier subscription gave, with any
// selector. An empty cursor is the same as Now.
func After(cursor string) From { return From{cursor: cursor} }

// Update is one thing that a subscription says. At most one of Event, Text and
// Reload is set. Without any, it only brings a new Cursor.
type Update struct {
	// Cursor is the place after this update. Keep the one of the last update
	// that you are done with, to go on from there later. It is empty with Text.
	Cursor string
	// Event is a stored event. Events of a thread come in the order of their
	// Seq. After a restart from an older cursor, the same one can come again.
	Event *core.Event
	// Text is text that isn't stored yet. It can be missing, and it comes again
	// in a "step.text" event. Texts puts the two together.
	Text *EarlyText
	// Reload says that the cursor was from before the store lost commits or was
	// moved. Drop what you have of these threads and read it again with Events.
	// The subscription goes on by itself with what is stored from now on, which
	// can be in both.
	Reload bool
	// Live says that everything that was stored so far has come.
	Live bool
}

// EarlyText is a piece of a step's text. Offset is where it starts in the text
// of this attempt of the step, in bytes. A higher attempt makes the text of the
// lower ones void.
type EarlyText struct {
	Thread  core.ThreadID
	Turn    core.TurnID
	StepKey string
	Attempt int
	Offset  int64
	Text    string
}

// Subscription follows a set of threads. One goroutine uses it at a time.
type Subscription struct {
	conn   *wire.Conn
	sel    Selector
	from   From
	cursor string
}

// Subscribe follows the threads that a selector covers. It doesn't connect
// until Updates is used.
func (c *Client) Subscribe(sel Selector, from From) *Subscription {
	return &Subscription{conn: c.conn, sel: sel, from: from, cursor: from.cursor}
}

// Updates returns what happens, as it happens, until ctx ends. When the
// connection breaks, it connects again and goes on where it was, without an
// error. An error is the last thing it returns: the end of ctx, a refusal by
// botcore, core.ErrNotFound if a thread that the selector names is or gets
// deleted, or that no connection could be made in the first few seconds.
//
// No span lasts as long as the subscription. Each connection that it makes is a short
// one, "client.subscribe", below the span in ctx.
//
// The loop can take its time. If it is too slow, it misses early text and
// nothing else. After it has ended, Updates can be called again and goes on
// after the last update.
func (s *Subscription) Updates(ctx context.Context) iter.Seq2[Update, error] {
	return func(yield func(Update, error) bool) {
		more := true
		err := s.conn.Subscribe(ctx, wire.Subscribe{Selector: s.sel.s, Cursor: s.cursor, Beginning: s.from.beginning && s.cursor == ""},
			func(u wire.Update) bool {
				if u.Cursor != "" {
					s.cursor = u.Cursor
				}
				more = yield(Update{Cursor: u.Cursor, Event: u.Event, Text: (*EarlyText)(u.Text), Reload: u.Reload, Live: u.Live}, nil)
				return more
			})
		if more && err != nil {
			yield(Update{}, err)
		}
	}
}

// Cursor is the place after the last update that Updates returned. It is empty
// if there was none and the subscription didn't start from a cursor.
func (s *Subscription) Cursor() string { return s.cursor }

// StepText is the text that a step has produced so far.
type StepText struct {
	Thread  core.ThreadID
	Turn    core.TurnID
	StepKey string
	Attempt int
	Text    string
	// Offset is where Text starts, in bytes. It is 0 unless the reader joined in
	// the middle and didn't read the events from before.
	Offset int64
}

type textKey struct {
	thread core.ThreadID
	turn   core.TurnID
	step   string
}

// Texts puts early and stored text together, so that nothing is missing or
// there twice. The zero value is ready. It keeps the text of turns that run and
// lets go of it when they end.
type Texts struct{ steps map[textKey]*StepText }

// Add takes an update. If that changed the text of a step, it returns the text
// and true. The text becomes empty when a step runs again.
func (t *Texts) Add(u Update) (StepText, bool) {
	switch {
	case u.Reload:
		t.steps = nil
	case u.Text != nil:
		return t.add(*u.Text, false)
	case u.Event != nil:
		return t.AddEvent(*u.Event)
	}
	return StepText{}, false
}

// AddEvent takes an event that was read another way, such as with Events.
func (t *Texts) AddEvent(e core.Event) (StepText, bool) {
	switch e.Type {
	case "turn.ended":
		for k := range t.steps {
			if k.thread == e.Thread && k.turn == e.Turn {
				delete(t.steps, k)
			}
		}
	case "step.text", "step.retried":
		var d struct {
			Attempt int    `json:"attempt"`
			Offset  int64  `json:"offset"`
			Text    string `json:"text"`
		}
		if json.Unmarshal(e.Data, &d) != nil {
			return StepText{}, false
		}
		return t.add(EarlyText{Thread: e.Thread, Turn: e.Turn, StepKey: e.StepKey, Attempt: d.Attempt, Offset: d.Offset, Text: d.Text}, true)
	}
	return StepText{}, false
}

func (t *Texts) add(p EarlyText, stored bool) (StepText, bool) {
	k := textKey{p.Thread, p.Turn, p.StepKey}
	s := t.steps[k]
	if s != nil && p.Attempt <= s.Attempt {
		if p.Attempt < s.Attempt {
			return StepText{}, false
		}
		have := s.Offset + int64(len(s.Text))
		end := p.Offset + int64(len(p.Text))
		switch {
		case end <= have:
			return StepText{}, false
		case p.Offset <= have:
			s.Text += p.Text[have-p.Offset:]
			return *s, true
		case !stored:
			return StepText{}, false // what comes before will be stored soon
		}
	}
	if !stored && p.Offset > 0 {
		return StepText{}, false // the same: its beginning is missing
	}
	had := s != nil && s.Text != ""
	s = &StepText{Thread: p.Thread, Turn: p.Turn, StepKey: p.StepKey, Attempt: p.Attempt, Offset: p.Offset, Text: p.Text}
	if t.steps == nil {
		t.steps = map[textKey]*StepText{}
	}
	t.steps[k] = s
	return *s, had || s.Text != ""
}

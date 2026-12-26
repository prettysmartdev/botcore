package feed

import (
	"context"
	"maps"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Text is a piece of early text and what a selector asks about its thread. The
// caller has checked that its runner still has the thread.
type Text struct {
	model.EarlyText
	Scope model.Scope
	Root  string
	// Arrived is when the piece came, before the check. What the store said is not
	// older.
	Arrived time.Time
}

// Text passes a piece of early text on to the readers here. Pieces of one step
// can only be joined if none is missing between them. After a gap, the text goes
// on from the new piece, and readers wait until the log has what came before.
//
// The turn can have ended since the check, and the thread can be gone. A piece
// must not follow the end of its turn, so if the feed has seen one of these, it
// drops the piece.
func (f *Feed) Text(t Text) {
	dropped := 0
	defer func() { // without the lock
		if dropped > 0 {
			f.o.Metrics.TextDropped(context.Background(), telemetry.DroppedStore, dropped)
		}
	}()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.active || t.Text == "" {
		return
	}
	if _, ok := f.gone[t.Thread]; ok {
		return // its runner hasn't heard yet
	}
	if _, ok := f.ended[t.Turn]; ok {
		return
	}
	k := stepKey{t.Thread, t.Turn, t.Step}
	s := f.texts[k]
	if s == nil {
		if !f.since.Before(t.Arrived) {
			return // it may be of something that nothing is known about here
		}
		s = &step{stepKey: k, attempt: t.Attempt, start: t.Offset, scope: t.Scope, root: t.Root}
		f.texts[k] = s
	}
	switch {
	case t.Attempt < s.attempt:
		return
	case t.Attempt > s.attempt:
		s.attempt, s.start, s.buf = t.Attempt, t.Offset, nil
	}
	end := t.Offset + int64(len(t.Text))
	switch {
	case end <= s.end():
		return
	case t.Offset > s.end():
		s.start, s.buf = t.Offset, append([]byte(nil), t.Text...)
	default:
		s.buf = append(s.buf, t.Text[s.end()-t.Offset:]...)
	}
	if len(s.buf) > maxText {
		// The store must be far behind. Go on after the gap.
		s.start, s.buf = s.end(), nil
		dropped++
		return
	}
	s.used = time.Now()
	f.readers.matching(&f.serial, s.thread, s.root, s.scope, func(r *reader) { r.pushText(s) })
}

// settle lets go of early text that an event has stored or made void.
func (f *Feed) settle(it *item) {
	if it.Type == model.EventTurnEnded {
		f.ended[it.TurnID] = time.Now()
		for k := range f.texts {
			if k.thread == it.ThreadID && k.turn == it.TurnID {
				delete(f.texts, k)
			}
		}
		return
	}
	if it.text == nil {
		return
	}
	k := stepKey{it.ThreadID, it.TurnID, it.StepKey}
	s := f.texts[k]
	switch {
	case s == nil:
		s = &step{stepKey: k, attempt: it.text.attempt, start: it.text.end, scope: it.Scope, root: it.Root}
		f.texts[k] = s
	case it.text.attempt < s.attempt:
		return
	case it.text.attempt > s.attempt:
		s.attempt, s.start, s.buf = it.text.attempt, it.text.end, nil
	case it.text.end >= s.end():
		s.start, s.buf = it.text.end, nil
	case it.text.end > s.start:
		s.buf = append([]byte(nil), s.buf[it.text.end-s.start:]...)
		s.start = it.text.end
	}
	s.used = time.Now()
}

// sweepTexts lets go of steps that have been quiet for long. Most go when
// their turn ends.
func (f *Feed) sweepTexts() {
	if time.Since(f.swept) < time.Minute {
		return
	}
	f.swept = time.Now()
	old := func(_ string, at time.Time) bool { return time.Since(at) > time.Minute }
	maps.DeleteFunc(f.gone, old)
	maps.DeleteFunc(f.ended, old)
	for k, s := range f.texts {
		if time.Since(s.used) > time.Minute {
			delete(f.texts, k)
		}
	}
}

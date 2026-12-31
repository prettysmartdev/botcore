package feed

import (
	"context"
	"maps"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Text is a piece of early text and what a selector asks about its thread. The
// instance that got it from the runner has checked that the runner still has the
// thread. It can be this one or another, and the piece can have been on its way
// for any time.
type Text struct {
	model.EarlyText
	Scope model.Scope
	Root  string
	// Seen is what the check knew of the store.
	Seen store.Seen
}

// Text passes a piece of early text on to the readers here. Pieces of one step
// can only be joined if none is missing between them. After a gap, the text goes
// on from the new piece, and readers wait until the log has what came before.
//
// The turn can have ended since the check, the step can have begun again, and the
// thread can be gone. A piece must not follow any of that, so the feed drops it if
// it has read one of these, or can't tell:
//
//   - A piece of another generation of the store is dropped.
//   - So is one of a turn whose end was read, of a thread that is known to be gone,
//     and of an attempt before the one that is known.
//   - The feed forgets, and it didn't follow the log before it began. What it can't
//     know any more lies before floor in the log, or is a delete up to deletes. A
//     piece of a step that isn't known here, whose check saw less than that, could
//     belong to something of that kind, and is dropped. A check that saw as much
//     would not have passed the piece.
//
// None of this compares two clocks, so it holds for a piece from another instance
// as it does for one from here.
func (f *Feed) Text(t Text) {
	dropped, why := 0, ""
	defer func() { // without the lock
		if dropped > 0 {
			f.o.Metrics.TextDropped(context.Background(), why, dropped)
		}
	}()
	drop := func(reason string) { dropped, why = 1, reason }
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.active || t.Text == "" {
		return
	}
	if t.Seen.Generation != f.generation {
		drop(telemetry.DroppedGeneration)
		return
	}
	if _, ok := f.gone[t.Thread]; ok {
		drop(telemetry.DroppedLate)
		return // its runner hasn't heard yet
	}
	if _, ok := f.ended[t.Turn]; ok {
		drop(telemetry.DroppedLate)
		return
	}
	k := stepKey{t.Thread, t.Turn, t.Step}
	s := f.texts[k]
	if s == nil {
		if t.Seen.At.Before(f.floor) || t.Seen.Deletes < f.deletes || f.deletes < 0 {
			drop(telemetry.DroppedUnknown)
			return // it may be of something that nothing is known about here
		}
		s = &step{stepKey: k, attempt: t.Attempt, start: t.Offset, scope: t.Scope, root: t.Root}
		f.texts[k] = s
	}
	switch {
	case t.Attempt < s.attempt:
		drop(telemetry.DroppedLate)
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
		drop(telemetry.DroppedStore)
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
	f.sweep(time.Minute)
}

// sweep lets go of what was quiet for this long: the turns that ended, the threads
// that went, and the steps. All that the feed knew of them, it had read from the log
// up to where it is now. So that is where what it can't know any more ends, for a
// piece of early text that comes later still. f is locked.
func (f *Feed) sweep(quiet time.Duration) {
	before := len(f.gone) + len(f.ended) + len(f.texts)
	old := func(_ string, at time.Time) bool { return time.Since(at) >= quiet }
	maps.DeleteFunc(f.gone, old)
	maps.DeleteFunc(f.ended, old)
	maps.DeleteFunc(f.texts, func(_ stepKey, s *step) bool { return time.Since(s.used) >= quiet })
	if len(f.gone)+len(f.ended)+len(f.texts) < before && f.floor.Before(f.to) {
		f.floor = f.to
	}
}

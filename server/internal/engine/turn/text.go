package turn

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Text takes two paths. The pieces that Text stores follow each other without
// gaps or repeats within an attempt of the step. Early only checks a piece, so
// that it can go to live readers at once.

// Text stores a piece of the text a step has produced. What is stored already
// is left out, so a repeat changes nothing.
func (t *Turns) Text(ctx context.Context, l model.Lease, turnID, key string, offset int64, text string) (int64, error) {
	var last int64
	var from source
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		last = f.Thread().LastSeq
		cur, err := f.Turn(ctx, turnID)
		if err != nil {
			return err
		}
		st, err := f.Step(ctx, turnID, key)
		if err != nil {
			return err
		}
		if cur.Status != model.TurnRunning || st == nil || st.State != model.StepBegun || st.Epoch != l.Epoch {
			return errNoText
		}
		from = source{thread: f.Thread(), attempt: st.Attempts, end: st.TextEnd}
		if offset < 0 || offset > st.TextEnd {
			return fmt.Errorf("%w: the text starts at byte %d, and step %q has stored %d", model.ErrInvalid, offset, key, st.TextEnd)
		}
		end := offset + int64(len(text))
		if end <= st.TextEnd {
			return nil
		}
		rest := text[st.TextEnd-offset:]
		if !utf8.RuneStart(rest[0]) {
			return fmt.Errorf("%w: the text of step %q isn't what was sent before", model.ErrInvalid, key)
		}
		if last, err = f.Append(ctx, turnID, key, event(model.EventStepText,
			map[string]any{"attempt": st.Attempts, "offset": st.TextEnd, "text": rest})); err != nil {
			return err
		}
		st.TextEnd, from.end = end, end
		return f.PutStep(ctx, *st)
	})
	if err == nil {
		t.early.put(textKey{l, turnID, key}, from)
	}
	return last, err
}

var errNoText = fmt.Errorf("%w: text belongs to a step that has begun and not finished, in a running turn", model.ErrInvalid)

// Early checks a piece of text that isn't stored yet, and returns it with its
// step's attempt and its thread. It reads the database only every few seconds
// for each step, when its text begins, and when the piece doesn't follow the
// last one: the step may have run again, and another instance may have been
// told. The text of a new attempt begins at 0, so its first piece never carries
// the old one. Two things can still go wrong for a moment, and the log puts both
// right:
//   - A runner that has just lost its thread gets a piece through.
//   - The new attempt's first pieces went to another instance. For up to
//     gapFor, later ones that come here carry the old attempt.
func (t *Turns) Early(ctx context.Context, l model.Lease, turnID, key string, offset int64, text string) (model.EarlyText, model.Thread, error) {
	k := textKey{l, turnID, key}
	from, ok := t.early.get(k)
	if !ok || offset == 0 || offset < from.end || offset > from.end && time.Since(from.read) > gapFor {
		from = source{read: time.Now()}
		var err error
		if from.thread, from.attempt, err = t.st.TextStep(ctx, l, turnID, key); err != nil {
			return model.EarlyText{}, model.Thread{}, err
		}
	}
	from.end = offset + int64(len(text))
	t.early.put(k, from)
	return model.EarlyText{Thread: l.Thread, Turn: turnID, Step: key, Attempt: from.attempt, Offset: offset, Text: text}, from.thread, nil
}

const (
	// earlyFor is how long a step may send early text without another check.
	earlyFor = 5 * time.Second
	// gapFor is the same after a gap in its text. Gaps are common where a
	// proxy spreads a runner's calls over instances.
	gapFor = time.Second
)

type textKey struct {
	lease     model.Lease
	turn, key string
}

type source struct {
	thread  model.Thread
	attempt int
	end     int64     // of the last piece that came here
	read    time.Time // from the database
}

// texts is a cache of the steps that send early text.
type texts struct {
	mu    sync.Mutex
	known map[textKey]source
	swept time.Time
}

func (c *texts) get(k textKey) (source, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.known[k]
	return s, ok && time.Since(s.read) < earlyFor
}

// put remembers a source, unless a newer attempt is known. Without a time, it
// was read just now.
func (c *texts) put(k textKey, s source) {
	now := time.Now()
	if s.read.IsZero() {
		s.read = now
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if now.Sub(c.swept) > earlyFor {
		c.swept = now
		maps.DeleteFunc(c.known, func(_ textKey, s source) bool { return now.Sub(s.read) >= earlyFor })
	}
	if c.known[k].attempt <= s.attempt {
		c.known[k] = s
	}
}

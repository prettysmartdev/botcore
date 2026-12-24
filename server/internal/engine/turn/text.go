package turn

import (
	"context"
	"fmt"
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
		st.TextEnd = end
		return f.PutStep(ctx, *st)
	})
	return last, err
}

var errNoText = fmt.Errorf("%w: text belongs to a step that has begun and not finished, in a running turn", model.ErrInvalid)

// Early checks a piece of text that isn't stored yet, and returns it with its
// step's attempt and its thread. It reads the database about once a second for
// each step. So a runner that has just lost its thread may get a piece through,
// which carries the older attempt then.
func (t *Turns) Early(ctx context.Context, l model.Lease, turnID, key string, offset int64, text string) (model.EarlyText, model.Thread, error) {
	from, ok := t.early.get(textKey{l, turnID, key})
	if !ok {
		var err error
		if from.thread, from.attempt, err = t.st.TextStep(ctx, l, turnID, key); err != nil {
			return model.EarlyText{}, model.Thread{}, err
		}
		t.early.put(textKey{l, turnID, key}, from)
	}
	return model.EarlyText{Thread: l.Thread, Turn: turnID, Step: key, Attempt: from.attempt, Offset: offset, Text: text}, from.thread, nil
}

// earlyFor is how long a step may send early text without another check.
const earlyFor = time.Second

type textKey struct {
	lease     model.Lease
	turn, key string
}

type source struct {
	thread  model.Thread
	attempt int
	until   time.Time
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
	return s, ok && time.Now().Before(s.until)
}

func (c *texts) forget(k textKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.known, k)
}

func (c *texts) put(k textKey, s source) {
	now := time.Now()
	s.until = now.Add(earlyFor)
	c.mu.Lock()
	defer c.mu.Unlock()
	if now.Sub(c.swept) > earlyFor {
		c.swept = now
		for k, s := range c.known {
			if !now.Before(s.until) {
				delete(c.known, k)
			}
		}
	}
	c.known[k] = s
}

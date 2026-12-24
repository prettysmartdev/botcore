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
// that it can go at once to the live readers of this instance. All others get the
// text from the log.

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
// step's attempt, and its thread's scope and root. It stores nothing, so nothing
// can check and act in one: the thread can be taken over between the check and the
// moment a reader gets the piece. But the check begins after the piece arrived, and
// so none gets through that came after the loss of the thread was committed.
// Readers drop one that was overtaken, because it has the old attempt.
func (t *Turns) Early(ctx context.Context, l model.Lease, turnID, key string, offset int64, text string) (model.EarlyText, store.TextState, error) {
	st, err := t.early.check(ctx, store.TextKey{Lease: l, Turn: turnID, Step: key})
	switch {
	case err != nil:
	case !st.Held:
		err = fmt.Errorf("%w: %q no longer holds thread %q at epoch %d", model.ErrLeaseLost, l.Owner, l.Thread, l.Epoch)
	case st.Attempt == 0:
		err = errNoText
	}
	if err != nil {
		return model.EarlyText{}, store.TextState{}, err
	}
	return model.EarlyText{Thread: l.Thread, Turn: turnID, Step: key, Attempt: st.Attempt, Offset: offset, Text: text}, st, nil
}

const (
	// checksAtOnce is how many pieces one query checks at most.
	checksAtOnce = 500
	// checkWithin is how long the query may take. Nobody waits longer for text
	// that is stored soon anyway.
	checkWithin = 2 * time.Second
)

var errNoCheck = fmt.Errorf("%w: the database did not say in time whether early text may pass", model.ErrUnavailable)

// checks asks the store about pieces of early text. One query runs at a time, and
// the next one takes all that came meanwhile. So each answer is from a query that
// began after the piece was there, and the load on the database doesn't grow with
// the number of steps that write.
type checks struct {
	ask func(context.Context, []store.TextKey) ([]store.TextState, error)

	mu      sync.Mutex
	running bool
	waiting []*batch
}

type batch struct {
	keys   []store.TextKey
	done   chan struct{} // closed when the rest is set
	states []store.TextState
	err    error
}

// check waits for the answer about one key. The end of ctx ends only the wait.
func (c *checks) check(ctx context.Context, k store.TextKey) (store.TextState, error) {
	c.mu.Lock()
	n := len(c.waiting)
	if n == 0 || len(c.waiting[n-1].keys) == checksAtOnce {
		c.waiting = append(c.waiting, &batch{done: make(chan struct{})})
		n++
	}
	b := c.waiting[n-1]
	i := len(b.keys)
	b.keys = append(b.keys, k)
	if !c.running {
		c.running = true
		go c.run()
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return store.TextState{}, ctx.Err()
	case <-b.done:
	}
	if b.err != nil {
		return store.TextState{}, b.err
	}
	return b.states[i], nil
}

// run asks until nobody waits.
func (c *checks) run() {
	for {
		c.mu.Lock()
		if len(c.waiting) == 0 {
			c.running = false
			c.mu.Unlock()
			return
		}
		b := c.waiting[0]
		c.waiting = c.waiting[1:]
		c.mu.Unlock()
		ctx, cancel := context.WithTimeoutCause(context.Background(), checkWithin, errNoCheck)
		b.states, b.err = c.ask(ctx, b.keys)
		cancel()
		close(b.done)
		if b.err == nil {
			continue
		}
		// Those who came meanwhile would wait for the same failure one after the
		// other, and more would come than go.
		c.mu.Lock()
		failed := c.waiting
		c.waiting = nil
		c.mu.Unlock()
		for _, other := range failed {
			other.err = b.err
			close(other.done)
		}
	}
}

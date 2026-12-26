package turn

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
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
	n := t.notes()
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		f = n.in(f)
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
	if err == nil {
		n.texted(ctx)
	}
	return last, err
}

var errNoText = fmt.Errorf("%w: text belongs to a step that has begun and not finished, in a running turn", model.ErrInvalid)

// Early checks a piece of text that isn't stored yet, and returns it with its
// step's attempt, and its thread's scope and root. It stores nothing, so nothing
// can check and act in one: the thread can be taken over between the check and the
// moment a reader gets the piece, or the turn can end. But the check begins after
// the piece arrived, and so none gets through that came after that was committed.
// If the step has begun again, readers drop a piece that was overtaken, because it
// has the old attempt. If the turn is over, the feed does.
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
	// checksAtOnce is how many pieces one query checks, and so how many may wait
	// for the next one.
	checksAtOnce = 1000
	// checkWithin is how long the query may take. Nobody waits longer for text
	// that is stored soon anyway.
	checkWithin = 2 * time.Second
)

var (
	errNoCheck = fmt.Errorf("%w: the database did not say in time whether early text may pass", model.ErrUnavailable)
	errStopped = fmt.Errorf("%w: botcore has stopped", model.ErrUnavailable)
	// errCrowded is no word about the database, and too common under load for a
	// line in the log each time.
	errCrowded = fmt.Errorf("newer pieces of early text took the place of this one: %w", context.DeadlineExceeded)
)

// checks asks the store about pieces of early text. One query runs at a time, and
// the next one takes all that came meanwhile. So each answer is from a query that
// began after the piece was there, and the load on the database doesn't grow with
// the number of steps that write.
//
// A database that is slow costs pieces and nothing else. Only those wait whose
// callers still do, and no more than one query takes. If there are more, the
// oldest ones go, because a preview is worth less the later it is. So whoever
// waits is asked about next, and some always get through.
type checks struct {
	ask func(context.Context, []store.TextKey) ([]store.TextState, error)
	log *slog.Logger
	// tasks have the goroutine that asks. A call that ends doesn't wait for it.
	tasks *pace.Tasks

	mu      sync.Mutex
	running bool
	waiting []*piece // the oldest first
}

func newChecks(ask func(context.Context, []store.TextKey) ([]store.TextState, error), log *slog.Logger) *checks {
	return &checks{ask: ask, log: log, tasks: pace.NewTasks()}
}

type piece struct {
	key   store.TextKey
	done  chan struct{} // closed when the rest is set
	state store.TextState
	err   error
}

func (p *piece) answer(st store.TextState, err error) {
	p.state, p.err = st, err
	close(p.done)
}

// check waits for the answer about one key, until ctx ends.
func (c *checks) check(ctx context.Context, k store.TextKey) (store.TextState, error) {
	p := &piece{key: k, done: make(chan struct{})}
	c.mu.Lock()
	if len(c.waiting) == checksAtOnce {
		c.waiting[0].answer(store.TextState{}, errCrowded)
		c.waiting = slices.Delete(c.waiting, 0, 1)
	}
	if !c.running {
		if !c.tasks.Go(c.run) {
			c.mu.Unlock()
			return store.TextState{}, errStopped
		}
		c.running = true
	}
	c.waiting = append(c.waiting, p)
	c.mu.Unlock()
	select {
	case <-p.done:
		return p.state, p.err
	case <-ctx.Done():
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if i := slices.Index(c.waiting, p); i >= 0 {
		c.waiting = slices.Delete(c.waiting, i, i+1)
	}
	return store.TextState{}, ctx.Err()
}

// take returns all that wait. Without any, run is over.
func (c *checks) take() []*piece {
	c.mu.Lock()
	defer c.mu.Unlock()
	all := c.waiting
	c.waiting = nil
	c.running = len(all) > 0
	return all
}

// run asks until nobody waits. When life ends, all who wait get an error.
func (c *checks) run(life context.Context) {
	for {
		batch := c.take()
		if len(batch) == 0 {
			return
		}
		keys := make([]store.TextKey, len(batch))
		for i, p := range batch {
			keys[i] = p.key
		}
		ctx, cancel := context.WithTimeoutCause(life, checkWithin, errNoCheck)
		var states []store.TextState
		err := pace.Caught(c.log, "checking early text", func() (err error) { states, err = c.ask(ctx, keys); return err })
		cancel()
		if err != nil && life.Err() != nil {
			err = errStopped
		}
		if err == nil {
			for i, p := range batch {
				p.answer(states[i], nil)
			}
			continue
		}
		// Those who came meanwhile would only wait for the same failure.
		c.mu.Lock()
		batch = append(batch, c.waiting...)
		c.waiting = nil
		c.mu.Unlock()
		for _, p := range batch {
			p.answer(store.TextState{}, err)
		}
	}
}

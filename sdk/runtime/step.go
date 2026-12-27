package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

const (
	// flushEvery is how often a step's text is stored while the step runs.
	flushEvery = time.Second
	// earlyEvery is how often what is new goes to live readers before that. The
	// first piece goes at once.
	earlyEvery = 100 * time.Millisecond
	// earlyWithin is how long a piece may take, as a later one is worth more.
	earlyWithin = 500 * time.Millisecond
)

// Step is what a StepFunc can add to its step. Its methods are safe for
// concurrent use until the function returns.
type Step struct {
	turn    *turn
	key     string
	attempt int
	once    bool // the work must not be done again
	span    wire.Span

	mu       sync.Mutex
	stopped  bool
	events   []wire.NewEvent
	refs     map[string]string
	jobs     []wire.Job
	err      error // the first event or job that couldn't be encoded
	text     []byte
	stopText context.CancelFunc
	textDone chan struct{}

	// sending is held while text is on its way, and guards the ones below.
	sending sync.Mutex
	piece   string // taken from text, and not known to be stored
	offset  int64  // where piece starts
	early   int    // how much of piece went to live readers
}

// Attempt is 1 the first time the step runs, and higher on a rerun.
func (s *Step) Attempt() int { return s.attempt }

// IdempotencyKey is unique to the step and the same on every rerun. Send it with
// a request that must not take effect twice.
func (s *Step) IdempotencyKey() string { return string(s.turn.info.ID) + "/" + s.key }

// Interrupted reports whether the work of the step may have broken for a reason that
// isn't its own: the turn has to stop, or the runner stood still for too long to keep the
// thread, and every connection broke with that. A function that makes a result of a
// failure returns the error instead if this is true, so that the work is done again, or
// its outcome counts as unknown if the step is a Once step. It is always false after the
// runner stood still if the runtime can't replay, because nothing would run again.
func (s *Step) Interrupted() bool { return s.turn.ctx.Err() != nil || s.turn.lapsed() }

// Emit adds an event to the thread's log. It is stored together with the step's
// result, or not at all. id is the runtime's own id for the event and may be
// empty. If data can't be encoded as JSON, the step fails.
func (s *Step) Emit(typ, id string, data any) {
	raw, err := encode(s.turn.log, data)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	if err != nil {
		if s.err == nil {
			s.err = fmt.Errorf("encoding event %q: %w", typ, err)
		}
		return
	}
	s.events = append(s.events, wire.NewEvent{Type: typ, ID: id, Data: raw})
}

// SetRef saves an opaque value that Open gets back in Thread.Refs, such as the
// name of a sandbox. It is stored together with the step's result, or not at
// all.
func (s *Step) SetRef(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	if s.refs == nil {
		s.refs = make(map[string]string)
	}
	s.refs[key] = value
}

// Send adds a job for the app's own workers, on a queue that botcore has a
// bridge for. It is stored together with the step's result, or not at all, and
// sent after that until the queue accepts it. It can arrive twice, with the
// same id. kind is for queues whose workers go by it, and may be empty. If data
// can't be encoded as JSON, the step fails.
func (s *Step) Send(queue, kind string, data any) {
	j, err := newJob(s.turn.log, queue, kind, data)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	if err != nil {
		if s.err == nil {
			s.err = err
		}
		return
	}
	s.jobs = append(s.jobs, j)
}

func newJob(log *slog.Logger, queue, kind string, data any) (wire.Job, error) {
	raw, err := encode(log, data)
	if err != nil {
		return wire.Job{}, fmt.Errorf("encoding a job for queue %q: %w", queue, err)
	}
	return wire.Job{Queue: queue, Kind: kind, Data: raw}, nil
}

// Text adds to the text the step produces. It returns at once. The text is
// stored about once a second, and goes to live readers without that wait, so
// that they can follow a step while it runs. What a database can't store, a
// zero character, is replaced by U+FFFD.
func (s *Step) Text(chunk string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || chunk == "" {
		return
	}
	s.text = append(s.text, chunk...)
	if s.textDone == nil {
		ctx, stop := context.WithCancel(s.span.In(s.turn.ctx))
		s.stopText, s.textDone = stop, make(chan struct{})
		go s.sendText(ctx, s.textDone)
	}
}

func (s *Step) sendText(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	stored := time.Now()
	for {
		if time.Since(stored) < flushEvery {
			s.sendEarly(ctx)
		} else {
			stored = time.Now()
			if err := s.flush(ctx, false); err != nil && ctx.Err() == nil {
				// It is sent again next time, or before the commit.
				s.turn.log.Warn("sending text failed", "step", s.key, "error", err)
			}
		}
		if wire.Sleep(ctx, earlyEvery) != nil {
			return
		}
	}
}

// sendEarly sends what is new to live readers. If that fails, they get it when
// it is stored.
func (s *Step) sendEarly(ctx context.Context) {
	s.sending.Lock()
	defer s.sending.Unlock()
	s.piece += s.takeText(false)
	if s.early >= len(s.piece) {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, earlyWithin)
	defer cancel()
	from := s.early
	s.early = len(s.piece)
	// A lost lease shows in the next call that counts.
	_ = s.turn.hold.calls.EarlyText(ctx, s.turn.info.ID, s.key, s.offset+int64(from), s.piece[from:])
}

// stop ends the sending of text in the background and closes the step to
// further additions. It can be called more than once.
func (s *Step) stop() {
	s.mu.Lock()
	s.stopped = true
	stop, done := s.stopText, s.textDone
	s.mu.Unlock()
	if done != nil {
		stop()
		<-done
	}
}

// flush stores the text collected so far. After an error it sends the same piece
// again, with what came since: botcore leaves out what it has stored. all says that this
// is the last of it.
func (s *Step) flush(ctx context.Context, all bool) error {
	s.sending.Lock()
	defer s.sending.Unlock()
	s.piece += s.takeText(all)
	if s.piece == "" {
		return nil
	}
	err := s.turn.hold.calls.StreamText(ctx, s.turn.info.ID, s.key, s.offset, s.piece, all && s.once)
	if err != nil && !all && wire.IsPassing(err) {
		return err // the piece is sent again, and only the last try counts
	}
	if err := s.turn.check(err); err != nil {
		return err
	}
	s.offset += int64(len(s.piece))
	s.piece, s.early = "", 0
	return nil
}

// lastTextFor bounds the last text of a Once step, whose result waits for it.
const lastTextFor = time.Minute

// errTextLate ends the last text of a Once step.
var errTextLate = errors.New("botcore took too long to store the text")

// flushLast stores the last of the text. For a Once step it gives a passing fault some
// time, but not for ever, as the result counts for more. If the turn has to stop, the time
// is short: the runner may be about to end, and the result has to be stored before that.
func (s *Step) flushLast() error {
	owned := s.span.In(s.turn.hold.owned)
	if !s.once {
		return s.flush(owned, true)
	}
	ctx, end := context.WithCancelCause(owned)
	defer end(nil)
	late := func() { end(errTextLate) }
	defer time.AfterFunc(lastTextFor, late).Stop()
	defer context.AfterFunc(s.turn.ctx, func() { time.AfterFunc(s.turn.hold.rush, late) })()
	return s.flush(ctx, true)
}

// takeText removes and returns the collected text. Unless all is set, it leaves
// a character that hasn't arrived completely, because a piece has to be valid
// text by itself.
func (s *Step) takeText(all bool) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.text)
	if !all {
		for i := n - 1; i >= 0 && i > n-utf8.UTFMax; i-- {
			if utf8.RuneStart(s.text[i]) {
				if !utf8.FullRune(s.text[i:]) {
					n = i
				}
				break
			}
		}
	}
	piece := wire.ErrorText(string(s.text[:n]))
	s.text = append(s.text[:0], s.text[n:]...)
	return piece
}

// encode turns the step's result into JSON, and reports an event or job
// that couldn't be.
func (s *Step) encode(v any) (json.RawMessage, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	raw, err := encode(s.turn.log, v)
	if err != nil {
		return nil, &core.Error{Code: core.CodeInvalid, Message: fmt.Sprintf("encoding the result of step %q: %v", s.key, err)}
	}
	return raw, nil
}

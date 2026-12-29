package runner

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// stoppedLate is what the event EventStop says of a turn that reached the
// runtime's limit.
const stoppedLate = "turn_timeout"

// errLimit ends the context of a turn's agent when the runtime's limit is reached.
// It must not be context.DeadlineExceeded: the SDK takes that for an answer of
// botcore that didn't come in time, and a turn with a journal would then run again,
// for as long again, instead of failing.
var errLimit = errors.New("the turn has reached the runtime's turn_timeout")

// limit returns a context for the turn's agent, which is over when the turn has run
// for as long as the runtime allows, or when ctx is. over says whether the limit was
// reached, and done lets go of it.
func (s *session) limit(ctx context.Context) (limited context.Context, over func() bool, done func()) {
	limited, cancel := context.WithCancelCause(ctx)
	over = func() bool { return errors.Is(context.Cause(limited), errLimit) }
	if s.rt.cfg.TurnTimeout <= 0 {
		return limited, over, func() { cancel(nil) }
	}
	timer := time.AfterFunc(s.rt.cfg.TurnTimeout, func() { cancel(errLimit) })
	return limited, over, func() { timer.Stop(); cancel(nil) }
}

// overdue ends a turn that reached the runtime's limit. Its command was stopped by
// then. The turn fails for good, also with a journal: it would only hang again, or
// take too long again. What a failed turn leaves is stored as for any other: where
// its files are, the conversation for the next turn, and why the agent stopped.
func (s *session) overdue(ctx context.Context, t runtime.Turn, rec *recorder, recovered string) error {
	log := s.log.With("turn", t.ID())
	log.Error("the turn ran for longer than turn_timeout allows, so its command was stopped", "turn_timeout", s.rt.cfg.TurnTimeout)
	outcome := fmt.Errorf("the turn was stopped because it ran for longer than turn_timeout = %q of the runtime %q allows", short(s.rt.cfg.TurnTimeout), s.rt.cfg.Name)
	if !rec.asked {
		return outcome // nothing has run
	}
	saved := s.snap(ctx, log)
	conv := s.conversation
	var confirm func()
	_, err := s.step(ctx, t, "awman/end", 1, func(st *runtime.Step, _ int) (any, error) {
		confirm = s.point(st)
		if conv != s.stored {
			st.SetRef(RefConversation, s.ref(conv))
		}
		if rec.started {
			st.Emit(EventStop, "", Stop{Recovered: recovered, Error: stoppedLate, Unsaved: !saved})
		}
		return nil, nil
	})
	if err != nil {
		// What the refs should say stays wanted, as in finish.
		log.Error("could not store how the turn ended; its refs are stored when the thread rests", "error", err)
		return outcome
	}
	s.stored = conv
	if confirm != nil {
		confirm()
	}
	return outcome
}

// short is a time as one writes it: 2h and not 2h0m0s.
func short(d time.Duration) string {
	text := d.String()
	if strings.HasSuffix(text, "m0s") {
		text = strings.TrimSuffix(text, "0s")
	}
	if strings.HasSuffix(text, "h0m") {
		text = strings.TrimSuffix(text, "0m")
	}
	return text
}

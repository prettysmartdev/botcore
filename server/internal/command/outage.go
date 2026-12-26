package command

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// outage makes one line of all that a lost database would log. Every loop of the
// engine and every call notices it by itself, and would say so each second.
//
// It reads the log rather than the calls, so that no part has to tell it
// anything. A line about an unavailable database is held back while the
// database is asked. If it answers, the trouble was that one call's, such as a
// lock, and the line is logged after all. If it doesn't, one line says so, the
// others are dropped, and another line says when it is back.
type outage struct {
	st     store.Store
	log    *slog.Logger // the one that the lines go to
	beside *pace.Tasks  // the instance's, which have the goroutine that asks
	retry  time.Duration

	mu     sync.Mutex
	asking bool
	lost   bool
	held   []heldLine
	drops  int
}

type heldLine struct {
	ctx context.Context // for what it says about the line, such as the trace
	to  slog.Handler
	r   slog.Record
}

// heldLines is how many lines wait for the first answer.
const heldLines = 100

// askTimeout is how long the database may take to answer.
const askTimeout = 5 * time.Second

// watchOutages returns a logger that writes to log. It holds nothing back once
// beside have ended.
func watchOutages(beside *pace.Tasks, st store.Store, log *slog.Logger) *slog.Logger {
	o := &outage{st: st, log: log, beside: beside, retry: time.Second}
	return slog.New(outageHandler{log.Handler(), o})
}

// takes reports whether a line is held back or dropped.
func (o *outage) takes(ctx context.Context, to slog.Handler, r slog.Record) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.beside.Ended() {
		return false
	}
	if !o.asking {
		if !o.beside.Go(o.ask) {
			return false
		}
		o.asking = true
	}
	if o.lost || len(o.held) == heldLines {
		o.drops++
	} else {
		o.held = append(o.held, heldLine{context.WithoutCancel(ctx), to, r.Clone()})
	}
	return true
}

// noAnswer reports whether an error leaves open that the database is there.
func noAnswer(err error) bool {
	return errors.Is(err, model.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, pace.ErrCaught)
}

// ask asks the database until it answers or life ends.
func (o *outage) ask(life context.Context) {
	began := time.Now()
	for {
		ctx, cancel := context.WithTimeout(life, askTimeout)
		err := pace.Caught(o.log, "asking the database whether it is there", func() error {
			_, err := o.st.Token(ctx, "") // no token has this id, so nothing is found
			return err
		})
		cancel()
		if life.Err() != nil || err == nil || !noAnswer(err) {
			break
		}
		o.mu.Lock()
		if !o.lost {
			o.lost = true
			o.drops += len(o.held)
			o.held = nil
			o.log.Error("the database is lost: calls fail and turns wait until it is back", "err", err)
		}
		o.mu.Unlock()
		pace.Sleep(life, o.retry)
	}
	o.mu.Lock()
	held, drops, lost := o.held, o.drops, o.lost
	o.held, o.drops, o.lost, o.asking = nil, 0, false, false
	o.mu.Unlock()
	if lost {
		if life.Err() == nil {
			o.log.Info("the database is back", "after", time.Since(began).Round(time.Millisecond), "dropped_lines", drops)
		}
		return
	}
	for _, h := range held {
		_ = h.to.Handle(h.ctx, h.r)
	}
	if drops > 0 {
		o.log.Warn("more lines like these were dropped", "lines", drops)
	}
}

// outageHandler gives the outage the lines that are about one.
type outageHandler struct {
	slog.Handler
	o *outage
}

func (h outageHandler) Handle(ctx context.Context, r slog.Record) error {
	about := false
	r.Attrs(func(a slog.Attr) bool {
		err, ok := a.Value.Any().(error)
		about = ok && errors.Is(err, model.ErrUnavailable)
		return !about
	})
	if about && h.o.takes(ctx, h.Handler, r) {
		return nil
	}
	return h.Handler.Handle(ctx, r)
}

func (h outageHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return outageHandler{h.Handler.WithAttrs(as), h.o}
}

func (h outageHandler) WithGroup(name string) slog.Handler {
	return outageHandler{h.Handler.WithGroup(name), h.o}
}

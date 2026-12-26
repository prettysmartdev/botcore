package engine

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// turnLog logs what became of turns, once it is committed: see store.Committed. It
// knows when a turn started only if that was here, so a line without a duration is
// about one that started at another instance or before the last start of this one.
type turnLog struct {
	log *slog.Logger

	mu      sync.Mutex
	started map[string]time.Time
}

// startedOf is how many turns are remembered. One that ends at another instance
// is never forgotten otherwise.
const startedOf = 10000

func newTurnLog(log *slog.Logger) *turnLog {
	return &turnLog{log: log, started: map[string]time.Time{}}
}

func (l *turnLog) add(changes []store.TurnChange) {
	if len(changes) == 0 || !l.log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	for _, c := range changes {
		ctx := telemetry.Resume(context.Background(), c.Trace)
		attrs := []any{"thread", c.Thread.ID, "turn", c.Turn, "tenant", c.Thread.Scope.Tenant(), "runtime", c.Thread.Runtime}
		switch c.Status {
		case model.TurnRunning:
			l.start(c.Turn)
			l.log.DebugContext(ctx, model.LogTurnStarted, append(attrs, "attempt", c.Start.Attempt)...)
		case model.TurnParked:
			l.log.DebugContext(ctx, model.LogTurnParked, attrs...)
		default:
			attrs = append(attrs, "status", string(c.Status))
			if took, ok := l.end(c.Turn); ok {
				attrs = append(attrs, "duration", took.Round(time.Millisecond))
			}
			if c.ErrorBytes > 0 {
				attrs = append(attrs, "error_bytes", c.ErrorBytes)
			}
			l.log.DebugContext(ctx, model.LogTurnEnded, attrs...)
		}
	}
}

// start keeps the first start, so that a turn that parks or loses its runner has
// the whole time.
func (l *turnLog) start(turn string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.started[turn]; ok {
		return
	}
	if len(l.started) >= startedOf {
		clear(l.started)
	}
	l.started[turn] = time.Now()
}

func (l *turnLog) end(turn string) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	at, ok := l.started[turn]
	delete(l.started, turn)
	return time.Since(at), ok
}

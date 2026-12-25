package engine

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// What the log says about the life of a turn, at the debug level: "botcore
// serve" can run thousands of turns a second, and "botcore dev" shows each.
const (
	LogTurnStarted = "engine: a turn started"
	LogTurnParked  = "engine: a turn waits for an answer or for its children"
	LogTurnEnded   = "engine: a turn ended"
)

// turnChange is something that a transaction did with a turn.
type turnChange struct {
	thread  model.Thread
	turn    string
	attempt int              // if it started
	status  model.TurnStatus // running, parked or how it ended
	err     string
}

// turnLog logs what became of turns, once it is committed. It knows when a turn
// started only if that was here, so a line without a duration is about one that
// started at another instance or before the last start of this one.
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

func (l *turnLog) add(changes []turnChange) {
	if len(changes) == 0 || !l.log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	for _, c := range changes {
		attrs := []any{"thread", c.thread.ID, "turn", c.turn, "tenant", c.thread.Scope.Tenant(), "runtime", c.thread.Runtime}
		switch c.status {
		case model.TurnRunning:
			l.start(c.turn)
			l.log.Debug(LogTurnStarted, append(attrs, "attempt", c.attempt)...)
		case model.TurnParked:
			l.log.Debug(LogTurnParked, attrs...)
		default:
			attrs = append(attrs, "status", string(c.status))
			if took, ok := l.end(c.turn); ok {
				attrs = append(attrs, "duration", took.Round(time.Millisecond))
			}
			if c.err != "" {
				attrs = append(attrs, "error", c.err)
			}
			l.log.Debug(LogTurnEnded, attrs...)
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

func (f watched) StartTurn(ctx context.Context, turn, runtimeVersion string, caps model.Capabilities) (int, error) {
	n, err := f.Fenced.StartTurn(ctx, turn, runtimeVersion, caps)
	f.changed(turnChange{turn: turn, attempt: n, status: model.TurnRunning})
	return n, err
}

func (f watched) ParkTurn(ctx context.Context, turn string) error {
	f.changed(turnChange{turn: turn, status: model.TurnParked})
	return f.Fenced.ParkTurn(ctx, turn)
}

func (f watched) EndTurn(ctx context.Context, turn string, status model.TurnStatus, result json.RawMessage, errMsg string) error {
	f.changed(turnChange{turn: turn, status: status, err: errMsg})
	return f.Fenced.EndTurn(ctx, turn, status, result, errMsg)
}

func (f watched) changed(c turnChange) {
	c.thread = f.Thread()
	*f.turns = append(*f.turns, c)
}

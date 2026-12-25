package tui

import (
	"strings"
	"sync"
)

// keptLines is how much of the log the view keeps.
const keptLines = 1000

// Log keeps the last lines of a log for the view. A Write never waits for the
// view, however slow the terminal is.
type Log struct {
	mu    sync.Mutex
	lines []string
	more  chan struct{} // has a value if there are lines that lines() hasn't returned
}

// NewLog returns an empty Log.
func NewLog() *Log { return &Log{more: make(chan struct{}, 1)} }

// Write takes whole lines.
func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for line := range strings.SplitSeq(strings.TrimRight(string(p), "\n"), "\n") {
		l.lines = append(l.lines, clean(line))
	}
	if n := len(l.lines) - keptLines; n > 0 {
		l.lines = append([]string(nil), l.lines[n:]...)
	}
	select {
	case l.more <- struct{}{}:
	default:
	}
	return len(p), nil
}

func (l *Log) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

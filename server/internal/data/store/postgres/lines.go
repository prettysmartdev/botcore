package postgres

import (
	"context"
	"slices"
	"sync"
	"time"
)

// lines has a line for each thread that this process writes to or wants to write
// to, and one more for writes that also need others of its tree. Only the first in
// a line asks the database. Being first lasts for one try, so a runner that comes
// while others wait goes before them. The zero value is ready.
//
// A third kind is for a family, a parent and its children: writes of their runners
// that also need others, and missed one. They want the parent, all of them, so
// they go one by one too. But they are about different threads, so nobody waits
// there for one who pauses.
type lines struct {
	mu sync.Mutex
	of map[string]*threadLine
}

type threadLine struct {
	family bool
	in     []*standing // in the order in which they came
	busy   *standing   // the one that is at the database
}

// standing is one write in a line.
type standing struct {
	lines  *lines
	thread string
	line   *threadLine
	rank   rank
	// since is when it came, and patience how long it lets others go first.
	since    time.Time
	patience time.Duration
	// rested is false while it pauses after a try.
	rested bool
	// look tells it that something has changed.
	look chan struct{}
}

// enter stands in the thread's line. The caller leaves it in any case.
func (l *lines) enter(thread string, r rank, patience time.Duration) *standing {
	l.mu.Lock()
	defer l.mu.Unlock()
	line := l.of[thread]
	if line == nil {
		if l.of == nil {
			l.of = map[string]*threadLine{}
		}
		line = &threadLine{}
		l.of[thread] = line
	}
	at := &standing{lines: l, thread: thread, line: line, rank: r, since: time.Now(), patience: patience,
		rested: true, look: make(chan struct{}, 1)}
	line.in = append(line.in, at)
	return at
}

// enterFamily stands in the line of the family with this parent.
func (l *lines) enterFamily(parent string, r rank) *standing {
	at := l.enter(familyOf(parent), r, 0)
	l.mu.Lock()
	defer l.mu.Unlock()
	at.line.family = true
	return at
}

func familyOf(parent string) string { return parent + " and its children" }

// freed ends the pause of whoever has waited longest in the families of these
// threads, because nobody here has them any more.
func (l *lines) freed(threads []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range threads {
		if line := l.of[familyOf(id)]; line != nil && line.busy == nil {
			line.in[0].rested = true
			line.tell()
		}
	}
}

// first is who goes next: a runner before others, unless one of those has waited
// for so long that it counts as one, and then whoever came first.
func (l *threadLine) first() *standing {
	if l.family {
		if i := slices.IndexFunc(l.in, func(at *standing) bool { return at.rested }); i >= 0 {
			return l.in[i]
		}
		return l.in[0]
	}
	now := time.Now()
	for _, at := range l.in {
		if at.rank == runnersWrite || now.Sub(at.since) >= at.patience {
			return at
		}
	}
	return l.in[0]
}

// tell has whoever goes next look again.
func (l *threadLine) tell() {
	select {
	case l.first().look <- struct{}{}:
	default: // it is about to
	}
}

// next returns once it is this one's turn for a try, and not before the pause is
// over or somebody here has let go of the thread. False if ctx ended first.
func (at *standing) next(ctx context.Context, pause time.Duration) bool {
	at.lines.mu.Lock()
	defer at.lines.mu.Unlock()
	var over <-chan time.Time
	if pause > 0 {
		at.rested = false
		over = time.After(pause)
	}
	for ctx.Err() == nil {
		if at.line.busy == nil {
			if at.line.first() != at {
				at.line.tell()
			} else if at.rested {
				at.line.busy = at
				return true
			}
		}
		at.lines.mu.Unlock()
		rested := false
		select {
		case <-ctx.Done():
		case <-over:
			rested = true
		case <-at.look:
		}
		at.lines.mu.Lock()
		at.rested = at.rested || rested
	}
	return false
}

// rest is for after a try that missed.
func (at *standing) rest() {
	at.lines.mu.Lock()
	defer at.lines.mu.Unlock()
	at.line.busy = nil
	at.line.tell()
}

// leave gives the place in the line up. freed says that this one had the thread,
// so that it is most likely free now.
func (at *standing) leave(freed bool) {
	at.lines.mu.Lock()
	defer at.lines.mu.Unlock()
	line := at.line
	if line.busy == at {
		line.busy = nil
	}
	line.in = slices.DeleteFunc(line.in, func(other *standing) bool { return other == at })
	if len(line.in) == 0 {
		delete(at.lines.of, at.thread)
		return
	}
	if line.busy == nil {
		if freed {
			line.first().rested = true
		}
		line.tell()
	}
}

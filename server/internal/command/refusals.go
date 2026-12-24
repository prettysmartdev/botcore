package command

import (
	"log/slog"
	"sync"
	"time"
)

// refusals logs the tokens that are refused: at once, and then one line a minute
// for each address and reason, with how many there were. The token itself is
// never in it. Its id is, which is no secret.
type refusals struct {
	log *slog.Logger
	now func() time.Time

	mu   sync.Mutex
	seen map[refusal]*refusedSince
}

type refusal struct{ from, why string }

type refusedSince struct {
	told time.Time
	more int // since then
}

const (
	refusalsEvery = time.Minute
	// refusalsOf is how many addresses and reasons are told apart. The rest
	// share a line.
	refusalsOf = 1024
)

func newRefusals(log *slog.Logger) *refusals {
	return &refusals{log: log, now: time.Now, seen: map[refusal]*refusedSince{}}
}

// add counts a refused token. id is that of a token which has the form of a
// stored one.
func (r *refusals) add(remote, why, id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now, key := r.now(), refusal{host(remote), why}
	s := r.seen[key]
	if s == nil && len(r.seen) >= refusalsOf {
		for k, old := range r.seen {
			if now.Sub(old.told) >= refusalsEvery {
				delete(r.seen, k)
			}
		}
		if len(r.seen) >= refusalsOf {
			key = refusal{others, why}
			s = r.seen[key]
		}
	}
	if s == nil {
		s = &refusedSince{}
		r.seen[key] = s
	} else if now.Sub(s.told) < refusalsEvery {
		s.more++
		return
	}
	attrs := []any{"why", why, "from", key.from}
	if id != "" {
		attrs = append(attrs, "token", id)
	}
	if s.more > 0 {
		attrs = append(attrs, "more_since_last_line", s.more)
	}
	s.told, s.more = now, 0
	r.log.Warn("a token was refused", attrs...)
}

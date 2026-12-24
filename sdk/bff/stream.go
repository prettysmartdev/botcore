package bff

import (
	"cmp"
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// writeLimit is how long after the end of a stream a write to a browser that
// takes nothing can last.
const writeLimit = 15 * time.Second

// stream answers GET /events. It returns an error if nothing was written yet, so
// that the answer can be one.
func (h *Handler) stream(w http.ResponseWriter, r *http.Request, who session, s *openStream) error {
	q, err := query(r)
	if err != nil {
		return err
	}
	sel, err := selector(q["thread"], q["tree"], q["under"], who.grant)
	if err != nil {
		return err
	}
	// The header wins, because a browser's EventSource repeats its first URL.
	last := strings.ToValidUTF8(r.Header.Get("Last-Event-ID"), "\uFFFD")
	place := cmp.Or(last, q.Get("cursor"))
	from := client.After(place)
	switch q.Get("start") {
	case "", "now":
	case "beginning":
		if from == client.Now() {
			from = client.Beginning()
		}
	default:
		return invalid("start is now or beginning")
	}

	ctx, stop := context.WithCancel(r.Context())
	defer stop()
	whole := !q.Has("thread") && !q.Has("tree") && !q.Has("under")
	go h.watch(ctx, r, who, s, whole)
	type said struct {
		client.Update
		err error
	}
	// Nothing is buffered. So a browser that is slow slows the subscription down,
	// and botcore then leaves out early text.
	updates := make(chan said)
	go func() {
		defer close(updates)
		for u, err := range who.client.Subscribe(sel, from).Updates(ctx) {
			select {
			case updates <- said{u, err}:
			case <-ctx.Done():
				return
			}
		}
	}()
	first, ok := <-updates
	if first.err != nil {
		return first.err
	}
	if !ok {
		return ctx.Err()
	}

	end := time.Now().Add(h.cfg.MaxStreamAge)
	rc := http.NewResponseController(w)
	// The server's own limits are for short answers. Not every ResponseWriter has
	// them.
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(end.Add(writeLimit))
	// Someone else has to shorten the time of a write that waits for the browser, and
	// to let the login have another stream meanwhile.
	var cutting sync.WaitGroup
	cutting.Go(func() {
		old := time.NewTimer(time.Until(end))
		defer old.Stop()
		select {
		case <-s.over:
			_ = rc.SetWriteDeadline(earlier(time.Now(), end).Add(writeLimit))
		case <-old.C:
		case <-ctx.Done():
		}
		h.forget(s)
	})
	defer func() {
		stop()
		cutting.Wait()
		_ = rc.SetWriteDeadline(time.Time{}) // the connection may have another request
	}()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no") // nginx would hold the events back
	send := func(b []byte) bool {
		if _, err := w.Write(b); err != nil {
			return false // the browser has gone
		}
		if err := rc.Flush(); err != nil {
			if ctx.Err() == nil {
				h.log.Error("a stream of events can't be flushed", "err", err)
			}
			return false
		}
		return true
	}

	old := time.NewTimer(time.Until(end))
	defer old.Stop()
	quiet := time.NewTimer(h.cfg.Heartbeat)
	defer quiet.Stop()
	for next := first; ; {
		if s.isOver() {
			send(s.last(place))
			return nil
		}
		b, err := frame(next.Update)
		if next.err != nil || err != nil {
			if ctx.Err() == nil {
				if b, err = endFrame(h.refuse(r, cmp.Or(next.err, err))); err == nil {
					send(b)
				}
			}
			return nil
		}
		if !send(b) {
			return nil
		}
		place = cmp.Or(next.Cursor, place)
		quiet.Reset(h.cfg.Heartbeat)
		for waiting := true; waiting; {
			select {
			case next, ok = <-updates:
				if !ok {
					return nil
				}
				waiting = false
			case <-quiet.C:
				if !send([]byte(heartbeat)) {
					return nil
				}
				quiet.Reset(h.cfg.Heartbeat)
			case <-s.over:
				send(s.last(place))
				return nil
			case <-old.C:
				return nil
			case <-ctx.Done():
				return nil
			}
		}
	}
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// selector covers all that the parameters name. Without any, it is the scope of
// the grant.
func selector(threads, trees, unders []string, g core.Grant) (client.Selector, error) {
	var all []client.Selector
	for _, id := range threads {
		all = append(all, client.Thread(core.ThreadID(id)))
	}
	for _, id := range trees {
		all = append(all, client.Tree(core.ThreadID(id)))
	}
	for _, path := range unders {
		tiers := strings.Split(path, "/")
		for i := range tiers {
			var err error
			if tiers[i], err = unescape(tiers[i]); err != nil {
				return client.Selector{}, err
			}
		}
		all = append(all, client.Under(tiers...))
	}
	switch len(all) {
	case 0:
		return client.Under(g.Scope...), nil
	case 1:
		return all[0], nil
	}
	return client.AnyOf(all...), nil
}

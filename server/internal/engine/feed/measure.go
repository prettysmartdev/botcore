package feed

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// counts are the subscriptions, and those of them that are live.
type counts struct{ all, live atomic.Int64 }

// Readers counts the subscriptions that are live, and those that still read the
// database on their own.
func (f *Feed) Readers() (live, behind int) {
	// In this order, because a reader is in all for longer.
	live = int(f.count.live.Load())
	return live, max(int(f.count.all.Load())-live, 0)
}

// delivered records how long an event took to get to a reader. That is about those
// that came while the reader was live: how old the others are says when the reader
// came.
func (f *Feed) delivered(ctx context.Context, r *reader, it *item) {
	if f.o.Metrics == nil || it.came.Before(r.joined) {
		return
	}
	f.o.Metrics.Delivered(ctx, time.Since(it.Time))
}

// fellBehind counts a reader that has left because it was too slow.
func (f *Feed) fellBehind(ctx context.Context, r *reader) {
	f.o.Metrics.ReaderBehind(ctx)
	if r.dropped > 0 {
		f.o.Metrics.TextDropped(ctx, telemetry.DroppedReader, r.dropped)
	}
}

package queue_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue/queuetest"
)

func TestBuiltin(t *testing.T) {
	queuetest.Run(t, func(*testing.T, *dbtest.DB) driver.Queue { return nil })
}

func TestThrowaway(t *testing.T) {
	for _, m := range queuetest.Modes {
		t.Run(m.Name, func(t *testing.T) {
			t.Parallel()
			queuetest.Run(t, func(t *testing.T, _ *dbtest.DB) driver.Queue { return queuetest.NewThrowaway(t, m) })
		})
	}
}

// recorder is a driver that keeps what it is given, and stops when told to.
type recorder struct {
	info  driver.QueueInfo
	wakes []driver.Wake
	stop  chan error
}

func (r *recorder) Info() driver.QueueInfo { return r.info }

func (r *recorder) Wake(_ context.Context, _ driver.Tx, w driver.Wake) error {
	r.wakes = append(r.wakes, w)
	return nil
}

func (r *recorder) Run(ctx context.Context, _ int, _ driver.Next) error {
	select {
	case <-ctx.Done():
		return nil
	case err := <-r.stop:
		return err
	}
}

// Only a driver that can delay is given a wake for later. The time comes
// around with the sweep otherwise.
func TestSweptKeepsWakesForLater(t *testing.T) {
	for _, delays := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			src := &source{}
			d := &recorder{info: driver.QueueInfo{Delays: delays}}
			q := queue.NewSwept(d, queue.New(src, queue.Options{Sweep: sweep}))
			now, later := driver.Wake{Thread: "now"}, driver.Wake{Thread: "later", At: time.Now().Add(time.Hour)}
			due := driver.Wake{Thread: "due", At: time.Now().Add(-time.Hour)}
			for _, w := range []driver.Wake{now, later, due, {}} {
				if err := q.Wake(t.Context(), nil, w); err != nil {
					t.Fatal(err)
				}
			}
			want := 2
			if delays {
				want = 3
			}
			if len(d.wakes) != want {
				t.Fatalf("with Delays %v the driver was given %+v; want %d wakes", delays, d.wakes, want)
			}
		})
	}
}

func TestSweptReportsADriverThatStops(t *testing.T) {
	for _, end := range []error{nil, errors.New("no connection")} {
		d := &recorder{info: driver.QueueInfo{Name: "brittle"}, stop: make(chan error, 1)}
		d.stop <- end
		err := queue.NewSwept(d, queue.New(&source{}, queue.Options{})).Run(t.Context(), 1, nothing)
		if err == nil || !strings.Contains(err.Error(), "brittle") || !errors.Is(err, end) && end != nil {
			t.Errorf("Run after the driver ended with %v: %v; want an error that names the driver", end, err)
		}
	}
}

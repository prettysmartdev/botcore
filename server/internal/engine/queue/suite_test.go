package queue_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue"
)

func TestBuiltin(t *testing.T) {
	queuetest.Run(t, func(*testing.T, string) driver.Queue { return nil })
}

func TestThrowaway(t *testing.T) {
	for _, m := range queuetest.Modes {
		t.Run(m.Name, func(t *testing.T) {
			t.Parallel()
			queuetest.Run(t, func(t *testing.T, _ string) driver.Queue { return queuetest.NewThrowaway(t, m) })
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

func (r *recorder) Wake(_ context.Context, w driver.Wake) error {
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

// The driver gets the wakes for threads. One without a thread only makes the
// sweep look, and both together keep to the limit.
func TestDriverGetsTheWakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, d := &source{}, &recorder{}
		q, _ := start(t, src, queue.Options{Driver: d}, 1, nothing)
		src.looked(t, 1)
		w := driver.Wake{Thread: "a", Tenant: "acme"}
		if err := q.Wake(t.Context(), w); err != nil {
			t.Fatal(err)
		}
		src.looked(t, 1)
		wake(t, q)
		src.looked(t, 2)
		time.Sleep(sweep)
		src.looked(t, 3) // whatever the driver does
		if !slices.Equal(d.wakes, []driver.Wake{w}) {
			t.Fatalf("the driver was given %+v; want %+v", d.wakes, w)
		}
	})
}

func TestDriverThatStopsIsAnError(t *testing.T) {
	for _, end := range []error{nil, errors.New("no connection")} {
		d := &recorder{info: driver.QueueInfo{Name: "brittle"}, stop: make(chan error, 1)}
		d.stop <- end
		err := queue.New(&source{}, queue.Options{Driver: d}).Run(t.Context(), 1, nothing)
		if err == nil || !strings.Contains(err.Error(), "brittle") || !errors.Is(err, end) && end != nil {
			t.Errorf("Run after the driver ended with %v: %v; want an error that names the driver", end, err)
		}
	}
}

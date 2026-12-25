package outbox_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine/outbox"
)

// timed is an outbox that notes when it was read.
type timed struct {
	memory
	at    sync.Mutex
	began time.Time
	looks []time.Duration
}

func (m *timed) TakeOutbox(ctx context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error) {
	m.at.Lock()
	m.looks = append(m.looks, time.Since(m.began))
	m.at.Unlock()
	return m.memory.TakeOutbox(ctx, queues, redelivery, limit)
}

func seconds(all ...int) (out []time.Duration) {
	for _, s := range all {
		out = append(out, time.Duration(s)*time.Second)
	}
	return out
}

func TestHowOftenTheOutboxLooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &timed{began: time.Now()}
		// A whole batch means that there may be more.
		m.add("q", "a", "b", "c")
		b, err := outbox.New(m, testOptions(outbox.Options{Sweep: 10 * time.Second, Batch: 2,
			Targets: []outbox.Target{{Name: "x", Queues: []string{"q"}, Send: func(context.Context, string, driver.Job) error { return nil }}}}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
		defer cancel()
		time.AfterFunc(13*time.Second, func() { b.Stored([]string{"q"}) })
		b.Run(ctx)
		if want := seconds(0, 0, 10, 13, 20, 30); !slices.Equal(m.looks, want) {
			t.Errorf("it looked at %v; want %v", m.looks, want)
		}
	})
}

// A job that isn't accepted is sent again after a wait that doubles.
func TestHowLongARefusedJobWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &timed{began: time.Now()}
		m.add("q", "a")
		var sent []time.Duration
		b, err := outbox.New(m, testOptions(outbox.Options{Sweep: time.Hour, Targets: []outbox.Target{{Name: "x", Queues: []string{"q"},
			Send: func(context.Context, string, driver.Job) error {
				sent = append(sent, time.Since(m.began))
				return errors.New("no")
			}}}}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Second)
		defer cancel()
		b.Run(ctx)
		// 1, 2, 4, 8, 16, 32, 60 and 60 seconds
		if want := seconds(0, 1, 3, 7, 15, 31, 63, 123, 183, 243); !slices.Equal(sent, want) {
			t.Errorf("it was sent at %v; want %v", sent, want)
		}
	})
}

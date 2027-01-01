package natsbus

import (
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

type counted struct{ n atomic.Int64 }

func (c *counted) Wake([]byte) {}
func (c *counted) Text([]byte) { c.n.Add(1) }

// TestMeasureText says how much text one instance gives to another in a second,
// when BOTCORE_TEST_MEASURE is set. It checks nothing.
func TestMeasureText(t *testing.T) {
	if os.Getenv("BOTCORE_TEST_MEASURE") == "" {
		t.Skip("set BOTCORE_TEST_MEASURE to measure")
	}
	tab := newTable()
	a := start(t, tab, "a", Options{})
	c := &counted{}
	b := startWith(t, "b", Options{}, c, tab.beat("b"), tab.leave("b"))
	await.Until(t, "a and b to be connected", func() bool { return a.Status().Connected == 1 && b.Status().Connected == 1 })
	b.Listen(bus.OfRoot, label("root"))
	settle(t, a, b)
	msg := make([]byte, 256)
	a.Text(label("tenant"), label("root"), msg)
	await.Until(t, "the first text", func() bool {
		a.Text(label("tenant"), label("root"), msg)
		return c.n.Load() > 0
	})
	settle(t, a, b)
	time.Sleep(200 * time.Millisecond)
	for range 3 {
		const n = 200_000
		c.n.Store(0)
		began := time.Now()
		for range n {
			a.Text(label("tenant"), label("root"), msg)
		}
		a.Flush(t.Context())
		for c.n.Load() < n && time.Since(began) < 30*time.Second {
			time.Sleep(time.Millisecond)
		}
		took := time.Since(began)
		t.Logf("%d of %d texts of %d bytes in %s: %.0f in a second", c.n.Load(), n, len(msg), took.Round(time.Millisecond), float64(c.n.Load())/took.Seconds())
	}
}

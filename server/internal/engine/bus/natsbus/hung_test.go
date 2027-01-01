package natsbus

import (
	"context"
	"encoding/binary"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

// stuck passes connections on to an address until it hangs: then it keeps them
// open and passes nothing, as a machine does that has stopped but is not gone.
type stuck struct {
	ln    net.Listener
	to    string
	hangs atomic.Bool
	free  chan struct{} // closed at the end, for what waits
	conns sync.WaitGroup
}

func newStuck(t *testing.T, to string) *stuck {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &stuck{ln: ln, to: to, free: make(chan struct{})}
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", s.to)
			if err != nil {
				in.Close()
				continue
			}
			s.conns.Go(func() { s.pass(in, out) })
			s.conns.Go(func() { s.pass(out, in) })
		}
	}()
	t.Cleanup(func() { ln.Close(); close(s.free); s.conns.Wait() })
	return s
}

func (s *stuck) pass(from, to net.Conn) {
	defer from.Close()
	defer to.Close()
	buf := make([]byte, 32<<10)
	for {
		if s.hangs.Load() {
			<-s.free // it reads no more, and the sender's buffers fill
			return
		}
		n, err := from.Read(buf)
		if err != nil {
			return
		}
		if s.hangs.Load() {
			continue
		}
		if _, err := to.Write(buf[:n]); err != nil {
			return
		}
	}
}

// timed notes how long each piece of text took to arrive.
type timed struct {
	mu   sync.Mutex
	took []time.Duration
}

func (*timed) Wake([]byte) {}
func (g *timed) Text(msg []byte) {
	sent := time.Unix(0, int64(binary.BigEndian.Uint64(msg)))
	g.mu.Lock()
	g.took = append(g.took, time.Since(sent))
	g.mu.Unlock()
}

func (g *timed) all() []time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.took)
}

func (g *timed) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.took)
}

// An instance hangs: its connections stay open and it takes nothing. The text for
// it fills the buffers of the sender, and what the sender has for a healthy
// instance must not wait for that.
func TestHungInstanceDoesNotSlowTheOthers(t *testing.T) {
	const fill, measured, size = 1200, 600, 64 << 10
	tab := newTable()
	a := start(t, tab, "a", Options{})
	healthy := &timed{}
	b := startWith(t, "b", Options{}, healthy, tab.beat("b"), tab.leave("b"))
	// c is reached through what will hang. It connects to nobody itself, so that
	// all it gets comes that way.
	port, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	real := port.Addr().String()
	port.Close()
	way := newStuck(t, real)
	alone := func(ctx context.Context, address string) ([]store.Instance, error) {
		all, err := tab.beat("c")(ctx, address)
		return slices.DeleteFunc(all, func(i store.Instance) bool { return i.ID != "c" }), err
	}
	c := startWith(t, "c", Options{Listen: real, Advertise: way.ln.Addr().String()}, &timed{}, alone, tab.leave("c"))
	for _, n := range []*node{a, b} {
		await.Until(t, "a and b to hear all three", func() bool { return n.Status().State == bus.Listening && n.Status().Connected == 3 })
	}
	b.Listen(bus.OfTenant, label("acme"))
	c.Listen(bus.OfTenant, label("acme"))
	settle(t, b, c)
	msg := func() []byte {
		m := make([]byte, size)
		binary.BigEndian.PutUint64(m, uint64(time.Now().UnixNano()))
		return m
	}
	await.Until(t, "text to reach b and c", func() bool {
		a.Text(label("acme"), label("root"), msg())
		return healthy.count() > 0 && c.r.(*timed).count() > 0
	})

	// One at a time, so that each is timed alone: the next goes when b has the
	// last, or has clearly lost it.
	send := func(n int) {
		for range n {
			had := healthy.count()
			a.Text(label("acme"), label("root"), msg())
			// Poll only the count. Copying every prior timing on each poll
			// adds a growing allocation and race-detector workload to the
			// measured path, larger after filling the hung connection than
			// during the baseline. Snapshot timings only for analysis.
			for wait := time.Now(); healthy.count() == had && time.Since(wait) < 100*time.Millisecond; {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}
	// How long a piece takes while all is well. Under the race detector that is
	// more than the 2 ms itself.
	send(measured)
	baseline := healthy.all()
	if len(baseline) < measured*9/10 {
		t.Fatalf("only %d baseline pieces arrived", len(baseline))
	}
	usual := median(baseline[len(baseline)-measured*9/10:])

	way.hangs.Store(true)
	// The first ones fill what the sender keeps for the hung instance.
	send(fill)
	before := healthy.count()
	send(measured)
	if got := healthy.count() - before; got < measured*9/10 {
		t.Fatalf("%d of %d pieces reached the healthy instance", got, measured)
	}
	took := healthy.all()[before:]
	slices.Sort(took)
	at, worst, most := took[len(took)/2], took[len(took)-1], max(2*time.Millisecond, 2*usual)
	t.Logf("after %d pieces of %d KB for a hung instance, %d of %d reached the healthy one: median %s, worst %s; before it hung, median %s",
		fill, size>>10, len(took), measured, at, worst, usual)
	if at > most {
		t.Errorf("with a hung instance, text takes %s to a healthy one at the median; want at most %s", at, most)
	}
}

func median(took []time.Duration) time.Duration {
	took = slices.Clone(took)
	slices.Sort(took)
	return took[len(took)/2]
}

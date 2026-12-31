package natsbus

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

// table is the table of instances, in memory. Beat writes first and reads then,
// as the stores do.
type table struct {
	mu     sync.Mutex
	rows   map[string]store.Instance
	n      int64
	broken atomic.Bool
}

func (t *table) beat(id string) func(context.Context, string) ([]store.Instance, error) {
	return func(_ context.Context, address string) ([]store.Instance, error) {
		if t.broken.Load() {
			return nil, fmt.Errorf("the database is away")
		}
		t.mu.Lock()
		t.n++
		t.rows[id] = store.Instance{ID: id, Address: address, Seen: time.Unix(t.n, 0)}
		t.mu.Unlock()
		t.mu.Lock()
		defer t.mu.Unlock()
		var out []store.Instance
		for _, r := range t.rows {
			out = append(out, r)
		}
		return out, nil
	}
}

func (t *table) leave(id string) func(context.Context) error {
	return func(context.Context) error {
		t.mu.Lock()
		defer t.mu.Unlock()
		delete(t.rows, id)
		return nil
	}
}

// got counts what an instance receives.
type got struct {
	mu    sync.Mutex
	wakes []string
	texts []string
}

func (g *got) Wake(msg []byte) { g.mu.Lock(); g.wakes = append(g.wakes, string(msg)); g.mu.Unlock() }
func (g *got) Text(msg []byte) { g.mu.Lock(); g.texts = append(g.texts, string(msg)); g.mu.Unlock() }
func (g *got) has(text string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, t := range append(g.texts, g.wakes...) {
		if t == text {
			return true
		}
	}
	return false
}

var join = bus.Join{Name: "botcore-test", Secret: "a-secret-of-this-installation"}

type node struct {
	*Carrier
	got  *got
	r    bus.Receiver
	stop func()
}

func start(t *testing.T, tab *table, id string, o Options) *node {
	t.Helper()
	g := &got{}
	n := startWith(t, id, o, g, tab.beat(id), tab.leave(id))
	n.got = g
	return n
}

// startWith runs an instance that gives what it gets to r, with its own way to
// say that it is alive.
func startWith(t *testing.T, id string, o Options, r bus.Receiver, beat func(context.Context, string) ([]store.Instance, error), leave func(context.Context) error) *node {
	t.Helper()
	o.ID, o.Beat, o.Leave, o.Logger = id, beat, leave, slog.New(slog.DiscardHandler)
	if o.Listen == "" {
		o.Listen = "127.0.0.1:0"
	}
	if o.Every == 0 {
		o.Every = 100 * time.Millisecond
	}
	if o.TLS == nil {
		o.TLS = busTLS(t, testKey, 0)
	}
	c, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	n := &node{Carrier: c, r: r}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx, join, r) }()
	var once sync.Once
	n.stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(n.stop)
	return n
}

func newTable() *table { return &table{rows: map[string]store.Instance{}} }

func label(s string) (l bus.Label) { copy(l[:], s); return l }

func settle(t *testing.T, nodes ...*node) {
	t.Helper()
	for _, n := range nodes {
		n.Settle(t.Context())
	}
}

// Ten instances that start at the same moment find each other, and each is
// connected to each. A message for all reaches all, and text only those who listen
// to one of its labels.
func TestTenAtOnce(t *testing.T) {
	tab := newTable()
	const n = 10
	nodes := make([]*node, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { nodes[i] = start(t, tab, fmt.Sprintf("i%d", i), Options{}) })
	}
	wg.Wait()
	began := time.Now()
	for i, nd := range nodes {
		await.Until(t, fmt.Sprintf("instance %d to hear all others", i), func() bool {
			st := nd.Status()
			return st.State == bus.Listening && st.Connected == n && st.Alive == n
		})
	}
	t.Logf("%d instances were connected to each other after %s", n, time.Since(began).Round(time.Millisecond))

	acme, other, root := label("acme"), label("other"), label("root")
	nodes[1].Listen(bus.OfTenant, acme)
	nodes[2].Listen(bus.OfRoot, root)
	nodes[3].Listen(bus.OfTenant, acme)
	nodes[3].Listen(bus.OfRoot, root) // both labels, and the piece comes once... per subject that matches
	nodes[4].Listen(bus.OfTenant, other)
	settle(t, nodes...)
	// The others learn of it a moment after the server of the listener did.
	await.Until(t, "the text to arrive where somebody listens", func() bool {
		nodes[0].Text(acme, root, []byte("text"))
		return nodes[1].got.has("text") && nodes[2].got.has("text") && nodes[3].got.has("text")
	})
	nodes[0].Wake([]byte("wake"))
	for i, nd := range nodes[1:] {
		await.Until(t, fmt.Sprintf("the wake-up at instance %d", i+1), func() bool { return nd.got.has("wake") })
	}
	// The wake-up came after the text, on the same connections.
	for i, nd := range nodes {
		nd.got.mu.Lock()
		if listens := i >= 1 && i <= 3; (len(nd.got.texts) > 0) != listens {
			t.Errorf("instance %d got %d pieces of text", i, len(nd.got.texts))
		}
		if i == 0 && len(nd.got.wakes) > 0 {
			t.Errorf("the sender got its own wake-up")
		}
		nd.got.mu.Unlock()
	}

	// One that stops listening gets no more.
	nodes[1].Unlisten(bus.OfTenant, acme)
	settle(t, nodes[1])
	await.Until(t, "the others to know", func() bool {
		nodes[1].got.mu.Lock()
		before := len(nodes[1].got.texts)
		nodes[1].got.mu.Unlock()
		nodes[0].Text(acme, label("another root"), []byte("more"))
		nodes[0].Wake([]byte("after more"))
		await.Until(t, "the wake-up after it", func() bool { return nodes[1].got.has("after more") })
		nodes[1].got.mu.Lock()
		defer nodes[1].got.mu.Unlock()
		return len(nodes[1].got.texts) == before
	})

	// Any instance can go, also the first: the others stay connected to each
	// other, and hear each other.
	nodes[0].stop()
	for i, nd := range nodes[1:] {
		await.Until(t, fmt.Sprintf("instance %d to hear the nine that are left", i+1), func() bool {
			st := nd.Status()
			return st.State == bus.Listening && st.Connected == n-1 && st.Alive == n-1
		})
	}
	nodes[5].Text(acme, root, []byte("after the first went"))
	await.Until(t, "text among those that are left", func() bool {
		return nodes[2].got.has("after the first went") && nodes[3].got.has("after the first went")
	})
}

// An instance that can't be reached while it is alive makes the others say that
// they don't hear everybody, and they say that they do when it is back. Its row
// in the table is what tells them that it is alive.
func TestUnreachableInstance(t *testing.T) {
	tab := newTable()
	a := start(t, tab, "a", Options{})
	b := start(t, tab, "b", Options{})
	for _, n := range []*node{a, b} {
		await.Until(t, "both to hear each other", func() bool { return n.Status().State == bus.Listening && n.Status().Connected == 2 })
	}
	// c is alive by the table, and nobody answers at its address.
	hole, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := hole.Addr().String()
	hole.Close()
	stop := make(chan struct{})
	var beats sync.WaitGroup
	beats.Go(func() {
		for {
			_, _ = tab.beat("c")(context.Background(), address)
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	})
	for _, n := range []*node{a, b} {
		await.Until(t, "the instance to say that it doesn't hear all", func() bool {
			st := n.Status()
			return st.State == bus.Polling && st.Alive == 3 && st.Connected == 2
		})
	}
	// They still hear each other.
	b.Listen(bus.OfTenant, label("acme"))
	settle(t, b)
	await.Until(t, "text between the two", func() bool {
		a.Text(label("acme"), label("root"), []byte("text"))
		return b.got.has("text")
	})
	// It was dead after all.
	close(stop)
	beats.Wait()
	_ = tab.leave("c")(context.Background())
	for _, n := range []*node{a, b} {
		await.Until(t, "the instance to hear all again", func() bool { return n.Status().State == bus.Listening && n.Status().Alive == 2 })
	}

	// While the database is away, the connections stay.
	tab.broken.Store(true)
	time.Sleep(300 * time.Millisecond) // several looks that fail
	a.Wake([]byte("without the database"))
	await.Until(t, "a message without the database", func() bool { return b.got.has("without the database") })
	if st := a.Status(); st.State != bus.Listening || st.Connected != 2 {
		t.Errorf("without the database a says %+v", st)
	}
}

// A port that is taken costs the fast way and nothing else, and the instance
// takes it once it is free.
func TestBlockedPort(t *testing.T) {
	tab := newTable()
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := start(t, tab, "a", Options{})
	b := start(t, tab, "b", Options{Listen: taken.Addr().String()})
	await.Until(t, "b to say that it polls", func() bool { return b.Status().State == bus.Polling })
	await.Until(t, "a to be alone and fine", func() bool { st := a.Status(); return st.State == bus.Listening && st.Connected == 1 })
	b.Wake([]byte("nowhere")) // which must not block or panic
	taken.Close()
	for _, n := range []*node{a, b} {
		await.Until(t, "both to hear each other", func() bool { return n.Status().State == bus.Listening && n.Status().Connected == 2 })
	}
}

// A NATS server that doesn't know the secret can't join, whatever it calls itself,
// and a client can't connect.
func TestStrangerCannotJoin(t *testing.T) {
	tab := newTable()
	a := start(t, tab, "a", Options{})
	await.Until(t, "a to run", func() bool { return a.Status().State == bus.Listening })
	tab.mu.Lock()
	address := tab.rows["a"].Address
	tab.mu.Unlock()
	for name, secret := range map[string]string{"without-a-secret": "", "with-another-secret": "guess"} {
		route := &url.URL{Scheme: "nats", Host: address}
		if secret != "" {
			route.User = url.UserPassword(join.Name, secret)
		}
		opts := &server.Options{ServerName: "stranger", Host: "127.0.0.1", Port: server.RANDOM_PORT, NoSigs: true, NoLog: true,
			Cluster: server.ClusterOpts{Name: join.Name, Host: "127.0.0.1", Port: server.RANDOM_PORT, Username: join.Name, Password: secret},
			Routes:  []*url.URL{route}}
		srv, err := server.NewServer(opts)
		if err != nil {
			t.Fatal(err)
		}
		srv.Start()
		if !srv.ReadyForConnections(5 * time.Second) {
			t.Fatal("the stranger did not start")
		}
		// It tries every second. A friend would be in by then.
		friend := start(t, tab, "friend-"+name, Options{})
		await.Until(t, "a friend to join", func() bool { return a.Status().Connected == 2 && friend.Status().Connected == 2 })
		time.Sleep(1200 * time.Millisecond)
		if n := srv.NumRoutes(); n != 0 {
			t.Errorf("a server %s has %d connections to the instance", name, n)
		}
		friend.stop()
		srv.Shutdown()
		srv.WaitForShutdown()
	}
	await.Until(t, "a to be alone after the strangers", func() bool { return a.Status().Connected == 1 })
}

func TestAddresses(t *testing.T) {
	ok := Options{ID: "a", Beat: newTable().beat("a"), Leave: newTable().leave("a"), Logger: slog.New(slog.DiscardHandler), TLS: busTLS(t, testKey, 0)}
	for _, tc := range []struct {
		listen, advertise string
		bad               string
	}{
		{"", "", ""}, {":6222", "", ""}, {"127.0.0.1:0", "10.0.0.5:6222", ""}, {"[::]:6222", "[fd00::1]:6222", ""}, {":6222", "fd00::5:6222", ""},
		{"6222", "", "address of the bus"}, {"host:port", "", "address of the bus"}, {":70000", "", "address of the bus"},
		{":6222", "10.0.0.5", "reached at"}, {":6222", ":6222", "reached at"}, {":6222", "10.0.0.5:0", "reached at"},
	} {
		o := ok
		o.Listen, o.Advertise = tc.listen, tc.advertise
		_, err := New(o)
		if (err == nil) != (tc.bad == "") || err != nil && !strings.Contains(err.Error(), tc.bad) {
			t.Errorf("listen %q, advertise %q: %v", tc.listen, tc.advertise, err)
		}
	}
	plain := ok
	plain.TLS = nil
	if _, err := New(plain); err == nil || !strings.Contains(err.Error(), "mutual TLS") {
		t.Errorf("New without a certificate: %v", err)
	}
	if _, err := New(Options{}); err == nil {
		t.Error("New without options worked")
	}
}

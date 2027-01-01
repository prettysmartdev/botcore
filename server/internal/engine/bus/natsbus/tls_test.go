package natsbus

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

// testKey is the installation key of the instances of these tests.
var testKey = instkey.New()

// busTLS is the configuration of one instance of an installation, with a clock that
// is off by so much.
func busTLS(t testing.TB, key instkey.Key, off time.Duration) *tls.Config {
	t.Helper()
	cfg, err := key.BusTLS(func() time.Time { return time.Now().Add(off) })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func addressOf(tab *table, id string) string {
	tab.mu.Lock()
	defer tab.mu.Unlock()
	return tab.rows[id].Address
}

// Whoever is not an instance of this installation doesn't get onto the port of the bus,
// and the certificate alone decides that: not a NATS server without TLS, not one with the
// certificate of another installation, and no connection over TLS without a certificate,
// over TLS 1.2, or in plain text. Each of them knows the name of the cluster.
func TestStrangersAtThePort(t *testing.T) {
	tab := newTable()
	a := start(t, tab, "a", Options{})
	await.Until(t, "a to run", func() bool { return a.Status().State == bus.Listening })
	address := addressOf(tab, "a")

	for name, cfg := range map[string]*tls.Config{
		"without TLS":                          nil,
		"with the key of another installation": busTLS(t, instkey.New(), 0),
	} {
		opts := &server.Options{ServerName: "stranger", Host: "127.0.0.1", Port: server.RANDOM_PORT, NoSigs: true, NoLog: true,
			Cluster: server.ClusterOpts{Name: clusterName, Host: "127.0.0.1", Port: server.RANDOM_PORT, TLSConfig: cfg, TLSTimeout: 2},
			Routes:  []*url.URL{{Scheme: "nats", Host: address}}}
		srv, err := server.NewServer(opts)
		if err != nil {
			t.Fatal(err)
		}
		srv.Start()
		if !srv.ReadyForConnections(5 * time.Second) {
			t.Fatal("the stranger did not start")
		}
		// It tries every second. A friend would be in by then.
		friend := start(t, tab, "friend", Options{})
		await.Until(t, "a friend to join", func() bool { return a.Status().Connected == 2 && friend.Status().Connected == 2 })
		time.Sleep(1200 * time.Millisecond)
		if n := srv.NumRoutes(); n != 0 {
			t.Errorf("a server %s has %d connections to the instance", name, n)
		}
		friend.stop()
		srv.Shutdown()
		srv.WaitForShutdown()
		await.Until(t, "a to be alone again", func() bool { return a.Status().Connected == 1 })
	}

	// TLS 1.2, with a certificate that TLS 1.3 would take, and TLS 1.3 without one.
	old, bare := busTLS(t, testKey, 0), busTLS(t, testKey, 0)
	old.MinVersion, old.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
	bare.Certificates = nil
	for name, cfg := range map[string]*tls.Config{"TLS 1.2": old, "TLS without a certificate": bare} {
		dialer := &tls.Dialer{NetDialer: &net.Dialer{Timeout: 3 * time.Second}, Config: cfg}
		if conn, err := dialer.Dial("tcp", address); err == nil {
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := conn.Read(make([]byte, 1)); err == nil {
				t.Errorf("the port answers over %s", name)
			}
			conn.Close()
		}
	}
	// Plain text: NATS says nothing, whatever is said to it.
	for _, say := range []string{"", "CONNECT {\"user\":\"" + clientName + "\"}\r\nPING\r\n"} {
		conn, err := net.DialTimeout("tcp", address, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = conn.Write([]byte(say))
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		got, _ := io.ReadAll(conn)
		if bytes.Contains(got, []byte("INFO")) || bytes.Contains(got, []byte("PONG")) {
			t.Errorf("the port answers in plain text: %q", got)
		}
		conn.Close()
	}
	// An instance of the installation gets what NATS says first, once TLS stands.
	conn, err := (&tls.Dialer{NetDialer: &net.Dialer{Timeout: 3 * time.Second}, Config: busTLS(t, testKey, 0)}).Dial("tcp", address)
	if err != nil {
		t.Fatalf("an instance of the installation can't connect: %v", err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	first := make([]byte, 5)
	if _, err := io.ReadFull(conn, first); err != nil || string(first) != "INFO " {
		t.Errorf("after TLS, the instance says %q, %v", first, err)
	}
	if a.Status().Connected != 1 || a.Status().State != bus.Listening {
		t.Errorf("after the strangers, a is %+v", a.Status())
	}
}

// tap passes connections on to an address and keeps what goes through.
type tap struct {
	ln net.Listener
	mu sync.Mutex
	b  bytes.Buffer
}

func newTap(t *testing.T, to string) *tap {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &tap{ln: ln}
	var conns sync.WaitGroup
	pass := func(from, to net.Conn) {
		defer from.Close()
		defer to.Close()
		buf := make([]byte, 32<<10)
		for {
			n, err := from.Read(buf)
			p.mu.Lock()
			p.b.Write(buf[:n])
			p.mu.Unlock()
			if n > 0 {
				if _, werr := to.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", to)
			if err != nil {
				in.Close()
				continue
			}
			conns.Go(func() { pass(in, out) })
			conns.Go(func() { pass(out, in) })
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return p
}

func (p *tap) seen() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return bytes.Clone(p.b.Bytes())
}

// What two instances say to each other can't be read on the way: not
// the name of the cluster, not a subject and not a message.
func TestNothingToReadOnTheWire(t *testing.T) {
	tab := newTable()
	a := start(t, tab, "a", Options{})
	await.Until(t, "a to run", func() bool { return a.Status().State == bus.Listening })
	wire := newTap(t, addressOf(tab, "a"))
	// b finds a behind the tap, and a doesn't dial b: all between them goes through.
	seen := newTable()
	var b *node
	got := &got{}
	b = startWith(t, "b", Options{}, got, func(ctx context.Context, address string) ([]store.Instance, error) {
		if _, err := seen.beat("b")(ctx, address); err != nil {
			return nil, err
		}
		return []store.Instance{{ID: "a", Address: wire.ln.Addr().String()}, {ID: "b", Address: address}}, nil
	}, seen.leave("b"))
	b.got = got
	await.Until(t, "b to reach a through the tap", func() bool { return b.Status().Connected == 2 })
	b.Listen(bus.OfTenant, label("tenant-on-the-wire"))
	settle(t, a, b)
	const text = "a message that nobody on the way may read"
	await.Until(t, "the text to arrive", func() bool {
		a.Text(label("tenant-on-the-wire"), label("root-on-the-wire"), []byte(text))
		return b.got.has(text)
	})
	all := wire.seen()
	if len(all) < 500 {
		t.Fatalf("only %d bytes went through the tap", len(all))
	}
	for _, secret := range []string{`"cluster":"` + clusterName, text, "tenant-on-the-wire", "INFO ", "CONNECT", "RS+", "RMSG"} {
		if bytes.Contains(all, []byte(secret)) {
			t.Errorf("%q can be read on the wire", secret)
		}
	}
}

// Two instances whose clocks are 12 hours apart connect.
func TestClocksApart(t *testing.T) {
	tab := newTable()
	a := start(t, tab, "a", Options{TLS: busTLS(t, testKey, 0)})
	ahead := start(t, tab, "ahead", Options{TLS: busTLS(t, testKey, 12*time.Hour)})
	behind := start(t, tab, "behind", Options{TLS: busTLS(t, testKey, -12*time.Hour)})
	await.Until(t, "all three to connect", func() bool {
		return a.Status().Connected == 3 && ahead.Status().Connected == 3 && behind.Status().Connected == 3
	})
	behind.Listen(bus.OfTenant, label("t"))
	settle(t, a, ahead, behind)
	await.Until(t, "text from the one that is ahead to the one that is behind", func() bool {
		ahead.Text(label("t"), label("r"), []byte("over a day of clocks"))
		return behind.got.has("over a day of clocks")
	})
}

// An instance of another installation that knows where this one's bus is stays out,
// and the instances of this one go on hearing each other.
func TestAnotherInstallationOnTheSameNetwork(t *testing.T) {
	tab := newTable()
	a := start(t, tab, "a", Options{})
	b := start(t, tab, "b", Options{})
	await.Until(t, "a and b to connect", func() bool { return a.Status().Connected == 2 && b.Status().Connected == 2 })
	// It has the same table, as after a mistake with two installations on one database
	// could not happen, but its key is another one.
	other := start(t, tab, "other", Options{TLS: busTLS(t, instkey.New(), 0)})
	await.Until(t, "the other to run", func() bool { return other.Status().State != bus.Starting })
	time.Sleep(1500 * time.Millisecond)
	if n := other.Status().Connected; n != 1 {
		t.Errorf("an instance with another key is connected to %d", n-1)
	}
	if a.Status().Connected != 2 || b.Status().Connected != 2 {
		t.Errorf("a hears %d and b %d; want 2 each", a.Status().Connected, b.Status().Connected)
	}
	b.Listen(bus.OfTenant, label("t"))
	settle(t, a, b)
	await.Until(t, "text from a to b", func() bool {
		a.Text(label("t"), label("r"), []byte("still there"))
		return b.got.has("still there")
	})
	if other.got.has("still there") {
		t.Error("the instance with another key got the text")
	}
}

// Package natsbus carries the messages of the bus over a NATS server that runs
// inside each instance of botcore. The servers of one installation form a cluster
// in which each is connected to each, so a message goes straight to the instances
// that listen for it, and to no other.
//
// Nothing else has to run, and nothing is elected: only JetStream, the storage of
// NATS, has leaders, and it stays off. Nothing is written to disk. The instances
// find each other in the table of instances, so no address is configured.
//
// A connection between two servers is mutual TLS 1.3: each side shows a certificate
// that the authority of the installation signed, and that authority is made from the
// key of the installation, in memory, at every instance. So only instances with the
// key connect, nothing of what they say can be read on the way, and nothing has to be
// set up. So the carrier is bus.Private: the bus seals its messages only if the operator
// asks for that.
package natsbus

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

const (
	// DefaultListen is where an instance takes the connections of the others.
	DefaultListen = ":6222"
	// BeatEvery is how often an instance says that it is alive and looks who else
	// is, and Alive is how long one counts as alive after that.
	BeatEvery = 3 * time.Second
	Alive     = 10 * time.Second
	// startWithin is how long the connections to the instances that were found
	// first may take before the instance says how it stands.
	startWithin = 1500 * time.Millisecond
	// leaveWithin is how long an instance that stops tries to delete its row.
	leaveWithin = time.Second
	// The subjects. Text has the labels of its tenant and of its root, so that an
	// instance can listen to either.
	subjectWake = "bc.w"
	// An instance says its name here, so that the others know that they hear it.
	subjectHere = "bc.h"
	subjectText = "bc.t."
	// What may wait for this instance to take it. More is dropped, and the readers
	// get it from the log.
	pendingMsgs  = 16 << 10
	pendingBytes = 32 << 20
)

// tlsWithin is how long the TLS handshake of a connection between instances may take.
const tlsWithin = 5 * time.Second

// clusterName is what every botcore calls its cluster, because NATS needs a name. Who may
// join doesn't hang on it: another installation has no certificate for this one.
const clusterName = "botcore"

// clientName is how this instance calls itself at its own server.
const clientName = "self"

// restart is the wait before the server is started again after it could not be.
var restart = pace.Backoff{First: 500 * time.Millisecond, Most: 15 * time.Second, Jitter: true}

// Options configure a Carrier.
type Options struct {
	// ID names this instance among the others. It is new with each start.
	ID string
	// Listen is where the other instances connect, as host:port. Port 0 is any
	// free one.
	Listen string
	// Advertise is where they reach it, if that is not what Listen says: behind a
	// translated address, or to choose among several. Empty means the host of
	// Listen, or else an address of this machine, and the port that it listens on.
	Advertise string
	// Beat writes down that this instance is alive and reachable at an address,
	// and returns all that are alive. Leave takes it out.
	Beat  func(ctx context.Context, address string) ([]store.Instance, error)
	Leave func(ctx context.Context) error
	// TLS is for every connection between instances, in both directions: each side
	// must show a certificate that the installation's key made. instkey.Key.BusTLS
	// makes it. There is no bus without it.
	TLS *tls.Config
	// Every is BeatEvery if it is 0. It is for tests.
	Every  time.Duration
	Logger *slog.Logger
}

// Carrier is a bus.Carrier over an embedded NATS server.
type Carrier struct {
	o   Options
	log *slog.Logger

	mu sync.Mutex
	nc *nats.Conn
	// want has what to listen to, and the subscription if there is a connection.
	want map[string]*nats.Subscription
	r    bus.Receiver

	status atomic.Pointer[bus.Status]
	port   atomic.Int32 // that it listens on, for the log
}

// New checks the options. Nothing listens until Run.
func New(o Options) (*Carrier, error) {
	if o.ID == "" || o.Beat == nil || o.Leave == nil || o.Logger == nil {
		return nil, errors.New("the NATS bus needs a name for the instance, the table of instances and a logger")
	}
	if o.TLS == nil || len(o.TLS.Certificates) == 0 || o.TLS.MinVersion < tls.VersionTLS13 || o.TLS.ClientAuth < tls.RequireAnyClientCert || o.TLS.VerifyConnection == nil {
		return nil, errors.New("the NATS bus needs the certificate of this instance, which is made from the key of the installation: instances connect over mutual TLS 1.3 only")
	}
	if o.Listen == "" {
		o.Listen = DefaultListen
	}
	if _, _, err := hostPort(o.Listen, true); err != nil {
		return nil, fmt.Errorf("the address of the bus: %w", err)
	}
	if o.Advertise != "" {
		host, port, err := hostPort(o.Advertise, false)
		if err != nil {
			return nil, fmt.Errorf("the address that the bus is reached at: %w", err)
		}
		o.Advertise = net.JoinHostPort(host, strconv.Itoa(port))
	}
	if o.Every == 0 {
		o.Every = BeatEvery
	}
	c := &Carrier{o: o, log: o.Logger, want: map[string]*nats.Subscription{}}
	c.status.Store(&bus.Status{State: bus.Starting})
	return c, nil
}

// hostPort reads host:port. The host may be empty, and the port 0, where it is an
// address to listen at. An IPv6 address may come without its brackets, as where
// an address is put in front of a port without a look at it: the port is what
// follows the last colon then.
func hostPort(s string, listen bool) (string, int, error) {
	host, p, err := net.SplitHostPort(s)
	if err != nil {
		i := strings.LastIndex(s, ":")
		if i < 0 || net.ParseIP(s[:i]) == nil {
			return "", 0, fmt.Errorf("%q is not host:port", s)
		}
		host, p = s[:i], s[i+1:]
	}
	port, err := strconv.Atoi(p)
	if err != nil || port < 0 || port > 65535 || !listen && (port == 0 || host == "") {
		return "", 0, fmt.Errorf("%q is not host:port", s)
	}
	return host, port, nil
}

// Private implements bus.Private: each connection is mutual TLS from instance to
// instance, and no other server is between them.
func (c *Carrier) Private() {}

// Status implements bus.Carrier.
func (c *Carrier) Status() bus.Status { return *c.status.Load() }

// Wake implements bus.Carrier.
func (c *Carrier) Wake(msg []byte) { c.publish(subjectWake, msg) }

// Text implements bus.Carrier.
func (c *Carrier) Text(tenant, root bus.Label, msg []byte) {
	c.publish(subjectText+tenant.String()+"."+root.String(), msg)
}

func (c *Carrier) publish(subject string, msg []byte) {
	c.mu.Lock()
	nc := c.nc
	c.mu.Unlock()
	if nc != nil {
		_ = nc.Publish(subject, msg) // now or never
	}
}

func subject(of bus.Of, l bus.Label) string {
	if of == bus.OfTenant {
		return subjectText + l.String() + ".*"
	}
	return subjectText + "*." + l.String()
}

// Listen implements bus.Carrier.
func (c *Carrier) Listen(of bus.Of, l bus.Label) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := subject(of, l)
	if _, ok := c.want[s]; ok {
		return
	}
	c.want[s] = nil
	if c.nc != nil {
		c.want[s] = c.subscribe(c.nc, s)
	}
}

// Unlisten implements bus.Carrier.
func (c *Carrier) Unlisten(of bus.Of, l bus.Label) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := subject(of, l)
	if sub := c.want[s]; sub != nil {
		_ = sub.Unsubscribe()
	}
	delete(c.want, s)
}

// subscribe asks the server for the text of a subject. c is locked.
func (c *Carrier) subscribe(nc *nats.Conn, s string) *nats.Subscription {
	r := c.r
	sub, err := nc.Subscribe(s, func(m *nats.Msg) { r.Text(m.Data) })
	if err != nil {
		return nil // the connection is closing, and the next one asks again
	}
	_ = sub.SetPendingLimits(pendingMsgs, pendingBytes)
	return sub
}

// Settle implements bus.Carrier. The server of this instance has what was asked
// for when it returns, and tells the others at once.
func (c *Carrier) Settle(ctx context.Context) { c.Flush(ctx) }

// Flush implements bus.Carrier.
func (c *Carrier) Flush(ctx context.Context) {
	c.mu.Lock()
	nc := c.nc
	c.mu.Unlock()
	if nc != nil {
		_ = nc.FlushWithContext(ctx)
	}
}

// Run implements bus.Carrier. A server that can't start, because its port is
// taken or it may not listen there, is tried again, and the instance looks at the
// database meanwhile. It still says that it is alive, without an address.
func (c *Carrier) Run(ctx context.Context, r bus.Receiver) {
	c.mu.Lock()
	c.r = r
	c.mu.Unlock()
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaveWithin)
		defer cancel()
		_ = pace.Caught(c.log, "leaving the table of instances", func() error { return c.o.Leave(ctx) })
	}()
	for attempt := 1; ctx.Err() == nil; attempt++ {
		began := time.Now()
		err := pace.Caught(c.log, "running the NATS server of the bus", func() error { return c.serve(ctx) })
		if ctx.Err() != nil {
			return
		}
		c.status.Store(&bus.Status{State: bus.Polling})
		if time.Since(began) > restart.Most {
			attempt = 1
		}
		if attempt == 1 {
			c.log.Warn("bus: this instance can't run its NATS server, so it can't hear others; until it can, it looks at the database instead, and live text from other instances comes with the stored text",
				"listen", c.o.Listen, "err", err)
		}
		// The others should not look for it at an address.
		beat, cancel := context.WithTimeout(ctx, c.o.Every)
		_, _ = c.o.Beat(beat, "")
		cancel()
		pace.Sleep(ctx, restart.After(attempt))
	}
}

// options are those of the server, before it knows of another instance.
func (c *Carrier) options(password string) *server.Options {
	host, port, _ := hostPort(c.o.Listen, true)
	opts := &server.Options{
		ServerName: c.o.ID,
		// The only client is this instance itself, which is connected within the process. But
		// NATS starts no connection to another server before it listens for clients, so it
		// does, on this machine alone. That port has no TLS, so what keeps other programs of
		// the machine out is the password, which is new with each start and never leaves
		// this process.
		Host: "127.0.0.1", Port: server.RANDOM_PORT,
		// A list of users and not the one user of Username: when its routes change, NATS
		// closes every client whose name is not in a list.
		Users:  []*server.User{{Username: clientName, Password: password}},
		NoSigs: true, NoSystemAccount: true,
		MaxPayload: 1 << 20,
		// An instance that takes nothing, with its connection open, must not hold up
		// what goes to the others: by default NATS makes the sender wait for it. What
		// is for that instance is dropped meanwhile, as all is that can't go out now.
		NoFastProducerStall: true,
		PingInterval:        5 * time.Second, MaxPingsOut: 2,
		// Every connection between instances is mutual TLS 1.3, with certificates that
		// only the key of the installation makes, and nothing else is asked for. NATS would
		// open three connections between each two servers; one carries everything here,
		// because there is one account.
		Cluster: server.ClusterOpts{Name: clusterName, Host: host, Port: port, NoAdvertise: true,
			TLSConfig: c.o.TLS.Clone(), TLSTimeout: tlsWithin.Seconds(), PoolSize: 1,
			PingInterval: 5 * time.Second, MaxPingsOut: 2},
	}
	if port == 0 {
		opts.Cluster.Port = server.RANDOM_PORT
	}
	if host == "" {
		opts.Cluster.Host = "0.0.0.0"
		if ip := net.ParseIP(advertisedHost(c.o.Advertise)); ip != nil && ip.To4() == nil {
			opts.Cluster.Host = "::"
		}
	}
	return opts
}

// serve runs a server, a connection to it and the look at the other instances,
// until ctx ends or one of them fails.
func (c *Carrier) serve(ctx context.Context) error {
	password := rand.Text()
	opts := c.options(password)
	srv, err := server.NewServer(opts)
	if err != nil {
		return err
	}
	srv.SetLoggerV2(logger{c.log}, false, false, false)
	srv.Start()
	defer func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	}()
	if !srv.ReadyForConnections(5 * time.Second) {
		return fmt.Errorf("the NATS server did not begin to listen at %s", c.o.Listen)
	}
	listens := srv.ClusterAddr()
	if listens == nil {
		return fmt.Errorf("the NATS server does not listen at %s for other instances", c.o.Listen)
	}
	c.port.Store(int32(listens.Port))
	address := c.address(listens)

	nc, err := nats.Connect("", nats.InProcessServer(srv), nats.UserInfo(clientName, password), nats.Name("botcore"), nats.NoEcho(),
		nats.MaxReconnects(-1), nats.ReconnectBufSize(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		return fmt.Errorf("connect to the NATS server of this instance: %w", err)
	}
	c.mu.Lock()
	r := c.r
	c.mu.Unlock()
	wake, err := nc.Subscribe(subjectWake, func(m *nats.Msg) { r.Wake(m.Data) })
	if err != nil {
		nc.Close()
		return err
	}
	_ = wake.SetPendingLimits(pendingMsgs, pendingBytes)
	// After the one for wake-ups: an instance tells the others what it listens to
	// in this order, so whoever hears its name hears its wake-ups too.
	p := &peers{c: c, srv: srv, opts: opts, address: address, missing: map[string]time.Time{}, routes: map[string]string{},
		heard: map[string]time.Time{}, counted: map[string]bool{}}
	if _, err := nc.Subscribe(subjectHere, p.here); err != nil {
		nc.Close()
		return err
	}
	c.mu.Lock()
	c.nc = nc
	for s := range c.want {
		c.want[s] = c.subscribe(nc, s)
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.nc = nil
		for s := range c.want {
			c.want[s] = nil
		}
		c.mu.Unlock()
		nc.Close()
	}()

	p.nc = nc
	return p.run(ctx)
}

// address is where the others reach this instance.
func (c *Carrier) address(listens *net.TCPAddr) string {
	if c.o.Advertise != "" {
		return c.o.Advertise
	}
	host := listens.IP.String()
	if listens.IP.IsUnspecified() {
		host = ownAddress(listens.IP.To4() == nil && len(listens.IP) == net.IPv6len)
	}
	return net.JoinHostPort(host, strconv.Itoa(listens.Port))
}

func advertisedHost(advertise string) string {
	host, _, _ := net.SplitHostPort(advertise)
	return host
}

// ownAddress is an address of this machine that others may reach: a global one
// if there is any, of the family that it listens on first.
func ownAddress(v6 bool) string {
	addrs, _ := net.InterfaceAddrs()
	var best net.IP
	for _, a := range addrs {
		n, ok := a.(*net.IPNet)
		if !ok || n.IP.IsLoopback() || n.IP.IsLinkLocalUnicast() || !n.IP.IsGlobalUnicast() {
			continue
		}
		if is4 := n.IP.To4() != nil; best == nil || is4 != v6 && (best.To4() != nil) == v6 {
			best = n.IP
		}
	}
	if best == nil {
		return "127.0.0.1"
	}
	return best.String()
}

// peers keeps this instance connected to the others that are alive.
type peers struct {
	c       *Carrier
	srv     *server.Server
	opts    *server.Options
	address string
	// routes are the addresses that the server connects to, by instance.
	routes map[string]string
	// missing are the instances with an address that it isn't connected to, and
	// their last sign of life when that was first found. One that gives another
	// sign afterwards is alive, and can't be reached.
	missing map[string]time.Time
	away    int // how many of those were told of
	failing bool
	nc      *nats.Conn
	// heard is when each other instance last said its name here. A connection to
	// one is not enough to hear it: a message that it sends before it knows what
	// this instance listens to goes nowhere.
	mu      sync.Mutex
	heard   map[string]time.Time
	counted map[string]bool // those of the last count
	joined  uint64          // how often one was newly among them
}

// here takes the name that another instance says.
func (p *peers) here(m *nats.Msg) {
	if len(m.Data) == 0 || len(m.Data) > 64 {
		return
	}
	p.mu.Lock()
	p.heard[string(m.Data)] = time.Now()
	p.mu.Unlock()
}

func (p *peers) run(ctx context.Context) error {
	began := time.Now()
	var (
		listed []store.Instance
		said   = -1
		saidAt time.Time
		hellos int
	)
	looked := false
	look := time.NewTimer(0)
	defer look.Stop()
	// Between two looks at the table, only the connections are counted.
	tick := time.NewTicker(min(p.c.o.Every, 250*time.Millisecond))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			if !p.srv.Running() {
				return errors.New("the NATS server stopped")
			}
			// Often while somebody may be waiting to hear this instance, and
			// rarely otherwise: a connection that is new on the other side
			// alone shows here a moment later.
			if n := len(p.routed()); n != said || time.Since(saidAt) >= p.c.o.Every {
				said, saidAt = n, time.Now()
				hellos = 8
			}
			if hellos > 0 {
				hellos--
				_ = p.nc.Publish(subjectHere, []byte(p.c.o.ID))
			}
		case <-look.C:
			asking, cancel := context.WithTimeout(ctx, max(p.c.o.Every, time.Second))
			found, err := p.c.o.Beat(asking, p.address)
			cancel()
			if ctx.Err() != nil {
				return nil
			}
			look.Reset(p.c.o.Every)
			if err != nil {
				if !p.failing {
					p.failing = true
					p.c.log.Warn("bus: this instance can't read which instances are alive; it stays connected to those that it knows", "err", err)
				}
				break
			}
			p.failing = false
			listed, looked = found, true
			if err := p.connect(listed); err != nil {
				return err
			}
			p.judge(listed, true)
		}
		if !looked {
			continue
		}
		away := p.judge(listed, false)
		connected := p.connected()
		for id := range connected {
			if !p.counted[id] {
				p.joined++
			}
		}
		p.counted = connected
		st := bus.Status{State: bus.Listening, Alive: len(listed), Connected: 1 + len(connected), Joined: p.joined}
		if !slices.ContainsFunc(listed, func(i store.Instance) bool { return i.ID == p.c.o.ID }) {
			st.Alive++
		}
		switch {
		case away > 0:
			st.State = bus.Polling
		case len(p.missing) > 0 && time.Since(began) < startWithin && p.c.Status().State == bus.Starting:
			st.State = bus.Starting // the connections are being made
		}
		p.c.status.Store(&st)
	}
}

// routed are the instances that the server has a connection to, and since when.
func (p *peers) routed() map[string]time.Time {
	out := map[string]time.Time{}
	rz, err := p.srv.Routez(&server.RoutezOptions{})
	if err != nil {
		return out
	}
	for _, r := range rz.Routes {
		if r.RemoteName != "" && r.Start.After(out[r.RemoteName]) {
			out[r.RemoteName] = r.Start
		}
	}
	return out
}

// connected are the instances that this one hears: it has a connection to them,
// and they said their name over it.
func (p *peers) connected() map[string]bool {
	out := map[string]bool{}
	routed := p.routed()
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, since := range routed {
		if p.heard[id].After(since) {
			out[id] = true
		}
	}
	for id := range p.heard {
		if _, ok := routed[id]; !ok {
			delete(p.heard, id)
		}
	}
	return out
}

// connect has the server connect to the instances that are listed, and stop
// trying those that are neither listed nor connected. One that is connected is
// alive, whatever the table says: after an outage of the database, every row is
// old for a moment.
func (p *peers) connect(listed []store.Instance) error {
	connected := p.routed()
	next := map[string]string{}
	for _, i := range listed {
		if i.ID != p.c.o.ID && i.Address != "" {
			next[i.ID] = i.Address
		}
	}
	for id, address := range p.routes {
		if _, ok := next[id]; !ok && !connected[id].IsZero() {
			next[id] = address
		}
	}
	same := len(next) == len(p.routes)
	for id, address := range next {
		same = same && p.routes[id] == address
	}
	if same {
		return nil
	}
	opts := p.opts.Clone()
	opts.Routes = nil
	for _, address := range next {
		opts.Routes = append(opts.Routes, &url.URL{Scheme: "nats", Host: address})
	}
	slices.SortFunc(opts.Routes, func(a, b *url.URL) int { return strings.Compare(a.Host, b.Host) })
	if err := p.srv.ReloadOptions(opts); err != nil {
		return fmt.Errorf("tell the NATS server of the other instances: %w", err)
	}
	p.opts, p.routes = opts, next
	return nil
}

// judge counts the instances that are alive and can't be reached, and says so
// when that changes. fresh says that listed was read just now.
func (p *peers) judge(listed []store.Instance, fresh bool) int {
	connected := p.connected()
	away := 0
	var addresses []string
	seen := map[string]bool{}
	for _, i := range listed {
		if i.ID == p.c.o.ID {
			continue
		}
		seen[i.ID] = true
		first, missed := p.missing[i.ID]
		switch {
		case connected[i.ID]:
			delete(p.missing, i.ID)
		case !missed:
			p.missing[i.ID] = i.Seen
		case i.Seen.After(first):
			away++
			// One without an address runs another bus, and hears nothing here.
			addresses = append(addresses, cmp.Or(i.Address, "(an instance with another BOTCORE_BUS)"))
		}
	}
	for id := range p.missing {
		if !seen[id] {
			delete(p.missing, id)
		}
	}
	if !fresh || away == p.away {
		return away
	}
	switch others := len(seen); {
	case away == 0:
		p.c.log.Info("bus: this instance hears all other instances again", "instances", others)
	case len(connected) == 0:
		p.c.log.Warn(fmt.Sprintf("bus: this instance is alone on the bus while %d others are alive; until they can reach each other at port %d, "+
			"it looks at the database instead, and live text from them comes with the stored text", others, p.c.port.Load()),
			"address", p.address, "unreachable", addresses)
	default:
		p.c.log.Warn(fmt.Sprintf("bus: this instance can't hear %d of %d other instances that are alive; until it can reach them at port %d, "+
			"it looks at the database instead, and live text from them comes with the stored text", away, others, p.c.port.Load()),
			"address", p.address, "unreachable", addresses)
	}
	p.away = away
	return away
}

// logger passes the server's log on to botcore's. What NATS calls a notice or an
// error is mostly a connection that comes or goes, which botcore reports itself,
// so all of it is for debugging but what would end the server.
type logger struct{ log *slog.Logger }

func (l logger) Noticef(format string, v ...any) {
	l.log.Debug("bus: nats: " + fmt.Sprintf(format, v...))
}
func (l logger) Warnf(format string, v ...any) {
	l.log.Debug("bus: nats: " + fmt.Sprintf(format, v...))
}
func (l logger) Errorf(format string, v ...any) {
	l.log.Debug("bus: nats: " + fmt.Sprintf(format, v...))
}
func (l logger) Fatalf(format string, v ...any) {
	l.log.Error("bus: nats: " + fmt.Sprintf(format, v...))
}
func (l logger) Debugf(string, ...any) {}
func (l logger) Tracef(string, ...any) {}

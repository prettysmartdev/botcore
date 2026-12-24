package command

import (
	"math"
	"net/netip"
	"sync"
	"time"
)

// The most wrong tokens that one address may try: some at once, for the runners
// of a host that all start with a wrong one, and a few every second from then
// on. Botcore's own tokens can't be guessed at any speed. The one that an
// operator chose for BOTCORE_TOKEN might be.
const (
	triesAtOnce    = 30
	triesPerSecond = 5
	// triesFrom is how many addresses are told apart. The rest share one count,
	// so that nobody can fill the memory by changing addresses.
	triesFrom = 1024
)

// tries counts the wrong tokens from each address.
type tries struct {
	now func() time.Time

	mu   sync.Mutex
	from map[string]tried
}

// tried is what an address has used up, and when that was so. It gets
// triesPerSecond back.
type tried struct {
	used float64
	at   time.Time
}

func newTries() *tries { return &tries{now: time.Now, from: map[string]tried{}} }

func (t *tries) used(key string) float64 {
	b := t.from[key]
	return math.Max(0, b.used-t.now().Sub(b.at).Seconds()*triesPerSecond)
}

// tooMany reports whether an address has to wait before it may try again.
func (t *tries) tooMany(remote string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.used(t.key(remote)) > triesAtOnce-1
}

// wrong counts a wrong token.
func (t *tries) wrong(remote string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := t.key(remote)
	if key == others {
		for k := range t.from {
			if t.used(k) == 0 {
				delete(t.from, k)
			}
		}
		key = t.key(remote)
	}
	t.from[key] = tried{used: math.Min(t.used(key)+1, triesAtOnce), at: t.now()}
}

// others is the key of the addresses for which there was no room.
const others = "others"

func (t *tries) key(remote string) string {
	key := host(remote)
	if _, ok := t.from[key]; !ok && len(t.from) >= triesFrom {
		return others
	}
	return key
}

// host is who is behind a remote address: an IPv4 address, or the network of an
// IPv6 one, because every host has as many of those as it likes.
func host(remote string) string {
	ap, err := netip.ParseAddrPort(remote)
	if err != nil {
		return remote
	}
	ip := ap.Addr().Unmap().WithZone("")
	if ip.Is6() {
		if p, err := ip.Prefix(64); err == nil {
			return p.String()
		}
	}
	return ip.String()
}

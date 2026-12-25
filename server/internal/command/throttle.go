package command

import (
	"math"
	"net/netip"
	"sync"
	"time"
)

// An address may send some wrong tokens at once, for the runners of a host that
// all start with a wrong one, and a few every second from then on. The answers to
// more are held back, which slows down a caller that waits for them. Nothing is
// ever held back from a right token. So this is no protection against guessing:
// that is what the length of the tokens is for.
const (
	triesAtOnce    = 30
	triesPerSecond = 5
	refusalWait    = time.Second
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

// wrong counts a wrong token, and reports whether its address has sent too many.
func (t *tries) wrong(remote string) (tooMany bool) {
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
	used := t.used(key)
	t.from[key] = tried{used: math.Min(used+1, triesAtOnce), at: t.now()}
	return used > triesAtOnce-1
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

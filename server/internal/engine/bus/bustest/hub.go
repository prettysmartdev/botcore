// Package bustest has a bus.Carrier for tests: a hub in memory that connects
// the instances of one test, and lets the test hold messages back, cut an
// instance off, and send what a stranger would.
package bustest

import (
	"context"
	"sync"

	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

// Hub connects the carriers that it makes. Its zero value is ready.
type Hub struct {
	mu      sync.Mutex
	members []*Member
	held    []held
	holding bool
	seen    []Message
}

// Message is one that a member sent, as a stranger on the wire sees it.
type Message struct {
	From *Member
	Text bool // and not a wake-up
	// Tenant and Root are the labels of a piece of text.
	Tenant, Root bus.Label
	Data         []byte
	// To counts the members that it was delivered to.
	To int
}

type held struct {
	m    Message
	only *Member // nil is everybody who listens
}

// Member is the carrier of one instance.
type Member struct {
	hub *Hub

	mu      sync.Mutex
	r       bus.Receiver
	listens map[bus.Of]map[bus.Label]bool
	cut     bool
	// Got counts what was delivered here.
	wakes, texts, bytes int
}

// Join makes the carrier of another instance.
func (h *Hub) Join() *Member {
	m := &Member{hub: h, listens: map[bus.Of]map[bus.Label]bool{bus.OfTenant: {}, bus.OfRoot: {}}}
	h.mu.Lock()
	h.members = append(h.members, m)
	h.mu.Unlock()
	return m
}

// Hold keeps what is sent from now on, until Release.
func (h *Hub) Hold() {
	h.mu.Lock()
	h.holding = true
	h.mu.Unlock()
}

// Release delivers what was held, in its order, and holds nothing more.
func (h *Hub) Release() {
	h.mu.Lock()
	held := h.held
	h.held, h.holding = nil, false
	h.mu.Unlock()
	for _, x := range held {
		h.deliver(x.m)
	}
}

// Held is how many messages wait.
func (h *Hub) Held() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.held)
}

// Seen returns every message that was sent so far, and forgets them.
func (h *Hub) Seen() []Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	seen := h.seen
	h.seen = nil
	return seen
}

// Inject delivers a message as it is, as if a member of the cluster had sent
// it: to those who listen to its labels if it is text, and to all otherwise.
func (h *Hub) Inject(m Message) int { return h.deliver(m) }

func (h *Hub) send(m Message) {
	h.mu.Lock()
	if h.holding {
		h.held = append(h.held, held{m: m})
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	h.deliver(m)
}

func (h *Hub) deliver(m Message) int {
	h.mu.Lock()
	members := append([]*Member(nil), h.members...)
	h.mu.Unlock()
	if m.From != nil && m.From.isCut() {
		return 0
	}
	n := 0
	for _, to := range members {
		if to == m.From {
			continue
		}
		to.mu.Lock()
		r := to.r
		ok := r != nil && !to.cut && (!m.Text || to.listens[bus.OfTenant][m.Tenant] || to.listens[bus.OfRoot][m.Root])
		if ok {
			to.bytes += len(m.Data)
			if m.Text {
				to.texts++
			} else {
				to.wakes++
			}
		}
		to.mu.Unlock()
		if !ok {
			continue
		}
		n++
		if m.Text {
			r.Text(m.Data)
		} else {
			r.Wake(m.Data)
		}
	}
	m.To = n
	h.mu.Lock()
	h.seen = append(h.seen, m)
	h.mu.Unlock()
	return n
}

// Cut takes the instance off the bus, or puts it back. While it is off, it
// says that it polls, and what it sends and what is sent to it is lost.
func (m *Member) Cut(off bool) {
	m.mu.Lock()
	m.cut = off
	m.mu.Unlock()
}

func (m *Member) isCut() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cut
}

// Got is how many wake-ups and pieces of text were delivered here, and their
// bytes together.
func (m *Member) Got() (wakes, texts, bytes int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.wakes, m.texts, m.bytes
}

// Listens is how many labels the instance listens to.
func (m *Member) Listens() (tenants, roots int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.listens[bus.OfTenant]), len(m.listens[bus.OfRoot])
}

// Run implements bus.Carrier.
func (m *Member) Run(ctx context.Context, _ bus.Join, r bus.Receiver) {
	m.mu.Lock()
	m.r = r
	m.mu.Unlock()
	<-ctx.Done()
	m.mu.Lock()
	m.r = nil
	m.mu.Unlock()
}

// Wake implements bus.Carrier.
func (m *Member) Wake(msg []byte) { m.hub.send(Message{From: m, Data: msg}) }

// Text implements bus.Carrier.
func (m *Member) Text(tenant, root bus.Label, msg []byte) {
	m.hub.send(Message{From: m, Text: true, Tenant: tenant, Root: root, Data: msg})
}

// Listen implements bus.Carrier.
func (m *Member) Listen(of bus.Of, l bus.Label) {
	m.mu.Lock()
	m.listens[of][l] = true
	m.mu.Unlock()
}

// Unlisten implements bus.Carrier.
func (m *Member) Unlisten(of bus.Of, l bus.Label) {
	m.mu.Lock()
	delete(m.listens[of], l)
	m.mu.Unlock()
}

// Settle implements bus.Carrier.
func (m *Member) Settle(context.Context) {}

// Flush implements bus.Carrier.
func (m *Member) Flush(context.Context) {}

// Status implements bus.Carrier.
func (m *Member) Status() bus.Status {
	m.mu.Lock()
	running, cut := m.r != nil, m.cut
	m.mu.Unlock()
	m.hub.mu.Lock()
	n := len(m.hub.members)
	m.hub.mu.Unlock()
	switch {
	case !running:
		return bus.Status{State: bus.Starting}
	case cut:
		return bus.Status{State: bus.Polling, Alive: n, Connected: 1}
	}
	return bus.Status{State: bus.Listening, Alive: n, Connected: n}
}

package acp

import (
	"context"
	"sync"
)

type itemKind int

const (
	itemText       itemKind = iota // a piece of a message: id, text
	itemEvent                      // something to report: event, id, data
	itemPermission                 // permission
	itemDone                       // the prompt's answer: stop, and err if it failed
)

// item is one thing the agent sent during a prompt.
type item struct {
	kind       itemKind
	id         string
	text       string
	event      string
	data       any
	permission *permission
	stop       Stop
	err        error
}

// permission is a request that the agent waits for.
type permission struct {
	Permission
	ctx   context.Context // ends when the agent stops waiting
	reply chan string     // takes one answer: an option's id, or "" for cancelled
}

// inbox holds what the agent sent until it is stored. It has no limit, because
// the library closes the connection to an agent that is held up. What bounds it
// is that a turn stops when botcore can't store for longer than its lease.
type inbox struct {
	arrived chan struct{} // has room for one signal

	mu     sync.Mutex
	items  []item
	closed bool
}

func newInbox() *inbox { return &inbox{arrived: make(chan struct{}, 1)} }

func (b *inbox) push(it item) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		refuse(it)
		return
	}
	b.items = append(b.items, it)
	select {
	case b.arrived <- struct{}{}:
	default:
	}
}

// peek returns the oldest item and leaves it in the inbox.
func (b *inbox) peek() (item, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.items) == 0 {
		return item{}, false
	}
	return b.items[0], true
}

func (b *inbox) drop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.items[0] = item{}
	b.items = b.items[1:]
}

// close answers the requests that are left as cancelled, and later ones too.
func (b *inbox) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for _, it := range b.items {
		refuse(it)
	}
	b.items = nil
}

func refuse(it item) {
	if it.kind == itemPermission {
		it.permission.reply <- ""
	}
}

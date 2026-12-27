package journal

import (
	"net"
	"sync"
)

// The limits of open connections. They count before a token is known, so they are
// for whoever can reach the address.
const (
	// maxConnsEach is from one address. It has room for two agents that each have
	// as many requests open as they may, or for hundreds that have a few, since
	// some systems show all sandboxes under one address.
	maxConnsEach = 2 * maxOpen
	// maxConns is from all addresses, so that one can't keep the others out.
	maxConns = 4 * maxConnsEach
)

// limited is a listener that closes the connections that are over its limits.
type limited struct {
	net.Listener
	all, each int

	mu   sync.Mutex
	open int
	from map[string]int
}

func limit(l net.Listener, all, each int) *limited {
	return &limited{Listener: l, all: all, each: each, from: map[string]int{}}
}

func (l *limited) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		from := c.RemoteAddr().String()
		if host, _, err := net.SplitHostPort(from); err == nil {
			from = host
		}
		if l.enter(from) {
			return &limitedConn{Conn: c, leave: sync.OnceFunc(func() { l.leave(from) })}, nil
		}
		_ = c.Close()
	}
}

func (l *limited) enter(from string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.open >= l.all || l.from[from] >= l.each {
		return false
	}
	l.open++
	l.from[from]++
	return true
}

func (l *limited) leave(from string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.open--
	if l.from[from]--; l.from[from] == 0 {
		delete(l.from, from)
	}
}

// limitedConn counts until it is closed.
type limitedConn struct {
	net.Conn
	leave func()
}

func (c *limitedConn) Close() error {
	defer c.leave()
	return c.Conn.Close()
}
